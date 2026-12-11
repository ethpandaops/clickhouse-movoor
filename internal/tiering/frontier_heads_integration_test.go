package tiering

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ethpandaops/clickhouse-movoor/internal/chclient"
)

// headReads sums what one kind of head query read on the node since the test
// started, from system.query_log.
type headReads struct {
	queries  uint64
	rows     uint64
	granules uint64
}

func (r headReads) sub(earlier headReads) headReads {
	return headReads{queries: r.queries - earlier.queries, rows: r.rows - earlier.rows, granules: r.granules - earlier.granules}
}

//nolint:funlen // One table's lifecycle reads best top to bottom.
func TestFrontierHeadsDevClickHouse2S2R(t *testing.T) {
	t.Parallel()

	if os.Getenv("MOVOOR_CLICKHOUSE_INTEGRATION") != "1" {
		t.Skip("set MOVOOR_CLICKHOUSE_INTEGRATION=1 with dev/clickhouse-2s2r running")
	}

	pool, err := chclient.NewPool(chclient.Config{
		DialTimeout:  5 * time.Second,
		QueryTimeout: 30 * time.Second,
		Nodes: []chclient.NodeConfig{{
			Name:    "clickhouse-shard1-replica1",
			Shard:   "shard1",
			Replica: "replica1",
			// Production reads every part for the unbounded head query; the
			// fixture would answer it from the implicit minmax_count
			// projection, so the bound must hold without it.
			DSN: "clickhouse://default@127.0.0.1:9000/default?optimize_use_implicit_projections=0",
		}},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, pool.Close())
	})
	client := pool.Clients()[0]
	ctx := context.Background()
	prefix := fmt.Sprintf("heads_%d", time.Now().UnixNano())
	var started time.Time
	require.NoError(t, client.DB.QueryRowContext(ctx, "SELECT now()").Scan(&started))
	_, err = client.DB.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS movoor_it")
	require.NoError(t, err)
	create := func(name string, columns string, partitionBy string, orderBy string) EffectiveWatch {
		t.Helper()
		table := prefix + "_" + name
		t.Cleanup(func() {
			_, _ = client.DB.ExecContext(ctx, "DROP TABLE IF EXISTS movoor_it."+table)
		})
		_, createErr := client.DB.ExecContext(ctx, "CREATE TABLE movoor_it."+table+" ("+columns+", block_number UInt64, payload String) ENGINE = MergeTree PARTITION BY "+partitionBy+" ORDER BY "+orderBy+" SETTINGS storage_policy = 'movoor_tiered', index_granularity = 256")
		require.NoError(t, createErr)
		settings := frontierSettings()
		return EffectiveWatch{Database: "movoor_it", Table: table, Settings: &settings}
	}
	exec := func(query string) {
		t.Helper()
		_, execErr := client.DB.ExecContext(ctx, query)
		require.NoError(t, execErr)
	}
	reads := func(watch EffectiveWatch, unbounded bool) headReads {
		t.Helper()
		exec("SYSTEM FLUSH LOGS query_log")
		kind := "startsWith(query, 'SELECT _partition_id')"
		if unbounded {
			kind = "NOT startsWith(query, 'SELECT _partition_id')"
		}
		var out headReads
		require.NoError(t, client.DB.QueryRowContext(ctx, `
			SELECT count(), sum(read_rows), sum(ProfileEvents['SelectedMarks'])
			FROM system.query_log
			WHERE event_date >= toDate(?) AND event_time >= ?
				AND type = 'QueryFinish'
				AND has(tables, ?)
				AND position(query, 'AS head FROM') > 0
				AND `+kind, started, started, watch.Database+"."+watch.Table).Scan(&out.queries, &out.rows, &out.granules))
		return out
	}
	// The pre-bounded head query, verbatim: the oracle for heads and keys.
	unboundedHeads := func(watch EffectiveWatch, groupExpr string) map[string]int64 {
		t.Helper()
		//nolint:gosec // Integration test table names are generated locally.
		rows, queryErr := client.DB.QueryContext(ctx, "SELECT "+groupExpr+" AS group_key, max(`block_number`) AS head FROM `movoor_it`.`"+watch.Table+"` GROUP BY group_key")
		require.NoError(t, queryErr)
		defer rows.Close()
		want := make(map[string]int64)
		for rows.Next() {
			var key string
			var head int64
			require.NoError(t, rows.Scan(&key, &head))
			want[key] = head
		}
		require.NoError(t, rows.Err())
		return want
	}
	observeHeads := func(observer *SQLObserver, watch EffectiveWatch) map[string]int64 {
		t.Helper()
		obs, observeErr := observer.ObserveTable(ctx, client, watch)
		require.NoError(t, observeErr)
		for _, condition := range obs.Conditions {
			require.NotEqual(t, "frontier_head_query_failed", condition.Code, condition.Message)
		}
		return obs.Heads
	}

	// Shaped like canonical_execution_traces_local: 20 mainnet buckets of
	// 10,000 blocks and 5 sepolia buckets, 40 granules per bucket.
	traces := create("traces", "network_id LowCardinality(String)", "(network_id, intDiv(block_number, 10000))", "(network_id, block_number)")
	exec("INSERT INTO movoor_it." + traces.Table + " SELECT 'mainnet', number, '' FROM numbers(195000)")
	exec("INSERT INTO movoor_it." + traces.Table + " SELECT 'sepolia', number, '' FROM numbers(45000)")
	// The newest mainnet bucket split across both disks.
	exec("INSERT INTO movoor_it." + traces.Table + " SELECT 'mainnet', 195000 + number, '' FROM numbers(5000)")
	var newestPart string
	require.NoError(t, client.DB.QueryRowContext(ctx, "SELECT name FROM system.parts WHERE database = 'movoor_it' AND table = ? AND active AND partition = '(''mainnet'',19)' ORDER BY name LIMIT 1", traces.Table).Scan(&newestPart))
	exec("ALTER TABLE movoor_it." + traces.Table + " MOVE PART '" + newestPart + "' TO DISK 's3_cache'")
	var disks uint64
	require.NoError(t, client.DB.QueryRowContext(ctx, "SELECT uniqExact(disk_name) FROM system.parts WHERE database = 'movoor_it' AND table = ? AND active AND partition = '(''mainnet'',19)'", traces.Table).Scan(&disks))
	require.Equal(t, uint64(2), disks)

	tracesGroup := "toString(`network_id`)"
	before := reads(traces, true)
	want := unboundedHeads(traces, tracesGroup)
	require.Equal(t, map[string]int64{"mainnet": 199999, "sepolia": 44999}, want)
	unbounded := reads(traces, true).sub(before)

	observer := NewSQLObserver(30 * time.Second)
	before = reads(traces, false)
	require.Equal(t, want, observeHeads(observer, traces))
	first := reads(traces, false).sub(before)

	exec("INSERT INTO movoor_it." + traces.Table + " SELECT 'mainnet', 200000 + number, '' FROM numbers(300)")
	before = reads(traces, false)
	require.Equal(t, map[string]int64{"mainnet": 200299, "sepolia": 44999}, observeHeads(observer, traces))
	steady := reads(traces, false).sub(before)

	t.Logf("unbounded head query: %d rows, %d granules", unbounded.rows, unbounded.granules)
	t.Logf("first bounded lookup (newest bucket per group): %d rows, %d granules in %d queries", first.rows, first.granules, first.queries)
	t.Logf("steady-state lookup (from last head): %d rows, %d granules in %d queries", steady.rows, steady.granules, steady.queries)
	require.Equal(t, uint64(245000), unbounded.rows)
	// Never more than each group's newest bucket: mainnet 19 and sepolia 4.
	require.Equal(t, uint64(1), first.queries)
	require.LessOrEqual(t, first.rows, uint64(10000+5000))
	// From the last head: about one granule per group, plus the new rows.
	require.Equal(t, uint64(1), steady.queries)
	require.LessOrEqual(t, steady.granules, uint64(6))
	require.LessOrEqual(t, steady.rows, uint64(6*256))

	// The newest bucket dropped: the head goes backwards, and the bounded
	// read finds nothing, so mainnet alone is read again.
	exec("ALTER TABLE movoor_it." + traces.Table + " DROP PARTITION ('mainnet', 20)")
	exec("ALTER TABLE movoor_it." + traces.Table + " DROP PARTITION ('mainnet', 19)")
	before = reads(traces, false)
	require.Equal(t, map[string]int64{"mainnet": 189999, "sepolia": 44999}, observeHeads(observer, traces))
	regressed := reads(traces, false).sub(before)
	require.Equal(t, uint64(2), regressed.queries)
	require.LessOrEqual(t, regressed.rows, uint64(190000+256))

	// A new group, then a restarted observer that remembers nothing.
	exec("INSERT INTO movoor_it." + traces.Table + " SELECT 'holesky', number, '' FROM numbers(1234)")
	require.Equal(t, unboundedHeads(traces, tracesGroup), observeHeads(observer, traces))
	require.Equal(t, unboundedHeads(traces, tracesGroup), observeHeads(NewSQLObserver(30*time.Second), traces))

	// Group keys match the unbounded query for other group column types and
	// for tables with no group columns.
	chains := create("chains", "chain_id UInt32, expiry_policy LowCardinality(String)", "(chain_id, expiry_policy, intDiv(block_number, 10000))", "(chain_id, expiry_policy, block_number)")
	exec("INSERT INTO movoor_it." + chains.Table + " SELECT 1, '30d', number, '' FROM numbers(25000)")
	exec("INSERT INTO movoor_it." + chains.Table + " SELECT 1, 'forever', number, '' FROM numbers(12000)")
	exec("INSERT INTO movoor_it." + chains.Table + " SELECT 17000, '30d', number, '' FROM numbers(3000)")
	chainHeads := unboundedHeads(chains, "concat(toString(`chain_id`), '\\x00', toString(`expiry_policy`))")
	require.Len(t, chainHeads, 3)
	require.Equal(t, int64(24999), chainHeads[strings.Join([]string{"1", "30d"}, "\x00")])
	require.Equal(t, chainHeads, observeHeads(observer, chains))
	require.Equal(t, chainHeads, observeHeads(observer, chains))

	// Enough groups that one query carrying every bound would exceed
	// max_query_size.
	networks := create("networks", "network_id String", "(network_id, intDiv(block_number, 10000))", "(network_id, block_number)")
	exec("INSERT INTO movoor_it." + networks.Table + " SELECT concat('net-', leftPad(toString(number % 1000), 4, '0')), number, '' FROM numbers(3000) SETTINGS max_partitions_per_insert_block = 0")
	networkHeads := unboundedHeads(networks, "toString(`network_id`)")
	require.Len(t, networkHeads, 1000)
	require.Equal(t, networkHeads, observeHeads(observer, networks))
	require.Equal(t, networkHeads, observeHeads(observer, networks))

	ungrouped := create("ungrouped", "network_id String", "intDiv(block_number, 10000)", "block_number")
	exec("INSERT INTO movoor_it." + ungrouped.Table + " SELECT 'mainnet', number, '' FROM numbers(35000)")
	require.Equal(t, map[string]int64{"": 34999}, unboundedHeads(ungrouped, "''"))
	require.Equal(t, map[string]int64{"": 34999}, observeHeads(observer, ungrouped))
	require.Equal(t, map[string]int64{"": 34999}, observeHeads(observer, ungrouped))
}
