package tiering

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ethpandaops/clickhouse-movoor/internal/chclient"
)

func TestPartLogEvidenceDevClickHouse2S2R(t *testing.T) {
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
			DSN:     "clickhouse://default@127.0.0.1:9000/default",
		}},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, pool.Close())
	})
	client := pool.Clients()[0]
	ctx := context.Background()
	prefix := fmt.Sprintf("evidence_%d", time.Now().UnixNano())

	_, err = client.DB.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS movoor_it")
	require.NoError(t, err)
	settings := frontierSettings()
	var watches []EffectiveWatch
	for i := range 5 {
		table := fmt.Sprintf("%s_%d", prefix, i)
		t.Cleanup(func() {
			_, _ = client.DB.ExecContext(context.Background(), "DROP TABLE IF EXISTS movoor_it."+table)
		})
		_, err = client.DB.ExecContext(ctx, `
			CREATE TABLE movoor_it.`+table+` (network_id String, block_number UInt64)
			ENGINE = MergeTree
			PARTITION BY (network_id, intDiv(block_number, 100))
			ORDER BY (network_id, block_number)
		`)
		require.NoError(t, err)
		// Inserts into i+1 partitions, then a merge, so partitions differ in
		// NewPart and any-event evidence across tables.
		for range 2 {
			_, err = client.DB.ExecContext(ctx, fmt.Sprintf("INSERT INTO movoor_it.%s SELECT 'mainnet', number * 100 FROM numbers(%d)", table, i+1))
			require.NoError(t, err)
		}
		_, err = client.DB.ExecContext(ctx, "OPTIMIZE TABLE movoor_it."+table+" FINAL")
		require.NoError(t, err)
		watches = append(watches, EffectiveWatch{Database: "movoor_it", Table: table, Settings: &settings})
	}
	_, err = client.DB.ExecContext(ctx, "SYSTEM FLUSH LOGS part_log")
	require.NoError(t, err)

	var started time.Time
	require.NoError(t, client.DB.QueryRowContext(ctx, "SELECT now()").Scan(&started))
	observer := NewSQLObserver(10 * time.Second)
	observer.sharePartLogEvidence(watches, time.Hour)
	for _, watch := range watches {
		requireEvidenceMatchesPerTableScan(ctx, t, observer, client, watch)
	}

	// The regression this guards against: one part_log scan per watch.
	_, err = client.DB.ExecContext(ctx, "SYSTEM FLUSH LOGS query_log")
	require.NoError(t, err)
	var evidenceReads uint64
	require.NoError(t, client.DB.QueryRowContext(ctx, `
		SELECT count()
		FROM system.query_log
		WHERE event_date >= toDate(?) AND event_time >= ?
			AND type = 'QueryFinish'
			AND query LIKE '%latest_new_part%'
			AND position(query, ?) > 0
	`, started, started, prefix).Scan(&evidenceReads))
	require.Equal(t, uint64(1), evidenceReads)

	// Fresh inserts and a new partition arrive through an incremental read.
	//nolint:gosec // Integration test table names are generated locally.
	_, err = client.DB.ExecContext(ctx, "INSERT INTO movoor_it."+watches[0].Table+" SELECT 'mainnet', number * 100 FROM numbers(3)")
	require.NoError(t, err)
	_, err = client.DB.ExecContext(ctx, "SYSTEM FLUSH LOGS part_log")
	require.NoError(t, err)
	observer.partLogEvidence().freshFor = 0
	for _, watch := range watches[:2] {
		requireEvidenceMatchesPerTableScan(ctx, t, observer, client, watch)
	}
}

// requireEvidenceMatchesPerTableScan compares the shared evidence one
// observation receives with what the pre-sharing per-table query returns.
func requireEvidenceMatchesPerTableScan(ctx context.Context, t *testing.T, observer *SQLObserver, client chclient.Client, watch EffectiveWatch) {
	t.Helper()

	obs, err := observer.ObserveTable(ctx, client, watch)
	require.NoError(t, err)
	for _, condition := range obs.Conditions {
		require.NotEqual(t, "part_log_unreadable", condition.Code)
	}

	rows, err := client.DB.QueryContext(ctx, `
		SELECT
			partition_id,
			maxIf(event_time, event_type = 'NewPart') AS want_new_part,
			max(event_time) AS want_any,
			min(event_time) AS want_min
		FROM system.part_log
		WHERE database = ? AND table = ?
			AND event_date >= today() - ?
		GROUP BY partition_id
	`, watch.Database, watch.Table, partLogLookbackDays(*watch.Settings))
	require.NoError(t, err)
	defer rows.Close()
	want := make(map[string][2]time.Time)
	var wantMin time.Time
	for rows.Next() {
		var id string
		var newPart, anyEvent, minEvent sql.NullTime
		require.NoError(t, rows.Scan(&id, &newPart, &anyEvent, &minEvent))
		want[id] = [2]time.Time{newPart.Time, anyEvent.Time}
		if wantMin.IsZero() || minEvent.Time.Before(wantMin) {
			wantMin = minEvent.Time
		}
	}
	require.NoError(t, rows.Err())

	require.NotEmpty(t, obs.Partitions)
	require.Len(t, obs.Partitions, len(want), watch.Table)
	for _, partition := range obs.Partitions {
		expected, ok := want[partition.PartitionID]
		require.True(t, ok, partition.PartitionID)
		require.NotNil(t, partition.LatestNewPart, partition.PartitionID)
		require.True(t, expected[0].Equal(*partition.LatestNewPart), "%s new part: want %s, got %s", partition.PartitionID, expected[0], *partition.LatestNewPart)
		require.True(t, expected[1].Equal(*partition.LatestPartLogEvent), "%s any event: want %s, got %s", partition.PartitionID, expected[1], *partition.LatestPartLogEvent)
	}
	require.NotNil(t, obs.PartLogMinTime)
	require.True(t, wantMin.Equal(*obs.PartLogMinTime), "min event: want %s, got %s", wantMin, *obs.PartLogMinTime)
}

// Every watch on a node is observed from one batched read of each system
// table, and each sees what a read of its own table alone returns. A leg's
// invalidation makes the next observation see what changed.
func TestSystemReadsDevClickHouse2S2R(t *testing.T) {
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
			DSN:     "clickhouse://default@127.0.0.1:9000/default",
		}},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, pool.Close())
	})
	client := pool.Clients()[0]
	ctx := context.Background()
	prefix := fmt.Sprintf("system_reads_%d", time.Now().UnixNano())

	_, err = client.DB.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS movoor_it")
	require.NoError(t, err)
	settings := frontierSettings()
	settings.TargetDisk = "s3_cache"
	var watches []EffectiveWatch
	for i := range 3 {
		table := fmt.Sprintf("%s_%d", prefix, i)
		t.Cleanup(func() {
			_, _ = client.DB.ExecContext(context.Background(), "DROP TABLE IF EXISTS movoor_it."+table)
		})
		_, err = client.DB.ExecContext(ctx, `
			CREATE TABLE movoor_it.`+table+` (network_id String, block_number UInt64)
			ENGINE = MergeTree
			PARTITION BY (network_id, intDiv(block_number, 100))
			ORDER BY (network_id, block_number)
			SETTINGS storage_policy = 'movoor_tiered'
		`)
		require.NoError(t, err)
		_, err = client.DB.ExecContext(ctx, fmt.Sprintf("INSERT INTO movoor_it.%s SELECT 'mainnet', number * 100 FROM numbers(%d)", table, i+1))
		require.NoError(t, err)
		watches = append(watches, EffectiveWatch{Database: "movoor_it", Table: table, Settings: &settings})
	}

	var started time.Time
	require.NoError(t, client.DB.QueryRowContext(ctx, "SELECT now()").Scan(&started))
	shared := NewSQLObserver(10 * time.Second)
	shared.shareSystemReads(watches, time.Hour)
	for i, watch := range watches {
		obs, observeErr := shared.ObserveTable(ctx, client, watch)
		require.NoError(t, observeErr)
		alone, aloneErr := NewSQLObserver(10*time.Second).ObserveTable(ctx, client, watch)
		require.NoError(t, aloneErr)
		require.Len(t, obs.Partitions, i+1, watch.Table)
		require.Equal(t, alone.UUID, obs.UUID)
		require.True(t, obs.TargetDiskFound)
		require.Equal(t, alone.HotVolume, obs.HotVolume)
		require.Equal(t, alone.Partitions, obs.Partitions)
	}

	_, err = client.DB.ExecContext(ctx, "SYSTEM FLUSH LOGS query_log")
	require.NoError(t, err)
	var partsReads uint64
	require.NoError(t, client.DB.QueryRowContext(ctx, `
		SELECT count()
		FROM system.query_log
		WHERE event_date >= toDate(?) AND event_time >= ?
			AND type = 'QueryFinish'
			AND query LIKE '%FROM system.parts%'
			AND position(query, ?) > 0
			AND position(query, ?) > 0
	`, started, started, watches[0].Table, watches[2].Table).Scan(&partsReads))
	require.Equal(t, uint64(1), partsReads)

	//nolint:gosec // Integration test table names are generated locally.
	_, err = client.DB.ExecContext(ctx, "INSERT INTO movoor_it."+watches[0].Table+" SELECT 'mainnet', 500")
	require.NoError(t, err)
	obs, err := shared.ObserveTable(ctx, client, watches[0])
	require.NoError(t, err)
	require.Len(t, obs.Partitions, 1, "served from the shared read until it is invalidated")
	shared.invalidateNode(client.Node.ID)
	obs, err = shared.ObserveTable(ctx, client, watches[0])
	require.NoError(t, err)
	require.Len(t, obs.Partitions, 2)
}
