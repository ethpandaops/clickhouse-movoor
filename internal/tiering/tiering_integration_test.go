package tiering_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/require"

	"github.com/ethpandaops/clickhouse-movoor/internal/chclient"
	"github.com/ethpandaops/clickhouse-movoor/internal/tiering"
)

func TestTieringExecutorDevClickHouse2S2R(t *testing.T) {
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
	table := fmt.Sprintf("tiering_executor_%d", time.Now().UnixNano())

	_, err = client.DB.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS movoor_it")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = client.DB.ExecContext(context.Background(), "DROP TABLE IF EXISTS movoor_it."+table)
	})
	_, err = client.DB.ExecContext(ctx, `
		CREATE TABLE movoor_it.`+table+` (
			network_id String,
			block_number UInt64,
			payload String
		)
		ENGINE = MergeTree
		PARTITION BY (network_id, intDiv(block_number, 100))
		ORDER BY (network_id, block_number)
		SETTINGS storage_policy = 'movoor_tiered'
	`)
	require.NoError(t, err)
	//nolint:gosec // Integration test table names are generated locally and quoted elsewhere in production paths.
	_, err = client.DB.ExecContext(ctx, `
		INSERT INTO movoor_it.`+table+`
		SELECT 'mainnet', number, concat('old-', toString(number)) FROM numbers(10)
		UNION ALL
		SELECT 'mainnet', number + 350, concat('new-', toString(number)) FROM numbers(10)
	`)
	require.NoError(t, err)
	require.NoError(t, waitForParts(ctx, client, "movoor_it", table, 2))
	time.Sleep(20 * time.Millisecond)

	settings := tiering.DefaultTierSettings()
	settings.Mode = tiering.ModeEnforce
	settings.QuietFor = tiering.Duration{Duration: time.Millisecond}
	settings.TierFrozenAfter = tiering.Duration{Duration: time.Millisecond}
	settings.OptimizeStallAfter = tiering.Duration{Duration: 5 * time.Second}
	settings.Age = tiering.AgeSettings{Basis: tiering.AgeBasisFrontier, Field: "block_number", KeepLast: 50}

	observer := tiering.NewSQLObserver(10 * time.Second)
	watch := tiering.EffectiveWatch{Database: "movoor_it", Table: table, Settings: &settings}
	obs, err := observer.ObserveTable(ctx, client, watch)
	require.NoError(t, err)
	require.Equal(t, "26.3.66.4", obs.Version)
	require.True(t, obs.TargetDiskFound)
	require.Equal(t, "hot", obs.HotVolume)

	var verdict tiering.Verdict
	for _, item := range tiering.DecideTable(obs, time.Now().UTC()) {
		if item.Decision == tiering.DecisionTier {
			verdict = item
			break
		}
	}
	require.Equal(t, tiering.DecisionTier, verdict.Decision)

	store := tiering.NewStore(10)
	executor := tiering.NewExecutor(slog.New(slog.DiscardHandler), store, observer, "integration")
	executor.PollInterval = 50 * time.Millisecond
	entry := executor.Apply(ctx, client, obs, verdict)
	require.Equal(t, "success", entry.Outcome, entry.Error)

	refreshed, err := observer.RefreshPartition(ctx, client, obs, verdict.PartitionID)
	require.NoError(t, err)
	require.Len(t, refreshed.Disks, 1)
	require.Equal(t, "s3_cache", refreshed.Disks[0].Disk)
	require.Len(t, store.History(), 1)
}

// TestForeignMoveGuardDevClickHouse2S2R runs movoor's own moves and checks the
// guard attributes them, both on a server that writes QueryStart and
// QueryFinish rows (the default user) and on one whose profile pins
// log_queries_min_type = QUERY_FINISH (movoor_query_finish, mirroring the
// production clusters). Another instance's move and a plain ALTER must still
// pause tiering.
//
//nolint:funlen // One scenario per configuration reads best as a single sequence of moves and guard checks.
func TestForeignMoveGuardDevClickHouse2S2R(t *testing.T) {
	t.Parallel()

	if os.Getenv("MOVOOR_CLICKHOUSE_INTEGRATION") != "1" {
		t.Skip("set MOVOOR_CLICKHOUSE_INTEGRATION=1 with dev/clickhouse-2s2r running")
	}

	for _, tc := range []struct {
		user           string
		wantQueryStart bool
	}{
		{user: "default", wantQueryStart: true},
		{user: "movoor_query_finish", wantQueryStart: false},
	} {
		t.Run(tc.user, func(t *testing.T) {
			t.Parallel()

			pool, err := chclient.NewPool(chclient.Config{
				DialTimeout:  5 * time.Second,
				QueryTimeout: 30 * time.Second,
				Nodes: []chclient.NodeConfig{{
					Name:    "clickhouse-shard1-replica1",
					Shard:   "shard1",
					Replica: "replica1",
					DSN:     "clickhouse://" + tc.user + "@127.0.0.1:9000/default",
				}},
			})
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, pool.Close())
			})
			client := pool.Clients()[0]
			ctx := context.Background()
			table := fmt.Sprintf("tiering_guard_%s_%d", tc.user, time.Now().UnixNano())

			_, err = client.DB.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS movoor_it")
			require.NoError(t, err)
			t.Cleanup(func() {
				_, _ = client.DB.ExecContext(context.Background(), "DROP TABLE IF EXISTS movoor_it."+table)
			})
			_, err = client.DB.ExecContext(ctx, `
				CREATE TABLE movoor_it.`+table+` (
					network_id String,
					block_number UInt64,
					payload String
				)
				ENGINE = MergeTree
				PARTITION BY (network_id, intDiv(block_number, 100))
				ORDER BY (network_id, block_number)
				SETTINGS storage_policy = 'movoor_tiered'
			`)
			require.NoError(t, err)
			//nolint:gosec // Integration test table names are generated locally.
			_, err = client.DB.ExecContext(ctx, `
				INSERT INTO movoor_it.`+table+`
				SELECT 'mainnet', (number % 3) * 100 + intDiv(number, 3), 'old' FROM numbers(30)
				UNION ALL
				SELECT 'mainnet', number + 1000, 'new' FROM numbers(10)
			`)
			require.NoError(t, err)
			require.NoError(t, waitForParts(ctx, client, "movoor_it", table, 4))
			time.Sleep(20 * time.Millisecond)

			settings := tiering.DefaultTierSettings()
			settings.Mode = tiering.ModeEnforce
			settings.QuietFor = tiering.Duration{Duration: time.Millisecond}
			settings.TierFrozenAfter = tiering.Duration{Duration: time.Millisecond}
			settings.OptimizeStallAfter = tiering.Duration{Duration: 5 * time.Second}
			settings.Age = tiering.AgeSettings{Basis: tiering.AgeBasisFrontier, Field: "block_number", KeepLast: 50}
			observer := tiering.NewSQLObserver(10 * time.Second)
			watch := tiering.EffectiveWatch{Database: "movoor_it", Table: table, Settings: &settings}

			boot := time.Now()
			move := func(instanceID string) tiering.TableObservation {
				t.Helper()
				obs, obsErr := observer.ObserveTable(ctx, client, watch)
				require.NoError(t, obsErr)
				for _, verdict := range tiering.DecideTable(obs, time.Now().UTC()) {
					if verdict.Decision != tiering.DecisionTier {
						continue
					}
					executor := tiering.NewExecutor(slog.New(slog.DiscardHandler), tiering.NewStore(10), observer, instanceID)
					executor.PollInterval = 50 * time.Millisecond
					entry := executor.Apply(ctx, client, obs, verdict)
					require.Equal(t, "success", entry.Outcome, entry.Error)
					return obs
				}
				require.FailNow(t, "no partition left to tier")
				return obs
			}

			// One guard observer reads query_log incrementally across the
			// checks, as the controller's does, and flushes on every run.
			guardObserver := tiering.NewSQLObserver(10 * time.Second)
			checkGuard := func(obs tiering.TableObservation, since time.Time) tiering.ForeignMoveObservation {
				t.Helper()
				guard, guardErr := guardObserver.ObserveForeignMovesSince(ctx, client, obs, "it-mine", boot, since)
				require.NoError(t, guardErr)
				return guard
			}

			obs := move("it-mine")
			guard := checkGuard(obs, boot)
			require.False(t, guard.DuplicateInstance, guard.Message)
			require.False(t, guard.ForeignActivity, guard.Message)

			// The async move's MovePart events land after its statement
			// started. A scan between the two still attributes them to it,
			// as it must for a move that runs for hours.
			var moveStart time.Time
			require.NoError(t, client.DB.QueryRowContext(ctx, `
				SELECT max(query_start_time_microseconds)
				FROM system.query_log
				WHERE event_date >= today() - 1
					AND query_kind = 'Alter'
					AND startsWith(query_id, 'movoor-')
					AND position(query, ?) > 0
			`, table).Scan(&moveStart))
			afterStart := moveStart.Add(time.Microsecond)
			var laterMoveParts uint64
			require.NoError(t, client.DB.QueryRowContext(ctx, `
				SELECT count()
				FROM system.part_log
				WHERE event_date >= today() - 1
					AND database = 'movoor_it'
					AND table = ?
					AND event_type = 'MovePart'
					AND event_time_microseconds >= toDateTime64(?, 6)
			`, table, afterStart.UTC().Format("2006-01-02 15:04:05.000000")).Scan(&laterMoveParts))
			require.Positive(t, laterMoveParts)
			guard = checkGuard(obs, afterStart)
			require.False(t, guard.ForeignActivity, guard.Message)

			var queryStarts, queryFinishes uint64
			require.NoError(t, client.DB.QueryRowContext(ctx, `
				SELECT countIf(type = 'QueryStart'), countIf(type = 'QueryFinish')
				FROM system.query_log
				WHERE event_date >= today() - 1
					AND query_kind = 'Alter'
					AND startsWith(query_id, 'movoor-')
					AND position(query, ?) > 0
			`, table).Scan(&queryStarts, &queryFinishes))
			require.Positive(t, queryFinishes)
			require.Equal(t, tc.wantQueryStart, queryStarts > 0, "QueryStart rows: %d", queryStarts)

			move("it-other")
			guard = checkGuard(obs, boot)
			require.True(t, guard.DuplicateInstance, guard.Message)

			remaining, err := observer.ObserveTable(ctx, client, watch)
			require.NoError(t, err)
			var hotPartition string
			for _, verdict := range tiering.DecideTable(remaining, time.Now().UTC()) {
				if verdict.Decision == tiering.DecisionTier {
					hotPartition = verdict.PartitionID
				}
			}
			require.NotEmpty(t, hotPartition)
			foreignSince := time.Now()
			_, err = client.DB.ExecContext(ctx, "ALTER TABLE movoor_it."+table+" MOVE PARTITION ID "+tiering.QuoteString(hotPartition)+" TO DISK 's3_cache'")
			require.NoError(t, err)
			guard = checkGuard(obs, foreignSince)
			require.True(t, guard.ForeignActivity, guard.Message)
		})
	}
}

func waitForParts(ctx context.Context, client chclient.Client, database string, table string, wantPartitions int) error {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var partitions int
		if err := client.DB.QueryRowContext(ctx, `
			SELECT uniqExact(partition_id)
			FROM system.parts
			WHERE database = ? AND table = ? AND active
		`, database, table).Scan(&partitions); err != nil {
			return err
		}
		if partitions >= wantPartitions {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for %d active partitions in %s.%s", wantPartitions, database, table)
}

// TestForeignMoveGuardFlushesEveryRunDevClickHouse2S2R reproduces a false
// foreign-mover pause seen in production. A small partition's MovePart row
// is queued before its statement's QueryFinish row, so a log flush can land
// between the two: part_log then shows the move while query_log does not
// yet show the statement. A guard run that skipped its own flush, because
// another guard on the node had just flushed, read exactly that state and
// paused on movoor's own move.
func TestForeignMoveGuardFlushesEveryRunDevClickHouse2S2R(t *testing.T) {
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
			DSN:     "clickhouse://movoor_query_finish@127.0.0.1:9000/default",
		}},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, pool.Close())
	})
	client := pool.Clients()[0]
	ctx := context.Background()
	moved := fmt.Sprintf("tiering_flush_%d", time.Now().UnixNano())
	other := moved + "_other"

	_, err = client.DB.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS movoor_it")
	require.NoError(t, err)
	for _, table := range []string{moved, other} {
		t.Cleanup(func() {
			_, _ = client.DB.ExecContext(context.Background(), "DROP TABLE IF EXISTS movoor_it."+table)
		})
		_, err = client.DB.ExecContext(ctx, `
			CREATE TABLE movoor_it.`+table+` (block_number UInt64)
			ENGINE = MergeTree
			PARTITION BY intDiv(block_number, 100)
			ORDER BY block_number
			SETTINGS storage_policy = 'movoor_tiered'
		`)
		require.NoError(t, err)
	}
	//nolint:gosec // Integration test table names are generated locally.
	_, err = client.DB.ExecContext(ctx, "INSERT INTO movoor_it."+moved+" SELECT number FROM numbers(10)")
	require.NoError(t, err)

	boot := time.Now()
	observer := tiering.NewSQLObserver(10 * time.Second)
	guard := func(table string, since time.Time) tiering.ForeignMoveObservation {
		t.Helper()
		obs, guardErr := observer.ObserveForeignMovesSince(ctx, client, tiering.TableObservation{Node: client.Node, Database: "movoor_it", Table: table}, "it-mine", boot, since)
		require.NoError(t, guardErr)
		return obs
	}

	// Another table's guard flushes the node's logs. Then movoor moves a
	// partition synchronously, and a flush lands after its MovePart row but
	// before anything flushes its QueryFinish row.
	require.Equal(t, tiering.ForeignMoveObservation{}, guard(other, boot))
	moveStart := time.Now()
	moveCtx := clickhouse.Context(ctx,
		clickhouse.WithQueryID(fmt.Sprintf("movoor-it-mine-%d-move-1", time.Now().UnixNano())),
		clickhouse.WithSettings(clickhouse.Settings{"log_comment": "movoor:it-mine"}))
	_, err = client.DB.ExecContext(moveCtx, "ALTER TABLE movoor_it."+moved+" MOVE PARTITION ID '0' TO DISK 's3_cache'")
	require.NoError(t, err)
	_, err = client.DB.ExecContext(ctx, "SYSTEM FLUSH LOGS part_log")
	require.NoError(t, err)

	obs := guard(moved, moveStart)
	require.False(t, obs.ForeignActivity, obs.Message)
	require.False(t, obs.DuplicateInstance, obs.Message)
}

// TestForeignMoveGuardPredecessorStatementDevClickHouse2S2R: a statement a
// previous movoor process started before this one booted is history, not a
// concurrent instance, even while ClickHouse still runs it. Its parts still
// moving pause tiering as foreign activity, which clears when they drain;
// a duplicate-instance verdict would pause for good.
func TestForeignMoveGuardPredecessorStatementDevClickHouse2S2R(t *testing.T) {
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
			DSN:     "clickhouse://movoor_query_finish@127.0.0.1:9000/default",
		}},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, pool.Close())
	})
	client := pool.Clients()[0]
	ctx := context.Background()
	table := fmt.Sprintf("tiering_predecessor_%d", time.Now().UnixNano())

	_, err = client.DB.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS movoor_it")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = client.DB.ExecContext(context.Background(), "DROP TABLE IF EXISTS movoor_it."+table)
	})
	_, err = client.DB.ExecContext(ctx, `
		CREATE TABLE movoor_it.`+table+` (block_number UInt64, payload String)
		ENGINE = MergeTree
		PARTITION BY intDiv(block_number, 100000000)
		ORDER BY block_number
		SETTINGS storage_policy = 'movoor_tiered'
	`)
	require.NoError(t, err)
	//nolint:gosec // Integration test table names are generated locally.
	_, err = client.DB.ExecContext(ctx, "INSERT INTO movoor_it."+table+" SELECT number, randomPrintableASCII(100) FROM numbers(3000000)")
	require.NoError(t, err)

	// The predecessor, movoor 0.0.9 as PID 1, issued a synchronous MOVE so
	// it stays in system.processes while this process boots.
	predecessor := tiering.NewExecutor(slog.New(slog.DiscardHandler), nil, nil, "movoor-0.0.9-1")
	moved := make(chan error, 1)
	go func() {
		_, moveErr := client.DB.ExecContext(predecessor.StatementContext(ctx, "attempt", "move-1"), "ALTER TABLE movoor_it."+table+" MOVE PARTITION ID '0' TO DISK 's3_cache'")
		moved <- moveErr
	}()
	require.Eventually(t, func() bool {
		var running uint64
		require.NoError(t, client.DB.QueryRowContext(ctx, "SELECT count() FROM system.processes WHERE query_kind = 'Alter' AND position(query, ?) > 0", table).Scan(&running))
		return running > 0
	}, 5*time.Second, 5*time.Millisecond)
	time.Sleep(100 * time.Millisecond)

	boot, err := tiering.NewSQLObserver(10*time.Second).CaptureBootTime(ctx, client)
	require.NoError(t, err)
	guard, err := tiering.NewSQLObserver(10*time.Second).ObserveForeignMovesSince(ctx, client, tiering.TableObservation{Node: client.Node, Database: "movoor_it", Table: table}, "movoor-0.0.10-1", boot, boot)
	require.NoError(t, err)
	require.False(t, guard.DuplicateInstance, guard.Message)
	require.NoError(t, <-moved)
}
