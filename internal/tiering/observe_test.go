//nolint:modernize // Pointer helpers keep observer fixtures readable.
package tiering

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"

	"github.com/ethpandaops/clickhouse-movoor/internal/chclient"
)

func TestSQLObserverObserveTableSuccess(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	now := time.Now().UTC()
	expectObserveSuccess(mock, now)

	observer := NewSQLObserver(time.Second)
	watch := EffectiveWatch{Database: "db", Table: "tbl", Settings: ptrSettings(frontierSettings())}
	obs, err := observer.ObserveTable(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db}, watch)
	require.NoError(t, err)
	require.Equal(t, "uuid", obs.UUID)
	require.True(t, obs.IsReplicated)
	require.Equal(t, now, obs.ObservedAt)
	require.True(t, obs.TargetDiskFound)
	require.Equal(t, "hot", obs.HotVolume)
	require.Equal(t, map[string]int64{"mainnet": 350}, obs.Heads)
	require.Len(t, obs.Partitions, 1)
	require.Equal(t, uint64(2), obs.Partitions[0].ActiveParts)
	require.Equal(t, []DiskPart{{Disk: "default", Parts: 1}, {Disk: "s3_cache", Parts: 1}}, obs.Partitions[0].Disks)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSQLObserverObserveTableMarksRunningMerges(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	now := time.Now().UTC()
	expectObserveSuccess(mock, now, "pid")

	observer := NewSQLObserver(time.Second)
	watch := EffectiveWatch{Database: "db", Table: "tbl", Settings: ptrSettings(frontierSettings())}
	obs, err := observer.ObserveTable(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db}, watch)
	require.NoError(t, err)
	require.Len(t, obs.Partitions, 1)
	require.True(t, obs.Partitions[0].MergeInFlight)
	for _, condition := range obs.Conditions {
		require.NotEqual(t, "merges_unreadable", condition.Code)
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

//nolint:funlen // Warning/error branches share the same observation setup.
func TestSQLObserverObserveWarningsAndErrors(t *testing.T) {
	t.Parallel()

	settings := frontierSettings()
	observer := NewSQLObserver(0)
	_, err := observer.ObserveTable(t.Context(), chclient.Client{}, EffectiveWatch{Settings: nil})
	require.ErrorContains(t, err, "no tier settings")

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery("FROM system.tables").WillReturnError(errors.New("metadata failed"))
	_, err = observer.ObserveTable(t.Context(), chclient.Client{DB: db}, EffectiveWatch{Database: "db", Table: "tbl", Settings: &settings})
	require.ErrorContains(t, err, "metadata failed")
	require.NoError(t, mock.ExpectationsWereMet())

	db2, mock2, err := sqlmock.New()
	require.NoError(t, err)
	defer db2.Close()
	mock2.ExpectQuery("FROM system.tables").WillReturnRows(sqlmock.NewRows([]string{"uuid", "engine", "storage_policy", "partition_key", "is_replicated", "version", "server_time"}).AddRow("uuid", "ReplicatedMergeTree", "policy", "tuple()", uint8(1), "26.3.66.4", time.Now().UTC()))
	obs, err := observer.ObserveTable(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db2}, EffectiveWatch{Database: "db", Table: "tbl", Settings: &settings})
	require.NoError(t, err)
	require.Len(t, obs.Conditions, 1)
	require.Equal(t, ConditionSeverityCritical, obs.Conditions[0].Severity)

	dbUnsupported, mockUnsupported, err := sqlmock.New()
	require.NoError(t, err)
	defer dbUnsupported.Close()
	mockUnsupported.ExpectQuery("FROM system.tables").WillReturnRows(sqlmock.NewRows([]string{"uuid", "engine", "storage_policy", "partition_key", "is_replicated", "version", "server_time"}).AddRow("uuid", "Distributed", "policy", "(network_id, intDiv(block_number, 100))", uint8(0), "26.3.66.4", time.Now().UTC()))
	obs, err = observer.ObserveTable(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}, DB: dbUnsupported}, EffectiveWatch{Database: "db", Table: "tbl", Settings: &settings})
	require.NoError(t, err)
	require.Equal(t, "unsupported_engine", obs.Conditions[0].Code)
	require.NoError(t, mockUnsupported.ExpectationsWereMet())

	db3, mock3, err := sqlmock.New()
	require.NoError(t, err)
	defer db3.Close()
	mock3.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillReturnRows(sqlmock.NewRows([]string{"now", "today"}).AddRow(time.Now().UTC(), civilDate(time.Now().UTC())))
	mock3.ExpectQuery("FROM system.part_log").WillReturnError(errors.New("partlog failed"))
	expectMetadata(mock3, "ReplicatedMergeTree", "(network_id, intDiv(block_number, 100))", time.Now().UTC())
	mock3.ExpectQuery("FROM system.storage_policies").WillReturnError(errors.New("storage failed"))
	mock3.ExpectQuery("FROM system.replicas").WillReturnError(errors.New("replica failed"))
	mock3.ExpectQuery("FROM system.mutations").WillReturnError(errors.New("mutations failed"))
	mock3.ExpectQuery("FROM system.parts").WillReturnError(errors.New("parts failed"))
	_, err = observer.ObserveTable(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db3}, EffectiveWatch{Database: "db", Table: "tbl", Settings: &settings})
	require.ErrorContains(t, err, "parts failed")
	require.NoError(t, mock3.ExpectationsWereMet())

	timeSettings := DefaultTierSettings()
	timeSettings.Age = AgeSettings{Basis: AgeBasisPartitionTime, OlderThan: Duration{Duration: time.Hour}}
	db4, mock4, err := sqlmock.New()
	require.NoError(t, err)
	defer db4.Close()
	expectMetadata(mock4, "ReplicatedMergeTree", "toYYYYMM(ts)", time.Now().UTC())
	mock4.ExpectQuery("FROM system.columns").WithArgs("db", "tbl", "ts").WillReturnRows(sqlmock.NewRows([]string{"type"}).AddRow("DateTime('No/SuchZone')"))
	obs, err = observer.ObserveTable(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db4}, EffectiveWatch{Database: "db", Table: "tbl", Settings: &timeSettings})
	require.NoError(t, err)
	require.Equal(t, ConditionSeverityCritical, obs.Conditions[0].Severity)
	require.NoError(t, mock4.ExpectationsWereMet())
}

func TestSQLObserverStoragePolicyBranches(t *testing.T) {
	t.Parallel()

	observer := NewSQLObserver(time.Second)
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	obs := TableObservation{Settings: frontierSettings(), StoragePolicy: "policy", Node: chclient.Node{ID: "n1"}, Database: "db", Table: "tbl"}
	mock.ExpectQuery("FROM system.storage_policies").WillReturnRows(sqlmock.NewRows([]string{"policy_name", "volume_name", "volume_priority", "disks_csv", "move_factor"}))
	require.ErrorContains(t, observer.collectStoragePolicy(t.Context(), db, &obs), "was not observed")

	db2, mock2, err := sqlmock.New()
	require.NoError(t, err)
	defer db2.Close()
	obs = TableObservation{Settings: frontierSettings(), StoragePolicy: "policy", Node: chclient.Node{ID: "n1"}, Database: "db", Table: "tbl"}
	mock2.ExpectQuery("FROM system.storage_policies").WillReturnRows(sqlmock.NewRows([]string{"policy_name", "volume_name", "volume_priority", "disks_csv", "move_factor"}).AddRow("policy", "hot", uint64(1), "default", 0.0))
	require.NoError(t, observer.collectStoragePolicy(t.Context(), db2, &obs))
	require.False(t, obs.TargetDiskFound)
	require.Equal(t, "target_disk_missing", obs.Conditions[0].Code)

	db3, mock3, err := sqlmock.New()
	require.NoError(t, err)
	defer db3.Close()
	settings := frontierSettings()
	settings.HotVolume = "explicit"
	obs = TableObservation{Settings: settings, StoragePolicy: "policy", Node: chclient.Node{ID: "n1"}, Database: "db", Table: "tbl"}
	mock3.ExpectQuery("FROM system.storage_policies").WillReturnRows(sqlmock.NewRows([]string{"policy_name", "volume_name", "volume_priority", "disks_csv", "move_factor"}).AddRow("policy", "cold", uint64(1), "s3_cache", 0.0))
	require.NoError(t, observer.collectStoragePolicy(t.Context(), db3, &obs))
	require.Equal(t, "explicit", obs.HotVolume)
}

func TestSQLObserverRefreshPartition(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	table := TableObservation{Database: "db", Table: "tbl", Layout: TableLayout{Basis: AgeBasisFrontier, GroupColumns: []string{"network_id"}, FrontierDivisor: 100}}
	expectParts(mock, time.Now())
	observer := NewSQLObserver(time.Second)
	part, err := observer.RefreshPartition(t.Context(), chclient.Client{DB: db}, table, "pid")
	require.NoError(t, err)
	require.Equal(t, "pid", part.PartitionID)
	require.NoError(t, mock.ExpectationsWereMet())

	db2, mock2, err := sqlmock.New()
	require.NoError(t, err)
	defer db2.Close()
	mock2.ExpectQuery("FROM system.parts").WillReturnRows(sqlmock.NewRows([]string{"partition", "partition_id", "name", "hash_of_all_files", "disk_name", "rows", "bytes_on_disk", "modification_time"}))
	_, err = observer.RefreshPartition(t.Context(), chclient.Client{DB: db2}, table, "missing")
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func expectObserveSuccess(mock sqlmock.Sqlmock, now time.Time, mergingPartitionIDs ...string) {
	expectEvidence(mock, now, now.Add(-time.Hour), now.Add(-2*time.Hour))
	expectObserveTable(mock, now, mergingPartitionIDs...)
}

// expectObserveTable expects one observation's queries after its part_log
// evidence.
func expectObserveTable(mock sqlmock.Sqlmock, now time.Time, mergingPartitionIDs ...string) {
	expectMetadata(mock, "ReplicatedMergeTree", "(network_id, intDiv(block_number, 100))", now)
	mock.ExpectQuery("FROM system.storage_policies").WillReturnRows(sqlmock.NewRows([]string{"policy_name", "volume_name", "volume_priority", "disks_csv", "move_factor"}).
		AddRow("policy", "hot", uint64(1), "default", 1.0).
		AddRow("policy", "cold", uint64(2), "s3_cache", 0.0))
	mock.ExpectQuery("FROM system.replicas").WillReturnRows(sqlmock.NewRows([]string{"is_readonly", "is_session_expired", "queue_size", "absolute_delay"}).AddRow(false, false, uint64(0), uint64(0)))
	mock.ExpectQuery("FROM system.replication_queue").WillReturnRows(sqlmock.NewRows([]string{"parts_to_merge_csv"}))
	mock.ExpectQuery("FROM system.mutations").WillReturnRows(sqlmock.NewRows([]string{"mutation_id", "command", "is_done", "parts_to_do", "parts_to_do_names_csv", "latest_failed_part", "latest_fail_reason"}))
	mergeRows := sqlmock.NewRows([]string{"partition_id"})
	for _, partitionID := range mergingPartitionIDs {
		mergeRows.AddRow(partitionID)
	}
	mock.ExpectQuery("FROM system.merges").WillReturnRows(mergeRows)
	expectParts(mock, now)
	mock.ExpectQuery(regexp.QuoteMeta("SELECT _partition_id AS partition_id, toString(`network_id`) AS group_key")).WithArgs("pid").
		WillReturnRows(sqlmock.NewRows([]string{"partition_id", "group_key", "head"}).AddRow("pid", "mainnet", int64(350)))
}

// expectEvidence expects one shared part_log evidence read holding a single
// event day for db.tbl partition pid.
func expectEvidence(mock sqlmock.Sqlmock, now time.Time, latest time.Time, earliest time.Time) {
	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillReturnRows(sqlmock.NewRows([]string{"now", "today"}).AddRow(now, civilDate(now)))
	mock.ExpectQuery("FROM system.part_log").WillReturnRows(evidenceRows().AddRow("db", "tbl", "pid", civilDate(latest), latest, latest, earliest))
}

func evidenceRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"database", "table", "partition_id", "event_date", "latest_new_part", "latest_any", "min_event_time"})
}

func expectMetadata(mock sqlmock.Sqlmock, engine string, partitionKey string, now time.Time) {
	mock.ExpectQuery("FROM system.tables").WillReturnRows(sqlmock.NewRows([]string{"uuid", "engine", "storage_policy", "partition_key", "is_replicated", "version", "server_time"}).AddRow("uuid", engine, "policy", partitionKey, uint8(1), "26.3.66.4", now))
}

func expectParts(mock sqlmock.Sqlmock, now time.Time) {
	mock.ExpectQuery("FROM system.parts").WillReturnRows(sqlmock.NewRows([]string{"partition", "partition_id", "name", "hash_of_all_files", "disk_name", "rows", "bytes_on_disk", "modification_time"}).
		AddRow("('mainnet',2)", "pid", "part-1", "hash-1", "default", uint64(10), uint64(100), now).
		AddRow("('mainnet',2)", "pid", "part-2", "hash-2", "s3_cache", uint64(20), uint64(200), now.Add(time.Second)))
}

func frontierSettings() TierSettings {
	settings := DefaultTierSettings()
	settings.Age = AgeSettings{Basis: AgeBasisFrontier, Field: "block_number", KeepLast: 100}
	return settings
}

func ptrSettings(settings TierSettings) *TierSettings {
	return &settings
}

// The head read is the one table scan movoor repeats every cycle, so every
// query it issues must be bounded to known partitions: a whole-table max()
// cost production hundreds of billions of rows per hour.
func TestCollectFrontierHeadsReadsOnlyNewestBuckets(t *testing.T) {
	t.Parallel()

	layout := TableLayout{Database: "db", Table: "tbl", Basis: AgeBasisFrontier, AgeField: "block_number", GroupColumns: []string{"network_id"}, Generation: "g"}
	selectHeads := "SELECT _partition_id AS partition_id, toString(`network_id`) AS group_key, max(`block_number`) AS head FROM `db`.`tbl` WHERE "
	groupBy := " GROUP BY partition_id, group_key"
	partitions := []PartitionObservation{
		{Partition: "('mainnet',3)", PartitionID: "m3", Rows: 5},
		{Partition: "('mainnet',5)", PartitionID: "m5", Rows: 5},
		{Partition: "('mainnet',6)", PartitionID: "m6", Rows: 0},
		{Partition: "('sepolia',1)", PartitionID: "s1", Rows: 5},
	}
	headRows := func() *sqlmock.Rows { return sqlmock.NewRows([]string{"partition_id", "group_key", "head"}) }
	observer := NewSQLObserver(time.Second)
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()

	// First read on a node: each group's newest non-empty bucket, unbounded within it.
	mock.ExpectQuery(selectHeads+"_partition_id = ?"+groupBy+" UNION ALL "+selectHeads+"_partition_id = ?"+groupBy).
		WithArgs("m5", "s1").
		WillReturnRows(headRows().AddRow("m5", "mainnet", int64(540)).AddRow("s1", "sepolia", int64(120)))
	heads, _, err := observer.collectFrontierHeads(t.Context(), db, "n1", layout, partitions)
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"mainnet": 540, "sepolia": 120}, heads)

	// Later reads start at the last head.
	bounded := selectHeads + "_partition_id = ? AND `block_number` >= ?" + groupBy
	mock.ExpectQuery(bounded+" UNION ALL "+bounded).
		WithArgs("m5", int64(540), "s1", int64(120)).
		WillReturnRows(headRows().AddRow("m5", "mainnet", int64(560)).AddRow("s1", "sepolia", int64(120)))
	heads, _, err = observer.collectFrontierHeads(t.Context(), db, "n1", layout, partitions)
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"mainnet": 560, "sepolia": 120}, heads)

	// mainnet's newest bucket was dropped, so its head went backwards: the
	// bounded read misses it, and only mainnet is read again, unbounded.
	dropped := []PartitionObservation{partitions[0], partitions[3]}
	mock.ExpectQuery(bounded+" UNION ALL "+bounded).
		WithArgs("m3", int64(560), "s1", int64(120)).
		WillReturnRows(headRows().AddRow("s1", "sepolia", int64(130)))
	mock.ExpectQuery(selectHeads + "_partition_id IN (?)" + groupBy).
		WithArgs("m3").
		WillReturnRows(headRows().AddRow("m3", "mainnet", int64(399)))
	heads, _, err = observer.collectFrontierHeads(t.Context(), db, "n1", layout, dropped)
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"mainnet": 399, "sepolia": 130}, heads)

	// The regressed head bounds the next read.
	mock.ExpectQuery(bounded+" UNION ALL "+bounded).
		WithArgs("m3", int64(399), "s1", int64(130)).
		WillReturnRows(headRows().AddRow("m3", "mainnet", int64(399)).AddRow("s1", "sepolia", int64(130)))
	_, _, err = observer.collectFrontierHeads(t.Context(), db, "n1", layout, dropped)
	require.NoError(t, err)

	// Heads are remembered per node: another node starts unbounded again.
	mock.ExpectQuery(selectHeads + "_partition_id = ?" + groupBy).
		WithArgs("s1").
		WillReturnRows(headRows().AddRow("s1", "sepolia", int64(130)))
	heads, _, err = observer.collectFrontierHeads(t.Context(), db, "n2", layout, partitions[3:])
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"sepolia": 130}, heads)

	// A new layout generation ignores the old heads and replaces them.
	regenerated := layout
	regenerated.Generation = "g2"
	mock.ExpectQuery(selectHeads + "_partition_id = ?" + groupBy).
		WithArgs("s1").
		WillReturnRows(headRows().AddRow("s1", "sepolia", int64(140)))
	_, _, err = observer.collectFrontierHeads(t.Context(), db, "n1", regenerated, partitions[3:])
	require.NoError(t, err)
	require.Len(t, observer.frontierHeads, 2)
	require.Equal(t, frontierHeadMemory{generation: "g2", heads: map[string]int64{"sepolia": 140}}, observer.frontierHeads[frontierHeadKey{node: "n1", database: "db", table: "tbl"}])
	require.NoError(t, mock.ExpectationsWereMet())
}

// Bound values are inlined into the query text, so one query for every group
// exceeds max_query_size once a table has several hundred groups.
func TestCollectFrontierHeadsChunksQueries(t *testing.T) {
	t.Parallel()

	layout := TableLayout{Database: "db", Table: "tbl", Basis: AgeBasisFrontier, AgeField: "block_number", GroupColumns: []string{"network_id"}, Generation: "g"}
	selectHeads := "SELECT _partition_id AS partition_id, toString(`network_id`) AS group_key, max(`block_number`) AS head FROM `db`.`tbl` WHERE "
	groupBy := " GROUP BY partition_id, group_key"
	headRows := func() *sqlmock.Rows { return sqlmock.NewRows([]string{"partition_id", "group_key", "head"}) }
	const groups = 250
	partitions := make([]PartitionObservation, 0, groups)
	ids := make([]driver.Value, 0, groups)
	want := make(map[string]int64, groups)
	for i := range groups {
		network := fmt.Sprintf("n%03d", i)
		partitions = append(partitions, PartitionObservation{Partition: "('" + network + "',1)", PartitionID: "p" + network, Rows: 1})
		ids = append(ids, "p"+network)
		want[network] = int64(1000 + i)
	}
	unionOf := func(branches int) string {
		return strings.TrimSuffix(strings.Repeat(selectHeads+"_partition_id = ?"+groupBy+" UNION ALL ", branches), " UNION ALL ")
	}
	rowsFor := func(from, to int) *sqlmock.Rows {
		rows := headRows()
		for i := from; i < to; i++ {
			rows.AddRow(fmt.Sprintf("pn%03d", i), fmt.Sprintf("n%03d", i), int64(1000+i))
		}
		return rows
	}
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()

	// Newest-bucket reads go 100 groups per query. Only the first chunk
	// finds its heads, so the other 150 groups' partitions are re-read,
	// again 100 per query.
	mock.ExpectQuery(unionOf(100)).WithArgs(ids[:100]...).WillReturnRows(rowsFor(0, 100))
	mock.ExpectQuery(unionOf(100)).WithArgs(ids[100:200]...).WillReturnRows(headRows())
	mock.ExpectQuery(unionOf(50)).WithArgs(ids[200:]...).WillReturnRows(headRows())
	inOf := func(n int) string {
		return selectHeads + "_partition_id IN (" + strings.TrimSuffix(strings.Repeat("?, ", n), ", ") + ")" + groupBy
	}
	mock.ExpectQuery(inOf(100)).WithArgs(ids[100:200]...).WillReturnRows(rowsFor(100, 200))
	mock.ExpectQuery(inOf(50)).WithArgs(ids[200:]...).WillReturnRows(rowsFor(200, groups))
	heads, unbounded, err := NewSQLObserver(time.Second).collectFrontierHeads(t.Context(), db, "n1", layout, partitions)
	require.NoError(t, err)
	require.Nil(t, unbounded)
	require.Equal(t, want, heads)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCollectFrontierHeadsGroupKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		groups    []string
		partition string
		groupExpr string
		groupKey  string
	}{
		{name: "no group columns", partition: "5", groupExpr: "''"},
		{name: "one group column", groups: []string{"chain_id"}, partition: "(1,5)", groupExpr: "toString(`chain_id`)", groupKey: "1"},
		{name: "two group columns", groups: []string{"network_id", "expiry_policy"}, partition: "('mainnet','30d',5)", groupExpr: "concat(toString(`network_id`), '\\x00', toString(`expiry_policy`))", groupKey: "mainnet\x0030d"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			layout := TableLayout{Database: "db", Table: "tbl", Basis: AgeBasisFrontier, AgeField: "block_number", GroupColumns: tt.groups}
			mock.ExpectQuery("SELECT _partition_id AS partition_id, " + tt.groupExpr + " AS group_key, max(`block_number`) AS head FROM `db`.`tbl` WHERE _partition_id = ? GROUP BY partition_id, group_key").
				WithArgs("p5").
				WillReturnRows(sqlmock.NewRows([]string{"partition_id", "group_key", "head"}).AddRow("p5", tt.groupKey, int64(510)))
			heads, _, err := NewSQLObserver(time.Second).collectFrontierHeads(t.Context(), db, "n1", layout, []PartitionObservation{{Partition: tt.partition, PartitionID: "p5", Rows: 1}})
			require.NoError(t, err)
			require.Equal(t, map[string]int64{tt.groupKey: 510}, heads)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestCollectFrontierHeadsFallsBackToWholeTable(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	defer db.Close()
	layout := TableLayout{Database: "db", Table: "tbl", Basis: AgeBasisFrontier, AgeField: "block_number", GroupColumns: []string{"network_id"}}
	// A partition value the layout cannot parse leaves no bucket to bound by.
	mock.ExpectQuery("SELECT _partition_id AS partition_id, toString(`network_id`) AS group_key, max(`block_number`) AS head FROM `db`.`tbl` GROUP BY partition_id, group_key").
		WillReturnRows(sqlmock.NewRows([]string{"partition_id", "group_key", "head"}).
			AddRow("a", "mainnet", int64(-7)).AddRow("b", "mainnet", int64(-3)))
	heads, unbounded, err := NewSQLObserver(time.Second).collectFrontierHeads(t.Context(), db, "n1", layout, []PartitionObservation{
		{Partition: "('mainnet',1)", PartitionID: "b", Rows: 1},
		{Partition: "garbage", PartitionID: "a", Rows: 1},
	})
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"mainnet": -3}, heads)
	require.NotNil(t, unbounded)
	require.Equal(t, "frontier_head_unbounded", unbounded.Code)
	require.Equal(t, ConditionSeverityWarning, unbounded.Severity)
	require.Equal(t, "garbage", unbounded.Partition)
	require.Equal(t, "a", unbounded.PartitionID)
	require.Equal(t, "n1", unbounded.NodeID)

	mock.ExpectQuery("SELECT _partition_id AS partition_id, toString(`network_id`) AS group_key, max(`block_number`) AS head FROM `db`.`tbl` WHERE _partition_id = ? GROUP BY partition_id, group_key").
		WillReturnRows(sqlmock.NewRows([]string{"partition_id", "group_key", "head"}).AddRow("p", "mainnet", "not-int"))
	_, _, err = NewSQLObserver(time.Second).collectFrontierHeads(t.Context(), db, "n1", layout, []PartitionObservation{{Partition: "('mainnet',1)", PartitionID: "p", Rows: 1}})
	require.Error(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}
