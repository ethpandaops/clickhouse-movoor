//nolint:modernize // Pointer helpers keep observer fixtures readable.
package tiering

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"
	"slices"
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
	now := time.Now().UTC()
	observe := func(t *testing.T, f systemReadsFixture, settings TierSettings) (TableObservation, error) {
		t.Helper()
		db, mock, mockErr := sqlmock.New()
		require.NoError(t, mockErr)
		defer db.Close()
		expectEvidence(mock, now, now.Add(-time.Hour), now.Add(-2*time.Hour))
		f.now = now
		expectSystemReads(mock, f)
		observed, observeErr := NewSQLObserver(time.Second).ObserveTable(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db}, EffectiveWatch{Database: "db", Table: "tbl", Settings: &settings})
		require.NoError(t, mock.ExpectationsWereMet())
		return observed, observeErr
	}

	_, err = observe(t, systemReadsFixture{tablesErr: errors.New("metadata failed")}, settings)
	require.ErrorContains(t, err, "metadata failed")

	obs, err := observe(t, systemReadsFixture{partitionKey: "tuple()"}, settings)
	require.NoError(t, err)
	require.Len(t, obs.Conditions, 1)
	require.Equal(t, ConditionSeverityCritical, obs.Conditions[0].Severity)

	obs, err = observe(t, systemReadsFixture{engine: "Distributed"}, settings)
	require.NoError(t, err)
	require.Equal(t, "unsupported_engine", obs.Conditions[0].Code)

	_, err = observe(t, systemReadsFixture{clockErr: errors.New("clock failed")}, settings)
	require.ErrorContains(t, err, "clock failed")

	_, err = observe(t, systemReadsFixture{partsErr: errors.New("parts failed")}, settings)
	require.ErrorContains(t, err, "parts failed")

	// Unreadable health, mutations, merges and storage policy each warn
	// without failing the observation; part_log evidence still applies.
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillReturnRows(sqlmock.NewRows([]string{"now", "today"}).AddRow(now, civilDate(now)))
	mock.ExpectQuery("FROM system.part_log").WillReturnError(errors.New("partlog failed"))
	expectSystemReads(mock, systemReadsFixture{now: now, policiesErr: errors.New("storage failed"), replicasErr: errors.New("replica failed"), mutationsErr: errors.New("mutations failed"), mergesErr: errors.New("merges failed")})
	mock.ExpectQuery("SELECT _partition_id").WillReturnError(errors.New("heads failed"))
	obs, err = NewSQLObserver(time.Second).ObserveTable(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db}, EffectiveWatch{Database: "db", Table: "tbl", Settings: &settings})
	require.NoError(t, err)
	codes := make([]string, 0, len(obs.Conditions))
	for _, condition := range obs.Conditions {
		codes = append(codes, condition.Code)
	}
	require.ElementsMatch(t, []string{"storage_policy_unreadable", "replica_health_unreadable", "mutations_unreadable", "part_log_unreadable", "merges_unreadable", "frontier_head_query_failed"}, codes)
	require.Nil(t, obs.Replica)
	require.NoError(t, mock.ExpectationsWereMet())

	obs, err = observe(t, systemReadsFixture{queueErr: errors.New("queue missing")}, settings)
	require.NoError(t, err)
	// Any failed replication_queue read makes replica health unreadable: a
	// partial queue could hide the merge replicaGate looks for.
	idx := slices.IndexFunc(obs.Conditions, func(c Condition) bool { return c.Code == "replica_health_unreadable" })
	require.NotEqual(t, -1, idx)
	require.Contains(t, obs.Conditions[idx].Message, "queue missing")
	require.Nil(t, obs.Replica)

	timeSettings := DefaultTierSettings()
	timeSettings.Age = AgeSettings{Basis: AgeBasisPartitionTime, OlderThan: Duration{Duration: time.Hour}}
	for _, tt := range []struct {
		name    string
		fixture systemReadsFixture
		message string
	}{
		{name: "unsupported zone", fixture: systemReadsFixture{columns: map[string]string{"ts": "DateTime('No/SuchZone')"}}, message: "unsupported timezone"},
		{name: "missing column", fixture: systemReadsFixture{columns: map[string]string{"other": "DateTime"}}, message: "no rows"},
		{name: "unreadable columns", fixture: systemReadsFixture{columnsErr: errors.New("columns unavailable")}, message: "columns unavailable"},
	} {
		tt.fixture.partitionKey = "toYYYYMM(ts)"
		obs, err = observe(t, tt.fixture, timeSettings)
		require.NoError(t, err, tt.name)
		require.Equal(t, ConditionSeverityCritical, obs.Conditions[0].Severity, tt.name)
		require.Contains(t, obs.Conditions[0].Message, tt.message, tt.name)
	}
}

func TestApplyColumnTimezone(t *testing.T) {
	t.Parallel()

	layout := TableLayout{Database: "db", Table: "tbl", Basis: AgeBasisPartitionTime, AgeField: "ts"}
	require.NoError(t, applyColumnTimezone(&layout, map[string]string{"ts": "DateTime('Asia/Tokyo')"}, nil))
	require.Equal(t, "Asia/Tokyo", layout.TimeZone)

	layout = TableLayout{Database: "db", Table: "tbl", Basis: AgeBasisPartitionTime, AgeField: "ts"}
	require.NoError(t, applyColumnTimezone(&layout, map[string]string{"ts": "DateTime"}, nil))
	require.Empty(t, layout.TimeZone)

	// A timezone in the settings wins, so the column is never consulted.
	layout = TableLayout{Basis: AgeBasisPartitionTime, AgeField: "ts", TimeZone: "UTC"}
	require.NoError(t, applyColumnTimezone(&layout, nil, errors.New("unused")))

	require.Equal(t, "UTC", parseColumnTimezone("DateTime64(3, 'UTC')"))
	require.Empty(t, parseColumnTimezone("DateTime"))
	require.Empty(t, parseColumnTimezone("DateTime('unterminated)"))
}

func TestSQLObserverStoragePolicyBranches(t *testing.T) {
	t.Parallel()

	obs := TableObservation{Settings: frontierSettings(), StoragePolicy: "policy", Node: chclient.Node{ID: "n1"}, Database: "db", Table: "tbl"}
	require.ErrorContains(t, applyStoragePolicy(&obs, nil, nil), "was not observed")
	require.ErrorContains(t, applyStoragePolicy(&obs, nil, errors.New("policies down")), "policies down")

	obs = TableObservation{Settings: frontierSettings(), StoragePolicy: "policy", Node: chclient.Node{ID: "n1"}, Database: "db", Table: "tbl"}
	require.NoError(t, applyStoragePolicy(&obs, []StorageVolume{{Policy: "policy", Volume: "hot", Priority: 1, Disks: []string{"default"}}}, nil))
	require.False(t, obs.TargetDiskFound)
	require.Equal(t, "target_disk_missing", obs.Conditions[0].Code)

	settings := frontierSettings()
	settings.HotVolume = "explicit"
	obs = TableObservation{Settings: settings, StoragePolicy: "policy", Node: chclient.Node{ID: "n1"}, Database: "db", Table: "tbl"}
	require.NoError(t, applyStoragePolicy(&obs, []StorageVolume{{Policy: "policy", Volume: "cold", Priority: 1, Disks: []string{"s3_cache"}}}, nil))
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
	mock2.ExpectQuery("FROM system.parts").WillReturnRows(partRows())
	_, err = observer.RefreshPartition(t.Context(), chclient.Client{DB: db2}, table, "missing")
	require.ErrorIs(t, err, sql.ErrNoRows)
}

func expectObserveSuccess(mock sqlmock.Sqlmock, now time.Time, mergingPartitionIDs ...string) {
	expectEvidence(mock, now, now.Add(-time.Hour), now.Add(-2*time.Hour))
	expectObserveTable(mock, now, mergingPartitionIDs...)
}

// expectObserveTable expects one observation's queries after its part_log
// evidence: the node's system reads for db.tbl, then its frontier heads.
func expectObserveTable(mock sqlmock.Sqlmock, now time.Time, mergingPartitionIDs ...string) {
	expectSystemReads(mock, systemReadsFixture{now: now, merging: mergingPartitionIDs})
	mock.ExpectQuery(regexp.QuoteMeta("SELECT _partition_id AS partition_id, toString(`network_id`) AS group_key")).WithArgs("pid").
		WillReturnRows(sqlmock.NewRows([]string{"partition_id", "group_key", "head"}).AddRow("pid", "mainnet", int64(350)))
}

// systemReadsFixture describes one node read of db.tbl. A set error fails
// that query; a failed tables, clock or parts query ends the read there.
type systemReadsFixture struct {
	// tables defaults to tbl, all in database db.
	tables       []string
	now          time.Time
	engine       string
	partitionKey string
	columns      map[string]string
	merging      []string
	tablesErr    error
	columnsErr   error
	policiesErr  error
	clockErr     error
	replicasErr  error
	queueErr     error
	mutationsErr error
	mergesErr    error
	partsErr     error
}

func expectSystemReads(mock sqlmock.Sqlmock, f systemReadsFixture) {
	expectSystemMetadata(mock, f)
	if f.tablesErr != nil {
		return
	}
	expectSystemLiveState(mock, f)
}

func expectSystemMetadata(mock sqlmock.Sqlmock, f systemReadsFixture) {
	if f.engine == "" {
		f.engine = "ReplicatedMergeTree"
	}
	if f.partitionKey == "" {
		f.partitionKey = "(network_id, intDiv(block_number, 100))"
	}
	if f.tablesErr != nil {
		mock.ExpectQuery("FROM system.tables").WillReturnError(f.tablesErr)
		return
	}
	tables := sqlmock.NewRows([]string{"database", "name", "uuid", "engine", "storage_policy", "partition_key", "is_replicated"})
	for _, table := range f.tableNames() {
		tables.AddRow("db", table, "uuid", f.engine, "policy", f.partitionKey, uint8(1))
	}
	mock.ExpectQuery("FROM system.tables").WillReturnRows(tables)
	if f.columnsErr != nil {
		mock.ExpectQuery("FROM system.columns").WillReturnError(f.columnsErr)
	} else {
		columns := sqlmock.NewRows([]string{"database", "table", "name", "type"})
		for name, columnType := range f.columns {
			columns.AddRow("db", "tbl", name, columnType)
		}
		mock.ExpectQuery("FROM system.columns").WillReturnRows(columns)
	}
	if f.policiesErr != nil {
		mock.ExpectQuery("FROM system.storage_policies").WillReturnError(f.policiesErr)
	} else {
		mock.ExpectQuery("FROM system.storage_policies").WillReturnRows(sqlmock.NewRows([]string{"policy_name", "volume_name", "volume_priority", "disks_csv", "move_factor"}).
			AddRow("policy", "hot", uint64(1), "default", 1.0).
			AddRow("policy", "cold", uint64(2), "s3_cache", 0.0))
	}
}

func expectSystemLiveState(mock sqlmock.Sqlmock, f systemReadsFixture) {
	if f.clockErr != nil {
		mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), version()")).WillReturnError(f.clockErr)
		return
	}
	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), version()")).WillReturnRows(sqlmock.NewRows([]string{"now", "version"}).AddRow(f.now, "26.3.66.4"))
	if f.replicasErr != nil {
		mock.ExpectQuery("FROM system.replicas").WillReturnError(f.replicasErr)
	} else {
		replicas := sqlmock.NewRows([]string{"database", "table", "is_readonly", "is_session_expired", "queue_size", "absolute_delay"})
		for _, table := range f.tableNames() {
			replicas.AddRow("db", table, false, false, uint64(0), uint64(0))
		}
		mock.ExpectQuery("FROM system.replicas").WillReturnRows(replicas)
	}
	if f.queueErr != nil {
		mock.ExpectQuery("FROM system.replication_queue").WillReturnError(f.queueErr)
	} else {
		mock.ExpectQuery("FROM system.replication_queue").WillReturnRows(sqlmock.NewRows([]string{"database", "table", "parts_to_merge_csv"}))
	}
	if f.mutationsErr != nil {
		mock.ExpectQuery("FROM system.mutations").WillReturnError(f.mutationsErr)
	} else {
		mock.ExpectQuery("FROM system.mutations").WillReturnRows(mutationRows())
	}
	if f.mergesErr != nil {
		mock.ExpectQuery("FROM system.merges").WillReturnError(f.mergesErr)
	} else {
		mergeRows := sqlmock.NewRows([]string{"database", "table", "partition_id"})
		for _, partitionID := range f.merging {
			mergeRows.AddRow("db", "tbl", partitionID)
		}
		mock.ExpectQuery("FROM system.merges").WillReturnRows(mergeRows)
	}
	if f.partsErr != nil {
		mock.ExpectQuery("FROM system.parts").WillReturnError(f.partsErr)
		return
	}
	expectParts(mock, f.now, f.tableNames()...)
}

func (f systemReadsFixture) tableNames() []string {
	if len(f.tables) == 0 {
		return []string{"tbl"}
	}
	return f.tables
}

func mutationRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"database", "table", "mutation_id", "command", "is_done", "parts_to_do", "parts_to_do_names_csv", "latest_failed_part", "latest_fail_reason"})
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

func partRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"database", "table", "partition", "partition_id", "name", "hash_of_all_files", "disk_name", "rows", "bytes_on_disk", "modification_time"})
}

// expectParts expects one system.parts read holding partition pid of each
// table, db.tbl by default, on both disks.
func expectParts(mock sqlmock.Sqlmock, now time.Time, tables ...string) {
	if len(tables) == 0 {
		tables = []string{"tbl"}
	}
	rows := partRows()
	for _, table := range tables {
		rows.AddRow("db", table, "('mainnet',2)", "pid", "part-1", "hash-1", "default", uint64(10), uint64(100), now).
			AddRow("db", table, "('mainnet',2)", "pid", "part-2", "hash-2", "s3_cache", uint64(20), uint64(200), now.Add(time.Second))
	}
	mock.ExpectQuery("FROM system.parts").WillReturnRows(rows)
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
