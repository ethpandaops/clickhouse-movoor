//nolint:modernize // Pointer helpers keep safety fixtures readable.
package tiering

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"log/slog"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"

	"github.com/ethpandaops/clickhouse-movoor/internal/chclient"
)

type fakeSafetyObserver struct {
	table      TableObservation
	observeErr error
	boot       time.Time
	seed       uint64
	move       ForeignMoveObservation
	err        error
	seedErr    error
	bootErr    error
	identity   error
	probeErr   error
	sideCount  uint64
	sideErr    error
}

func (f fakeSafetyObserver) ObserveTable(context.Context, chclient.Client, EffectiveWatch) (TableObservation, error) {
	return f.table, f.observeErr
}

func (f fakeSafetyObserver) RefreshPartition(context.Context, chclient.Client, TableObservation, string) (PartitionObservation, error) {
	return PartitionObservation{}, sql.ErrNoRows
}

func (f fakeSafetyObserver) CaptureBootTime(context.Context, chclient.Client) (time.Time, error) {
	return f.boot, f.bootErr
}

func (f fakeSafetyObserver) SeedMovedBytesToday(context.Context, chclient.Client, []EffectiveWatch) (uint64, error) {
	return f.seed, f.seedErr
}

func (f fakeSafetyObserver) ObserveForeignMoves(context.Context, chclient.Client, TableObservation, string, time.Time) (ForeignMoveObservation, error) {
	return f.move, f.err
}

func (f fakeSafetyObserver) CheckTableIdentity(context.Context, chclient.Client, TableObservation) error {
	return f.identity
}

func (f fakeSafetyObserver) ProbeColdPartition(context.Context, chclient.Client, TableObservation, PartitionObservation) error {
	return f.probeErr
}

func (f fakeSafetyObserver) CountColdSideMerges(context.Context, chclient.Client, TableObservation, time.Time) (uint64, error) {
	return f.sideCount, f.sideErr
}

//nolint:funlen // SQL safety fixtures stay together so query/gate sequencing remains visible.
func TestSQLObserverSafetyQueries(t *testing.T) {
	t.Parallel()

	observer := NewSQLObserver(time.Second)
	now := time.Now().UTC()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery("SELECT now64").WillReturnRows(sqlmock.NewRows([]string{"now64"}).AddRow(now))
	gotBoot, err := observer.CaptureBootTime(t.Context(), chclient.Client{DB: db})
	require.NoError(t, err)
	require.Equal(t, now, gotBoot)
	require.NoError(t, mock.ExpectationsWereMet())

	db2, mock2, err := sqlmock.New()
	require.NoError(t, err)
	defer db2.Close()
	mock2.ExpectQuery("FROM system.part_log").WithArgs("db", "tbl").WillReturnRows(sqlmock.NewRows([]string{"sum"}).AddRow(uint64(42)))
	bytes, err := observer.SeedMovedBytesToday(t.Context(), chclient.Client{DB: db2}, []EffectiveWatch{{Database: "db", Table: "tbl", Settings: ptrSettings(frontierSettings())}, {Database: "db", Table: "skip"}})
	require.NoError(t, err)
	require.Equal(t, uint64(42), bytes)
	require.NoError(t, mock2.ExpectationsWereMet())

	db3, mock3, err := sqlmock.New()
	require.NoError(t, err)
	defer db3.Close()
	mock3.ExpectQuery("SELECT uuid, partition_key").WithArgs("db", "tbl").WillReturnRows(sqlmock.NewRows([]string{"uuid", "partition_key"}).AddRow("uuid", "(network_id, intDiv(block_number, 100))"))
	table := TableObservation{Database: "db", Table: "tbl", UUID: "uuid", Settings: frontierSettings(), Layout: TableLayout{Generation: "(network_id, intDiv(block_number, 100))|frontier"}}
	require.NoError(t, observer.CheckTableIdentity(t.Context(), chclient.Client{DB: db3}, table))
	require.NoError(t, mock3.ExpectationsWereMet())

	db4, mock4, err := sqlmock.New()
	require.NoError(t, err)
	defer db4.Close()
	mock4.ExpectQuery("SELECT uuid, partition_key").WithArgs("db", "tbl").WillReturnRows(sqlmock.NewRows([]string{"uuid", "partition_key"}).AddRow("new", "(network_id, intDiv(block_number, 100))"))
	err = observer.CheckTableIdentity(t.Context(), chclient.Client{DB: db4}, table)
	require.ErrorContains(t, err, "uuid")
	require.NoError(t, mock4.ExpectationsWereMet())

	require.NoError(t, observer.CheckTableIdentity(t.Context(), chclient.Client{}, TableObservation{}))

	db5, mock5, err := sqlmock.New()
	require.NoError(t, err)
	defer db5.Close()
	mock5.ExpectQuery("FROM system.columns").WithArgs("db", "tbl").WillReturnRows(sqlmock.NewRows([]string{"name"}).AddRow("payload"))
	mock5.ExpectQuery("SELECT toString").WithArgs("part-cold").WillReturnRows(sqlmock.NewRows([]string{"payload"}).AddRow("value"))
	err = observer.ProbeColdPartition(t.Context(), chclient.Client{DB: db5}, TableObservation{Database: "db", Table: "tbl", Settings: frontierSettings()}, PartitionObservation{Hashes: []PartHash{{Name: "part-hot", Disk: "default"}, {Name: "part-cold", Disk: "s3_cache"}}})
	require.NoError(t, err)
	require.NoError(t, mock5.ExpectationsWereMet())

	dbProbeNoRows, mockProbeNoRows, err := sqlmock.New()
	require.NoError(t, err)
	defer dbProbeNoRows.Close()
	mockProbeNoRows.ExpectQuery("FROM system.columns").WithArgs("db", "tbl").WillReturnRows(sqlmock.NewRows([]string{"name"}).AddRow("payload"))
	mockProbeNoRows.ExpectQuery("SELECT toString").WithArgs("empty-cold").WillReturnRows(sqlmock.NewRows([]string{"payload"}))
	mockProbeNoRows.ExpectQuery("SELECT toString").WithArgs("full-cold").WillReturnRows(sqlmock.NewRows([]string{"payload"}).AddRow("value"))
	err = observer.ProbeColdPartition(t.Context(), chclient.Client{DB: dbProbeNoRows}, TableObservation{Database: "db", Table: "tbl", Settings: frontierSettings()}, PartitionObservation{Hashes: []PartHash{{Name: "empty-cold", Disk: "s3_cache"}, {Name: "full-cold", Disk: "s3_cache"}}})
	require.NoError(t, err)
	require.NoError(t, mockProbeNoRows.ExpectationsWereMet())

	dbProbeEmpty, mockProbeEmpty, err := sqlmock.New()
	require.NoError(t, err)
	defer dbProbeEmpty.Close()
	mockProbeEmpty.ExpectQuery("FROM system.columns").WithArgs("db", "tbl").WillReturnRows(sqlmock.NewRows([]string{"name"}).AddRow("payload"))
	mockProbeEmpty.ExpectQuery("SELECT toString").WithArgs("empty-cold").WillReturnRows(sqlmock.NewRows([]string{"payload"}))
	err = observer.ProbeColdPartition(t.Context(), chclient.Client{DB: dbProbeEmpty}, TableObservation{Database: "db", Table: "tbl", Settings: frontierSettings()}, PartitionObservation{Hashes: []PartHash{{Name: "empty-cold", Disk: "s3_cache"}}})
	require.NoError(t, err)
	require.NoError(t, mockProbeEmpty.ExpectationsWereMet())

	err = observer.ProbeColdPartition(t.Context(), chclient.Client{}, TableObservation{Settings: frontierSettings()}, PartitionObservation{Hashes: []PartHash{{Name: "part-hot", Disk: "default"}}})
	require.NoError(t, err)

	db6, mock6, err := sqlmock.New()
	require.NoError(t, err)
	defer db6.Close()
	mock6.ExpectQuery("FROM system.mutations").WithArgs("db", "tbl").WillReturnRows(mutationRows().
		AddRow("db", "tbl", "done-ish", "DELETE", false, uint64(0), "", "", ""))
	err = observer.CheckMutationsClear(t.Context(), chclient.Client{DB: db6}, TableObservation{Database: "db", Table: "tbl"})
	require.NoError(t, err)
	require.NoError(t, mock6.ExpectationsWereMet())

	db7, mock7, err := sqlmock.New()
	require.NoError(t, err)
	defer db7.Close()
	mock7.ExpectQuery("FROM system.mutations").WithArgs("db", "tbl").WillReturnRows(mutationRows().
		AddRow("db", "tbl", "mut", "DELETE", false, uint64(1), "part", "part", "boom"))
	err = observer.CheckMutationsClear(t.Context(), chclient.Client{DB: db7}, TableObservation{Database: "db", Table: "tbl"})
	require.ErrorContains(t, err, "boom")
	require.NoError(t, mock7.ExpectationsWereMet())

	db8, mock8, err := sqlmock.New()
	require.NoError(t, err)
	defer db8.Close()
	mock8.ExpectQuery("FROM system.mutations").WithArgs("db", "tbl").WillReturnRows(mutationRows().
		AddRow("db", "tbl", "mut-no-reason", "DELETE", false, uint64(1), "part", "part", ""))
	err = observer.CheckMutationsClear(t.Context(), chclient.Client{DB: db8}, TableObservation{Database: "db", Table: "tbl"})
	require.ErrorContains(t, err, "mut-no-reason")
	require.NoError(t, mock8.ExpectationsWereMet())

	db9, mock9, err := sqlmock.New()
	require.NoError(t, err)
	defer db9.Close()
	mock9.ExpectQuery("FROM system.mutations").WithArgs("db", "tbl").WillReturnError(errors.New("mutations unavailable"))
	err = observer.CheckMutationsClear(t.Context(), chclient.Client{DB: db9}, TableObservation{Database: "db", Table: "tbl"})
	require.ErrorContains(t, err, "mutations unavailable")
	require.NoError(t, mock9.ExpectationsWereMet())

	dbFree, mockFree, err := sqlmock.New()
	require.NoError(t, err)
	defer dbFree.Close()
	mockFree.ExpectQuery("FROM system.disks").WillReturnRows(sqlmock.NewRows([]string{"name", "free_space"}).AddRow("default", uint64(100)))
	tableFree := TableObservation{Database: "db", Table: "tbl", Settings: frontierSettings()}
	verdictFree := Verdict{Database: "db", Table: "tbl", PartitionID: "pid", ActiveParts: 2, BytesOnDisk: 40, Disks: []DiskPart{{Disk: "default", Parts: 1}, {Disk: "s3_cache", Parts: 1}}}
	err = observer.CheckOptimizeFreeSpace(t.Context(), chclient.Client{DB: dbFree}, tableFree, verdictFree)
	require.NoError(t, err)
	require.NoError(t, mockFree.ExpectationsWereMet())

	dbLow, mockLow, err := sqlmock.New()
	require.NoError(t, err)
	defer dbLow.Close()
	mockLow.ExpectQuery("FROM system.disks").WillReturnRows(sqlmock.NewRows([]string{"name", "free_space"}).AddRow("default", uint64(79)))
	err = observer.CheckOptimizeFreeSpace(t.Context(), chclient.Client{DB: dbLow}, tableFree, verdictFree)
	require.ErrorContains(t, err, "not enough")
	require.NoError(t, mockLow.ExpectationsWereMet())

	dbFreeErr, mockFreeErr, err := sqlmock.New()
	require.NoError(t, err)
	defer dbFreeErr.Close()
	mockFreeErr.ExpectQuery("FROM system.disks").WillReturnError(errors.New("disks unavailable"))
	err = observer.CheckOptimizeFreeSpace(t.Context(), chclient.Client{DB: dbFreeErr}, tableFree, verdictFree)
	require.ErrorContains(t, err, "disks unavailable")
	require.NoError(t, mockFreeErr.ExpectationsWereMet())

	// Optimize applicability gating lives in the classifier, not the space
	// pre-flight: shouldOptimize is what keeps these partitions off the
	// optimize leg entirely.
	noOptimize := frontierSettings()
	noOptimize.SkipOptimize = true
	require.False(t, shouldOptimize(noOptimize, PartitionObservation{ActiveParts: 2, BytesOnDisk: 40}))
	require.False(t, shouldOptimize(frontierSettings(), PartitionObservation{ActiveParts: 1, BytesOnDisk: 40}))
	huge := frontierSettings()
	huge.OptimizeSkipAboveBytes = Bytes{Value: 1}
	require.False(t, shouldOptimize(huge, PartitionObservation{ActiveParts: 2, BytesOnDisk: 40}))
	require.True(t, shouldOptimize(frontierSettings(), PartitionObservation{ActiveParts: 2, BytesOnDisk: 40}))
	require.Equal(t, ^uint64(0), saturatingDouble(^uint64(0)))
	require.Equal(t, uint64(10), saturatingDouble(5))

	dbRow, mockRow, err := sqlmock.New()
	require.NoError(t, err)
	defer dbRow.Close()
	mockRow.ExpectQuery("FROM system.disks").WillReturnRows(sqlmock.NewRows([]string{"name", "free_space"}).AddRow("default", "bad"))
	_, err = observer.collectDiskFreeSpace(t.Context(), dbRow)
	require.Error(t, err)
	require.NoError(t, mockRow.ExpectationsWereMet())

	dbSide, mockSide, err := sqlmock.New()
	require.NoError(t, err)
	defer dbSide.Close()
	since := time.Now().Add(-time.Hour)
	mockSide.ExpectQuery("FROM system.part_log").WithArgs(since.UTC().AddDate(0, 0, -1).Format(time.DateOnly), since, "db", "tbl", "s3_cache").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(uint64(2)))
	count, err := observer.CountColdSideMerges(t.Context(), chclient.Client{DB: dbSide}, tableFree, since)
	require.NoError(t, err)
	require.Equal(t, uint64(2), count)
	require.NoError(t, mockSide.ExpectationsWereMet())

	dbSideErr, mockSideErr, err := sqlmock.New()
	require.NoError(t, err)
	defer dbSideErr.Close()
	mockSideErr.ExpectQuery("FROM system.part_log").WithArgs(since.UTC().AddDate(0, 0, -1).Format(time.DateOnly), since, "db", "tbl", "s3_cache").WillReturnError(errors.New("partlog unavailable"))
	_, err = observer.CountColdSideMerges(t.Context(), chclient.Client{DB: dbSideErr}, tableFree, since)
	require.ErrorContains(t, err, "partlog unavailable")
	require.NoError(t, mockSideErr.ExpectationsWereMet())
}

func liveRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"query_id", "log_comment", "query"})
}

func statementRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"query_id", "log_comment", "query", "query_start_time_microseconds", "event_time"})
}

func moveRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"part_name", "target_disk_name"})
}

func movePartRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"partition_id", "part_name"})
}

// expectGuardClock expects the guard's read of the server clock, which
// bounds its next statement read.
func expectGuardClock(mock sqlmock.Sqlmock) {
	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6)")).WillReturnRows(sqlmock.NewRows([]string{"now"}).AddRow(time.Now().UTC()))
}

// expectGuardPrelude expects the guard's flush and its live statement check.
func expectGuardPrelude(mock sqlmock.Sqlmock) {
	expectGuardClock(mock)
	mock.ExpectExec("SYSTEM FLUSH LOGS").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("FROM system.processes").WithArgs("tbl", sqlmock.AnyArg()).WillReturnRows(liveRows())
}

// expectStatementRead expects one node-wide read of query_log MOVE
// statements, logged since `since`, that started at or after boot.
func expectStatementRead(mock sqlmock.Sqlmock, since any, boot time.Time, rows *sqlmock.Rows) {
	mock.ExpectQuery(moveStatementsQueryPattern).WithArgs(since, dateTime64MicrosParam(boot)).WillReturnRows(rows)
}

// moveStatementsQueryPattern fails the guard tests if the query_log read
// stops accepting QueryFinish or failed-ALTER rows, stops bounding by
// query_log's sorting key, or starts matching one table.
const moveStatementsQueryPattern = `(?s)FROM system\.query_log\s+WHERE event_date >= toDate\(since\)\s+AND event_time >= toDateTime\(since\)\s+AND type IN \('QueryStart', 'QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing'\)\s+AND query_kind = 'Alter'\s+AND query_start_time_microseconds >= boot\s+AND positionCaseInsensitive\(query, 'MOVE PARTITION'\) > 0$`

// partLogSincePattern fails the guard tests if the MovePart read loses its
// bound on part_log's sorting key.
const partLogSincePattern = `(?s)FROM system\.part_log\s+WHERE event_date >= toDate\(since\) AND event_time >= toDateTime\(since\)\s+AND database = \?`

//nolint:funlen // Edge coverage stays compact so foreign-mover SQL fixtures remain visible together.
func TestSQLObserverForeignMoveGuardQueries(t *testing.T) {
	t.Parallel()

	table := TableObservation{Database: "db", Table: "tbl"}
	boot := time.Now().Add(-time.Hour)
	since := boot.Add(30 * time.Minute)
	bootArg := dateTime64MicrosParam(boot)
	move := "ALTER TABLE db.tbl MOVE PARTITION ID 'p' TO DISK 's3_cache'"

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	expectGuardClock(mock)
	mock.ExpectExec("SYSTEM FLUSH LOGS").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("FROM system.processes").WithArgs("tbl", sqlmock.AnyArg()).WillReturnRows(liveRows().AddRow("movoor-other-1", "movoor:other", move))
	obs, err := NewSQLObserver(time.Second).ObserveForeignMoves(t.Context(), chclient.Client{DB: db}, table, "mine", boot)
	require.NoError(t, err)
	require.True(t, obs.DuplicateInstance)
	require.NoError(t, mock.ExpectationsWereMet())

	db2, mock2, err := sqlmock.New()
	require.NoError(t, err)
	defer db2.Close()
	expectGuardClock(mock2)
	mock2.ExpectExec("SYSTEM FLUSH LOGS").WillReturnResult(sqlmock.NewResult(0, 0))
	mock2.ExpectQuery("FROM system.processes").WithArgs("tbl", sqlmock.AnyArg()).WillReturnRows(liveRows().AddRow("", "", move))
	obs, err = NewSQLObserver(time.Second).ObserveForeignMoves(t.Context(), chclient.Client{DB: db2}, table, "mine", boot)
	require.NoError(t, err)
	require.True(t, obs.ForeignActivity)
	require.NoError(t, mock2.ExpectationsWereMet())

	// A clean pass: our own live statement, no other evidence. The first
	// statement read on a node starts at boot.
	db3, mock3, err := sqlmock.New()
	require.NoError(t, err)
	defer db3.Close()
	expectGuardClock(mock3)
	mock3.ExpectExec("SYSTEM FLUSH LOGS").WillReturnResult(sqlmock.NewResult(0, 0))
	// Only statements started at or after boot count as live.
	mock3.ExpectQuery(`(?s)FROM system\.processes.*elapsed.*>= toDateTime64\(\?, 6\)`).WithArgs("tbl", dateTime64MicrosParam(boot)).WillReturnRows(liveRows().AddRow("movoor-mine-1", "movoor:mine", move))
	expectStatementRead(mock3, bootArg, boot, statementRows())
	mock3.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnRows(moveRows())
	mock3.ExpectQuery(partLogSincePattern).WithArgs(dateTime64MicrosParam(since), "db", "tbl").WillReturnRows(movePartRows())
	obs, err = NewSQLObserver(time.Second).ObserveForeignMovesSince(t.Context(), chclient.Client{DB: db3}, table, "mine", boot, since)
	require.NoError(t, err)
	require.Equal(t, ForeignMoveObservation{}, obs)
	require.NoError(t, mock3.ExpectationsWereMet())

	// Statements that started since the last scan are classified: another
	// instance's is a duplicate, an unlabelled one is foreign, and only
	// statements naming this table count.
	for _, tt := range []struct {
		name      string
		rows      *sqlmock.Rows
		duplicate bool
		foreign   bool
	}{
		{name: "duplicate", rows: statementRows().AddRow("movoor-other-1", "movoor:other", move, since.Add(time.Second), since.Add(2*time.Second)), duplicate: true},
		{name: "foreign", rows: statementRows().AddRow("q1", "", move, since.Add(time.Second), since.Add(2*time.Second)), foreign: true},
		{name: "other table", rows: statementRows().AddRow("q1", "", "ALTER TABLE db.other MOVE PARTITION ID 'p' TO DISK 's3_cache'", since.Add(time.Second), since.Add(2*time.Second))},
		// A foreign MOVE that started before the last scan but was logged
		// after its flush has not been classified yet.
		{name: "started before since", rows: statementRows().AddRow("q1", "", move, since.Add(-time.Second), since.Add(2*time.Second)), foreign: true},
		{name: "logged within the overlap", rows: statementRows().AddRow("q1", "", move, since.Add(-2*time.Minute), since.Add(-30*time.Second)), foreign: true},
		{name: "logged before since less the overlap", rows: statementRows().AddRow("q1", "", move, since.Add(-3*time.Minute), since.Add(-2*time.Minute))},
	} {
		dbStatement, mockStatement, mockErr := sqlmock.New()
		require.NoError(t, mockErr)
		defer dbStatement.Close()
		expectGuardPrelude(mockStatement)
		expectStatementRead(mockStatement, bootArg, boot, tt.rows)
		if !tt.duplicate && !tt.foreign {
			mockStatement.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnRows(moveRows())
			mockStatement.ExpectQuery("FROM system.part_log").WithArgs(dateTime64MicrosParam(since), "db", "tbl").WillReturnRows(movePartRows())
		}
		obs, err = NewSQLObserver(time.Second).ObserveForeignMovesSince(t.Context(), chclient.Client{DB: dbStatement}, table, "mine", boot, since)
		require.NoError(t, err, tt.name)
		require.Equal(t, tt.duplicate, obs.DuplicateInstance, tt.name)
		require.Equal(t, tt.foreign, obs.ForeignActivity, tt.name)
		require.NoError(t, mockStatement.ExpectationsWereMet(), tt.name)
	}

	db6, mock6, err := sqlmock.New()
	require.NoError(t, err)
	defer db6.Close()
	expectGuardPrelude(mock6)
	expectStatementRead(mock6, bootArg, boot, statementRows())
	mock6.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnRows(moveRows().AddRow("foreign-part", "s3_cache"))
	obs, err = NewSQLObserver(time.Second).ObserveForeignMoves(t.Context(), chclient.Client{DB: db6}, table, "mine", boot)
	require.NoError(t, err)
	require.True(t, obs.ForeignActivity)
	require.Contains(t, obs.Message, "active move")
	require.NoError(t, mock6.ExpectationsWereMet())

	inFlightTable := table
	inFlightTable.InFlightPartNames = []string{"own-part"}
	db7, mock7, err := sqlmock.New()
	require.NoError(t, err)
	defer db7.Close()
	expectGuardPrelude(mock7)
	expectStatementRead(mock7, bootArg, boot, statementRows())
	mock7.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnRows(moveRows().AddRow("own-part", "s3_cache"))
	mock7.ExpectQuery("FROM system.part_log").WithArgs(bootArg, "db", "tbl").WillReturnRows(movePartRows().AddRow("anon", "anon-part"))
	obs, err = NewSQLObserver(time.Second).ObserveForeignMoves(t.Context(), chclient.Client{DB: db7}, inFlightTable, "mine", boot)
	require.NoError(t, err)
	require.True(t, obs.ForeignActivity)
	require.Contains(t, obs.Message, "MovePart")
	require.NoError(t, mock7.ExpectationsWereMet())

	db7b, mock7b, err := sqlmock.New()
	require.NoError(t, err)
	defer db7b.Close()
	expectGuardPrelude(mock7b)
	expectStatementRead(mock7b, bootArg, boot, statementRows())
	mock7b.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnRows(moveRows().AddRow("own-part", "s3_cache"))
	mock7b.ExpectQuery("FROM system.part_log").WithArgs(bootArg, "db", "tbl").WillReturnRows(movePartRows().AddRow("p", "own-part"))
	obs, err = NewSQLObserver(time.Second).ObserveForeignMoves(t.Context(), chclient.Client{DB: db7b}, inFlightTable, "mine", boot)
	require.NoError(t, err)
	require.False(t, obs.ForeignActivity)
	require.NoError(t, mock7b.ExpectationsWereMet())

	// A move that started before the last scan and finished after it: its
	// statement predates `since`, but the MovePart events it emitted since
	// the scan are its own and must not read as anonymous.
	db8, mock8, err := sqlmock.New()
	require.NoError(t, err)
	defer db8.Close()
	expectGuardPrelude(mock8)
	expectStatementRead(mock8, bootArg, boot, statementRows().
		AddRow("movoor-mine-1", "movoor:mine", "ALTER TABLE `db`.`tbl` MOVE PARTITION ID 'pid''quoted' TO DISK 's3_cache'", boot.Add(time.Minute), since.Add(time.Minute)))
	mock8.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnRows(moveRows())
	mock8.ExpectQuery("FROM system.part_log").WithArgs(dateTime64MicrosParam(since), "db", "tbl").WillReturnRows(movePartRows().AddRow("pid'quoted", "backed-part"))
	obs, err = NewSQLObserver(time.Second).ObserveForeignMovesSince(t.Context(), chclient.Client{DB: db8}, table, "mine", boot, since)
	require.NoError(t, err)
	require.False(t, obs.ForeignActivity)
	require.NoError(t, mock8.ExpectationsWereMet())

	gotID, ok := extractMovePartitionID("ALTER TABLE db.tbl MOVE PARTITION ID 'back\\slash' TO DISK 's3_cache'")
	require.True(t, ok)
	require.Equal(t, "backslash", gotID)
	_, ok = extractMovePartitionID("ALTER TABLE db.tbl MOVE PARTITION p")
	require.False(t, ok)
	_, ok = extractMovePartitionID("ALTER TABLE db.tbl MOVE PARTITION ID p")
	require.False(t, ok)
	_, ok = extractMovePartitionID("ALTER TABLE db.tbl MOVE PARTITION ID 'unterminated")
	require.False(t, ok)
	_, err = readSQLString("'unterminated")
	require.Error(t, err)
	_, err = readSQLString("'dangling\\")
	require.Error(t, err)
}

// recentBound matches a statement read bound within a few seconds of
// want, the previous read's start less the overlap.
type recentBound struct{ want time.Time }

func (b recentBound) Match(value driver.Value) bool {
	raw, ok := value.(string)
	if !ok {
		return false
	}
	got, err := time.ParseInLocation("2006-01-02 15:04:05.000000", raw, time.UTC)
	if err != nil {
		return false
	}
	return got.Sub(b.want).Abs() < 5*time.Second
}

// The guard reads query_log once per node, from where its previous read
// started less the overlap, and keeps what earlier reads found: a move whose
// statement was logged in an earlier read still exempts the MovePart events
// it emits later, however long ago it started.
func TestMoveStatementLogReadsIncrementally(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	observer := NewSQLObserver(time.Second)
	client := chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db}
	now := time.Now().UTC()
	boot := now.Add(-3 * time.Hour)
	slowMove := "ALTER TABLE `db`.`tbl` MOVE PARTITION ID 'slow' TO DISK 's3_cache'"

	expectStatementRead(mock, dateTime64MicrosParam(boot), boot, statementRows().
		AddRow("movoor-mine-1", "movoor:mine", slowMove, boot.Add(time.Minute), now.Add(-time.Minute)).
		AddRow("movoor-mine-2", "movoor:mine", "ALTER TABLE db.tbl MOVE PARTITION ID 'old' TO DISK 's3_cache'", boot.Add(time.Minute), boot.Add(2*time.Minute)).
		AddRow("q-foreign", "", "ALTER TABLE db.tbl MOVE PARTITION ID 'foreign' TO DISK 's3_cache'", boot.Add(time.Minute), boot.Add(2*time.Minute)))
	statements, err := observer.moveStatements(t.Context(), client, boot, now)
	require.NoError(t, err)
	// Only this instance's statements exempt their partitions.
	require.Equal(t, map[string]struct{}{"slow": {}, "old": {}}, movedPartitions(statements, "tbl", "mine"))
	require.Empty(t, movedPartitions(statements, "other", "mine"))

	// The next read starts a minute before the previous one did and finds
	// nothing new; both statements are still held.
	later := now.Add(10 * time.Second)
	expectStatementRead(mock, recentBound{want: now.Add(-moveStatementOverlap)}, boot, statementRows())
	statements, err = observer.moveStatements(t.Context(), client, boot, later)
	require.NoError(t, err)
	require.Equal(t, map[string]struct{}{"slow": {}, "old": {}}, movedPartitions(statements, "tbl", "mine"))

	// Statements logged longer ago than the retention are dropped.
	muchLater := boot.Add(2*time.Minute + moveStatementRetention + time.Second)
	expectStatementRead(mock, recentBound{want: later.Add(-moveStatementOverlap)}, boot, statementRows())
	statements, err = observer.moveStatements(t.Context(), client, boot, muchLater)
	require.NoError(t, err)
	require.Equal(t, map[string]struct{}{"slow": {}}, movedPartitions(statements, "tbl", "mine"))

	// A new boot reference starts over from it.
	reboot := now.Add(-time.Minute)
	expectStatementRead(mock, dateTime64MicrosParam(reboot), reboot, statementRows())
	statements, err = observer.moveStatements(t.Context(), client, reboot, now)
	require.NoError(t, err)
	require.Empty(t, statements)

	// Another node keeps its own log, and a first read reaches back no
	// further than the retention.
	ancientBoot := now.Add(-30 * 24 * time.Hour)
	expectStatementRead(mock, recentBound{want: now.Add(-moveStatementRetention)}, ancientBoot, statementRows())
	_, err = observer.moveStatements(t.Context(), chclient.Client{Node: chclient.Node{ID: "n2"}, DB: db}, ancientBoot, now)
	require.NoError(t, err)

	// A failed read keeps the previous bound for the next one.
	mock.ExpectQuery(moveStatementsQueryPattern).WillReturnError(errors.New("query_log down"))
	_, err = observer.moveStatements(t.Context(), client, reboot, now.Add(time.Hour))
	require.ErrorContains(t, err, "query_log down")
	expectStatementRead(mock, recentBound{want: now.Add(-moveStatementOverlap)}, reboot, statementRows())
	_, err = observer.moveStatements(t.Context(), client, reboot, now.Add(time.Hour))
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

//nolint:funlen // Error branches are kept together to preserve the guard query sequence.
func TestSQLObserverMoveGuardHelperErrors(t *testing.T) {
	t.Parallel()

	observer := NewSQLObserver(time.Second)
	table := TableObservation{Database: "db", Table: "tbl"}
	boot := time.Now()
	bootArg := dateTime64MicrosParam(boot)

	dbActiveErr, mockActiveErr, err := sqlmock.New()
	require.NoError(t, err)
	defer dbActiveErr.Close()
	mockActiveErr.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnError(errors.New("moves unavailable"))
	_, err = observer.collectActiveMoveEvents(t.Context(), dbActiveErr, table, nil)
	require.ErrorContains(t, err, "moves unavailable")
	require.NoError(t, mockActiveErr.ExpectationsWereMet())

	dbActiveScan, mockActiveScan, err := sqlmock.New()
	require.NoError(t, err)
	defer dbActiveScan.Close()
	mockActiveScan.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnRows(sqlmock.NewRows([]string{"part_name"}).AddRow("part"))
	_, err = observer.collectActiveMoveEvents(t.Context(), dbActiveScan, table, nil)
	require.Error(t, err)
	require.NoError(t, mockActiveScan.ExpectationsWereMet())

	dbActiveRows, mockActiveRows, err := sqlmock.New()
	require.NoError(t, err)
	defer dbActiveRows.Close()
	mockActiveRows.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnRows(moveRows().AddRow("part", "s3_cache").RowError(0, errors.New("row failed")))
	_, err = observer.collectActiveMoveEvents(t.Context(), dbActiveRows, table, nil)
	require.ErrorContains(t, err, "row failed")
	require.NoError(t, mockActiveRows.ExpectationsWereMet())

	dbStmtScan, mockStmtScan, err := sqlmock.New()
	require.NoError(t, err)
	defer dbStmtScan.Close()
	mockStmtScan.ExpectQuery("FROM system.query_log").WillReturnRows(sqlmock.NewRows([]string{"query"}).AddRow("query"))
	_, err = observer.moveStatements(t.Context(), chclient.Client{Node: chclient.Node{ID: "scan"}, DB: dbStmtScan}, boot, time.Now())
	require.ErrorContains(t, err, "move statements")
	require.NoError(t, mockStmtScan.ExpectationsWereMet())

	dbStmtRows, mockStmtRows, err := sqlmock.New()
	require.NoError(t, err)
	defer dbStmtRows.Close()
	mockStmtRows.ExpectQuery("FROM system.query_log").WillReturnRows(statementRows().AddRow("q", "", "query", boot, boot).RowError(0, errors.New("statement row failed")))
	_, err = observer.moveStatements(t.Context(), chclient.Client{Node: chclient.Node{ID: "rows"}, DB: dbStmtRows}, boot, time.Now())
	require.ErrorContains(t, err, "statement row failed")
	require.NoError(t, mockStmtRows.ExpectationsWereMet())

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	busy := NewSQLObserver(time.Second)
	busy.statementLogs = map[string]*moveStatementLog{"busy": {lock: make(chan struct{}, 1)}}
	busy.statementLogs["busy"].lock <- struct{}{}
	_, err = busy.moveStatements(canceled, chclient.Client{Node: chclient.Node{ID: "busy"}}, boot, time.Now())
	require.ErrorIs(t, err, context.Canceled)

	dbAnonQueryErr, mockAnonQueryErr, err := sqlmock.New()
	require.NoError(t, err)
	defer dbAnonQueryErr.Close()
	mockAnonQueryErr.ExpectQuery("FROM system.part_log").WithArgs(bootArg, "db", "tbl").WillReturnError(errors.New("part log unavailable"))
	_, err = observer.collectAnonymousMovePartEventsSince(t.Context(), dbAnonQueryErr, table, nil, boot)
	require.ErrorContains(t, err, "part log unavailable")
	require.NoError(t, mockAnonQueryErr.ExpectationsWereMet())

	dbAnonScan, mockAnonScan, err := sqlmock.New()
	require.NoError(t, err)
	defer dbAnonScan.Close()
	mockAnonScan.ExpectQuery("FROM system.part_log").WithArgs(bootArg, "db", "tbl").WillReturnRows(sqlmock.NewRows([]string{"partition_id"}).AddRow("pid"))
	_, err = observer.collectAnonymousMovePartEventsSince(t.Context(), dbAnonScan, table, nil, boot)
	require.Error(t, err)
	require.NoError(t, mockAnonScan.ExpectationsWereMet())

	dbAnonRows, mockAnonRows, err := sqlmock.New()
	require.NoError(t, err)
	defer dbAnonRows.Close()
	mockAnonRows.ExpectQuery("FROM system.part_log").WithArgs(bootArg, "db", "tbl").WillReturnRows(movePartRows().AddRow("pid", "part").RowError(0, errors.New("part row failed")))
	_, err = observer.collectAnonymousMovePartEventsSince(t.Context(), dbAnonRows, table, nil, boot)
	require.ErrorContains(t, err, "part row failed")
	require.NoError(t, mockAnonRows.ExpectationsWereMet())

	dbGuardActiveErr, mockGuardActiveErr, err := sqlmock.New()
	require.NoError(t, err)
	defer dbGuardActiveErr.Close()
	expectGuardPrelude(mockGuardActiveErr)
	expectStatementRead(mockGuardActiveErr, bootArg, boot, statementRows())
	mockGuardActiveErr.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnError(errors.New("moves failed"))
	_, err = NewSQLObserver(time.Second).ObserveForeignMoves(t.Context(), chclient.Client{DB: dbGuardActiveErr}, table, "mine", boot)
	require.ErrorContains(t, err, "moves failed")
	require.NoError(t, mockGuardActiveErr.ExpectationsWereMet())

	dbGuardAnonErr, mockGuardAnonErr, err := sqlmock.New()
	require.NoError(t, err)
	defer dbGuardAnonErr.Close()
	expectGuardPrelude(mockGuardAnonErr)
	expectStatementRead(mockGuardAnonErr, bootArg, boot, statementRows())
	mockGuardAnonErr.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnRows(moveRows())
	mockGuardAnonErr.ExpectQuery("FROM system.part_log").WithArgs(bootArg, "db", "tbl").WillReturnError(errors.New("anonymous failed"))
	_, err = NewSQLObserver(time.Second).ObserveForeignMoves(t.Context(), chclient.Client{DB: dbGuardAnonErr}, table, "mine", boot)
	require.ErrorContains(t, err, "anonymous failed")
	require.NoError(t, mockGuardAnonErr.ExpectationsWereMet())
}

//nolint:funlen // Edge coverage stays compact so observer safety fixtures remain visible together.
func TestSQLObserverSafetyErrorBranches(t *testing.T) {
	t.Parallel()

	observer := NewSQLObserver(time.Second)
	table := TableObservation{Database: "db", Table: "tbl", Settings: frontierSettings(), Layout: TableLayout{Generation: "old|frontier"}}

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery("SELECT now64").WillReturnError(errors.New("now failed"))
	_, err = observer.CaptureBootTime(t.Context(), chclient.Client{DB: db})
	require.ErrorContains(t, err, "now failed")

	db2, mock2, err := sqlmock.New()
	require.NoError(t, err)
	defer db2.Close()
	mock2.ExpectQuery("FROM system.part_log").WithArgs("db", "tbl").WillReturnError(errors.New("part_log failed"))
	_, err = observer.SeedMovedBytesToday(t.Context(), chclient.Client{DB: db2}, []EffectiveWatch{{Database: "db", Table: "tbl", Settings: ptrSettings(frontierSettings())}})
	require.ErrorContains(t, err, "part_log failed")

	db3, mock3, err := sqlmock.New()
	require.NoError(t, err)
	defer db3.Close()
	expectGuardClock(mock3)
	mock3.ExpectExec("SYSTEM FLUSH LOGS").WillReturnError(errors.New("flush failed"))
	_, err = NewSQLObserver(time.Second).ObserveForeignMoves(t.Context(), chclient.Client{DB: db3}, table, "mine", time.Now())
	require.ErrorContains(t, err, "flush failed")

	db4, mock4, err := sqlmock.New()
	require.NoError(t, err)
	defer db4.Close()
	expectGuardClock(mock4)
	mock4.ExpectExec("SYSTEM FLUSH LOGS").WillReturnResult(sqlmock.NewResult(0, 0))
	mock4.ExpectQuery("FROM system.processes").WithArgs("tbl", sqlmock.AnyArg()).WillReturnError(errors.New("processes failed"))
	_, err = NewSQLObserver(time.Second).ObserveForeignMoves(t.Context(), chclient.Client{DB: db4}, table, "mine", time.Now())
	require.ErrorContains(t, err, "processes failed")

	db5, mock5, err := sqlmock.New()
	require.NoError(t, err)
	defer db5.Close()
	expectGuardClock(mock5)
	mock5.ExpectExec("SYSTEM FLUSH LOGS").WillReturnResult(sqlmock.NewResult(0, 0))
	mock5.ExpectQuery("FROM system.processes").WithArgs("tbl", sqlmock.AnyArg()).WillReturnRows(sqlmock.NewRows([]string{"query_id", "log_comment", "query"}))
	mock5.ExpectQuery("FROM system.query_log").WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg()).WillReturnError(errors.New("query_log failed"))
	_, err = NewSQLObserver(time.Second).ObserveForeignMoves(t.Context(), chclient.Client{DB: db5}, table, "mine", time.Now())
	require.ErrorContains(t, err, "query_log failed")

	db6, mock6, err := sqlmock.New()
	require.NoError(t, err)
	defer db6.Close()
	mock6.ExpectQuery("SELECT uuid, partition_key").WithArgs("db", "tbl").WillReturnError(errors.New("identity failed"))
	err = observer.CheckTableIdentity(t.Context(), chclient.Client{DB: db6}, TableObservation{Database: "db", Table: "tbl", UUID: "uuid"})
	require.ErrorContains(t, err, "identity failed")

	db7, mock7, err := sqlmock.New()
	require.NoError(t, err)
	defer db7.Close()
	mock7.ExpectQuery("SELECT uuid, partition_key").WithArgs("db", "tbl").WillReturnRows(sqlmock.NewRows([]string{"uuid", "partition_key"}).AddRow("", "new"))
	err = observer.CheckTableIdentity(t.Context(), chclient.Client{DB: db7}, table)
	require.ErrorContains(t, err, "layout changed")

	db8, mock8, err := sqlmock.New()
	require.NoError(t, err)
	defer db8.Close()
	mock8.ExpectQuery("FROM system.columns").WithArgs("db", "tbl").WillReturnError(errors.New("columns failed"))
	err = observer.ProbeColdPartition(t.Context(), chclient.Client{DB: db8}, table, PartitionObservation{Hashes: []PartHash{{Name: "cold", Disk: "s3_cache"}}})
	require.ErrorContains(t, err, "columns failed")

	db9, mock9, err := sqlmock.New()
	require.NoError(t, err)
	defer db9.Close()
	mock9.ExpectQuery("FROM system.columns").WithArgs("db", "tbl").WillReturnRows(sqlmock.NewRows([]string{"name"}).AddRow("payload"))
	mock9.ExpectQuery("SELECT toString").WithArgs("cold").WillReturnError(errors.New("s3 missing"))
	err = observer.ProbeColdPartition(t.Context(), chclient.Client{DB: db9}, table, PartitionObservation{Hashes: []PartHash{{Name: "cold", Disk: "s3_cache"}}})
	require.ErrorContains(t, err, "s3 missing")

	db10, mock10, err := sqlmock.New()
	require.NoError(t, err)
	defer db10.Close()
	mock10.ExpectQuery("FROM system.parts").WillReturnError(errors.New("parts failed"))
	_, err = observer.RefreshPartition(t.Context(), chclient.Client{DB: db10}, table, "pid")
	require.ErrorContains(t, err, "parts failed")
}

func TestMoveStatementRowClassifierBranches(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery("SELECT live").WillReturnRows(sqlmock.NewRows([]string{"query_id"}).AddRow("bad"))
	rows, err := db.QueryContext(t.Context(), "SELECT live")
	require.NoError(t, err)
	defer rows.Close()
	_, err = classifyMoveStatementRows(rows, "mine")
	require.Error(t, err)

	db2, mock2, err := sqlmock.New()
	require.NoError(t, err)
	defer db2.Close()
	mock2.ExpectQuery("SELECT live").WillReturnRows(sqlmock.NewRows([]string{"query_id", "log_comment", "query"}).
		AddRow("movoor-mine", "movoor:mine", "ALTER").RowError(0, errors.New("row failed")))
	rows2, err := db2.QueryContext(t.Context(), "SELECT live")
	require.NoError(t, err)
	defer rows2.Close()
	_, err = classifyMoveStatementRows(rows2, "mine")
	require.ErrorContains(t, err, "row failed")
}

func TestVersionGateBranches(t *testing.T) {
	t.Parallel()

	obs := TableObservation{Version: "26.3.66.4", EffectiveMode: ModeEnforce}
	applyVersionGate(&obs)
	require.Empty(t, obs.Conditions)
	require.Equal(t, ModeEnforce, obs.EffectiveMode)

	obs = TableObservation{Version: "26.2.5.45", EffectiveMode: ModeEnforce}
	applyVersionGate(&obs)
	require.Equal(t, "clickhouse_minor_unvalidated", obs.Conditions[0].Code)
	require.Equal(t, ModeEnforce, obs.EffectiveMode)

	obs = TableObservation{Version: "27.1.1", EffectiveMode: ModeEnforce}
	applyVersionGate(&obs)
	require.Equal(t, "clickhouse_major_unvalidated", obs.Conditions[0].Code)
	require.Equal(t, ModePlan, obs.EffectiveMode)

	obs = TableObservation{Version: "broken", EffectiveMode: ModeEnforce}
	applyVersionGate(&obs)
	require.Equal(t, "clickhouse_version_unknown", obs.Conditions[0].Code)

	major, minor, ok := clickHouseMajorMinor("26.2.5")
	require.True(t, ok)
	require.Equal(t, 26, major)
	require.Equal(t, 2, minor)
	_, _, ok = clickHouseMajorMinor("26.nope")
	require.False(t, ok)
	_, _, ok = clickHouseMajorMinor("bad.2")
	require.False(t, ok)
}

func TestExecutorStatementContextAndIdentityGuard(t *testing.T) {
	t.Parallel()

	exec := NewExecutor(slog.New(slog.DiscardHandler), nil, fakeSafetyObserver{identity: errors.New("identity changed")}, "instance")
	ctx := exec.statementContext(t.Context(), "attempt/id", "move 1", nil)
	require.NotNil(t, ctx)

	err := exec.moveToCold(t.Context(), chclient.Client{}, executorTable(true), executorVerdict(DecisionTier, 1, 1), "attempt")
	require.ErrorContains(t, err, "identity changed")
	require.Equal(t, "unknown", sanitizeQueryID(""))
}

func TestControllerSeedAndForeignGuard(t *testing.T) {
	t.Parallel()

	db, _, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	cfg := DefaultConfig()
	boot := time.Now().Add(-time.Minute)
	c := &controller{
		log:       slog.New(slog.DiscardHandler),
		cfg:       ControllerConfig{Tiering: cfg, InstanceID: "mine", Watches: []EffectiveWatch{{Database: "db", Table: "tbl", Settings: ptrSettings(frontierSettings())}}},
		observer:  fakeSafetyObserver{boot: boot, seed: 123},
		store:     NewStore(10),
		inFlight:  make(map[string]InFlightLeg),
		bootTimes: make(map[string]time.Time),
	}
	c.seedNode(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db})
	require.Equal(t, boot, c.bootTimes["n1"])
	require.Equal(t, uint64(123), c.store.Status().BytesMovedToday)
	require.Equal(t, "mine", c.instanceID())

	table := TableObservation{Database: "db", Table: "tbl"}
	c.observer = fakeSafetyObserver{move: ForeignMoveObservation{DuplicateInstance: true, Message: "dup"}}
	require.False(t, c.guardForeignMovers(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, table))
	require.Equal(t, PauseReasonDuplicateInstance, c.store.Status().PauseReason)

	// A duplicate-instance pause outlasts clean scans until no other
	// instance's statement has been seen for duplicateInstanceHold, then
	// clears without a restart.
	c.observer = fakeSafetyObserver{}
	require.True(t, c.guardForeignMovers(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, table))
	require.True(t, c.guardForeignMovers(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, table))
	require.Equal(t, PauseReasonDuplicateInstance, c.store.Status().PauseReason)
	c.mu.Lock()
	c.lastDuplicate = time.Now().Add(-duplicateInstanceHold)
	c.mu.Unlock()
	require.True(t, c.guardForeignMovers(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, table))
	require.Equal(t, PauseRunning, c.store.Status().PauseState)

	c.observer = fakeSafetyObserver{move: ForeignMoveObservation{ForeignActivity: true, Message: "manual"}}
	require.False(t, c.guardForeignMovers(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, table))
	require.Equal(t, PauseReasonForeignMover, c.store.Status().PauseReason)

	c.observer = fakeSafetyObserver{}
	require.True(t, c.guardForeignMovers(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, table))
	require.True(t, c.guardForeignMovers(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, table))
	require.Equal(t, PauseRunning, c.store.Status().PauseState)

	c.observer = fakeSafetyObserver{err: errors.New("guard failed")}
	require.False(t, c.guardForeignMovers(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, table))
	require.Equal(t, PauseReasonForeignMover, c.store.Status().PauseReason)

	c.store.Resume()
	c.observer = fakeSafetyObserver{}
	c.foreignClean = map[string]int{"n1/db/tbl": 3}
	require.True(t, c.guardForeignMovers(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, table))
	require.Zero(t, c.foreignClean["n1/db/tbl"])

	c.instrumenter = noopInstrumenter{}
	c.observer = fakeSafetyObserver{probeErr: errors.New("missing object")}
	conditions := c.maybeProbeColdPartition(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, TableObservation{
		Node:     chclient.Node{ID: "n1"},
		Database: "db",
		Table:    "tbl",
		Settings: frontierSettings(),
		Partitions: []PartitionObservation{{
			Partition:   "('mainnet',0)",
			PartitionID: "pid",
			Disks:       []DiskPart{{Disk: "s3_cache", Parts: 1}},
			Hashes:      []PartHash{{Name: "part-cold", Disk: "s3_cache"}},
		}},
	})
	require.Len(t, conditions, 1)
	require.Equal(t, "cold_read_probe_failed", conditions[0].Code)
}

//nolint:funlen // Edge coverage stays compact so controller safety fixtures remain visible together.
func TestControllerSafetyEdgeBranches(t *testing.T) {
	t.Parallel()

	db, _, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	cfg := DefaultConfig()
	settings := frontierSettings()

	c := &controller{
		log:       slog.New(slog.DiscardHandler),
		cfg:       ControllerConfig{Tiering: cfg, Watches: []EffectiveWatch{{Database: "db", Table: "tbl", Settings: &settings}}},
		observer:  fakeSafetyObserver{bootErr: errors.New("boot failed"), seedErr: errors.New("seed failed")},
		store:     NewStore(10),
		bootTimes: make(map[string]time.Time),
	}
	c.seedNode(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db})
	require.NotZero(t, c.bootTimes["n1"])

	c.observer = fakeTableObserver{}
	c.seedNode(t.Context(), chclient.Client{Node: chclient.Node{ID: "n2"}, DB: db})
	require.NotZero(t, c.bootTimes["n2"])

	cfg.MaxConcurrentPartitions = 2
	cfg.Safety.MaxBytesInFlight = Bytes{Value: 100}
	cfg.Safety.MaxBytesPerDay = Bytes{Value: 10}
	c = &controller{cfg: ControllerConfig{Tiering: cfg}, store: NewStore(10), inFlight: make(map[string]InFlightLeg), bytesMovedToday: map[string]uint64{"n1": 9}, budgetDay: map[string]string{"n1": time.Now().UTC().Format("2006-01-02")}}
	require.False(t, c.tryStart(Verdict{NodeID: "n1", Database: "db", Table: "tbl", PartitionID: "budget", BytesOnDisk: 2}))
	// Same over-budget tally, but stamped to a prior day: the daily budget rolls
	// over and the dispatch is admitted (maxBytesPerDay is a daily, not lifetime,
	// budget).
	c.budgetDay["n1"] = "2000-01-01"
	require.True(t, c.tryStart(Verdict{NodeID: "n1", Database: "db", Table: "tbl", PartitionID: "rollover", BytesOnDisk: 2}))
	require.Zero(t, c.bytesMovedToday["n1"])
	require.Equal(t, time.Now().UTC().Format("2006-01-02"), c.budgetDay["n1"])
	c.bytesMovedToday["n1"] = 0
	v := Verdict{NodeID: "n1", Database: "db", Table: "tbl", PartitionID: "dup", BytesOnDisk: 1}
	c.inFlight[flightKey(v)] = InFlightLeg{}
	require.False(t, c.tryStart(v))

	cfg.Mode = ModeEnforce
	cfg.Safety.MaxMovesPerCycle = 2
	cfg.Safety.MaxBytesPerDay = Bytes{Value: 100}
	guarded := frontierObservation(time.Now().UTC())
	guarded.EffectiveMode = ModeEnforce
	c = &controller{
		log:      slog.New(slog.DiscardHandler),
		cfg:      ControllerConfig{Tiering: cfg, Watches: []EffectiveWatch{{Database: "db", Table: "tbl", Settings: &guarded.Settings}}},
		store:    NewStore(10),
		observer: fakeSafetyObserver{table: guarded, err: errors.New("guard failed")},
		inFlight: make(map[string]InFlightLeg),
		executor: fakeActuator{calls: make(chan Verdict, 1)},
	}
	c.dispatch(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, TableObservation{EffectiveMode: ModeEnforce, Database: "db", Table: "tbl"}, []Verdict{{NodeID: "n1", Database: "db", Table: "tbl", PartitionID: "p", Decision: DecisionTier, BytesOnDisk: 1}})
	require.Equal(t, PauseReasonForeignMover, c.store.Status().PauseReason)

	cfg.MaxConcurrentPartitions = 0
	cfg.Safety.DiffBreaker.MaxPartitions = 10
	cfg.Safety.DiffBreaker.MaxTableFraction = 1
	c = &controller{
		log:      slog.New(slog.DiscardHandler),
		cfg:      ControllerConfig{Tiering: cfg},
		store:    NewStore(10),
		observer: fakeTableObserver{},
		inFlight: make(map[string]InFlightLeg),
		executor: fakeActuator{calls: make(chan Verdict, 1)},
	}
	c.store.SetStatus(StatusSnapshot{PauseState: PauseRunning})
	c.dispatch(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, TableObservation{EffectiveMode: ModeEnforce, Database: "db", Table: "tbl"}, []Verdict{{NodeID: "n1", Database: "db", Table: "tbl", PartitionID: "p", Decision: DecisionTier, BytesOnDisk: 1}})

	cfg.Interval = Duration{}
	obs := frontierObservation(time.Now())
	c = &controller{log: slog.New(slog.DiscardHandler), cfg: ControllerConfig{Tiering: cfg}, observer: fakeSafetyObserver{table: obs}, store: NewStore(10), inFlight: make(map[string]InFlightLeg)}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c.reconcileLoop(ctx, chclient.Client{Node: chclient.Node{ID: "n1"}}, EffectiveWatch{Database: "db", Table: "tbl", Settings: &settings})

	probeObs := frontierObservation(time.Now())
	probeObs.Database = "db"
	probeObs.Table = "tbl"
	probeObs.Partitions = []PartitionObservation{{
		Partition:   "('mainnet',0)",
		PartitionID: "cold",
		GroupKey:    "mainnet",
		AgeInteger:  0,
		ActiveParts: 1,
		Disks:       []DiskPart{{Disk: "s3_cache", Parts: 1}},
		Hashes:      []PartHash{{Name: "cold-part", Disk: "s3_cache"}},
	}}
	c = &controller{
		log:          slog.New(slog.DiscardHandler),
		cfg:          ControllerConfig{Tiering: cfg},
		observer:     fakeSafetyObserver{table: probeObs, probeErr: errors.New("probe failed")},
		store:        NewStore(10),
		inFlight:     make(map[string]InFlightLeg),
		probeLast:    make(map[string]time.Time),
		instrumenter: noopInstrumenter{},
	}
	c.reconcileOnce(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, EffectiveWatch{Database: "db", Table: "tbl", Settings: &settings})
	require.Equal(t, "cold_read_probe_failed", c.store.Snapshot().Tables[0].Conditions[0].Code)

	c = &controller{observer: fakeTableObserver{}, probeLast: make(map[string]time.Time)}
	require.Nil(t, c.maybeProbeColdPartition(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, TableObservation{}))

	c = &controller{observer: fakeSafetyObserver{}, probeLast: map[string]time.Time{"n1/db/tbl": time.Now()}}
	require.Nil(t, c.maybeProbeColdPartition(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, TableObservation{Database: "db", Table: "tbl"}))

	c = &controller{observer: fakeSafetyObserver{}, probeLast: make(map[string]time.Time)}
	hotOnly := TableObservation{
		Database: "db",
		Table:    "tbl",
		Settings: settings,
		Partitions: []PartitionObservation{{
			Disks: []DiskPart{{Disk: "default", Parts: 1}},
		}},
	}
	require.Nil(t, c.maybeProbeColdPartition(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, hotOnly))

	c = &controller{observer: fakeSafetyObserver{}, probeLast: make(map[string]time.Time)}
	coldOnly := TableObservation{
		Database: "db",
		Table:    "tbl",
		Settings: settings,
		Partitions: []PartitionObservation{{
			Disks:  []DiskPart{{Disk: "s3_cache", Parts: 1}},
			Hashes: []PartHash{{Name: "cold", Disk: "s3_cache"}},
		}},
	}
	require.Nil(t, c.maybeProbeColdPartition(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, coldOnly))
	require.Zero(t, probeCandidateIndex("key", time.Now(), 1))
	require.Less(t, probeCandidateIndex("key", time.Now(), 3), 3)

	flightTable := TableObservation{
		Node:     chclient.Node{ID: "n1"},
		Database: "db",
		Table:    "tbl",
		Partitions: []PartitionObservation{
			{PartitionID: "skip", Hashes: []PartHash{{Name: "skip-part"}}},
			{PartitionID: "pid", Hashes: []PartHash{{Name: "part-a"}, {Name: "part-b"}}},
		},
	}
	flightVerdict := Verdict{NodeID: "n1", Database: "db", Table: "tbl", PartitionID: "pid"}
	c = &controller{inFlight: map[string]InFlightLeg{flightKey(flightVerdict): {}}}
	require.Equal(t, []string{"part-a", "part-b"}, c.inFlightPartNames(flightTable))

	instrumenter := &countingInstrumenter{}
	sideTable := TableObservation{Node: chclient.Node{ID: "n1"}, Database: "db", Table: "tbl", Settings: settings, ObservedAt: time.Now()}
	c = &controller{
		log:           slog.New(slog.DiscardHandler),
		observer:      fakeSafetyObserver{sideCount: 2},
		instrumenter:  instrumenter,
		sideMergeLast: make(map[string]time.Time),
	}
	c.recordColdSideMerges(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, sideTable)
	require.Zero(t, instrumenter.sideMerges)
	sideTable.ObservedAt = sideTable.ObservedAt.Add(time.Minute)
	c.recordColdSideMerges(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, sideTable)
	require.Equal(t, uint64(2), instrumenter.sideMerges)

	c.observer = fakeSafetyObserver{sideErr: errors.New("side merge query failed")}
	c.recordColdSideMerges(t.Context(), chclient.Client{Node: chclient.Node{ID: "n1"}}, sideTable)
	(&controller{observer: fakeTableObserver{}}).recordColdSideMerges(t.Context(), chclient.Client{}, sideTable)
	(&controller{observer: fakeSafetyObserver{}}).recordColdSideMerges(t.Context(), chclient.Client{}, sideTable)

	require.Equal(t, "default", (&controller{}).instanceID())
	breakerCfg := DefaultConfig()
	breakerCfg.Safety.DiffBreaker.MaxTableFraction = 0.5
	require.True(t, (&controller{cfg: ControllerConfig{Tiering: breakerCfg}}).breakerTripped(2, 3))
}

// The guard exempts moves of partitions movoor's own legs moved, without
// depending on query_log: in part_log and in system.moves, and reports the
// own partitions still moving.
func TestForeignMoveGuardExemptsOwnPartitions(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	boot := time.Now().Add(-time.Hour)
	table := TableObservation{Database: "db", Table: "tbl", OwnPartitionIDs: []string{"20261022"}}
	expectGuardPrelude(mock)
	expectStatementRead(mock, dateTime64MicrosParam(boot), boot, statementRows())
	mock.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnRows(moveRows().AddRow("20261022_0_0_1", "s3_cache"))
	mock.ExpectQuery("FROM system.part_log").WithArgs(dateTime64MicrosParam(boot), "db", "tbl").WillReturnRows(movePartRows().AddRow("20261022", "20261022_0_0_1"))
	obs, err := NewSQLObserver(time.Second).ObserveForeignMoves(t.Context(), chclient.Client{DB: db}, table, "mine", boot)
	require.NoError(t, err)
	require.False(t, obs.ForeignActivity, obs.Message)
	require.Equal(t, []string{"20261022"}, obs.OwnMovesActive)
	require.NoError(t, mock.ExpectationsWereMet())

	// Another partition of the same table is still foreign.
	db2, mock2, err := sqlmock.New()
	require.NoError(t, err)
	defer db2.Close()
	expectGuardPrelude(mock2)
	expectStatementRead(mock2, dateTime64MicrosParam(boot), boot, statementRows())
	mock2.ExpectQuery("FROM system.moves").WithArgs("db", "tbl").WillReturnRows(moveRows().AddRow("20261023_0_0_1", "s3_cache"))
	obs, err = NewSQLObserver(time.Second).ObserveForeignMoves(t.Context(), chclient.Client{DB: db2}, table, "mine", boot)
	require.NoError(t, err)
	require.True(t, obs.ForeignActivity)
	require.NoError(t, mock2.ExpectationsWereMet())
}

// A leg's partition stays exempt for ownLegExemption after it ends, and for
// as long after the guard last saw its parts in system.moves.
func TestControllerOwnLegExemption(t *testing.T) {
	t.Parallel()

	c := &controller{store: NewStore(10), inFlight: make(map[string]InFlightLeg)}
	key := tableLogKey("n1", "db", "tbl")
	moving := Verdict{NodeID: "n1", Database: "db", Table: "tbl", PartitionID: "moving"}
	done := Verdict{NodeID: "n1", Database: "db", Table: "tbl", PartitionID: "done"}
	other := Verdict{NodeID: "n2", Database: "db", Table: "tbl", PartitionID: "elsewhere"}
	c.inFlight[flightKey(moving)] = InFlightLeg{}
	c.inFlight[flightKey(done)] = InFlightLeg{}
	c.inFlight[flightKey(other)] = InFlightLeg{}
	now := time.Now()
	require.Equal(t, []string{"done", "moving"}, c.ownPartitionIDs(key, now))

	c.finish(done, HistoryEntry{Outcome: "error"})
	require.Equal(t, []string{"done", "moving"}, c.ownPartitionIDs(key, now.Add(ownLegExemption-time.Minute)))
	require.Equal(t, []string{"moving"}, c.ownPartitionIDs(key, now.Add(ownLegExemption+time.Minute)))

	c.finish(done, HistoryEntry{Outcome: "error"})
	c.mu.Lock()
	c.exemptOwnLegLocked(flightKey(done), now.Add(ownLegExemption))
	c.mu.Unlock()
	require.Equal(t, []string{"done", "moving"}, c.ownPartitionIDs(key, now.Add(2*ownLegExemption-time.Minute)))
}

// Production instance IDs are movoor-<version>-<pid>, and the query ID
// carries the instance ID with its dots sanitized, so the query ID alone
// must identify this instance's statements and tell another's apart.
func TestClassifyMoveStatementProductionInstanceIDs(t *testing.T) {
	t.Parallel()

	const mine = "movoor-0.0.10-1"
	ours := "movoor-" + sanitizeQueryID(mine+"-clickhouse-raw-1-0-default-tbl-pid-20261211T140453.535000000-move-1")
	require.Equal(t, moveStatementOurs, classifyMoveStatement(ours, "movoor:"+mine, mine))
	require.Equal(t, moveStatementOurs, classifyMoveStatement(ours, "", mine))
	otherPID := "movoor-" + sanitizeQueryID("movoor-0.0.10-12-clickhouse-raw-1-0-default-tbl-pid-x-move-1")
	require.Equal(t, moveStatementDuplicate, classifyMoveStatement(otherPID, "movoor:movoor-0.0.10-12", mine))
	predecessor := "movoor-" + sanitizeQueryID("movoor-0.0.9-1-clickhouse-raw-1-0-default-tbl-pid-x-move-1")
	require.Equal(t, moveStatementDuplicate, classifyMoveStatement(predecessor, "movoor:movoor-0.0.9-1", mine))
	require.Equal(t, moveStatementForeign, classifyMoveStatement("3f2a-uuid", "", mine))

	// The pause names the statement that caused it.
	observation, found := moveStatementObservation(predecessor, "movoor:movoor-0.0.9-1", mine, "running")
	require.True(t, found)
	require.True(t, observation.DuplicateInstance)
	require.Contains(t, observation.Message, predecessor)
	require.Contains(t, observation.Message, "movoor:movoor-0.0.9-1")
}
