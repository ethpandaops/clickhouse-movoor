package tiering

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"

	"github.com/ethpandaops/clickhouse-movoor/internal/chclient"
)

// One reconcile cycle observes every watch on a node; the part_log evidence
// and system-table state for all of them must come from a single read each,
// not one per watch.
func TestObserveTableSharesNodeReadsAcrossWatches(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	now := time.Now().UTC()
	tables := []string{"a", "b", "c"}
	watches := make([]EffectiveWatch, 0, len(tables))
	for _, table := range tables {
		watches = append(watches, EffectiveWatch{Database: "db", Table: table, Settings: new(frontierSettings())})
	}

	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillReturnRows(sqlmock.NewRows([]string{"now", "today"}).AddRow(now, civilDate(now)))
	rows := evidenceRows()
	for i, table := range tables {
		inserted := now.Add(-time.Duration(i+1) * time.Hour)
		rows.AddRow("db", table, "pid", civilDate(inserted), inserted, inserted, inserted)
	}
	mock.ExpectQuery(regexp.QuoteMeta("(database, table) IN ((?, ?), (?, ?), (?, ?))")).WillReturnRows(rows)
	expectSystemReads(mock, systemReadsFixture{tables: tables, now: now})
	for _, table := range tables {
		mock.ExpectQuery(regexp.QuoteMeta("SELECT _partition_id AS partition_id, toString(`network_id`) AS group_key, max(`block_number`) AS head FROM `db`.`" + table + "`")).WithArgs("pid").
			WillReturnRows(sqlmock.NewRows([]string{"partition_id", "group_key", "head"}).AddRow("pid", "mainnet", int64(350)))
	}

	observer := NewSQLObserver(time.Second)
	observer.sharePartLogEvidence(watches, time.Hour)
	observer.shareSystemReads(watches, time.Hour)
	client := chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db}
	for i, watch := range watches {
		obs, observeErr := observer.ObserveTable(t.Context(), client, watch)
		require.NoError(t, observeErr)
		for _, condition := range obs.Conditions {
			require.NotEqual(t, "part_log_unreadable", condition.Code)
		}
		require.Len(t, obs.Partitions, 1)
		inserted := now.Add(-time.Duration(i+1) * time.Hour)
		require.Equal(t, inserted, *obs.Partitions[0].LatestNewPart, watch.Table)
		require.Equal(t, inserted, *obs.PartLogMinTime, watch.Table)
		require.Equal(t, now, obs.PartLogReadAt)
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

// A read abandoned by its caller, such as a cancelled API request, must not
// fail the node's other tables until the next refresh; a read that failed on
// its own must, even before the node's first successful read, so a slow node
// is not rescanned by every table.
func TestPartLogEvidenceCacheFailureScope(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	client := chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db}
	cache := newPartLogEvidenceCache(nil, time.Hour)
	cache.track(tableKey{database: "db", table: "tbl"}, 10)
	cache.track(tableKey{database: "db", table: "other"}, 10)
	now := time.Now().UTC()

	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillDelayFor(time.Second).WillReturnRows(sqlmock.NewRows([]string{"now", "today"}).AddRow(now, civilDate(now)))
	abandoned, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err = cache.tableEvidence(abandoned, NewSQLObserver(time.Second), client, "db", "tbl", 10)
	require.Error(t, err)

	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillReturnError(errors.New("node down"))
	_, err = cache.tableEvidence(t.Context(), NewSQLObserver(time.Second), client, "db", "tbl", 10)
	require.ErrorContains(t, err, "node down")
	_, err = cache.tableEvidence(t.Context(), NewSQLObserver(time.Second), client, "db", "other", 10)
	require.ErrorContains(t, err, "node down")

	cache.freshFor = 0
	expectEvidence(mock, now, now.Add(-time.Hour), now.Add(-2*time.Hour))
	evidence, err := cache.tableEvidence(t.Context(), NewSQLObserver(time.Second), client, "db", "tbl", 10)
	require.NoError(t, err)
	require.Contains(t, evidence.partitions, "pid")
	require.NoError(t, mock.ExpectationsWereMet())
}

//nolint:funlen // One cache walked through full, incremental, failed, and resync reads.
func TestPartLogEvidenceCacheMatchesPerTableWindows(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	client := chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db}
	observer := NewSQLObserver(time.Second)
	today := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	now := today.Add(12 * time.Hour)
	day := func(offset int, hour int) time.Time {
		return today.AddDate(0, 0, offset).Add(time.Duration(hour) * time.Hour)
	}
	epoch := time.Unix(0, 0).UTC()

	cache := newPartLogEvidenceCache(nil, time.Hour)
	cache.track(tableKey{database: "db", table: "short"}, 10)
	cache.track(tableKey{database: "db", table: "long"}, 60)

	// The full read covers the widest lookback; each table is then served
	// only its own window, as `event_date >= today() - lookback` would.
	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillReturnRows(sqlmock.NewRows([]string{"now", "today"}).AddRow(now, today))
	mock.ExpectQuery(regexp.QuoteMeta("WHERE event_date >= toDate(?)\n")).
		WithArgs("2026-10-12", sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnRows(evidenceRows().
			AddRow("db", "short", "p1", day(-20, 0), day(-20, 10), day(-20, 10), day(-20, 10)).
			AddRow("db", "short", "p1", day(-2, 0), epoch, day(-2, 9), day(-2, 8)).
			AddRow("db", "short", "old", day(-30, 0), day(-30, 1), day(-30, 1), day(-30, 1)).
			AddRow("db", "long", "p1", day(-5, 0), day(-5, 4), day(-5, 4), day(-5, 4)).
			AddRow("db", "long", "p1", day(-50, 0), day(-50, 3), day(-50, 3), day(-50, 3)))

	short, err := cache.tableEvidence(t.Context(), observer, client, "db", "short", 10)
	require.NoError(t, err)
	require.Equal(t, map[string]partLogEvidence{"p1": {LatestAny: new(day(-2, 9))}}, short.partitions)
	require.Equal(t, day(-2, 8), *short.minEvent)
	require.Equal(t, now, short.readAt)
	long, err := cache.tableEvidence(t.Context(), observer, client, "db", "long", 60)
	require.NoError(t, err)
	require.Equal(t, map[string]partLogEvidence{"p1": {LatestNewPart: new(day(-5, 4)), LatestAny: new(day(-5, 4))}}, long.partitions)
	require.Equal(t, day(-50, 3), *long.minEvent)

	// Later reads cover only events since the previous read, less the
	// overlap, and merge into what is already held.
	cache.freshFor = 0
	later := now.Add(5 * time.Minute)
	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillReturnRows(sqlmock.NewRows([]string{"now", "today"}).AddRow(later, today))
	mock.ExpectQuery(regexp.QuoteMeta("WHERE event_date >= toDate(?) AND event_time >= toDateTime(?)")).
		WithArgs("2026-12-10", now.Add(-partLogEvidenceOverlap).Unix(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnRows(evidenceRows().AddRow("db", "short", "p1", today, day(0, 12), day(0, 12), day(0, 11)))
	short, err = cache.tableEvidence(t.Context(), observer, client, "db", "short", 10)
	require.NoError(t, err)
	require.Equal(t, map[string]partLogEvidence{"p1": {LatestNewPart: new(day(0, 12)), LatestAny: new(day(0, 12))}}, short.partitions)
	require.Equal(t, day(-2, 8), *short.minEvent)
	require.Equal(t, later, short.readAt)

	// A failed read fails every table on the node until the next attempt
	// instead of serving evidence of unknown age, and is not retried by
	// each table in between.
	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillReturnError(errors.New("node down"))
	_, err = cache.tableEvidence(t.Context(), observer, client, "db", "short", 10)
	require.ErrorContains(t, err, "node down")
	cache.freshFor = time.Hour
	_, err = cache.tableEvidence(t.Context(), observer, client, "db", "long", 60)
	require.ErrorContains(t, err, "node down")

	// The next attempt catches up from the last successful read.
	cache.freshFor = 0
	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillReturnRows(sqlmock.NewRows([]string{"now", "today"}).AddRow(later.Add(time.Minute), today))
	mock.ExpectQuery(regexp.QuoteMeta("AND event_time >= toDateTime(?)")).
		WithArgs("2026-12-10", later.Add(-partLogEvidenceOverlap).Unix(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnRows(evidenceRows())
	_, err = cache.tableEvidence(t.Context(), observer, client, "db", "long", 60)
	require.NoError(t, err)

	// A periodic full read replaces the state, dropping partitions that no
	// longer have events.
	cache.freshFor = time.Hour
	cache.nodes["n1"].nextFull = time.Now()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillReturnRows(sqlmock.NewRows([]string{"now", "today"}).AddRow(later.Add(2*time.Minute), today))
	mock.ExpectQuery(regexp.QuoteMeta("WHERE event_date >= toDate(?)\n")).
		WithArgs("2026-10-12", sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnRows(evidenceRows().AddRow("db", "long", "p2", day(-1, 0), day(-1, 5), day(-1, 5), day(-1, 5)))
	long, err = cache.tableEvidence(t.Context(), observer, client, "db", "long", 60)
	require.NoError(t, err)
	require.Equal(t, map[string]partLogEvidence{"p2": {LatestNewPart: new(day(-1, 5)), LatestAny: new(day(-1, 5))}}, long.partitions)
	short, err = cache.tableEvidence(t.Context(), observer, client, "db", "short", 10)
	require.NoError(t, err)
	require.Empty(t, short.partitions)
	require.Nil(t, short.minEvent)

	// A resync that fails keeps the held evidence and serves an incremental
	// read instead of failing every table on the node.
	cache.nodes["n1"].nextFull = time.Now()
	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillReturnRows(sqlmock.NewRows([]string{"now", "today"}).AddRow(later.Add(150*time.Second), today))
	mock.ExpectQuery(regexp.QuoteMeta("WHERE event_date >= toDate(?)\n")).WillReturnError(errors.New("timeout exceeded"))
	mock.ExpectQuery(regexp.QuoteMeta("AND event_time >= toDateTime(?)")).
		WithArgs("2026-12-10", later.Add(2*time.Minute-partLogEvidenceOverlap).Unix(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnRows(evidenceRows().AddRow("db", "long", "p3", today, day(0, 12), day(0, 12), day(0, 12)))
	long, err = cache.tableEvidence(t.Context(), observer, client, "db", "long", 60)
	require.NoError(t, err)
	require.Equal(t, map[string]partLogEvidence{
		"p2": {LatestNewPart: new(day(-1, 5)), LatestAny: new(day(-1, 5))},
		"p3": {LatestNewPart: new(day(0, 12)), LatestAny: new(day(0, 12))},
	}, long.partitions)
	require.True(t, cache.nodes["n1"].nextFull.After(time.Now()), "the failed resync is retried later")

	// A table the cache has not read yet has no history to increment from,
	// so its first request is a full read even while the node is fresh.
	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), today()")).WillReturnRows(sqlmock.NewRows([]string{"now", "today"}).AddRow(later.Add(4*time.Minute), today))
	mock.ExpectQuery(regexp.QuoteMeta("WHERE event_date >= toDate(?)\n")).
		WithArgs("2026-10-12", sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnRows(evidenceRows().AddRow("db", "added", "p1", day(-40, 0), day(-40, 2), day(-40, 2), day(-40, 2)))
	added, err := cache.tableEvidence(t.Context(), observer, client, "db", "added", 60)
	require.NoError(t, err)
	require.Equal(t, day(-40, 2), *added.minEvent)
	require.NoError(t, mock.ExpectationsWereMet())
}
