package tiering

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"

	"github.com/ethpandaops/clickhouse-movoor/internal/chclient"
)

// A node's live state serves every table for freshFor unless a leg
// invalidates it; metadata serves for longer, and is read again when a
// table is added or the metadata read failed.
func TestSystemReadCacheFreshness(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	client := chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db}
	observer := NewSQLObserver(time.Second)
	cache := newSystemReadCache([]EffectiveWatch{{Database: "db", Table: "tbl", Settings: new(frontierSettings())}}, time.Hour)
	key := tableKey{database: "db", table: "tbl"}
	now := time.Now().UTC()

	expectSystemReads(mock, systemReadsFixture{now: now})
	reads, err := cache.tableReads(t.Context(), observer, client, key)
	require.NoError(t, err)
	require.Equal(t, now, reads.observedAt)
	require.Len(t, reads.parts, 2)
	require.Equal(t, "uuid", reads.meta.uuid)

	// Within freshFor every table is served without a query.
	_, err = cache.tableReads(t.Context(), observer, client, key)
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())

	// A finished leg invalidates the live state only.
	cache.invalidate("n1")
	later := now.Add(time.Minute)
	expectSystemLiveState(mock, systemReadsFixture{now: later})
	reads, err = cache.tableReads(t.Context(), observer, client, key)
	require.NoError(t, err)
	require.Equal(t, later, reads.observedAt)
	require.NoError(t, mock.ExpectationsWereMet())

	// Another node has its own reads.
	expectSystemReads(mock, systemReadsFixture{now: now})
	_, err = cache.tableReads(t.Context(), observer, chclient.Client{Node: chclient.Node{ID: "n2"}, DB: db}, key)
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())

	// Stale metadata is read again with the live state.
	cache.nodes["n1"].metaAt = time.Now().Add(-systemMetadataRefresh)
	expectSystemReads(mock, systemReadsFixture{now: later})
	_, err = cache.tableReads(t.Context(), observer, client, key)
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())

	// A table the reads do not hold yet makes the next request read again,
	// covering both tables; a table ClickHouse does not have fails alone.
	expectSystemReads(mock, systemReadsFixture{now: later})
	_, err = cache.tableReads(t.Context(), observer, client, tableKey{database: "db", table: "missing"})
	require.ErrorIs(t, err, sql.ErrNoRows)
	reads, err = cache.tableReads(t.Context(), observer, client, key)
	require.NoError(t, err)
	require.Len(t, reads.parts, 2)
	require.NoError(t, mock.ExpectationsWereMet())
}

// A failed read fails every table on the node until freshFor passes, so a
// slow node is not read again by every table; a read its caller abandoned
// fails only that caller.
func TestSystemReadCacheFailureScope(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	client := chclient.Client{Node: chclient.Node{ID: "n1"}, DB: db}
	observer := NewSQLObserver(time.Second)
	cache := newSystemReadCache(nil, time.Hour)
	key := tableKey{database: "db", table: "tbl"}
	now := time.Now().UTC()

	mock.ExpectQuery("FROM system.tables").WillDelayFor(time.Second).WillReturnError(errors.New("slow"))
	abandoned, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err = cache.tableReads(abandoned, observer, client, key)
	require.Error(t, err)

	expectSystemMetadata(mock, systemReadsFixture{now: now})
	mock.ExpectQuery(regexp.QuoteMeta("SELECT now64(6), version()")).WillReturnError(errors.New("node down"))
	_, err = cache.tableReads(t.Context(), observer, client, key)
	require.ErrorContains(t, err, "node down")
	_, err = cache.tableReads(t.Context(), observer, client, key)
	require.ErrorContains(t, err, "node down")
	require.NoError(t, mock.ExpectationsWereMet())

	cache.nodes["n1"].liveAt = time.Now().Add(-time.Hour)
	expectSystemLiveState(mock, systemReadsFixture{now: now})
	_, err = cache.tableReads(t.Context(), observer, client, key)
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}
