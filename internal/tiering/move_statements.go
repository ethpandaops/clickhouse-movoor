package tiering

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ethpandaops/clickhouse-movoor/internal/chclient"
)

const (
	// moveStatementOverlap re-reads this much query_log before the previous
	// read started. It covers rows the guard's coalesced flush had not yet
	// written and skew between movoor's clock and the server's.
	moveStatementOverlap = time.Minute
	// moveStatementRetention keeps a statement this long after query_log
	// logged it, and bounds a node's first read. The per-table reads this
	// replaces reached back to `today() - 1`: 24 to 48 hours.
	moveStatementRetention = 48 * time.Hour
)

// moveStatement is one ALTER ... MOVE PARTITION statement from query_log.
type moveStatement struct {
	queryID    string
	logComment string
	query      string
	lowerQuery string
	start      time.Time
	logged     time.Time
}

// moveStatementLog holds the MOVE statements one node's query_log logged
// since the boot reference, for every table.
type moveStatementLog struct {
	// lock serialises reads for one node; a channel so waiters honour their
	// context.
	lock chan struct{}

	boot time.Time
	// next is the event_time bound of the next read; zero before the first.
	next       time.Time
	statements map[string]moveStatement
}

// moveStatementsQuery selects every ALTER ... MOVE PARTITION statement
// query_log logged at or after `since` that started at or after `boot`. It
// accepts every row type a statement that actually ran can leave: servers
// with log_queries_min_type = QUERY_FINISH (enforced as a readonly profile
// constraint on our production clusters) never write QueryStart rows, and
// default servers write both QueryStart and QueryFinish. ClickHouse logs a
// failed or killed ALTER as ExceptionBeforeStart even after it moved parts,
// so that type counts too. Finish rows exist only while
// log_queries_min_query_duration_ms is 0, because async moves log 0 ms.
//
// It matches no table: one read serves every table on the node, filtered in
// Go as positionCaseInsensitive(query, table) did. The bound is on log time,
// query_log's sorting key, so a statement that ran for hours is read once,
// when its finish row lands, and the read covers only rows logged since the
// previous one.
const moveStatementsQuery = `
		WITH toDateTime64(?, 6) AS since, toDateTime64(?, 6) AS boot
		SELECT
			query_id,
			coalesce(log_comment, '') AS log_comment,
			query,
			query_start_time_microseconds,
			event_time
		FROM system.query_log
		WHERE event_date >= toDate(since)
			AND event_time >= toDateTime(since)
			AND type IN ('QueryStart', 'QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing')
			AND query_kind = 'Alter'
			AND query_start_time_microseconds >= boot
			AND positionCaseInsensitive(query, 'MOVE PARTITION') > 0
`

// moveStatements returns the MOVE statements this node's query_log holds
// that started at or after boot and were logged within the retention,
// newest first. readStart is when the caller began, before its log flush:
// the next read starts from it, less the overlap. It is the server's
// clock, which stamps query_log's rows.
func (o *SQLObserver) moveStatements(ctx context.Context, client chclient.Client, boot time.Time, readStart time.Time) ([]moveStatement, error) {
	o.statementsMu.Lock()
	if o.statementLogs == nil {
		o.statementLogs = make(map[string]*moveStatementLog)
	}
	log, ok := o.statementLogs[client.Node.ID]
	if !ok {
		log = &moveStatementLog{lock: make(chan struct{}, 1)}
		o.statementLogs[client.Node.ID] = log
	}
	o.statementsMu.Unlock()

	select {
	case log.lock <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-log.lock }()

	if !log.boot.Equal(boot) {
		log.boot = boot
		log.next = time.Time{}
		log.statements = make(map[string]moveStatement)
	}
	horizon := readStart.Add(-moveStatementRetention)
	since := log.next
	if since.IsZero() {
		since = boot
	}
	since = maxTime(since, horizon)
	read, err := readMoveStatements(ctx, client, since, boot)
	if err != nil {
		return nil, err
	}
	for _, statement := range read {
		log.statements[statement.queryID] = statement
	}
	for id, statement := range log.statements {
		if statement.logged.Before(horizon) {
			delete(log.statements, id)
		}
	}
	log.next = readStart.Add(-moveStatementOverlap)

	out := make([]moveStatement, 0, len(log.statements))
	for _, statement := range log.statements {
		out = append(out, statement)
	}
	slices.SortFunc(out, func(a, b moveStatement) int {
		if c := b.start.Compare(a.start); c != 0 {
			return c
		}
		return strings.Compare(a.queryID, b.queryID)
	})
	return out, nil
}

func readMoveStatements(ctx context.Context, client chclient.Client, since time.Time, boot time.Time) ([]moveStatement, error) {
	rows, err := client.DB.QueryContext(ctx, moveStatementsQuery, dateTime64MicrosParam(since), dateTime64MicrosParam(boot))
	if err != nil {
		return nil, fmt.Errorf("read system.query_log for move statements: %w", err)
	}
	defer rows.Close()

	var out []moveStatement
	for rows.Next() {
		var statement moveStatement
		if scanErr := rows.Scan(&statement.queryID, &statement.logComment, &statement.query, &statement.start, &statement.logged); scanErr != nil {
			return nil, fmt.Errorf("read system.query_log for move statements: %w", scanErr)
		}
		statement.lowerQuery = strings.ToLower(statement.query)
		out = append(out, statement)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		return nil, fmt.Errorf("read system.query_log for move statements: %w", rowsErr)
	}
	return out, nil
}

// names reports whether the statement's text names the table, as
// positionCaseInsensitive(query, table) > 0 did.
func (s moveStatement) names(table string) bool {
	return strings.Contains(s.lowerQuery, strings.ToLower(table))
}

// classifyRecentMoveStatements looks for MOVE statements on the table that
// query_log logged since the table's last scan, less the overlap, newest
// first. Logging time, not start time, decides: a foreign MOVE that started
// just before a scan and was logged after it must still be seen. Statements
// that started before the boot reference are history, not live overlap
// (moveStatements never returns them): a predecessor's finished moves (or
// the fixture's own seeding) must never wedge the controller into a
// permanent pause. A predecessor's still-running moves are caught by the
// event layer (system.moves) instead, which drains naturally.
func classifyRecentMoveStatements(statements []moveStatement, table string, instanceID string, since time.Time) ForeignMoveObservation {
	loggedSince := since.Add(-moveStatementOverlap).Truncate(time.Second)
	for _, statement := range statements {
		if statement.logged.Before(loggedSince) || !statement.names(table) {
			continue
		}
		switch classifyMoveStatement(statement.queryID, statement.logComment, instanceID) {
		case moveStatementOurs:
			continue
		case moveStatementDuplicate:
			return ForeignMoveObservation{DuplicateInstance: true, Message: "another movoor instance issued ALTER MOVE on this node"}
		case moveStatementForeign:
			return ForeignMoveObservation{ForeignActivity: true, Message: "foreign ALTER MOVE activity observed on this node"}
		}
	}
	return ForeignMoveObservation{}
}

// movedPartitions returns the partition IDs this instance's own MOVE
// statements on the table named. Each statement is held from its start, at
// or after boot, until the retention after it was logged, so a move that
// ran for hours still exempts the MovePart events it emitted after the
// guard's last scan. Another mover's statements exempt nothing.
func movedPartitions(statements []moveStatement, table string, instanceID string) map[string]struct{} {
	out := make(map[string]struct{})
	for _, statement := range statements {
		if !statement.names(table) || classifyMoveStatement(statement.queryID, statement.logComment, instanceID) != moveStatementOurs {
			continue
		}
		if partitionID, ok := extractMovePartitionID(statement.query); ok {
			out[partitionID] = struct{}{}
		}
	}
	return out
}

func maxTime(a time.Time, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
