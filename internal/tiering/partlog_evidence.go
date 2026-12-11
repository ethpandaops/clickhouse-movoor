package tiering

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/ethpandaops/clickhouse-movoor/internal/chclient"
)

const (
	// partLogEvidenceOverlap re-reads this much part_log before the previous
	// read on every incremental refresh. part_log rows become visible only
	// when ClickHouse flushes the log (7.5s by default), and a slow flush
	// lands rows later still. A flush that fails is not retried: 26.3 drops
	// that batch (SystemLog::flushImpl confirms it after logging the error),
	// so no row lands hours after its event_time. Every evidence aggregate is
	// a max or a min, so reading an event twice changes nothing; on 26.3 two
	// hours of part_log for 160 tables reads about 1 MiB.
	partLogEvidenceOverlap = 2 * time.Hour
	// partLogEvidenceResync rebuilds a node's evidence from the full lookback
	// window this often, so partitions and tables that no longer exist are
	// forgotten and a row that landed later than the overlap is picked up. A
	// full read scans every retained day of part_log: about 5.6s and 478 GiB
	// per host on production raw, so it runs daily rather than hourly.
	partLogEvidenceResync = 24 * time.Hour
	// partLogEvidenceResyncRetry delays the next attempt after a failed
	// resync, which falls back to an incremental read meanwhile.
	partLogEvidenceResyncRetry = 30 * time.Minute
	// partLogFlushMargin covers inserts stamped before an evidence read but
	// not yet flushed to part_log when it ran.
	partLogFlushMargin = 30 * time.Second
)

// partLogEvidenceCache shares system.part_log evidence across every watched
// table on a node. part_log is ordered by (event_date, event_time), so a
// database/table filter prunes nothing: a per-table read scans the whole
// lookback window for every watch on every cycle. Instead each node does one
// batched read for all tracked tables, the first over the full lookback and
// later ones only since the previous read, merged into per-partition maxima
// and per-day minima from which each table's evidence is served for its own
// lookback window.
type partLogEvidenceCache struct {
	// freshFor lets reconcilers reuse a node's last read instead of starting
	// their own. Zero refreshes on every request.
	freshFor time.Duration

	mu     sync.Mutex
	tables map[tableKey]int
	gen    uint64
	nodes  map[string]*nodePartLogEvidence
}

type tableKey struct {
	database string
	table    string
}

type nodePartLogEvidence struct {
	// lock serialises refreshes for one node; a channel so waiters honour
	// their context.
	lock chan struct{}

	// gen is the tracked-table generation of the last full read; attemptGen
	// that of the last attempt, so a failing node is not retried by every
	// table before its first successful read.
	gen        uint64
	attemptGen uint64
	attemptAt  time.Time
	err        error
	nextFull   time.Time
	// readAt and today are the server's clock and date when the last
	// successful read started.
	readAt     time.Time
	today      time.Time
	partitions map[tableKey]map[string]partitionEvidence
	dayMin     map[tableKey]map[time.Time]time.Time
}

// partitionEvidence keeps each maximum with its event_date, so a table with a
// shorter lookback than the read can drop maxima older than its own window.
type partitionEvidence struct {
	newPart     time.Time
	newPartDate time.Time
	anyEvent    time.Time
	anyDate     time.Time
}

// tablePartLogEvidence is one table's evidence as a per-table scan of its
// lookback window would have returned it.
type tablePartLogEvidence struct {
	partitions map[string]partLogEvidence
	minEvent   *time.Time
	readAt     time.Time
}

type partLogEvidenceRow struct {
	key       tableKey
	partition string
	date      time.Time
	newPart   time.Time
	anyEvent  time.Time
	minEvent  time.Time
}

func newPartLogEvidenceCache(watches []EffectiveWatch, freshFor time.Duration) *partLogEvidenceCache {
	c := &partLogEvidenceCache{
		freshFor: freshFor,
		tables:   make(map[tableKey]int),
		nodes:    make(map[string]*nodePartLogEvidence),
	}
	for _, watch := range watches {
		if watch.Settings != nil {
			c.track(tableKey{database: watch.Database, table: watch.Table}, partLogLookbackDays(*watch.Settings))
		}
	}
	return c
}

// track adds a table, or widens its lookback. A change makes every node's
// next refresh a full read, because the new table has no history loaded.
// Caller holds c.mu or owns c.
func (c *partLogEvidenceCache) track(key tableKey, lookbackDays int) {
	if current, ok := c.tables[key]; ok && current >= lookbackDays {
		return
	}
	c.tables[key] = lookbackDays
	c.gen++
}

// tableEvidence returns one table's evidence on one node, refreshing the
// node's shared read when it is older than freshFor. A failed refresh fails
// every table on the node until the next attempt, as a failed per-table read
// did, rather than serving evidence of unknown age.
func (c *partLogEvidenceCache) tableEvidence(ctx context.Context, o *SQLObserver, client chclient.Client, database string, table string, lookbackDays int) (tablePartLogEvidence, error) {
	key := tableKey{database: database, table: table}
	c.mu.Lock()
	c.track(key, lookbackDays)
	node, ok := c.nodes[client.Node.ID]
	if !ok {
		node = &nodePartLogEvidence{lock: make(chan struct{}, 1)}
		c.nodes[client.Node.ID] = node
	}
	c.mu.Unlock()

	select {
	case node.lock <- struct{}{}:
	case <-ctx.Done():
		return tablePartLogEvidence{}, ctx.Err()
	}
	defer func() { <-node.lock }()

	c.mu.Lock()
	gen := c.gen
	tables := maps.Clone(c.tables)
	c.mu.Unlock()

	now := time.Now()
	stale := node.attemptAt.IsZero() || now.Sub(node.attemptAt) >= c.freshFor || node.attemptGen != gen ||
		(node.err == nil && !now.Before(node.nextFull))
	if stale {
		err := node.refresh(ctx, o, client, tables, gen, now)
		if err != nil && ctx.Err() != nil {
			// The caller gave up, which says nothing about the node: an API
			// request's cancellation must not fail every reconciler on it.
			return tablePartLogEvidence{}, err
		}
		node.attemptAt = now
		node.attemptGen = gen
		node.err = err
	}
	if node.err != nil {
		return tablePartLogEvidence{}, node.err
	}
	return node.serve(key, lookbackDays), nil
}

// refresh runs the node's shared read in its own span: it serves every table
// on the node, so its cost and failures belong to none of their observations.
func (n *nodePartLogEvidence) refresh(ctx context.Context, o *SQLObserver, client chclient.Client, tables map[tableKey]int, gen uint64, now time.Time) (err error) {
	resync := n.partitions != nil && n.gen == gen && !now.Before(n.nextFull)
	full := n.partitions == nil || n.gen != gen || resync
	ctx, span := tracer().Start(ctx, "tiering.part_log_evidence", trace.WithAttributes(
		attribute.String("node", client.Node.ID),
		attribute.Int("tiering.tables", len(tables)),
	))
	defer func() {
		span.SetAttributes(attribute.Bool("tiering.full_read", full))
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()
	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()
	db := client.DB

	var serverNow time.Time
	var today time.Time
	if clockErr := db.QueryRowContext(queryCtx, "SELECT now64(6), today()").Scan(&serverNow, &today); clockErr != nil {
		return fmt.Errorf("read server clock for part_log evidence: %w", clockErr)
	}
	today = civilDate(today)
	maxDays := 0
	for _, days := range tables {
		maxDays = max(maxDays, days)
	}
	query, args := partLogEvidenceQuery(tables, full, today.AddDate(0, 0, -maxDays), n.today, n.readAt.Add(-partLogEvidenceOverlap))
	rows, err := readPartLogEvidenceRows(queryCtx, db, query, args)
	if err != nil && resync && ctx.Err() == nil {
		// The held evidence is still valid: a resync that overran (a busy
		// node, the whole window) must not black out every table, so serve
		// an incremental read and retry the resync later.
		span.RecordError(err)
		n.nextFull = now.Add(partLogEvidenceResyncRetry)
		full = false
		fallbackCtx, cancelFallback := o.queryContext(ctx)
		defer cancelFallback()
		query, args = partLogEvidenceQuery(tables, false, time.Time{}, n.today, n.readAt.Add(-partLogEvidenceOverlap))
		rows, err = readPartLogEvidenceRows(fallbackCtx, db, query, args)
	}
	if err != nil {
		return err
	}
	span.SetAttributes(attribute.Int("tiering.rows", len(rows)))

	if full {
		n.partitions = make(map[tableKey]map[string]partitionEvidence)
		n.dayMin = make(map[tableKey]map[time.Time]time.Time)
		n.nextFull = now.Add(partLogEvidenceResync)
		n.gen = gen
	}
	for _, row := range rows {
		n.merge(row)
	}
	n.readAt = serverNow
	n.today = today
	n.prune(today.AddDate(0, 0, -maxDays))
	return nil
}

// partLogEvidenceQuery builds the batched evidence read. A full read covers
// the widest lookback any tracked table needs; an incremental one covers
// events since the previous read minus the overlap. Both bound event_date and
// event_time, the leading columns of part_log's sorting key, so ClickHouse
// reads only that window.
func partLogEvidenceQuery(tables map[tableKey]int, full bool, fromDate time.Time, lastToday time.Time, since time.Time) (string, []any) {
	pairs := make([]string, 0, len(tables))
	args := make([]any, 0, 2+len(tables)*2)
	var window string
	if full {
		window = "event_date >= toDate(?)"
		args = append(args, fromDate.Format(time.DateOnly))
	} else {
		// The day before the previous read's date absorbs an overlap that
		// crosses midnight; event_time does the real bounding.
		window = "event_date >= toDate(?) AND event_time >= toDateTime(?)"
		args = append(args, lastToday.AddDate(0, 0, -1).Format(time.DateOnly), since.Unix())
	}
	for key := range tables {
		pairs = append(pairs, "(?, ?)")
		args = append(args, key.database, key.table)
	}
	return fmt.Sprintf(`
		SELECT
			database,
			table,
			partition_id,
			event_date,
			maxIf(event_time, event_type = 'NewPart') AS latest_new_part,
			max(event_time) AS latest_any,
			min(event_time) AS min_event_time
		FROM system.part_log
		WHERE %s
			AND (database, table) IN (%s)
		GROUP BY database, table, partition_id, event_date
	`, window, strings.Join(pairs, ", ")), args
}

func readPartLogEvidenceRows(ctx context.Context, db *sql.DB, query string, args []any) ([]partLogEvidenceRow, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []partLogEvidenceRow
	for rows.Next() {
		var row partLogEvidenceRow
		var newPart sql.NullTime
		var anyEvent sql.NullTime
		var minEvent sql.NullTime
		if scanErr := rows.Scan(&row.key.database, &row.key.table, &row.partition, &row.date, &newPart, &anyEvent, &minEvent); scanErr != nil {
			return nil, scanErr
		}
		row.date = civilDate(row.date)
		// maxIf returns the epoch zero when no rows match the condition — a
		// partition with merge/move events but no inserts must read as
		// "no insert evidence", not "inserted in 1970".
		if newPart.Valid && newPart.Time.Unix() > 0 {
			row.newPart = newPart.Time
		}
		if anyEvent.Valid && anyEvent.Time.Unix() > 0 {
			row.anyEvent = anyEvent.Time
		}
		if minEvent.Valid {
			row.minEvent = minEvent.Time
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func (n *nodePartLogEvidence) merge(row partLogEvidenceRow) {
	partitions, ok := n.partitions[row.key]
	if !ok {
		partitions = make(map[string]partitionEvidence)
		n.partitions[row.key] = partitions
	}
	evidence := partitions[row.partition]
	if row.newPart.After(evidence.newPart) {
		evidence.newPart = row.newPart
		evidence.newPartDate = row.date
	}
	if row.anyEvent.After(evidence.anyEvent) {
		evidence.anyEvent = row.anyEvent
		evidence.anyDate = row.date
	}
	partitions[row.partition] = evidence

	if row.minEvent.IsZero() {
		return
	}
	days, ok := n.dayMin[row.key]
	if !ok {
		days = make(map[time.Time]time.Time)
		n.dayMin[row.key] = days
	}
	if current, seen := days[row.date]; !seen || row.minEvent.Before(current) {
		days[row.date] = row.minEvent
	}
}

// prune drops evidence older than every tracked table's lookback window.
func (n *nodePartLogEvidence) prune(cutoff time.Time) {
	for key, partitions := range n.partitions {
		for id, evidence := range partitions {
			if evidence.anyDate.Before(cutoff) {
				delete(partitions, id)
			}
		}
		if len(partitions) == 0 {
			delete(n.partitions, key)
		}
	}
	for key, days := range n.dayMin {
		for date := range days {
			if date.Before(cutoff) {
				delete(days, date)
			}
		}
		if len(days) == 0 {
			delete(n.dayMin, key)
		}
	}
}

// serve returns what `event_date >= today() - lookbackDays` would have
// aggregated for the table: a maximum dated before the cutoff means the
// window holds no such event, and the coverage probe is the earliest event of
// the window's days.
func (n *nodePartLogEvidence) serve(key tableKey, lookbackDays int) tablePartLogEvidence {
	cutoff := n.today.AddDate(0, 0, -lookbackDays)
	out := tablePartLogEvidence{partitions: make(map[string]partLogEvidence), readAt: n.readAt}
	for id, evidence := range n.partitions[key] {
		if evidence.anyEvent.IsZero() || evidence.anyDate.Before(cutoff) {
			continue
		}
		served := partLogEvidence{LatestAny: new(evidence.anyEvent)}
		if !evidence.newPart.IsZero() && !evidence.newPartDate.Before(cutoff) {
			served.LatestNewPart = new(evidence.newPart)
		}
		out.partitions[id] = served
	}
	for date, minEvent := range n.dayMin[key] {
		if date.Before(cutoff) {
			continue
		}
		if out.minEvent == nil || minEvent.Before(*out.minEvent) {
			out.minEvent = new(minEvent)
		}
	}
	return out
}

// civilDate normalises a ClickHouse Date to midnight UTC so dates compare
// and key maps regardless of the location the driver decoded them in.
func civilDate(t time.Time) time.Time {
	year, month, day := t.Date()
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
}
