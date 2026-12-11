package tiering

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/ethpandaops/clickhouse-movoor/internal/chclient"
)

// systemMetadataRefresh is how long a node's table, column and storage
// policy reads serve observations. They change only with DDL or server
// configuration, and the executor re-reads the table's identity before
// every statement.
const systemMetadataRefresh = 5 * time.Minute

// systemReadCache shares the system-table reads every observation needs
// across all watched tables on a node. Each watch runs its own reconcile
// loop, so reading system.parts, system.replicas and the rest per table cost
// one query per table, node and cycle for each of them: about 10,000 an hour
// apiece on production raw. Instead one batched read per node serves every
// table: the live state (parts, replicas, replication queue, mutations,
// merges, server clock) for freshFor, and the metadata (tables, columns,
// storage policies) for systemMetadataRefresh. A finished leg invalidates its
// node's live state, so the observation that chains the next leg sees what
// the leg did.
type systemReadCache struct {
	// freshFor lets reconcilers reuse a node's last read. Zero reads on
	// every request, metadata included.
	freshFor time.Duration

	mu     sync.Mutex
	tables map[tableKey]struct{}
	gen    uint64
	nodes  map[string]*nodeSystemReads
}

type nodeSystemReads struct {
	// lock serialises reads for one node; a channel so waiters honour their
	// context.
	lock chan struct{}
	// invalidated counts invalidations; liveInvalidated is its value when
	// the held live state was read.
	invalidated atomic.Uint64

	metaGen   uint64
	metaAt    time.Time
	metaErr   error
	meta      nodeMetadata
	liveGen   uint64
	liveAt    time.Time
	liveInval uint64
	liveErr   error
	live      nodeLiveState
}

type nodeMetadata struct {
	tables      map[tableKey]tableMetadata
	columns     map[tableKey]map[string]string
	columnsErr  error
	policies    map[string][]StorageVolume
	policiesErr error
}

type tableMetadata struct {
	uuid          string
	engine        string
	storagePolicy string
	partitionKey  string
	replicated    bool
}

type nodeLiveState struct {
	observedAt    time.Time
	version       string
	replicas      map[tableKey]ReplicaObservation
	replicasErr   error
	mergeQueue    map[tableKey][]string
	mergeQueueErr error
	mutations     map[tableKey][]MutationObservation
	mutationsErr  error
	merges        map[tableKey]map[string]struct{}
	mergesErr     error
	parts         map[tableKey][]partRow
}

// partRow is one active part as system.parts reports it.
type partRow struct {
	partition        string
	partitionID      string
	name             string
	hash             string
	disk             string
	rows             uint64
	bytesOnDisk      uint64
	modificationTime time.Time
}

// tableSystemReads is one table's share of its node's reads.
type tableSystemReads struct {
	observedAt   time.Time
	version      string
	meta         tableMetadata
	columns      map[string]string
	columnsErr   error
	volumes      []StorageVolume
	policiesErr  error
	replica      *ReplicaObservation
	replicaErr   error
	mutations    []MutationObservation
	mutationsErr error
	merging      map[string]struct{}
	mergesErr    error
	parts        []partRow
}

func newSystemReadCache(watches []EffectiveWatch, freshFor time.Duration) *systemReadCache {
	c := &systemReadCache{
		freshFor: freshFor,
		tables:   make(map[tableKey]struct{}),
		nodes:    make(map[string]*nodeSystemReads),
	}
	for _, watch := range watches {
		if watch.Settings != nil {
			c.track(tableKey{database: watch.Database, table: watch.Table})
		}
	}
	return c
}

// track adds a table. A new table makes every node's next request read
// again, because no read holds it. Caller holds c.mu or owns c.
func (c *systemReadCache) track(key tableKey) {
	if _, ok := c.tables[key]; ok {
		return
	}
	c.tables[key] = struct{}{}
	c.gen++
}

func (c *systemReadCache) node(nodeID string) *nodeSystemReads {
	c.mu.Lock()
	defer c.mu.Unlock()
	node, ok := c.nodes[nodeID]
	if !ok {
		node = &nodeSystemReads{lock: make(chan struct{}, 1)}
		c.nodes[nodeID] = node
	}
	return node
}

// invalidate makes the node's next request read its live state again.
func (c *systemReadCache) invalidate(nodeID string) {
	c.node(nodeID).invalidated.Add(1)
}

// tableReads returns one table's reads on one node, reading again what is
// stale. A failed read fails every table on the node until the next attempt,
// as a failed per-table read did.
func (c *systemReadCache) tableReads(ctx context.Context, o *SQLObserver, client chclient.Client, key tableKey) (tableSystemReads, error) {
	c.mu.Lock()
	c.track(key)
	c.mu.Unlock()
	node := c.node(client.Node.ID)

	select {
	case node.lock <- struct{}{}:
	case <-ctx.Done():
		return tableSystemReads{}, ctx.Err()
	}
	defer func() { <-node.lock }()

	c.mu.Lock()
	gen := c.gen
	keys := slices.SortedFunc(maps.Keys(c.tables), compareTableKeys)
	c.mu.Unlock()

	now := time.Now()
	metaStale := c.freshFor <= 0 || node.metaAt.IsZero() || node.metaGen != gen ||
		now.Sub(node.metaAt) >= systemMetadataRefresh ||
		(node.metaErr != nil && now.Sub(node.metaAt) >= c.freshFor)
	invalidated := node.invalidated.Load()
	liveStale := metaStale || node.liveAt.IsZero() || node.liveGen != gen ||
		node.liveInval != invalidated || now.Sub(node.liveAt) >= c.freshFor
	if liveStale {
		read := readNodeSystem(ctx, o, client, keys, metaStale)
		if read.err() != nil && ctx.Err() != nil {
			// The caller gave up, which says nothing about the node.
			return tableSystemReads{}, read.err()
		}
		if metaStale {
			node.meta, node.metaErr = read.meta, read.metaErr
			node.metaAt, node.metaGen = now, gen
		}
		node.live, node.liveErr = read.live, read.liveErr
		node.liveAt, node.liveGen, node.liveInval = now, gen, invalidated
	}
	return node.serve(key)
}

// nodeSystemRead is one read of a node's live state, and of its metadata
// when that was stale.
type nodeSystemRead struct {
	meta    nodeMetadata
	metaErr error
	live    nodeLiveState
	liveErr error
}

func (r nodeSystemRead) err() error {
	if r.metaErr != nil {
		return r.metaErr
	}
	return r.liveErr
}

// readNodeSystem runs the node's shared reads in their own span: they serve
// every table on the node, so their cost and failures belong to none of
// their observations.
func readNodeSystem(ctx context.Context, o *SQLObserver, client chclient.Client, keys []tableKey, withMetadata bool) (read nodeSystemRead) {
	ctx, span := tracer().Start(ctx, "tiering.system_reads", trace.WithAttributes(
		attribute.String("node", client.Node.ID),
		attribute.Int("tiering.tables", len(keys)),
		attribute.Bool("tiering.metadata", withMetadata),
	))
	defer func() {
		if err := read.err(); err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()
	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	if withMetadata {
		read.meta, read.metaErr = readNodeMetadata(queryCtx, client.DB, keys)
		if read.metaErr != nil {
			read.liveErr = read.metaErr
			return read
		}
	}
	read.live, read.liveErr = readNodeLiveState(queryCtx, client.DB, keys)
	return read
}

func readNodeMetadata(ctx context.Context, db *sql.DB, keys []tableKey) (nodeMetadata, error) {
	tables, err := queryTableMetadata(ctx, db, keys)
	if err != nil {
		return nodeMetadata{}, fmt.Errorf("read system.tables: %w", err)
	}
	meta := nodeMetadata{tables: tables}
	meta.columns, meta.columnsErr = queryColumnTypes(ctx, db, keys)
	meta.policies, meta.policiesErr = queryStoragePolicies(ctx, db)
	return meta, nil
}

func readNodeLiveState(ctx context.Context, db *sql.DB, keys []tableKey) (nodeLiveState, error) {
	var live nodeLiveState
	if err := db.QueryRowContext(ctx, "SELECT now64(6), version()").Scan(&live.observedAt, &live.version); err != nil {
		return nodeLiveState{}, fmt.Errorf("read server clock: %w", err)
	}
	live.replicas, live.replicasErr = queryReplicas(ctx, db, keys)
	live.mergeQueue, live.mergeQueueErr = queryMergeQueue(ctx, db, keys)
	live.mutations, live.mutationsErr = queryMutations(ctx, db, keys)
	live.merges, live.mergesErr = queryRunningMerges(ctx, db, keys)
	parts, err := queryParts(ctx, db, keys)
	if err != nil {
		return nodeLiveState{}, err
	}
	live.parts = parts
	return live, nil
}

func (n *nodeSystemReads) serve(key tableKey) (tableSystemReads, error) {
	if n.metaErr != nil {
		return tableSystemReads{}, n.metaErr
	}
	if n.liveErr != nil {
		return tableSystemReads{}, n.liveErr
	}
	meta, ok := n.meta.tables[key]
	if !ok {
		return tableSystemReads{}, fmt.Errorf("read system.tables for %s.%s: %w", key.database, key.table, sql.ErrNoRows)
	}
	out := tableSystemReads{
		observedAt:   n.live.observedAt,
		version:      n.live.version,
		meta:         meta,
		columns:      n.meta.columns[key],
		columnsErr:   n.meta.columnsErr,
		volumes:      n.meta.policies[meta.storagePolicy],
		policiesErr:  n.meta.policiesErr,
		mutations:    n.live.mutations[key],
		mutationsErr: n.live.mutationsErr,
		merging:      n.live.merges[key],
		mergesErr:    n.live.mergesErr,
		parts:        n.live.parts[key],
	}
	switch replica, found := n.live.replicas[key]; {
	case n.live.replicasErr != nil:
		out.replicaErr = n.live.replicasErr
	case !found:
		out.replicaErr = sql.ErrNoRows
	case n.live.mergeQueueErr != nil:
		out.replicaErr = fmt.Errorf("read replication queue: %w", n.live.mergeQueueErr)
	default:
		replica.MergeQueue = slices.Clone(n.live.mergeQueue[key])
		out.replica = &replica
	}
	return out, nil
}

func compareTableKeys(a tableKey, b tableKey) int {
	if c := strings.Compare(a.database, b.database); c != 0 {
		return c
	}
	return strings.Compare(a.table, b.table)
}

// tablePairs renders `(database, table) IN (...)` arguments for keys.
func tablePairs(keys []tableKey) (string, []any) {
	pairs := make([]string, 0, len(keys))
	args := make([]any, 0, len(keys)*2)
	for _, key := range keys {
		pairs = append(pairs, "(?, ?)")
		args = append(args, key.database, key.table)
	}
	return strings.Join(pairs, ", "), args
}

func queryTableMetadata(ctx context.Context, db *sql.DB, keys []tableKey) (map[tableKey]tableMetadata, error) {
	pairs, args := tablePairs(keys)
	//nolint:gosec // Only placeholders are interpolated; values are bound.
	rows, err := db.QueryContext(ctx, `
		SELECT
			database,
			name,
			uuid,
			engine,
			storage_policy,
			partition_key,
			startsWith(engine, 'Replicated') AS is_replicated
		FROM system.tables
		WHERE (database, name) IN (`+pairs+`)
	`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[tableKey]tableMetadata, len(keys))
	for rows.Next() {
		var key tableKey
		var meta tableMetadata
		var replicated uint8
		if scanErr := rows.Scan(&key.database, &key.table, &meta.uuid, &meta.engine, &meta.storagePolicy, &meta.partitionKey, &replicated); scanErr != nil {
			return nil, scanErr
		}
		meta.replicated = replicated == 1
		out[key] = meta
	}
	return out, rows.Err()
}

func queryColumnTypes(ctx context.Context, db *sql.DB, keys []tableKey) (map[tableKey]map[string]string, error) {
	pairs, args := tablePairs(keys)
	//nolint:gosec // Only placeholders are interpolated; values are bound.
	rows, err := db.QueryContext(ctx, `
		SELECT database, table, name, type
		FROM system.columns
		WHERE (database, table) IN (`+pairs+`)
	`, args...)
	if err != nil {
		return nil, fmt.Errorf("read system.columns: %w", err)
	}
	defer rows.Close()

	out := make(map[tableKey]map[string]string, len(keys))
	for rows.Next() {
		var key tableKey
		var name string
		var columnType string
		if scanErr := rows.Scan(&key.database, &key.table, &name, &columnType); scanErr != nil {
			return nil, fmt.Errorf("read system.columns: %w", scanErr)
		}
		if out[key] == nil {
			out[key] = make(map[string]string)
		}
		out[key][name] = columnType
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		return nil, fmt.Errorf("read system.columns: %w", rowsErr)
	}
	return out, nil
}

func queryStoragePolicies(ctx context.Context, db *sql.DB) (map[string][]StorageVolume, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT
			policy_name,
			volume_name,
			volume_priority,
			arrayStringConcat(disks, ',') AS disks_csv,
			move_factor
		FROM system.storage_policies
		ORDER BY policy_name, volume_priority
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string][]StorageVolume)
	for rows.Next() {
		var volume StorageVolume
		var disksCSV string
		if scanErr := rows.Scan(&volume.Policy, &volume.Volume, &volume.Priority, &disksCSV, &volume.MoveFactor); scanErr != nil {
			return nil, scanErr
		}
		if disksCSV != "" {
			volume.Disks = strings.Split(disksCSV, ",")
		}
		out[volume.Policy] = append(out[volume.Policy], volume)
	}
	return out, rows.Err()
}

func queryReplicas(ctx context.Context, db *sql.DB, keys []tableKey) (map[tableKey]ReplicaObservation, error) {
	pairs, args := tablePairs(keys)
	//nolint:gosec // Only placeholders are interpolated; values are bound.
	rows, err := db.QueryContext(ctx, `
		SELECT
			database,
			table,
			is_readonly,
			is_session_expired,
			queue_size,
			absolute_delay
		FROM system.replicas
		WHERE (database, table) IN (`+pairs+`)
	`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[tableKey]ReplicaObservation)
	for rows.Next() {
		var key tableKey
		var replica ReplicaObservation
		if scanErr := rows.Scan(&key.database, &key.table, &replica.Readonly, &replica.SessionExpired, &replica.QueueSize, &replica.AbsoluteDelaySeconds); scanErr != nil {
			return nil, scanErr
		}
		out[key] = replica
	}
	return out, rows.Err()
}

func queryMergeQueue(ctx context.Context, db *sql.DB, keys []tableKey) (map[tableKey][]string, error) {
	pairs, args := tablePairs(keys)
	//nolint:gosec // Only placeholders are interpolated; values are bound.
	rows, err := db.QueryContext(ctx, `
		SELECT database, table, arrayStringConcat(parts_to_merge, ',') AS parts_to_merge_csv
		FROM system.replication_queue
		WHERE (database, table) IN (`+pairs+`) AND type = 'MERGE_PARTS'
	`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	// A partial merge queue could hide the merge replicaGate looks for, so a
	// failed read counts as unreadable replica health.
	out := make(map[tableKey][]string)
	for rows.Next() {
		var key tableKey
		var partsCSV string
		if scanErr := rows.Scan(&key.database, &key.table, &partsCSV); scanErr != nil {
			return nil, scanErr
		}
		if partsCSV != "" {
			out[key] = append(out[key], strings.Split(partsCSV, ",")...)
		}
	}
	return out, rows.Err()
}

func queryMutations(ctx context.Context, db *sql.DB, keys []tableKey) (map[tableKey][]MutationObservation, error) {
	pairs, args := tablePairs(keys)
	//nolint:gosec // Only placeholders are interpolated; values are bound.
	rows, err := db.QueryContext(ctx, `
		SELECT
			database,
			table,
			mutation_id,
			command,
			is_done,
			parts_to_do,
			arrayStringConcat(parts_to_do_names, ',') AS parts_to_do_names_csv,
			coalesce(latest_failed_part, ''),
			coalesce(latest_fail_reason, '')
		FROM system.mutations
		WHERE (database, table) IN (`+pairs+`) AND is_done = 0
		ORDER BY create_time
	`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[tableKey][]MutationObservation)
	for rows.Next() {
		var key tableKey
		var mutation MutationObservation
		var partsToDoCSV string
		if scanErr := rows.Scan(
			&key.database,
			&key.table,
			&mutation.MutationID,
			&mutation.Command,
			&mutation.IsDone,
			&mutation.PartsToDo,
			&partsToDoCSV,
			&mutation.LatestFailedPart,
			&mutation.LatestFailReason,
		); scanErr != nil {
			return nil, scanErr
		}
		if partsToDoCSV != "" {
			mutation.PartsToDoNames = strings.Split(partsToDoCSV, ",")
		}
		out[key] = append(out[key], mutation)
	}
	return out, rows.Err()
}

// queryRunningMerges reports the partition IDs with a merge currently
// executing on this node. Decide holds those partitions: a MOVE of parts that
// are mid-merge is rejected by ClickHouse, and a second OPTIMIZE is at best a
// no-op — surfacing the merge keeps the plan (and its apply buttons) honest.
func queryRunningMerges(ctx context.Context, db *sql.DB, keys []tableKey) (map[tableKey]map[string]struct{}, error) {
	pairs, args := tablePairs(keys)
	//nolint:gosec // Only placeholders are interpolated; values are bound.
	rows, err := db.QueryContext(ctx, `
		SELECT DISTINCT database, table, partition_id
		FROM system.merges
		WHERE (database, table) IN (`+pairs+`)
	`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[tableKey]map[string]struct{})
	for rows.Next() {
		var key tableKey
		var partitionID string
		if scanErr := rows.Scan(&key.database, &key.table, &partitionID); scanErr != nil {
			return nil, scanErr
		}
		if out[key] == nil {
			out[key] = make(map[string]struct{})
		}
		out[key][partitionID] = struct{}{}
	}
	return out, rows.Err()
}

func queryParts(ctx context.Context, db *sql.DB, keys []tableKey) (map[tableKey][]partRow, error) {
	pairs, args := tablePairs(keys)
	//nolint:gosec // Only placeholders are interpolated; values are bound.
	rows, err := db.QueryContext(ctx, `
		SELECT
			database,
			table,
			partition,
			partition_id,
			name,
			hash_of_all_files,
			disk_name,
			rows,
			bytes_on_disk,
			modification_time
		FROM system.parts
		WHERE (database, table) IN (`+pairs+`) AND active
		ORDER BY database, table, partition_id, name
	`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[tableKey][]partRow)
	for rows.Next() {
		var key tableKey
		var part partRow
		if scanErr := rows.Scan(
			&key.database,
			&key.table,
			&part.partition,
			&part.partitionID,
			&part.name,
			&part.hash,
			&part.disk,
			&part.rows,
			&part.bytesOnDisk,
			&part.modificationTime,
		); scanErr != nil {
			return nil, scanErr
		}
		out[key] = append(out[key], part)
	}
	return out, rows.Err()
}
