package tiering

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ethpandaops/clickhouse-movoor/internal/chclient"
)

type Observer interface {
	ObserveTable(ctx context.Context, client chclient.Client, watch EffectiveWatch) (TableObservation, error)
	RefreshPartition(ctx context.Context, client chclient.Client, table TableObservation, partitionID string) (PartitionObservation, error)
}

type SQLObserver struct {
	QueryTimeout time.Duration

	evidenceMu sync.Mutex
	evidence   *partLogEvidenceCache

	readsMu sync.Mutex
	reads   *systemReadCache

	// frontierHeads holds each watched table's per-group heads as last read
	// on each node: the lower bound of the next read. The watch set and nodes
	// are fixed for an observer's lifetime, and a new layout generation
	// replaces its table's entry, so it holds one entry per node and watch.
	frontierMu    sync.Mutex
	frontierHeads map[frontierHeadKey]frontierHeadMemory

	// statementLogs holds each node's MOVE statements since boot, read
	// incrementally by the foreign-mover guard.
	statementsMu  sync.Mutex
	statementLogs map[string]*moveStatementLog
}

type TableObservation struct {
	Node              chclient.Node
	Database          string
	Table             string
	UUID              string
	Engine            string
	IsReplicated      bool
	StoragePolicy     string
	PartitionKey      string
	Layout            TableLayout
	Settings          TierSettings
	EffectiveMode     Mode
	TargetDiskFound   bool
	HotVolume         string
	Version           string
	ObservedAt        time.Time
	PartLogMinTime    *time.Time
	PartLogReadAt     time.Time
	Replica           *ReplicaObservation
	Mutations         []MutationObservation
	Partitions        []PartitionObservation
	InFlightPartNames []string
	// OwnPartitionIDs are the partitions of this node×table that movoor's
	// own legs are moving or recently moved; the guard exempts their moves.
	OwnPartitionIDs []string
	Heads           map[string]int64
	ResplitQuiet    map[string]time.Duration
	Conditions      []Condition
}

type PartitionObservation struct {
	Partition           string
	PartitionID         string
	GroupKey            string
	AgeString           string
	AgeInteger          int64
	ActiveParts         uint64
	Rows                uint64
	BytesOnDisk         uint64
	MaxModificationTime time.Time
	Disks               []DiskPart
	LatestNewPart       *time.Time
	LatestPartLogEvent  *time.Time
	Hashes              []PartHash
	// MergeInFlight reports a merge currently running in system.merges for
	// this partition — movoor's own, an orphaned leg's, or a foreign one.
	MergeInFlight bool
}

type DiskPart struct {
	Disk  string
	Parts uint64
}

type PartHash struct {
	Name string
	Hash string
	Disk string
}

type ReplicaObservation struct {
	Readonly             bool
	SessionExpired       bool
	QueueSize            uint64
	AbsoluteDelaySeconds uint64
	MergeQueue           []string
}

type MutationObservation struct {
	MutationID       string
	Command          string
	IsDone           bool
	PartsToDo        uint64
	PartsToDoNames   []string
	LatestFailedPart string
	LatestFailReason string
}

type StorageVolume struct {
	Policy     string
	Volume     string
	Priority   uint64
	Disks      []string
	MoveFactor float64
}

type ForeignMoveObservation struct {
	DuplicateInstance bool
	ForeignActivity   bool
	Message           string
	// OwnMovesActive lists the own partitions system.moves still moves.
	OwnMovesActive []string
}

// safetyObserver enumerates every optional capability the controller and
// executor probe for via anonymous interface assertions. Those assertions
// degrade gracefully so test fakes can implement subsets — but for the real
// observer, degradation means a safety rail silently no-ops (the foreign-move
// guard's fallback is "clean"). This compile-time pin turns signature drift
// in *SQLObserver into a build error instead.
type safetyObserver interface {
	Observer
	CaptureBootTime(ctx context.Context, client chclient.Client) (time.Time, error)
	SeedMovedBytesToday(ctx context.Context, client chclient.Client, watches []EffectiveWatch) (uint64, error)
	ObserveForeignMoves(ctx context.Context, client chclient.Client, table TableObservation, instanceID string, bootTime time.Time) (ForeignMoveObservation, error)
	ObserveForeignMovesSince(ctx context.Context, client chclient.Client, table TableObservation, instanceID string, bootTime time.Time, since time.Time) (ForeignMoveObservation, error)
	ProbeColdPartition(ctx context.Context, client chclient.Client, table TableObservation, partition PartitionObservation) error
	CountColdSideMerges(ctx context.Context, client chclient.Client, table TableObservation, since time.Time) (uint64, error)
	CheckTableIdentity(ctx context.Context, client chclient.Client, table TableObservation) error
	CheckMutationsClear(ctx context.Context, client chclient.Client, table TableObservation) error
	CheckOptimizeFreeSpace(ctx context.Context, client chclient.Client, table TableObservation, verdict Verdict) error
	CountInsertsSince(ctx context.Context, client chclient.Client, table TableObservation, partitionID string, since time.Time) (uint64, error)
	CountPartitionMoves(ctx context.Context, client chclient.Client, table TableObservation, partitionID string) (uint64, error)
}

var _ safetyObserver = (*SQLObserver)(nil)

func NewSQLObserver(queryTimeout time.Duration) *SQLObserver {
	return &SQLObserver{QueryTimeout: queryTimeout}
}

// sharePartLogEvidence makes every table on a node draw its part_log evidence
// from one batched read covering all watches, reused for freshFor. Without
// it each observation refreshes the evidence itself.
func (o *SQLObserver) sharePartLogEvidence(watches []EffectiveWatch, freshFor time.Duration) {
	o.evidenceMu.Lock()
	defer o.evidenceMu.Unlock()
	o.evidence = newPartLogEvidenceCache(watches, freshFor)
}

func (o *SQLObserver) partLogEvidence() *partLogEvidenceCache {
	o.evidenceMu.Lock()
	defer o.evidenceMu.Unlock()
	if o.evidence == nil {
		o.evidence = newPartLogEvidenceCache(nil, 0)
	}
	return o.evidence
}

// shareSystemReads makes every table on a node draw its system-table state
// from one batched read covering all watches, reused for freshFor. Without
// it each observation reads its own.
func (o *SQLObserver) shareSystemReads(watches []EffectiveWatch, freshFor time.Duration) {
	o.readsMu.Lock()
	defer o.readsMu.Unlock()
	o.reads = newSystemReadCache(watches, freshFor)
}

func (o *SQLObserver) systemReads() *systemReadCache {
	o.readsMu.Lock()
	defer o.readsMu.Unlock()
	if o.reads == nil {
		o.reads = newSystemReadCache(nil, 0)
	}
	return o.reads
}

// invalidateNode makes the node's next observation read its live state
// again instead of serving a shared read from before a leg changed it.
func (o *SQLObserver) invalidateNode(nodeID string) {
	o.systemReads().invalidate(nodeID)
}

func (o *SQLObserver) ObserveTable(ctx context.Context, client chclient.Client, watch EffectiveWatch) (TableObservation, error) {
	if watch.Settings == nil {
		return TableObservation{}, errors.New("watch has no tier settings")
	}
	// Shared reads come first: waiting for another table's read must not
	// eat into this observation's query timeout.
	evidence, evidenceErr := o.partLogEvidence().tableEvidence(ctx, o, client, watch.Database, watch.Table, partLogLookbackDays(*watch.Settings))
	reads, err := o.systemReads().tableReads(ctx, o, client, tableKey{database: watch.Database, table: watch.Table})
	if err != nil {
		return TableObservation{}, err
	}
	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	obs := TableObservation{
		Node:          client.Node,
		Database:      watch.Database,
		Table:         watch.Table,
		UUID:          reads.meta.uuid,
		Engine:        reads.meta.engine,
		IsReplicated:  reads.meta.replicated,
		StoragePolicy: reads.meta.storagePolicy,
		PartitionKey:  reads.meta.partitionKey,
		Settings:      watch.Settings.Clone(),
		Version:       reads.version,
		ObservedAt:    reads.observedAt,
		EffectiveMode: watch.Settings.Mode,
		Heads:         make(map[string]int64),
	}
	if obs.EffectiveMode == "" {
		obs.EffectiveMode = ModePlan
	}

	applyVersionGate(&obs)
	if engineErr := validateTieringEngine(obs.Engine); engineErr != nil {
		obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityCritical, "unsupported_engine", engineErr.Error(), obs.Node.ID, obs.Database, obs.Table, "", ""))
		return obs, nil
	}
	layout, err := ParseLayout(obs.Database, obs.Table, obs.PartitionKey, obs.Settings)
	if err != nil {
		obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityCritical, "misconfigured", err.Error(), obs.Node.ID, obs.Database, obs.Table, "", ""))
		return obs, nil
	}
	if tzErr := applyColumnTimezone(&layout, reads.columns, reads.columnsErr); tzErr != nil {
		obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityCritical, "misconfigured", tzErr.Error(), obs.Node.ID, obs.Database, obs.Table, "", ""))
		return obs, nil
	}
	obs.Layout = layout

	applyTableHealth(&obs, reads)
	if evidenceErr != nil {
		obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityWarning, "part_log_unreadable", evidenceErr.Error(), obs.Node.ID, obs.Database, obs.Table, "", ""))
	} else {
		obs.PartLogMinTime = evidence.minEvent
		obs.PartLogReadAt = evidence.readAt
	}
	partitions := rollupPartitions(obs.Layout, reads.parts)
	for i := range partitions {
		if event, ok := evidence.partitions[partitions[i].PartitionID]; ok {
			partitions[i].LatestNewPart = event.LatestNewPart
			partitions[i].LatestPartLogEvent = event.LatestAny
		}
		if _, ok := reads.merging[partitions[i].PartitionID]; ok {
			partitions[i].MergeInFlight = true
		}
	}
	obs.Partitions = partitions
	if obs.Settings.Age.Basis == AgeBasisFrontier {
		heads, unbounded, headsErr := o.collectFrontierHeads(queryCtx, client.DB, obs.Node.ID, obs.Layout, partitions)
		if unbounded != nil {
			obs.Conditions = append(obs.Conditions, *unbounded)
		}
		if headsErr != nil {
			obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityWarning, "frontier_head_query_failed", headsErr.Error(), obs.Node.ID, obs.Database, obs.Table, "", ""))
		} else {
			obs.Heads = heads
		}
	}

	return obs, nil
}

// applyTableHealth records the table's storage policy, replica health and
// unfinished mutations on obs, with a warning for each that could not be
// read, and a warning when running merges could not be read.
func applyTableHealth(obs *TableObservation, reads tableSystemReads) {
	if policyErr := applyStoragePolicy(obs, reads.volumes, reads.policiesErr); policyErr != nil {
		obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityWarning, "storage_policy_unreadable", policyErr.Error(), obs.Node.ID, obs.Database, obs.Table, "", ""))
	}
	// A replicated table whose health cannot be read keeps Replica nil, so
	// replicaGate holds its partitions. Unreplicated tables have none.
	if obs.IsReplicated {
		if reads.replicaErr != nil {
			obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityWarning, "replica_health_unreadable", reads.replicaErr.Error(), obs.Node.ID, obs.Database, obs.Table, "", ""))
		} else {
			obs.Replica = reads.replica
		}
	}
	if reads.mutationsErr != nil {
		obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityWarning, "mutations_unreadable", reads.mutationsErr.Error(), obs.Node.ID, obs.Database, obs.Table, "", ""))
	} else {
		obs.Mutations = reads.mutations
	}
	if reads.mergesErr != nil {
		obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityWarning, "merges_unreadable", reads.mergesErr.Error(), obs.Node.ID, obs.Database, obs.Table, "", ""))
	}
}

func (o *SQLObserver) CaptureBootTime(ctx context.Context, client chclient.Client) (time.Time, error) {
	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	var boot time.Time
	if err := client.DB.QueryRowContext(queryCtx, "SELECT now64(6)").Scan(&boot); err != nil {
		return time.Time{}, fmt.Errorf("capture ClickHouse boot reference: %w", err)
	}
	return boot, nil
}

func (o *SQLObserver) SeedMovedBytesToday(ctx context.Context, client chclient.Client, watches []EffectiveWatch) (uint64, error) {
	pairs := make([]string, 0, len(watches))
	args := make([]any, 0, len(watches)*2)
	for _, watch := range watches {
		if watch.Settings == nil {
			continue
		}
		pairs = append(pairs, "(?, ?)")
		args = append(args, watch.Database, watch.Table)
	}
	if len(pairs) == 0 {
		return 0, nil
	}

	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	// One batched query: per-watch round-trips do not fit inside a single
	// queryTimeout once the watch count grows.
	var total uint64
	if err := client.DB.QueryRowContext(queryCtx, fmt.Sprintf(`
		SELECT coalesce(sum(size_in_bytes), 0)
		FROM system.part_log
		WHERE event_type = 'MovePart'
			AND event_date = today()
			AND (database, table) IN (%s)
	`, strings.Join(pairs, ", ")), args...).Scan(&total); err != nil {
		return 0, fmt.Errorf("seed moved bytes: %w", err)
	}
	return total, nil
}

func (o *SQLObserver) ObserveForeignMoves(ctx context.Context, client chclient.Client, table TableObservation, instanceID string, bootTime time.Time) (ForeignMoveObservation, error) {
	return o.ObserveForeignMovesSince(ctx, client, table, instanceID, bootTime, bootTime)
}

func (o *SQLObserver) ObserveForeignMovesSince(ctx context.Context, client chclient.Client, table TableObservation, instanceID string, bootTime time.Time, since time.Time) (ForeignMoveObservation, error) {
	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	// The server's clock bounds the next statement read: query_log stamps
	// rows with it, and movoor's clock may be skewed.
	var readStart time.Time
	if err := client.DB.QueryRowContext(queryCtx, "SELECT now64(6)").Scan(&readStart); err != nil {
		return ForeignMoveObservation{}, fmt.Errorf("read server clock before foreign-mover guard: %w", err)
	}
	if err := o.flushGuardLogs(queryCtx, client); err != nil {
		return ForeignMoveObservation{}, err
	}

	live, err := o.collectLiveMoveStatements(queryCtx, client.DB, table, instanceID, bootTime)
	if err != nil {
		return ForeignMoveObservation{}, err
	}
	if live.DuplicateInstance || live.ForeignActivity {
		return live, nil
	}
	statements, err := o.moveStatements(queryCtx, client, bootTime, readStart)
	if err != nil {
		return ForeignMoveObservation{}, err
	}
	if recent := classifyRecentMoveStatements(statements, table.Table, instanceID, since); recent.DuplicateInstance || recent.ForeignActivity {
		return recent, nil
	}
	own := makeStringSet(table.OwnPartitionIDs)
	active, err := o.collectActiveMoveEvents(queryCtx, client.DB, table, own)
	if err != nil {
		return ForeignMoveObservation{}, err
	}
	if active.ForeignActivity {
		return active, nil
	}
	for partitionID := range movedPartitions(statements, table.Table, instanceID) {
		own[partitionID] = struct{}{}
	}
	anonymous, err := o.collectAnonymousMovePartEventsSince(queryCtx, client.DB, table, own, since)
	if err != nil {
		return ForeignMoveObservation{}, err
	}
	anonymous.OwnMovesActive = active.OwnMovesActive
	return anonymous, nil
}

func (o *SQLObserver) CheckTableIdentity(ctx context.Context, client chclient.Client, table TableObservation) error {
	if table.UUID == "" && table.Layout.Generation == "" {
		return nil
	}
	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	var uuid string
	var partitionKey string
	if err := client.DB.QueryRowContext(queryCtx, `
		SELECT uuid, partition_key
		FROM system.tables
		WHERE database = ? AND name = ?
		LIMIT 1
	`, table.Database, table.Table).Scan(&uuid, &partitionKey); err != nil {
		return fmt.Errorf("check table identity for %s.%s: %w", table.Database, table.Table, err)
	}
	if table.UUID != "" && uuid != table.UUID {
		return fmt.Errorf("table identity changed for %s.%s: uuid was %s, now %s", table.Database, table.Table, table.UUID, uuid)
	}
	if table.Layout.Generation != "" {
		currentGeneration := strings.TrimSpace(partitionKey) + "|" + string(table.Settings.Age.Basis)
		if currentGeneration != table.Layout.Generation {
			return fmt.Errorf("table layout changed for %s.%s: generation was %q, now %q", table.Database, table.Table, table.Layout.Generation, currentGeneration)
		}
	}
	return nil
}

func (o *SQLObserver) CheckMutationsClear(ctx context.Context, client chclient.Client, table TableObservation) error {
	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	mutations, err := o.collectMutations(queryCtx, client.DB, table.Database, table.Table)
	if err != nil {
		return fmt.Errorf("re-check mutations for %s.%s: %w", table.Database, table.Table, err)
	}
	for _, mutation := range mutations {
		if mutation.PartsToDo == 0 {
			continue
		}
		message := mutation.MutationID
		if mutation.LatestFailReason != "" {
			message += ": " + mutation.LatestFailReason
		}
		return fmt.Errorf("unfinished mutation blocks move for %s.%s: %s", table.Database, table.Table, message)
	}
	return nil
}

// CountInsertsSince returns how many NewPart insert events landed for the
// partition after `since`. The executor uses it as the only live re-check
// during an attempt: fresh inserts mean the partition genuinely unsealed and
// the attempt must abort. Our own OPTIMIZE/MOVE emit MergeParts/MovePart
// events, never NewPart, so this never trips on the attempt's own work.
func (o *SQLObserver) CountInsertsSince(ctx context.Context, client chclient.Client, table TableObservation, partitionID string, since time.Time) (uint64, error) {
	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	var count uint64
	if err := client.DB.QueryRowContext(queryCtx, sinceParamPrefix+`
		SELECT count()
		FROM system.part_log
		WHERE `+partLogSinceBound+`
			AND database = ?
			AND table = ?
			AND partition_id = ?
			AND event_type = 'NewPart'
			AND event_time_microseconds > since
	`, dateTime64MicrosParam(since), table.Database, table.Table, partitionID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count fresh inserts for %s.%s partition %s: %w", table.Database, table.Table, partitionID, err)
	}
	return count, nil
}

// CountPartitionMoves returns how many of the partition's parts
// system.moves is moving now. Moves run async, so an attempt that failed can
// leave parts moving; a MOVE re-issued while they do fails with
// PART_IS_TEMPORARILY_LOCKED.
func (o *SQLObserver) CountPartitionMoves(ctx context.Context, client chclient.Client, table TableObservation, partitionID string) (uint64, error) {
	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	var count uint64
	if err := client.DB.QueryRowContext(queryCtx, `
		SELECT count()
		FROM system.moves
		WHERE database = ? AND table = ? AND startsWith(part_name, concat(?, '_'))
	`, table.Database, table.Table, partitionID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count running moves for %s.%s partition %s: %w", table.Database, table.Table, partitionID, err)
	}
	return count, nil
}

// CheckOptimizeFreeSpace verifies the disks holding the partition have
// roughly 2× its bytes free before an OPTIMIZE FINAL — merge selection
// silently no-ops without it. The optimize leg only runs once all parts sit
// on one side, so summing free space over the part-holding disks is correct
// for hot- and cold-side merges alike (remote disks that report effectively
// unlimited free space naturally no-op this check).
// Applicability gating (skipOptimize, part count, size cap) lives in the
// classifier; this is purely the space pre-flight.
func (o *SQLObserver) CheckOptimizeFreeSpace(ctx context.Context, client chclient.Client, table TableObservation, verdict Verdict) error {
	free, err := o.collectDiskFreeSpace(ctx, client.DB)
	if err != nil {
		return fmt.Errorf("check free space before optimize for %s.%s: %w", table.Database, table.Table, err)
	}
	var available uint64
	for _, disk := range verdict.Disks {
		available += free[disk.Disk]
	}
	required := saturatingDouble(verdict.BytesOnDisk)
	if available < required {
		return fmt.Errorf("not enough free space before optimize for %s.%s partition %s: need %d bytes, have %d", table.Database, table.Table, verdict.PartitionID, required, available)
	}
	return nil
}

func (o *SQLObserver) CountColdSideMerges(ctx context.Context, client chclient.Client, table TableObservation, since time.Time) (uint64, error) {
	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	// event_date leads part_log's sorting key, so it is what skips the days
	// before `since`; the day before since's UTC date covers any server
	// timezone.
	var count uint64
	if err := client.DB.QueryRowContext(queryCtx, `
		SELECT count()
		FROM system.part_log
		WHERE event_date >= toDate(?)
			AND event_time > ?
			AND database = ?
			AND table = ?
			AND event_type = 'MergeParts'
			AND disk_name = ?
	`, since.UTC().AddDate(0, 0, -1).Format(time.DateOnly), since, table.Database, table.Table, table.Settings.TargetDisk).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func (o *SQLObserver) ProbeColdPartition(ctx context.Context, client chclient.Client, table TableObservation, partition PartitionObservation) error {
	partNames := make([]string, 0, len(partition.Hashes))
	for _, part := range partition.Hashes {
		if part.Disk == table.Settings.TargetDisk {
			partNames = append(partNames, part.Name)
		}
	}
	if len(partNames) == 0 {
		return nil
	}

	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	var column string
	if err := client.DB.QueryRowContext(queryCtx, `
		SELECT name
		FROM system.columns
		WHERE database = ? AND table = ?
		ORDER BY if(default_kind = '', 0, 1), position
		LIMIT 1
	`, table.Database, table.Table).Scan(&column); err != nil {
		return fmt.Errorf("select column for cold read probe: %w", err)
	}
	query := "SELECT toString(" + QuoteIdent(column) + ") FROM " + QuoteQualified(table.Database, table.Table) +
		" WHERE _part = ? LIMIT 1 SETTINGS enable_filesystem_cache = 0"
	for _, partName := range partNames {
		var value string
		if err := client.DB.QueryRowContext(queryCtx, query, partName).Scan(&value); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			return fmt.Errorf("cold read probe failed for part %s: %w", partName, err)
		}
		return nil
	}
	return nil
}

func (o *SQLObserver) collectDiskFreeSpace(ctx context.Context, db *sql.DB) (map[string]uint64, error) {
	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	rows, err := db.QueryContext(queryCtx, `
		SELECT name, free_space
		FROM system.disks
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]uint64)
	for rows.Next() {
		var name string
		var free uint64
		if scanErr := rows.Scan(&name, &free); scanErr != nil {
			return nil, scanErr
		}
		out[name] = free
	}
	return out, rows.Err()
}

func saturatingDouble(value uint64) uint64 {
	if value > ^uint64(0)/2 {
		return ^uint64(0)
	}
	return value * 2
}

// flushGuardLogs flushes the two log tables the guard reads, scoped (not a
// full SYSTEM FLUSH LOGS), on every guard run. A small partition's MovePart
// row is queued before its statement's QueryFinish row, so another run's
// flush can land between the two: a run that skipped its own flush after it
// saw movoor's own move in part_log with no statement in query_log, and
// paused tiering.
func (o *SQLObserver) flushGuardLogs(ctx context.Context, client chclient.Client) error {
	if _, err := client.DB.ExecContext(ctx, "SYSTEM FLUSH LOGS query_log, part_log"); err != nil {
		return fmt.Errorf("flush query logs before foreign-mover guard: %w", err)
	}
	return nil
}

// collectLiveMoveStatements matches only query_kind='Alter' — the guard's
// own surveillance SELECTs contain the literal 'MOVE PARTITION' in their
// WHERE clauses and would otherwise be detected as foreign movers.
//
// Like the query_log read, it counts only statements that started at or
// after the boot reference. A statement a previous movoor process started is
// history even while ClickHouse still runs it: its parts still moving are
// caught by the system.moves layer as foreign activity, which clears when
// they drain, where a duplicate-instance verdict would pause for good.
func (o *SQLObserver) collectLiveMoveStatements(ctx context.Context, db *sql.DB, table TableObservation, instanceID string, bootTime time.Time) (ForeignMoveObservation, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT
			query_id,
			if(mapContains(Settings, 'log_comment'), Settings['log_comment'], '') AS log_comment,
			query
		FROM system.processes
		WHERE query_kind = 'Alter'
			AND positionCaseInsensitive(query, 'MOVE PARTITION') > 0
			AND positionCaseInsensitive(query, ?) > 0
			AND now64(6) - toIntervalMicrosecond(toUInt64(elapsed * 1000000)) >= toDateTime64(?, 6)
	`, table.Table, dateTime64MicrosParam(bootTime))
	if err != nil {
		return ForeignMoveObservation{}, fmt.Errorf("read system.processes for foreign moves: %w", err)
	}
	defer rows.Close()

	return classifyMoveStatementRows(rows, instanceID)
}

// collectActiveMoveEvents flags a part in system.moves that movoor is not
// moving: neither an in-flight leg's part nor a part of one of the table's
// own partitions. It reports which own partitions are still moving, so a
// leg that ended while ClickHouse still moves its parts stays exempt until
// they drain.
func (o *SQLObserver) collectActiveMoveEvents(ctx context.Context, db *sql.DB, table TableObservation, own map[string]struct{}) (ForeignMoveObservation, error) {
	allowed := makeStringSet(table.InFlightPartNames)
	moving := make(map[string]struct{})
	rows, err := db.QueryContext(ctx, `
		SELECT part_name, target_disk_name
		FROM system.moves
		WHERE database = ? AND table = ?
	`, table.Database, table.Table)
	if err != nil {
		return ForeignMoveObservation{}, fmt.Errorf("read system.moves for active move events: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var partName string
		var targetDisk string
		if scanErr := rows.Scan(&partName, &targetDisk); scanErr != nil {
			return ForeignMoveObservation{}, scanErr
		}
		if partitionID, ok := partNamePartitionID(partName); ok {
			if _, isOwn := own[partitionID]; isOwn {
				moving[partitionID] = struct{}{}
				continue
			}
		}
		if _, ok := allowed[partName]; ok {
			continue
		}
		return ForeignMoveObservation{ForeignActivity: true, Message: fmt.Sprintf("anonymous active move of part %s to disk %s", partName, targetDisk)}, nil
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		return ForeignMoveObservation{}, rowsErr
	}
	return ForeignMoveObservation{OwnMovesActive: slices.Sorted(maps.Keys(moving))}, nil
}

// partNamePartitionID returns the partition ID a MergeTree part name starts
// with: <partition_id>_<min_block>_<max_block>_<level>[_<mutation>].
// Partition IDs are numbers, dates, hex hashes or '-'-joined numbers, so
// they hold no '_'.
func partNamePartitionID(partName string) (string, bool) {
	partitionID, _, ok := strings.Cut(partName, "_")
	return partitionID, ok && partitionID != ""
}

// dateTime64MicrosParam renders a timestamp at full microsecond precision for
// comparison against DateTime64(6) columns via toDateTime64(?, 6). Binding a
// time.Time directly truncates to whole seconds, which let events from the
// same second as the cutoff leak across it (observed: a predecessor's final
// MOVE, 66ms before boot, classified as a live duplicate instance — a
// permanent hard pause). Every *_microseconds predicate must use this; a
// source-scan test enforces it.
func dateTime64MicrosParam(value time.Time) string {
	return value.UTC().Format("2006-01-02 15:04:05.000000")
}

// sinceParamPrefix binds a query's first parameter, rendered by
// dateTime64MicrosParam, as `since`.
const sinceParamPrefix = `
		WITH toDateTime64(?, 6) AS since`

// partLogSinceBound bounds a system.part_log read at `since` by the table's
// sorting key, (event_date, event_time). A bound on event_time_microseconds
// alone skips nothing on production, where it selected all 130,056 marks of
// part_log on every guard run; this bound selects a few hundred. toDateTime
// rounds down, so it drops nothing the microsecond predicate keeps.
const partLogSinceBound = `event_date >= toDate(since) AND event_time >= toDateTime(since)`

// collectAnonymousMovePartEventsSince flags a MovePart event at or after
// eventSince whose partition is not one of movoor's own (a recent leg's, or
// one movoor's own MOVE statements name) and whose part movoor is not
// moving.
func (o *SQLObserver) collectAnonymousMovePartEventsSince(ctx context.Context, db *sql.DB, table TableObservation, ownPartitions map[string]struct{}, eventSince time.Time) (ForeignMoveObservation, error) {
	rows, err := db.QueryContext(ctx, sinceParamPrefix+`
		SELECT partition_id, part_name
		FROM system.part_log
		WHERE `+partLogSinceBound+`
			AND database = ?
			AND table = ?
			AND event_type = 'MovePart'
			AND event_time_microseconds >= since
		ORDER BY event_time_microseconds DESC
		LIMIT 20
	`, dateTime64MicrosParam(eventSince), table.Database, table.Table)
	if err != nil {
		return ForeignMoveObservation{}, fmt.Errorf("read system.part_log for anonymous move events: %w", err)
	}
	defer rows.Close()

	// A move still in flight has MovePart rows before query_log has any row
	// for its statement.
	inFlight := makeStringSet(table.InFlightPartNames)
	for rows.Next() {
		var partitionID string
		var partName string
		if scanErr := rows.Scan(&partitionID, &partName); scanErr != nil {
			return ForeignMoveObservation{}, scanErr
		}
		if _, ok := ownPartitions[partitionID]; ok {
			continue
		}
		if _, ok := inFlight[partName]; ok {
			continue
		}
		return ForeignMoveObservation{ForeignActivity: true, Message: fmt.Sprintf("anonymous MovePart event for partition %s part %s", partitionID, partName)}, nil
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		return ForeignMoveObservation{}, rowsErr
	}
	return ForeignMoveObservation{}, nil
}

func classifyMoveStatementRows(rows *sql.Rows, instanceID string) (ForeignMoveObservation, error) {
	for rows.Next() {
		var queryID string
		var logComment string
		var query string
		if err := rows.Scan(&queryID, &logComment, &query); err != nil {
			return ForeignMoveObservation{}, err
		}
		if observation, found := moveStatementObservation(queryID, logComment, instanceID, "running"); found {
			return observation, nil
		}
	}
	if err := rows.Err(); err != nil {
		return ForeignMoveObservation{}, err
	}
	return ForeignMoveObservation{}, nil
}

// moveStatementObservation reports a MOVE statement that is not this
// instance's, naming it so the pause says which statement caused it.
func moveStatementObservation(queryID string, logComment string, instanceID string, source string) (ForeignMoveObservation, bool) {
	switch classifyMoveStatement(queryID, logComment, instanceID) {
	case moveStatementDuplicate:
		return ForeignMoveObservation{DuplicateInstance: true, Message: fmt.Sprintf("another movoor instance issued ALTER MOVE on this node (%s statement query_id=%q log_comment=%q)", source, queryID, logComment)}, true
	case moveStatementForeign:
		return ForeignMoveObservation{ForeignActivity: true, Message: fmt.Sprintf("foreign ALTER MOVE activity observed on this node (%s statement query_id=%q log_comment=%q)", source, queryID, logComment)}, true
	case moveStatementOurs:
	}
	return ForeignMoveObservation{}, false
}

type moveStatementClass int

const (
	moveStatementOurs moveStatementClass = iota
	moveStatementDuplicate
	moveStatementForeign
)

func classifyMoveStatement(queryID string, logComment string, instanceID string) moveStatementClass {
	comment := strings.TrimSpace(logComment)
	queryIsMovoor := strings.HasPrefix(queryID, "movoor-")
	commentIsMovoor := strings.HasPrefix(comment, "movoor:")
	if !queryIsMovoor && !commentIsMovoor {
		return moveStatementForeign
	}
	// statementContext builds query IDs as movoor-<attempt ID>, and the
	// attempt ID starts with the instance ID, sanitized: production's
	// movoor-0.0.10-1 appears as movoor-0_0_10-1.
	if comment == "movoor:"+instanceID || strings.HasPrefix(queryID, "movoor-"+sanitizeQueryID(instanceID)+"-") {
		return moveStatementOurs
	}
	return moveStatementDuplicate
}

func extractMovePartitionID(query string) (string, bool) {
	idx := strings.Index(strings.ToLower(query), "partition id")
	if idx < 0 {
		return "", false
	}
	tail := strings.TrimSpace(query[idx+len("partition id"):])
	if !strings.HasPrefix(tail, "'") {
		return "", false
	}
	value, err := readSQLString(tail)
	if err != nil {
		return "", false
	}
	return value, true
}

func readSQLString(raw string) (string, error) {
	var b strings.Builder
	for i := 1; i < len(raw); i++ {
		ch := raw[i]
		switch ch {
		case '\'':
			if i+1 < len(raw) && raw[i+1] == '\'' {
				b.WriteByte('\'')
				i++
				continue
			}
			return b.String(), nil
		case '\\':
			if i+1 < len(raw) {
				i++
				b.WriteByte(raw[i])
				continue
			}
			b.WriteByte(ch)
		default:
			b.WriteByte(ch)
		}
	}
	return "", fmt.Errorf("SQL string %q is unterminated", raw)
}

func makeStringSet(values []string) map[string]struct{} {
	out := make(map[string]struct{}, len(values))
	for _, value := range values {
		out[value] = struct{}{}
	}
	return out
}

func (o *SQLObserver) RefreshPartition(ctx context.Context, client chclient.Client, table TableObservation, partitionID string) (PartitionObservation, error) {
	queryCtx, cancel := o.queryContext(ctx)
	defer cancel()

	parts, err := o.collectPartitionRollup(queryCtx, client.DB, table)
	if err != nil {
		return PartitionObservation{}, err
	}
	for _, part := range parts {
		if part.PartitionID == partitionID {
			return part, nil
		}
	}
	return PartitionObservation{}, sql.ErrNoRows
}

// applyColumnTimezone takes a partitionTime layout's timezone from its age
// column's type when the settings name none.
func applyColumnTimezone(layout *TableLayout, columns map[string]string, columnsErr error) error {
	if layout.Basis != AgeBasisPartitionTime || layout.TimeZone != "" || layout.AgeField == "" {
		return nil
	}
	columnType, ok := columns[layout.AgeField]
	if columnsErr != nil || !ok {
		err := columnsErr
		if err == nil {
			err = sql.ErrNoRows
		}
		return fmt.Errorf("read timezone for partition column %s.%s.%s: %w", layout.Database, layout.Table, layout.AgeField, err)
	}
	layout.TimeZone = parseColumnTimezone(columnType)
	if layout.TimeZone == "" {
		return nil
	}
	if _, err := time.LoadLocation(layout.TimeZone); err != nil {
		return fmt.Errorf("partition column %s.%s.%s uses unsupported timezone %q: %w", layout.Database, layout.Table, layout.AgeField, layout.TimeZone, err)
	}
	return nil
}

func parseColumnTimezone(columnType string) string {
	start := strings.Index(columnType, "'")
	if start < 0 {
		return ""
	}
	value, tail, err := readQuotedTupleString(columnType[start:])
	if err != nil || !strings.Contains(strings.TrimSpace(tail), ")") {
		return ""
	}
	return value
}

// applyVersionGate checks the server against the ClickHouse version the
// executor is validated on: 26.3.x, what production runs and the
// dev/clickhouse-2s2r fixture pins. Another major downgrades enforce to plan;
// another minor only warns.
func applyVersionGate(obs *TableObservation) {
	major, minor, ok := clickHouseMajorMinor(obs.Version)
	if !ok {
		obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityWarning, "clickhouse_version_unknown", "ClickHouse version could not be parsed; enforce remains allowed but this version is outside the validated corpus", obs.Node.ID, obs.Database, obs.Table, "", ""))
		return
	}
	if major != 26 {
		if obs.EffectiveMode == ModeEnforce {
			obs.EffectiveMode = ModePlan
		}
		obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityWarning, "clickhouse_major_unvalidated", "ClickHouse major version is outside the validated 26.3.x executor corpus; enforce is downgraded to plan", obs.Node.ID, obs.Database, obs.Table, "", ""))
		return
	}
	if minor != 3 {
		obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityWarning, "clickhouse_minor_unvalidated", "ClickHouse minor version differs from the validated 26.3.x executor corpus", obs.Node.ID, obs.Database, obs.Table, "", ""))
	}
}

func validateTieringEngine(engine string) error {
	if !strings.Contains(engine, "MergeTree") {
		return fmt.Errorf("engine %q is not a supported local MergeTree-family engine", engine)
	}
	return nil
}

func clickHouseMajorMinor(version string) (int, int, bool) {
	parts := strings.Split(version, ".")
	if len(parts) < 2 {
		return 0, 0, false
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, 0, false
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, 0, false
	}
	return major, minor, true
}

// applyStoragePolicy checks the table's storage policy, its volumes in
// priority order, for the target disk and the hot volume.
func applyStoragePolicy(obs *TableObservation, volumes []StorageVolume, policiesErr error) error {
	if policiesErr != nil {
		return policiesErr
	}
	if len(volumes) == 0 {
		return fmt.Errorf("storage policy %q was not observed", obs.StoragePolicy)
	}

	// The volume just before the target's in priority order is the hot one.
	var beforeTarget string
	for _, volume := range volumes {
		if slices.Contains(volume.Disks, obs.Settings.TargetDisk) {
			obs.TargetDiskFound = true
			break
		}
		beforeTarget = volume.Volume
	}
	if !obs.TargetDiskFound {
		obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityCritical, "target_disk_missing", "target disk is not present in the table storage policy", obs.Node.ID, obs.Database, obs.Table, "", ""))
	}
	if obs.Settings.HotVolume != "" {
		// A typo'd hotVolume must surface at observation time as a critical
		// condition, not hours later when the first hot-ward ALTER fails.
		obs.HotVolume = obs.Settings.HotVolume
		if !slices.ContainsFunc(volumes, func(v StorageVolume) bool { return v.Volume == obs.Settings.HotVolume }) {
			obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityCritical, "hot_volume_missing", fmt.Sprintf("configured hotVolume %q is not present in storage policy %q", obs.Settings.HotVolume, obs.StoragePolicy), obs.Node.ID, obs.Database, obs.Table, "", ""))
		}
	} else if obs.TargetDiskFound {
		obs.HotVolume = beforeTarget
	}
	for _, volume := range volumes {
		if volume.Volume == obs.HotVolume && volume.MoveFactor > 0 {
			obs.Conditions = append(obs.Conditions, NewCondition(ConditionSeverityWarning, "hot_volume_move_factor", "hot volume move_factor is greater than zero", obs.Node.ID, obs.Database, obs.Table, "", ""))
		}
	}
	return nil
}

// frontierHeadKey names one table's frontier heads as one node last read them.
type frontierHeadKey struct {
	node     string
	database string
	table    string
}

// frontierHeadMemory holds heads by partition group key, valid only for the
// layout generation they were read under.
type frontierHeadMemory struct {
	generation string
	heads      map[string]int64
}

// frontierHeadBranches caps the bounds one head query carries. Bound values
// are inlined into the query text, and ClickHouse rejects text over
// max_query_size (256 KiB by default): a table with ~900 groups would fail
// every cycle in one query.
const frontierHeadBranches = 100

type frontierHeadRow struct {
	partitionID string
	groupKey    string
	head        int64
}

// collectFrontierHeads returns max(age field) per group, keyed by the
// toString/'\x00' group expression decide matches partitions against.
//
// A group's head lies in its newest bucket (intDiv is monotonic), so each
// group reads only its newest partition, and only rows at or above the head
// this node read last cycle: a few granules instead of the whole table. A
// group that read finds nothing (its head went backwards after a drop or a
// delete) is read again across all its partitions. A partition value the
// layout cannot parse falls back to reading the whole table, reported by
// the returned warning condition.
func (o *SQLObserver) collectFrontierHeads(ctx context.Context, db *sql.DB, nodeID string, layout TableLayout, partitions []PartitionObservation) (map[string]int64, *Condition, error) {
	heads := make(map[string]int64)
	groups, groupOf, unparsed, parseErr := frontierGroups(layout, partitions)
	if parseErr != nil {
		condition := NewCondition(ConditionSeverityWarning, "frontier_head_unbounded",
			fmt.Sprintf("frontier heads read the whole table: partition %s does not parse against the layout: %v", unparsed.Partition, parseErr),
			nodeID, layout.Database, layout.Table, unparsed.Partition, unparsed.PartitionID)
		rows, err := queryFrontierHeads(ctx, db, layout, nil, nil)
		if err != nil {
			return nil, &condition, err
		}
		mergeFrontierHeads(heads, nil, nil, rows)
		return heads, &condition, nil
	}

	key := frontierHeadKey{node: nodeID, database: layout.Database, table: layout.Table}
	last := o.lastFrontierHeads(key, layout.Generation)
	found := make(map[string]int64, len(groups))
	bounds := make([]string, 0, len(groups))
	args := make([][]any, 0, len(groups))
	for _, literal := range slices.Sorted(maps.Keys(groups)) {
		bound := "_partition_id = ?"
		boundArgs := []any{groups[literal].newest}
		if head, ok := last[literal]; ok {
			bound += " AND " + QuoteIdent(layout.AgeField) + " >= ?"
			boundArgs = append(boundArgs, head)
		}
		bounds = append(bounds, bound)
		args = append(args, boundArgs)
	}
	for start := 0; start < len(bounds); start += frontierHeadBranches {
		end := min(start+frontierHeadBranches, len(bounds))
		rows, err := queryFrontierHeads(ctx, db, layout, bounds[start:end], slices.Concat(args[start:end]...))
		if err != nil {
			return nil, nil, err
		}
		mergeFrontierHeads(heads, found, groupOf, rows)
	}
	var missing []any
	for _, literal := range slices.Sorted(maps.Keys(groups)) {
		if _, ok := found[literal]; !ok {
			missing = append(missing, groups[literal].partitionIDs...)
		}
	}
	for chunk := range slices.Chunk(missing, frontierHeadBranches) {
		bound := "_partition_id IN (" + strings.TrimSuffix(strings.Repeat("?, ", len(chunk)), ", ") + ")"
		rows, err := queryFrontierHeads(ctx, db, layout, []string{bound}, chunk)
		if err != nil {
			return nil, nil, err
		}
		mergeFrontierHeads(heads, found, groupOf, rows)
	}
	o.storeFrontierHeads(key, frontierHeadMemory{generation: layout.Generation, heads: found})
	return heads, nil, nil
}

type frontierGroup struct {
	newest       string
	newestBucket int64
	partitionIDs []any
}

// frontierGroups groups the partitions holding rows by partition group key,
// and maps each partition ID to its group. It stops at the first partition
// value that does not parse, returning that partition and the parse error.
func frontierGroups(layout TableLayout, partitions []PartitionObservation) (map[string]*frontierGroup, map[string]string, *PartitionObservation, error) {
	groups := make(map[string]*frontierGroup)
	groupOf := make(map[string]string)
	for i, partition := range partitions {
		if partition.Rows == 0 {
			continue
		}
		parsed, err := layout.ParsePartition(partition.Partition)
		if err != nil {
			return nil, nil, &partitions[i], err
		}
		g, ok := groups[parsed.GroupKey]
		if !ok {
			g = &frontierGroup{newest: partition.PartitionID, newestBucket: parsed.AgeInteger}
			groups[parsed.GroupKey] = g
		} else if parsed.AgeInteger > g.newestBucket {
			g.newest, g.newestBucket = partition.PartitionID, parsed.AgeInteger
		}
		g.partitionIDs = append(g.partitionIDs, partition.PartitionID)
		groupOf[partition.PartitionID] = parsed.GroupKey
	}
	return groups, groupOf, nil, nil
}

// mergeFrontierHeads keeps the highest head per group key in heads and, when
// found is set, per partition group key in found.
func mergeFrontierHeads(heads map[string]int64, found map[string]int64, groupOf map[string]string, rows []frontierHeadRow) {
	for _, row := range rows {
		if head, ok := heads[row.groupKey]; !ok || row.head > head {
			heads[row.groupKey] = row.head
		}
		if found == nil {
			continue
		}
		literal := groupOf[row.partitionID]
		if head, ok := found[literal]; !ok || row.head > head {
			found[literal] = row.head
		}
	}
}

// queryFrontierHeads reads max(age field) per partition and group, one
// UNION ALL branch per bound. No bounds reads the whole table.
func queryFrontierHeads(ctx context.Context, db *sql.DB, layout TableLayout, bounds []string, args []any) ([]frontierHeadRow, error) {
	groupExpr := "''"
	if len(layout.GroupColumns) > 0 {
		quoted := make([]string, 0, len(layout.GroupColumns))
		for _, group := range layout.GroupColumns {
			quoted = append(quoted, "toString("+QuoteIdent(group)+")")
		}
		groupExpr = strings.Join(quoted, ", '\\x00', ")
		if len(quoted) > 1 {
			groupExpr = "concat(" + groupExpr + ")"
		}
	}
	selectHeads := "SELECT _partition_id AS partition_id, " + groupExpr + " AS group_key, max(" + QuoteIdent(layout.AgeField) + ") AS head FROM " + QuoteQualified(layout.Database, layout.Table)
	//nolint:gosec // ClickHouse cannot bind identifiers; all dynamic fragments are quoted expressions and values are bound.
	query := selectHeads + " GROUP BY partition_id, group_key"
	if len(bounds) > 0 {
		branches := make([]string, 0, len(bounds))
		for _, bound := range bounds {
			branches = append(branches, selectHeads+" WHERE "+bound+" GROUP BY partition_id, group_key")
		}
		query = strings.Join(branches, " UNION ALL ")
	}
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []frontierHeadRow
	for rows.Next() {
		var row frontierHeadRow
		if scanErr := rows.Scan(&row.partitionID, &row.groupKey, &row.head); scanErr != nil {
			return nil, scanErr
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// lastFrontierHeads returns the heads this node last read for a table, or
// nil when it has none for this layout generation.
func (o *SQLObserver) lastFrontierHeads(key frontierHeadKey, generation string) map[string]int64 {
	o.frontierMu.Lock()
	defer o.frontierMu.Unlock()
	memory := o.frontierHeads[key]
	if memory.generation != generation {
		return nil
	}
	return memory.heads
}

func (o *SQLObserver) storeFrontierHeads(key frontierHeadKey, memory frontierHeadMemory) {
	o.frontierMu.Lock()
	defer o.frontierMu.Unlock()
	if o.frontierHeads == nil {
		o.frontierHeads = make(map[frontierHeadKey]frontierHeadMemory)
	}
	o.frontierHeads[key] = memory
}

func (o *SQLObserver) collectMutations(ctx context.Context, db *sql.DB, database string, table string) ([]MutationObservation, error) {
	key := tableKey{database: database, table: table}
	mutations, err := queryMutations(ctx, db, []tableKey{key})
	if err != nil {
		return nil, err
	}
	return mutations[key], nil
}

type partLogEvidence struct {
	LatestNewPart *time.Time
	LatestAny     *time.Time
}

// partLogLookbackDays bounds the evidence scan to the largest window any gate
// compares against (quiet windows, the adaptive resplit ceiling, the dead-group
// horizon) plus a margin. Events older than every gate window are equivalent
// to "quiet" for all consumers; the one behavioral edge is a table with zero
// part_log activity inside the bound, whose coverage probe reads as absent and
// seals through the documented modification-time fallback instead.
func partLogLookbackDays(settings TierSettings) int {
	lookback := max(
		settings.QuietFor.Duration,
		settings.Resplit.QuietFor.Duration,
		settings.TierFrozenAfter.Duration,
		maxResplitQuiet,
	) + 48*time.Hour
	return int(lookback/(24*time.Hour)) + 1
}

func (o *SQLObserver) collectPartitionRollup(ctx context.Context, db *sql.DB, table TableObservation) ([]PartitionObservation, error) {
	key := tableKey{database: table.Database, table: table.Table}
	parts, err := queryParts(ctx, db, []tableKey{key})
	if err != nil {
		return nil, err
	}
	return rollupPartitions(table.Layout, parts[key]), nil
}

// rollupPartitions sums a table's active parts, ordered by partition ID and
// name, into partitions in that order.
func rollupPartitions(layout TableLayout, parts []partRow) []PartitionObservation {
	byID := make(map[string]*PartitionObservation)
	order := make([]string, 0)
	for _, part := range parts {
		item, ok := byID[part.partitionID]
		if !ok {
			parsed, parseErr := layout.ParsePartition(part.partition)
			item = &PartitionObservation{
				Partition:   part.partition,
				PartitionID: part.partitionID,
			}
			if parseErr == nil {
				item.GroupKey = parsed.GroupKey
				item.AgeString = parsed.AgeString
				item.AgeInteger = parsed.AgeInteger
			}
			byID[part.partitionID] = item
			order = append(order, part.partitionID)
		}
		item.ActiveParts++
		item.Rows += part.rows
		item.BytesOnDisk += part.bytesOnDisk
		if part.modificationTime.After(item.MaxModificationTime) {
			item.MaxModificationTime = part.modificationTime
		}
		addDiskPart(item, part.disk)
		item.Hashes = append(item.Hashes, PartHash{Name: part.name, Hash: part.hash, Disk: part.disk})
	}
	out := make([]PartitionObservation, 0, len(order))
	for _, id := range order {
		item := byID[id]
		slices.SortFunc(item.Disks, func(a DiskPart, b DiskPart) int {
			return strings.Compare(a.Disk, b.Disk)
		})
		out = append(out, *item)
	}
	return out
}

func addDiskPart(item *PartitionObservation, disk string) {
	for i := range item.Disks {
		if item.Disks[i].Disk == disk {
			item.Disks[i].Parts++
			return
		}
	}
	item.Disks = append(item.Disks, DiskPart{Disk: disk, Parts: 1})
}

func (o *SQLObserver) queryContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if o.QueryTimeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, o.QueryTimeout)
}
