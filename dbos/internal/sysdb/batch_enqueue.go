package sysdb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"

	"github.com/jackc/pgx/v5"
)

// Rows per batch-enqueue statement, well under the bind-parameter limits.
const enqueueBatchChunkSize = 500

type EnqueueWorkflowsDBInput struct {
	Workflows []models.WorkflowStatus // ENQUEUED, with no deduplication ID
}

// A created_at cursor's scope: a partition key on one queue.
type batchCursorKey struct {
	queueName    string
	partitionKey string
}

type batchRow struct {
	status *models.WorkflowStatus
	keyed  bool
	key    batchCursorKey
	index  int64 // Position among its key's rows, in batch order
}

// EnqueueWorkflows inserts ENQUEUED workflows in one transaction, skipping existing IDs,
// and returns the IDs it inserted, sorted. It does not retry.
func (s *SysDB) EnqueueWorkflows(ctx context.Context, input EnqueueWorkflowsDBInput) ([]string, error) {
	if s.sharded {
		return nil, unsupportedWhenSharded("Batch-inserting workflows")
	}
	if len(input.Workflows) == 0 {
		return nil, nil
	}
	for i := range input.Workflows {
		status := &input.Workflows[i]
		if status.Status != models.WorkflowStatusEnqueued {
			return nil, fmt.Errorf("EnqueueWorkflows only accepts %s workflows, but %s is %s", models.WorkflowStatusEnqueued, status.ID, status.Status)
		}
		if status.DeduplicationID != "" {
			return nil, fmt.Errorf("EnqueueWorkflows does not support deduplication IDs, but %s has one", status.ID)
		}
		if status.ShardKey != "" {
			return nil, errShardKeyUnsharded
		}
		if (status.ObjectName == "") != (status.ObjectID == "") {
			return nil, fmt.Errorf("EnqueueWorkflows needs a durable object's name and ID together, but %s has one alone", status.ID)
		}
		if status.ObjectName != "" && (status.ClassName != "" || status.ConfigName != nil) {
			return nil, fmt.Errorf("EnqueueWorkflows does not combine a durable object with a class or config name, but %s has both", status.ID)
		}
	}
	rows, keys, counts := keyedBatchRows(input.Workflows)
	firsts, err := s.reserveCreatedAt(ctx, keys, counts)
	if err != nil {
		return nil, err
	}

	tx, err := s.pool.BeginTx(ctx, TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	inserted, err := s.insertWorkflowBatch(ctx, tx, rows, firsts)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}
	return slices.Sorted(maps.Keys(inserted)), nil
}

// insertWorkflowBatch inserts the rows and their inputs in tx, skipping existing IDs, and returns the IDs inserted.
func (s *SysDB) insertWorkflowBatch(ctx context.Context, tx Tx, rows []batchRow, firsts map[batchCursorKey]int64) (map[string]bool, error) {
	// One global insert order, so batches overlapping across processes wait on each other instead of deadlocking.
	slices.SortStableFunc(rows, func(a, b batchRow) int { return strings.Compare(a.status.ID, b.status.ID) })
	createdAt := func(row batchRow, args *[]any) string {
		if !row.keyed {
			return statementMsSQL(s.dialect)
		}
		*args = append(*args, firsts[row.key]+row.index)
		return fmt.Sprintf("CAST($%d AS BIGINT)", len(*args))
	}
	// A router sends a multi-row VALUES to every shard, so a sharded insert writes one row per statement.
	chunkSize := enqueueBatchChunkSize
	if s.sharded {
		chunkSize = 1
	}
	// The text varies with the row count, so it is neither prepared nor cached.
	var mode []any
	if PgxPool(s.pool) != nil && !s.sharded {
		mode = []any{pgx.QueryExecModeExec}
	}
	prefix := s.dialect.SchemaPrefix(s.schema)
	inserted := make(map[string]bool, len(rows))
	for chunk := range slices.Chunk(rows, chunkSize) {
		var args []any
		bind := func(value any) string {
			args = append(args, value)
			return fmt.Sprintf("$%d", len(args))
		}
		values := make([]string, 0, len(chunk))
		for _, row := range chunk {
			wf := row.status
			roles, err := json.Marshal(wf.AuthenticatedRoles)
			if err != nil {
				return nil, fmt.Errorf("failed to marshal the authenticated roles: %w", err)
			}
			var attributes *string
			if len(wf.Attributes) > 0 {
				marshaled, err := json.Marshal(wf.Attributes)
				if err != nil {
					return nil, fmt.Errorf("failed to marshal workflow attributes: %w", err)
				}
				attributes = new(string(marshaled))
			}
			applicationName := s.owner()
			if wf.ApplicationName != "" {
				applicationName = &wf.ApplicationName
			}
			key := keyValue(wf.ShardKey, &args)
			stamp := createdAt(row, &args)
			values = append(values, "("+key+strings.Join([]string{
				bind(wf.ID), bind(string(wf.Status)), bind(wf.Name), bind(nonEmpty(wf.ClassName)), bind(wf.ConfigName),
				bind(nonEmpty(wf.QueueName)), bind(wf.AuthenticatedUser), bind(wf.AssumedRole), bind(string(roles)),
				bind(wf.ExecutorID), bind(nonEmpty(wf.ApplicationVersion)), bind(wf.ApplicationID),
				stamp, stamp, "0",
				bind(timeoutMs(wf)), bind(epochMs(wf.Deadline)), bind(wf.Priority), bind(nonEmpty(wf.QueuePartitionKey)),
				bind(nonEmpty(wf.ParentWorkflowID)), bind(wf.Serialization), bind(epochMs(wf.DelayUntil)), bind(attributes),
				bind(nonEmpty(wf.ScheduleName)), bind(applicationName), bind(nonEmpty(wf.ObjectName)), bind(nonEmpty(wf.ObjectID)),
			}, ", ")+")")
		}
		query := s.dialect.RewriteQuery(fmt.Sprintf(`INSERT INTO %sworkflow_status (
			`+keyColumn(chunk[0].status.ShardKey)+`workflow_uuid, status, name, class_name, config_name,
			queue_name, authenticated_user, assumed_role, authenticated_roles,
			executor_id, application_version, application_id,
			created_at, updated_at, recovery_attempts,
			workflow_timeout_ms, workflow_deadline_epoch_ms, priority, queue_partition_key,
			parent_workflow_id, serialization, delay_until_epoch_ms, attributes,
			schedule_name, application_name, object_name, object_id
		) VALUES %s
		ON CONFLICT (`+s.keyedColumns("workflow_uuid")+`) DO NOTHING
		RETURNING workflow_uuid`, prefix, strings.Join(values, ", ")))
		if err := scanIDs(ctx, tx, query, append(slices.Clone(mode), args...), inserted); err != nil {
			return nil, fmt.Errorf("failed to insert workflows: %w", err)
		}
	}
	for chunk := range slices.Chunk(rows, chunkSize) {
		var args []any
		values := make([]string, 0, len(chunk))
		for _, row := range chunk {
			key := keyValue(row.status.ShardKey, &args)
			args = append(args, row.status.ID, row.status.Input)
			id, input := len(args)-1, len(args)
			values = append(values, fmt.Sprintf("(%s$%d, $%d, %s)", key, id, input, createdAt(row, &args)))
		}
		query := s.dialect.RewriteQuery(fmt.Sprintf(`INSERT INTO %sworkflow_input (`+keyColumn(chunk[0].status.ShardKey)+`workflow_uuid, inputs, retention_timestamp)
			VALUES %s ON CONFLICT (`+s.keyedColumns("workflow_uuid")+`) DO NOTHING`, prefix, strings.Join(values, ", ")))
		if _, err := tx.Exec(ctx, query, append(slices.Clone(mode), args...)...); err != nil {
			return nil, fmt.Errorf("failed to insert workflow inputs: %w", err)
		}
	}
	return inserted, nil
}

// keyedBatchRows wraps the statuses as batch rows, in order, keying each row that has a queue partition key.
func keyedBatchRows(statuses []models.WorkflowStatus) ([]batchRow, []batchCursorKey, map[batchCursorKey]int64) {
	rows := make([]batchRow, len(statuses))
	counts := make(map[batchCursorKey]int64)
	var keys []batchCursorKey
	for i := range statuses {
		status := &statuses[i]
		rows[i] = batchRow{status: status}
		if status.QueuePartitionKey == "" {
			continue
		}
		key := batchCursorKey{queueName: status.QueueName, partitionKey: status.QueuePartitionKey}
		if _, ok := counts[key]; !ok {
			keys = append(keys, key)
		}
		rows[i].keyed, rows[i].key, rows[i].index = true, key, counts[key]
		counts[key]++
	}
	return rows, keys, counts
}

// reserveCreatedAt reserves counts[key] consecutive created_at values for each key and returns each key's first.
func (s *SysDB) reserveCreatedAt(ctx context.Context, keys []batchCursorKey, counts map[batchCursorKey]int64) (map[batchCursorKey]int64, error) {
	// A batch with no keyed row reads nothing.
	if len(keys) == 0 {
		return nil, nil
	}
	nowMs, seeds, err := s.readClockAndSeeds(ctx, s.unseenBatchKeys(keys))
	if err != nil {
		return nil, err
	}
	// Reserve each key's range and move its cursor past it before the insert: concurrent batches
	// on a key get disjoint ranges, and a failed or unacknowledged batch leaves a gap.
	firsts := make(map[batchCursorKey]int64, len(keys))
	s.batchCursorsMu.Lock()
	defer s.batchCursorsMu.Unlock()
	if s.batchCursors == nil {
		s.batchCursors = make(map[batchCursorKey]int64)
	}
	for key, seed := range seeds {
		s.batchCursors[key] = max(s.batchCursors[key], seed+1)
	}
	for _, key := range keys {
		firsts[key] = max(nowMs, s.batchCursors[key])
		s.batchCursors[key] = firsts[key] + counts[key]
	}
	return firsts, nil
}

func (s *SysDB) unseenBatchKeys(keys []batchCursorKey) []batchCursorKey {
	s.batchCursorsMu.Lock()
	defer s.batchCursorsMu.Unlock()
	var unseen []batchCursorKey
	for _, key := range keys {
		if _, ok := s.batchCursors[key]; !ok {
			unseen = append(unseen, key)
		}
	}
	return unseen
}

// readClockAndSeeds reads the database's time in milliseconds and, in the same statement, the
// highest created_at among each unseen key's ENQUEUED and PENDING rows.
func (s *SysDB) readClockAndSeeds(ctx context.Context, unseen []batchCursorKey) (int64, map[batchCursorKey]int64, error) {
	// Sharded, the statement names the scope's shard key, so the router sends it to that key's shard.
	shardKey, err := s.scopeKey(ctx)
	if err != nil {
		return 0, nil, err
	}
	prefix := s.dialect.SchemaPrefix(s.schema)
	query := "SELECT 0, NULL, NULL, " + s.dialect.NowMsSQL()
	var args []any
	if len(unseen) > 0 {
		args = []any{string(models.WorkflowStatusEnqueued), string(models.WorkflowStatusPending)}
		inList := func(values []string) string {
			placeholders := make([]string, len(values))
			for i, value := range values {
				args = append(args, value)
				placeholders[i] = fmt.Sprintf("$%d", len(args))
			}
			return strings.Join(placeholders, ", ")
		}
		queues := inList(uniqueSorted(unseen, func(k batchCursorKey) string { return k.queueName }))
		partitionKeys := inList(uniqueSorted(unseen, func(k batchCursorKey) string { return k.partitionKey }))
		// One arm per status, so the partition dequeue index can seek on the partition key.
		arm := func(status string) string {
			return fmt.Sprintf(`SELECT 1, queue_name, queue_partition_key, MAX(created_at) FROM %sworkflow_status
				WHERE queue_name IN (%s) AND queue_partition_key IN (%s) AND status = %s%s
				GROUP BY queue_name, queue_partition_key`, prefix, queues, partitionKeys, status, andKey(shardKey, &args))
		}
		query += " UNION ALL " + arm("$1") + " UNION ALL " + arm("$2")
	} else if shardKey != "" {
		// The clock names no table: an arm that matches no row carries the key.
		args = append(args, shardKey)
		query += " UNION ALL SELECT 1, NULL, NULL, NULL FROM " + prefix + "workflow_status WHERE shard_key = $1 AND FALSE"
	}
	// The text varies with the number of keys, so it is neither prepared nor cached.
	if PgxPool(s.pool) != nil {
		args = append([]any{pgx.QueryExecModeExec}, args...)
	}
	rows, err := s.pool.Query(ctx, s.dialect.RewriteQuery(query), args...)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to read the database clock and the partition keys' latest created_at: %w", err)
	}
	defer rows.Close()
	requested := make(map[batchCursorKey]bool, len(unseen))
	for _, key := range unseen {
		requested[key] = true
	}
	var now int64
	var clockRead bool
	seeds := make(map[batchCursorKey]int64)
	for rows.Next() {
		var kind int
		var queueName, partitionKey *string
		var value *int64
		if err := rows.Scan(&kind, &queueName, &partitionKey, &value); err != nil {
			return 0, nil, fmt.Errorf("failed to scan the database clock or a partition key's latest created_at: %w", err)
		}
		if value == nil {
			continue
		}
		if kind == 0 {
			now, clockRead = *value, true
			continue
		}
		key := batchCursorKey{queueName: *queueName, partitionKey: *partitionKey}
		// The IN lists cross, so groups can come back for pairs this batch did not ask about.
		if requested[key] {
			seeds[key] = max(seeds[key], *value)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, nil, fmt.Errorf("failed to read the database clock and the partition keys' latest created_at: %w", err)
	}
	if !clockRead {
		return 0, nil, errors.New("failed to read the database clock")
	}
	return now, seeds, nil
}

// scanIDs runs query, adding the IDs it returns to ids.
func scanIDs(ctx context.Context, tx Tx, query string, args []any, ids map[string]bool) error {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids[id] = true
	}
	return rows.Err()
}

// statementMsSQL is the database clock at the statement, as workflow_status.created_at defaults to.
func statementMsSQL(d Dialect) string {
	if d.Name() != DialectPostgres && d.Name() != DialectCockroach {
		return d.NowMsSQL()
	}
	return "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint"
}

func nonEmpty(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func epochMs(t time.Time) *int64 {
	if t.IsZero() {
		return nil
	}
	return new(t.UnixMilli())
}

func timeoutMs(wf *models.WorkflowStatus) *int64 {
	if wf.Timeout <= 0 {
		return nil
	}
	return new(wf.Timeout.Round(time.Millisecond).Milliseconds())
}

func uniqueSorted(keys []batchCursorKey, field func(batchCursorKey) string) []string {
	values := make([]string, len(keys))
	for i, key := range keys {
		values[i] = field(key)
	}
	slices.SortFunc(values, cmp.Compare)
	return slices.Compact(values)
}
