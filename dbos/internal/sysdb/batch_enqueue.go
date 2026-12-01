package sysdb

import (
	"context"
	"encoding/json"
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

type batchRow struct {
	status *models.WorkflowStatus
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
	rows := make([]batchRow, len(input.Workflows))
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
		rows[i] = batchRow{status: status}
	}

	tx, err := s.pool.BeginTx(ctx, TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	// One global insert order, so batches overlapping across processes wait on each other instead of deadlocking.
	slices.SortStableFunc(rows, func(a, b batchRow) int { return strings.Compare(a.status.ID, b.status.ID) })
	createdAt := func(row batchRow, args *[]any) string {
		if !row.keyed {
			return statementMsSQL(s.dialect)
		}
	}
	// The text varies with the row count, so it is neither prepared nor cached.
	var mode []any
	if s.dialect.Name() != DialectSQLite {
		mode = []any{pgx.QueryExecModeExec}
	}
	prefix := s.dialect.SchemaPrefix(s.schema)
	inserted := make(map[string]bool, len(rows))
	for chunk := range slices.Chunk(rows, enqueueBatchChunkSize) {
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
			stamp := createdAt(row, &args)
			values = append(values, "("+strings.Join([]string{
				bind(wf.ID), bind(string(wf.Status)), bind(wf.Name), bind(nonEmpty(wf.ClassName)), bind(wf.ConfigName),
				bind(nonEmpty(wf.QueueName)), bind(wf.AuthenticatedUser), bind(wf.AssumedRole), bind(string(roles)),
				bind(wf.ExecutorID), bind(nonEmpty(wf.ApplicationVersion)), bind(wf.ApplicationID),
				bind(timeoutMs(wf)), bind(epochMs(wf.Deadline)), bind(wf.Priority), bind(nonEmpty(wf.QueuePartitionKey)),
				bind(nonEmpty(wf.ParentWorkflowID)), bind(wf.Serialization), bind(epochMs(wf.DelayUntil)), bind(attributes),
				bind(nonEmpty(wf.ScheduleName)), bind(applicationName),
			}, ", ")+")")
		}
		query := s.dialect.RewriteQuery(fmt.Sprintf(`INSERT INTO %sworkflow_status (
			workflow_uuid, status, name, class_name, config_name,
			queue_name, authenticated_user, assumed_role, authenticated_roles,
			executor_id, application_version, application_id,
			created_at, updated_at, recovery_attempts,
			workflow_timeout_ms, workflow_deadline_epoch_ms, priority, queue_partition_key,
			parent_workflow_id, serialization, delay_until_epoch_ms, attributes,
			schedule_name, application_name
		) VALUES %s
		ON CONFLICT (workflow_uuid) DO NOTHING
		RETURNING workflow_uuid`, prefix, strings.Join(values, ", ")))
		if err := scanIDs(ctx, tx, query, append(slices.Clone(mode), args...), inserted); err != nil {
			return nil, fmt.Errorf("failed to insert workflows: %w", err)
		}
	}
	for chunk := range slices.Chunk(rows, enqueueBatchChunkSize) {
		var args []any
		values := make([]string, 0, len(chunk))
		for _, row := range chunk {
			args = append(args, row.status.ID, row.status.Input)
			id, input := len(args)-1, len(args)
		}
		query := s.dialect.RewriteQuery(fmt.Sprintf(`INSERT INTO %sworkflow_input (workflow_uuid, inputs, retention_timestamp)
			VALUES %s ON CONFLICT (workflow_uuid) DO NOTHING`, prefix, strings.Join(values, ", ")))
		if _, err := tx.Exec(ctx, query, append(slices.Clone(mode), args...)...); err != nil {
			return nil, fmt.Errorf("failed to insert workflow inputs: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}
	return slices.Sorted(maps.Keys(inserted)), nil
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
	if d.Name() == DialectSQLite {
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
