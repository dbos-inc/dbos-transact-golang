package sysdb

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
)

// ScheduleFireBatchSize is the most scheduled runs one batch enqueues.
const ScheduleFireBatchSize = 1000

// ScheduledTick is one run of a schedule.
type ScheduledTick struct {
	Schedule models.WorkflowSchedule
	At       time.Time
}

type EnqueueScheduledWorkflowsDBInput struct {
	Ticks          []ScheduledTick // In tick order
	StampLastFired bool            // Set each schedule's last_fired_at to its last tick inserted
}

func scheduledWorkflowID(scheduleName string, at time.Time) string {
	return fmt.Sprintf("sched-%s-%s", scheduleName, at.Format(time.RFC3339))
}

// EnqueueScheduledWorkflows enqueues one run per tick, skipping existing workflow IDs, and
// returns every tick's workflow ID. Once started it commits: canceling ctx only ends its retries.
func (s *SysDB) EnqueueScheduledWorkflows(ctx context.Context, input EnqueueScheduledWorkflowsDBInput) ([]string, error) {
	return s.enqueueScheduledWorkflows(ctx, context.WithoutCancel(ctx), input)
}

// ctx bounds the retries and resolves the serializer; the statements run on dbCtx.
func (s *SysDB) enqueueScheduledWorkflows(ctx, dbCtx context.Context, input EnqueueScheduledWorkflowsDBInput) ([]string, error) {
	if len(input.Ticks) == 0 {
		return nil, nil
	}
	if s.encodeScheduledInput == nil {
		return nil, errors.New("scheduled input encoder is not configured")
	}
	// Scheduled runs always run against their owner's latest version, read once per owner.
	versions := make(map[string]string)
	statuses := make([]models.WorkflowStatus, 0, len(input.Ticks))
	firedAt := make(map[string]time.Time)
	ids := make([]string, 0, len(input.Ticks))
	for _, tick := range input.Ticks {
		schedule := tick.Schedule
		// The schedule's owner routes its runs, whoever fires them; an unclaimed one falls back to this handle.
		owner := schedule.ApplicationName
		if owner == "" {
			owner = s.appName
		}
		version, ok := versions[owner]
		if !ok {
			latest, err := RetryWithResult(ctx, func() (*VersionInfo, error) {
				return s.GetLatestApplicationVersion(dbCtx, nil, owner)
			}, WithRetrierLogger(s.logger))
			if err != nil {
				return nil, fmt.Errorf("failed to fetch the latest application version for schedule %s: %w", schedule.ScheduleName, err)
			}
			version = latest.Name
			versions[owner] = version
		}
		workflowID := scheduledWorkflowID(schedule.ScheduleName, tick.At)
		encodedInput, serialization, err := s.encodeScheduledInput(ctx, schedule.WorkflowName, schedule.ObjectName, tick.At, schedule.Context)
		if err != nil {
			return nil, fmt.Errorf("failed to encode scheduled workflow input for %s: %w", workflowID, err)
		}
		queueName := schedule.QueueName
		if queueName == "" {
			queueName = models.InternalQueueName
		}
		statuses = append(statuses, models.WorkflowStatus{
			ID:                 workflowID,
			Status:             models.WorkflowStatusEnqueued,
			Name:               schedule.WorkflowName,
			ClassName:          schedule.WorkflowClassName,
			QueueName:          queueName,
			Input:              encodedInput,
			Serialization:      serialization,
			ApplicationVersion: version,
			ScheduleName:       schedule.ScheduleName,
			ApplicationName:    owner,
			ShardKey:           schedule.ShardKey,
			ObjectName:         schedule.ObjectName,
			ObjectID:           schedule.ObjectID,
			QueuePartitionKey:  schedule.QueuePartitionKey,
		})
		if input.StampLastFired {
			firedAt[workflowID] = tick.At
		}
		ids = append(ids, workflowID)
	}
	if err := s.insertAndStampScheduledRuns(ctx, dbCtx, statuses, firedAt); err != nil {
		return nil, err
	}
	return ids, nil
}

// retriedTx runs do in a transaction on dbCtx, retried until ctx is done.
func (s *SysDB) retriedTx(ctx, dbCtx context.Context, do func(tx Tx) error) error {
	return Retry(ctx, func() error {
		tx, err := s.pool.BeginTx(dbCtx, TxOptions{})
		if err != nil {
			return fmt.Errorf("failed to begin transaction: %w", err)
		}
		defer tx.Rollback(dbCtx)
		if err := do(tx); err != nil {
			return err
		}
		if err := tx.Commit(dbCtx); err != nil {
			return fmt.Errorf("failed to commit transaction: %w", err)
		}
		return nil
	}, WithRetrierLogger(s.logger), WithRetryCondition(s.dialect.IsRetryableTransaction))
}

func (s *SysDB) insertAndStampScheduledRuns(ctx, dbCtx context.Context, runs []models.WorkflowStatus, firedAt map[string]time.Time) error {
	if s.sharded {
		return s.insertAndStampShardedRuns(ctx, dbCtx, runs, firedAt)
	}
	for _, run := range runs {
		if run.ShardKey != "" {
			return errShardKeyUnsharded
		}
	}
	// A run with a queue partition key takes its created_at from the cursor of its queue and key, reserved
	// once, before the transaction and its retries: the cursor's read runs on another connection.
	rows, firsts, err := s.reserveScheduledRuns(ctx, dbCtx, runs)
	if err != nil {
		return err
	}
	return s.retriedTx(ctx, dbCtx, func(tx Tx) error {
		inserted, err := s.insertScheduledRuns(dbCtx, tx, rows, firsts)
		if err != nil {
			return err
		}
		return s.stampLastFiredAt(dbCtx, tx, runs, firedAt, inserted)
	})
}

// No transaction spans two keys: each key's runs commit alone, then last_fired_at under the global key.
func (s *SysDB) insertAndStampShardedRuns(ctx, dbCtx context.Context, runs []models.WorkflowStatus, firedAt map[string]time.Time) (err error) {
	var keys []string
	byKey := make(map[string][]models.WorkflowStatus)
	for _, run := range runs {
		if run.ShardKey == "" {
			return models.NewInvalidOptionError(fmt.Sprintf(
				"Workflow %s has no shard key. On a sharded system database, every schedule needs a shard key", run.ID))
		}
		if run.ObjectName != "" {
			return unsupportedWhenSharded("A workflow on a durable object")
		}
		if _, ok := byKey[run.ShardKey]; !ok {
			keys = append(keys, run.ShardKey)
		}
		byKey[run.ShardKey] = append(byKey[run.ShardKey], run)
	}
	inserted := make(map[string]bool)
	defer func() {
		if len(inserted) == 0 || len(firedAt) == 0 {
			return
		}
		// Even if a later key failed: a retry finds these runs present and stamps nothing.
		stampErr := s.retriedTx(ctx, dbCtx, func(tx Tx) error {
			return s.stampLastFiredAt(dbCtx, tx, runs, firedAt, inserted)
		})
		err = errors.Join(err, stampErr)
	}()
	for _, key := range keys {
		// The cursor's seed and clock are read on the key's shard.
		rows, firsts, err := s.reserveScheduledRuns(ctx, WithShardKeyScope(dbCtx, key), byKey[key])
		if err != nil {
			return err
		}
		var keyInserted map[string]bool
		if err := s.retriedTx(ctx, dbCtx, func(tx Tx) (err error) {
			keyInserted, err = s.insertScheduledRuns(dbCtx, tx, rows, firsts)
			return err
		}); err != nil {
			return err
		}
		maps.Copy(inserted, keyInserted)
	}
	return nil
}

// insertScheduledRuns inserts the runs through the batch insert, skipping existing IDs, and returns the IDs inserted.
func (s *SysDB) insertScheduledRuns(ctx context.Context, tx Tx, rows []batchRow, firsts map[batchCursorKey]int64) (map[string]bool, error) {
	inserted, err := s.insertWorkflowBatch(ctx, tx, rows, firsts)
	if err != nil {
		return nil, fmt.Errorf("failed to insert scheduled workflows: %w", err)
	}
	return inserted, nil
}

// reserveScheduledRuns keys the runs and reserves their created_at, under the SDK's retry.
func (s *SysDB) reserveScheduledRuns(ctx, dbCtx context.Context, runs []models.WorkflowStatus) ([]batchRow, map[batchCursorKey]int64, error) {
	rows, keys, counts := keyedBatchRows(runs)
	firsts, err := RetryWithResult(ctx, func() (map[batchCursorKey]int64, error) {
		return s.reserveCreatedAt(dbCtx, keys, counts)
	}, WithRetrierLogger(s.logger))
	return rows, firsts, err
}

// stampLastFiredAt sets each schedule's last_fired_at to its last tick inserted.
func (s *SysDB) stampLastFiredAt(ctx context.Context, tx Tx, runs []models.WorkflowStatus, firedAt map[string]time.Time, inserted map[string]bool) error {
	latest := make(map[string]string)
	for _, run := range runs {
		if at, ok := firedAt[run.ID]; ok && inserted[run.ID] {
			latest[run.ScheduleName] = at.Format(time.RFC3339Nano)
		}
	}
	if len(latest) == 0 {
		return nil
	}
	// Schedule rows are locked in name order, as ApplySchedules writes them, so concurrent writers cannot deadlock.
	names := slices.Sorted(maps.Keys(latest))
	prefix := s.dialect.SchemaPrefix(s.schema)
	if s.sharded || !s.dialect.SupportsArrayParameters() {
		for _, name := range names {
			args := []any{latest[name], name}
			query := s.RenderSQL(`UPDATE %sworkflow_schedules SET last_fired_at = $1 WHERE schedule_name = $2`+andKey(s.globalKey(), &args), prefix)
			if _, err := tx.Exec(ctx, query, args...); err != nil {
				return fmt.Errorf("failed to update schedule last_fired_at: %w", err)
			}
		}
		return nil
	}
	ticks := make([]string, len(names))
	for i, name := range names {
		ticks[i] = latest[name]
	}
	lockQuery := s.RenderSQL(`SELECT 1 FROM %sworkflow_schedules WHERE schedule_name = ANY($1)
		ORDER BY schedule_name COLLATE "C" %s`, prefix, s.dialect.LockNoKeyUpdate())
	if _, err := tx.Exec(ctx, lockQuery, names); err != nil {
		return fmt.Errorf("failed to lock schedules: %w", err)
	}
	query := s.RenderSQL(`UPDATE %sworkflow_schedules AS ws SET last_fired_at = fired.tick
		FROM unnest($1::text[], $2::text[]) AS fired(name, tick) WHERE ws.schedule_name = fired.name`, prefix)
	if _, err := tx.Exec(ctx, query, names, ticks); err != nil {
		return fmt.Errorf("failed to update schedule last_fired_at: %w", err)
	}
	return nil
}
