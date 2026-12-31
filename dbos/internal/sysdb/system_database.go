package sysdb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

/*******************************/
/******* INTERFACE ********/
/*******************************/

type SystemDatabase interface {
	// SysDB management
	Launch(ctx context.Context)
	Sharded() bool // Is this database sharded?
	// Identify which shard key to use (from different levels: explicit, ambient, etc) from the context.
	KeyHint(ctx context.Context, workflowID string) (string, error)
	// DequeueScopes returns the scopes (shards) a queue's workers dequeue from in turn.
	DequeueScopes(ctx context.Context, queueName string) ([]string, error)
	// BackgroundJobLock tries the lock letting one of this application's processes run
	// the background jobs, returning nil if another process holds it.
	BackgroundJobLock(ctx context.Context, jobName string) (HeldLock, error)
	Pool() Pool
	Dialect() Dialect
	Schema() string                              // The schema the system tables live in
	RenderSQL(format string, args ...any) string // Sprintf a pg-style query and rewrite it for the dialect
	ObservabilityNames(names []string) []string  // nil scopes to this application; empty spans every application
	// IsContentionError reports whether err is a lock/serialization contention
	// error for the active backend. See Dialect.IsContentionError.
	IsContentionError(err error) bool
	// Shutdown returns the names of sub-components still running when timeout expired.
	Shutdown(ctx context.Context, timeout time.Duration) []string
	ResetSystemDB(ctx context.Context) error

	// Workflows
	InsertWorkflowStatus(ctx context.Context, input InsertWorkflowStatusDBInput) (*InsertWorkflowResult, error)
	ListWorkflows(ctx context.Context, input ListWorkflowsDBInput) ([]models.WorkflowStatus, error)
	UpdateWorkflowOutcome(ctx context.Context, input UpdateWorkflowOutcomeDBInput) (bool, error)
	SetWorkflowAttributes(ctx context.Context, input SetWorkflowAttributesDBInput) error
	AwaitWorkflowResult(ctx context.Context, workflowID string, pollInterval time.Duration, failIfMissing bool) (*AwaitWorkflowResultOutput, error)
	CheckWorkflowResult(ctx context.Context, workflowID string) (out *AwaitWorkflowResultOutput, complete bool, err error) // AwaitWorkflowResult's read, once
	CheckFirstWorkflowID(ctx context.Context, input CheckCompletedDBInput) (workflowID string, found bool, err error)      // Any one of the workflows that is complete, read once
	CheckCompletedWorkflowIDs(ctx context.Context, input CheckCompletedDBInput) ([]string, error)                          // Those of the workflows that are complete, read once
	CancelWorkflows(ctx context.Context, input CancelWorkflowsDBInput) ([]string, error)
	DeleteWorkflows(ctx context.Context, input DeleteWorkflowsDBInput) error
	ResumeWorkflows(ctx context.Context, input ResumeWorkflowsDBInput) ([]string, error)
	ForkWorkflows(ctx context.Context, input ForkWorkflowsDBInput) ([]string, error)
	RewindWorkflows(ctx context.Context, input RewindWorkflowsDBInput) error
	CheckRewindable(ctx context.Context, workflowIDs []string, tx Tx) error

	GetDeduplicatedWorkflow(ctx context.Context, tx Tx, queueName, deduplicationID string) (*string, error)
	// EnqueueWorkflows inserts ENQUEUED workflows in one transaction, skipping existing IDs, and returns the IDs inserted.
	EnqueueWorkflows(ctx context.Context, input EnqueueWorkflowsDBInput) ([]string, error)

	// Child workflows
	GetWorkflowChildren(ctx context.Context, input GetWorkflowChildrenDBInput) ([]models.WorkflowStatus, error)
	RecordChildWorkflow(ctx context.Context, input RecordChildWorkflowDBInput) error
	CheckChildWorkflow(ctx context.Context, workflowUUID string, functionID int, functionName string) (*ChildWorkflowRecord, error)

	// Steps
	RecordOperationResult(ctx context.Context, input RecordOperationResultDBInput) error
	CheckOperationExecution(ctx context.Context, input CheckOperationExecutionDBInput) (*RecordedResult, error)
	GetWorkflowSteps(ctx context.Context, input GetWorkflowStepsInput) ([]StepRow, error)
	GetWorkflowOwner(ctx context.Context, workflowID string) (*string, error)
	CheckOwner(ctx context.Context, workflowID, ownerXID string) error
	LockOwner(ctx context.Context, q Querier, workflowID, ownerXID, key string) error
	CheckOwnerInTx(ctx context.Context, q Querier, workflowID, ownerXID, key string) error // checkOwner, FOR NO KEY UPDATE, in q's transaction

	// Aggregates
	GetWorkflowAggregates(ctx context.Context, input GetWorkflowAggregatesDBInput) ([]WorkflowAggregateRow, error)
	GetStepAggregates(ctx context.Context, input GetStepAggregatesDBInput) ([]StepAggregateRow, error)

	// Communication (special steps)
	Send(ctx context.Context, input WorkflowSendInput) error
	StartRecvListener(ctx context.Context, destinationID, topic string) (*NotificationWaiter, error)
	ConsumeMessage(ctx context.Context, tx Tx, destinationID, topic string, functionID int) (*string, *string, error)
	SetEvent(ctx context.Context, input WorkflowSetEventInput) error
	StartEventListener(ctx context.Context, targetWorkflowID, key string) (*NotificationWaiter, error)
	GetEventValue(ctx context.Context, q Querier, targetWorkflowID, key string) (*string, *string, error)

	// Streams
	WriteStream(ctx context.Context, input WriteStreamDBInput) error
	ReadStream(ctx context.Context, input ReadStreamDBInput) ([]StreamEntry, bool, error)
	// StreamWakeChannel returns a channel signaled when new rows are written to
	// the given workflow's stream, plus a cleanup func to drop the registration.
	StreamWakeChannel(ctx context.Context, workflowID, key string) (chan struct{}, func())

	// Wakeups for readers in other goroutines. Also queue a coalesced NOTIFY
	// periodically flushed into a pg_notify call. ctx resolves the writer's shard key.
	SignalStreamWrite(ctx context.Context, workflowID, key string)
	SignalEventSet(ctx context.Context, workflowID, key string)

	// Patches
	Patch(ctx context.Context, input PatchDBInput) (bool, error)
	DoesPatchExists(ctx context.Context, input PatchDBInput) (string, error)

	// Queues
	SetWorkflowDelay(ctx context.Context, input SetWorkflowDelayDBInput) error
	TransitionDelayedWorkflows(ctx context.Context) error
	CancelTimedOutWorkflows(ctx context.Context, input CancelTimedOutWorkflowsDBInput) ([]TimedOutWorkflow, error)
	DebounceDelayedWorkflow(ctx context.Context, input DebounceDelayedWorkflowDBInput) (*DebounceResult, error)
	DequeueWorkflows(ctx context.Context, input DequeueWorkflowsInput) ([]string, error)
	DeadLetterWorkflows(ctx context.Context, workflowIDs []string, minAttempts int) error
	ReenqueueForRecovery(ctx context.Context, executorIDs []string, appVersion string, recoveryQueueName string) ([]RecoveredWorkflow, error)
	GetQueuePartitions(ctx context.Context, queueName string) ([]string, error)

	// Database-backed queue registry (the queues table)
	GetQueue(ctx context.Context, tx Tx, name string) (*models.QueueConfig, error) // returns nil if the queue does not exist
	ListQueues(ctx context.Context, applicationNames []string) ([]models.QueueConfig, error)
	UpsertQueue(ctx context.Context, input UpsertQueueDBInput) (bool, error)
	UpdateQueueConfig(ctx context.Context, name string, mutate func(*models.QueueConfig) error) (*models.QueueConfig, error)
	DeleteQueue(ctx context.Context, tx Tx, name string) error

	// Schedules
	CreateSchedule(ctx context.Context, input CreateScheduleDBInput) error
	UpsertSchedule(ctx context.Context, input UpsertScheduleDBInput) error
	ListSchedules(ctx context.Context, input ListSchedulesDBInput) ([]models.WorkflowSchedule, error)
	GetSchedule(ctx context.Context, input GetScheduleDBInput) (*models.WorkflowSchedule, error)
	UpdateSchedule(ctx context.Context, input UpdateScheduleDBInput) error
	DeleteSchedule(ctx context.Context, input DeleteScheduleDBInput) error
	BackfillSchedule(ctx context.Context, input BackfillScheduleDBInput) ([]string, error)
	EnqueueScheduledWorkflows(ctx context.Context, input EnqueueScheduledWorkflowsDBInput) ([]string, error)
	TriggerSchedule(ctx context.Context, scheduleName string) (workflowID, shardKey string, err error)

	// Applications
	CreateApplicationVersion(ctx context.Context, versionName string, owner *string) error
	UpdateApplicationVersionTimestamp(ctx context.Context, versionName string, newTimestamp int64, owner *string) error
	ListApplicationVersions(ctx context.Context) ([]VersionInfo, error)
	GetLatestApplicationVersion(ctx context.Context, tx Tx, applicationName string) (*VersionInfo, error)
	RenameApplication(ctx context.Context, input RenameApplicationDBInput) (ApplicationRowCounts, error)

	// Durable object state
	GetObjectState(ctx context.Context, input GetObjectStateDBInput) (map[string]ObjectStateValue, error)
	GetObjectStateKeys(ctx context.Context, input GetObjectStateKeysDBInput) ([]string, error)
	WriteObjectState(ctx context.Context, input WriteObjectStateDBInput) error
}

type SysDB struct {
	pool                 Pool
	dialect              Dialect
	notificationLoopMu   sync.Mutex
	notificationLoopDone chan struct{}
	RecvNotifier         *notifyRegistry // recv waiters, keyed by "destinationID::topic"
	EventNotifier        *notifyRegistry // getEvent waiters, keyed by "targetWorkflowID::key"
	streamNotifier       *notifyRegistry // stream readers, keyed by "workflowID::key"
	notifierDone         chan struct{}   // closed when the notifier loop has made its final push

	notificationCoalesceInterval time.Duration

	logger               *slog.Logger
	encodeScheduledInput func(ctx context.Context, workflowName, objectName string, scheduledTime time.Time, scheduleContext json.RawMessage) (*string, string, error)
	schema               string
	launched             bool
	disableListener      bool
	isCockroachDB        bool
	appName              string

	sharded  bool
	sharding ShardingBackend

	customPool bool

	batchCursorsMu sync.Mutex
	batchCursors   map[batchCursorKey]int64 // The next created_at per (queue, partition key), for EnqueueWorkflows and scheduled runs
}

func (s *SysDB) owner() *string {
	if s.appName == "" {
		return nil
	}
	name := s.appName
	return &name
}

// Call ObservabilityNames with a nil parameter to get this system database's own application.
// pass an empty string or an empty slice to match all applications.
func (s *SysDB) ObservabilityNames(names []string) []string {
	if names != nil || s.appName == "" {
		return names
	}
	return []string{s.appName}
}

// Match rows owned by the application plus unclaimed ones.
func nameFilterSQL(column string, argNum int) string {
	return fmt.Sprintf("(%s = $%d OR %s IS NULL)", column, argNum, column)
}

// This method is used to check whether reading/writing a queue/schedule/application version row
// with a specified application name, is valid.
// For example, when we upsert a schedule, the request can come from a context that operates for a specific application
// But it is possible that an eponymous entry is owned by another application
// This method validates whether the "requested" owner is valid for a row.
func (s *SysDB) resolveRowOwner(ctx context.Context, q Querier, table, nameColumn, name string, owner *string, kind string) (*string, error) {
	// Read the current application name for the object
	args := []any{name}
	query := s.RenderSQL(`SELECT application_name FROM %s`+table+` WHERE `+nameColumn+` = $1`+andKey(s.globalKey(), &args), s.dialect.SchemaPrefix(s.schema))
	var current *string
	err := q.QueryRow(ctx, s.dialect.RewriteQuery(query), args...).Scan(&current)
	// If no entry is found, this is the insert path and we return the requested owning application name
	if errors.Is(err, ErrNoRows) {
		return owner, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to look up the owner of %s %s: %w", strings.ToLower(kind), name, err)
	}
	// If there is an entry (upsert path), but there is no application name, this row predates system DB sharing
	// And we allow the requested owner to claim the row.
	if current == nil {
		return owner, nil
	}
	// If there is an entry with an owner already, and there is no requested owner (the path of a client operating on behalf of all apps)
	// Or the requested owner is the current owner
	// Return the current owner
	if owner == nil || *current == *owner {
		return current, nil
	}
	// If we reach this point, there already exists an owner for the row, and it is different than the requested one
	// This means the object name is already in use by another application, and we return an error.
	return nil, models.NewNameOwnedByPeerError(kind, name, *current, *owner)
}

/*******************************/
/******* INITIALIZATION ********/
/*******************************/

// createDatabaseIfNotExists creates the database if it doesn't exist
func createDatabaseIfNotExists(ctx context.Context, pool *pgxpool.Pool, logger *slog.Logger) error {
	// Get the database name from the pool config
	poolConfig := pool.Config()
	dbName := poolConfig.ConnConfig.Database
	if dbName == "" {
		return errors.New("database name not found in pool configuration")
	}

	// Create a connection to the postgres database to create the target database
	serverConfig := poolConfig.ConnConfig.Copy()
	serverConfig.Database = "postgres"
	conn, err := pgx.ConnectConfig(ctx, serverConfig)
	if err != nil {
		return fmt.Errorf("failed to connect to PostgreSQL server: %v", err)
	}
	defer conn.Close(ctx)

	// Create the system database if it doesn't exist
	var exists bool
	err = conn.QueryRow(ctx,
		"SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)", dbName).Scan(&exists)
	if err != nil {
		return fmt.Errorf("failed to check if database exists: %v", err)
	}
	if !exists {
		createSQL := fmt.Sprintf("CREATE DATABASE %s", pgx.Identifier{dbName}.Sanitize())
		_, err = conn.Exec(ctx, createSQL)
		if err != nil {
			return fmt.Errorf("failed to create database %s: %v", dbName, err)
		}
		logger.Debug("Database created", "name", dbName)
	}

	return nil
}

//go:embed migrations/1_initial_dbos_schema.sql
var migration1SQL string

//go:embed migrations/1_initial_dbos_schema_listen_notify.sql
var migration1ListenNotifySQL string

//go:embed migrations/2_add_queue_partition_key.sql
var migration2SQL string

//go:embed migrations/3_add_workflow_status_index.sql
var migration3SQL string

//go:embed migrations/4_add_forked_from.sql
var migration4SQL string

//go:embed migrations/5_add_step_timestamps.sql
var migration5SQL string

//go:embed migrations/6_add_workflow_events_history.sql
var migration6SQL string

//go:embed migrations/7_add_owner_xid.sql
var migration7SQL string

//go:embed migrations/8_add_parent_workflow_id.sql
var migration8SQL string

//go:embed migrations/9_add_workflow_schedules.sql
var migration9SQL string

//go:embed migrations/10_add_notifications_pkey.sql
var migration10SQL string

//go:embed migrations/10_check_notifications_pkey_cockroach.sql
var migration10CheckCockroachSQL string

//go:embed migrations/10_add_notifications_pkey_cockroach.sql
var migration10AddCockroachSQL string

//go:embed migrations/11_add_serialization_columns.sql
var migration11SQL string

//go:embed migrations/12_add_notifications_consumed.sql
var migration12SQL string

//go:embed migrations/13_add_application_versions.sql
var migration13SQL string

//go:embed migrations/14_add_pgsql_client_functions.sql
var migration14SQL string

//go:embed migrations/15_add_workflow_schedule_columns.sql
var migration15SQL string

//go:embed migrations/16_add_delay_until.sql
var migration16SQL string

//go:embed migrations/17_add_workflow_schedule_queue_name.sql
var migration17SQL string

//go:embed migrations/18_add_was_forked_from.sql
var migration18SQL string

//go:embed migrations/19_add_operation_outputs_completed_at_index.sql
var migration19SQL string

//go:embed migrations/20_set_function_search_path.sql
var migration20SQL string

//go:embed migrations/21_create_queues_table.sql
var migration21SQL string

//go:embed migrations/22_drop_forked_from_index.sql
var migration22SQL string

//go:embed migrations/23_create_partial_forked_from_index.sql
var migration23SQL string

//go:embed migrations/24_drop_parent_workflow_id_index.sql
var migration24SQL string

//go:embed migrations/25_create_partial_parent_workflow_id_index.sql
var migration25SQL string

//go:embed migrations/26_drop_executor_id_index.sql
var migration26SQL string

//go:embed migrations/27_create_partial_dedup_id_index.sql
var migration27SQL string

//go:embed migrations/28_drop_dedup_id_constraint.sql
var migration28SQL string

//go:embed migrations/28_drop_dedup_id_constraint_cockroach.sql
var migration28CockroachSQL string

//go:embed migrations/29_create_pending_index.sql
var migration29SQL string

//go:embed migrations/30_create_failed_index.sql
var migration30SQL string

//go:embed migrations/31_drop_status_index.sql
var migration31SQL string

//go:embed migrations/32_create_in_flight_index.sql
var migration32SQL string

//go:embed migrations/33_add_rate_limited.sql
var migration33SQL string

//go:embed migrations/34_create_rate_limited_index.sql
var migration34SQL string

//go:embed migrations/35_drop_queue_status_started_index.sql
var migration35SQL string

//go:embed migrations/36_add_completed_at.sql
var migration36SQL string

//go:embed migrations/37_create_started_at_index.sql
var migration37SQL string

//go:embed migrations/38_update_enqueue_workflow.sql
var migration38SQL string

//go:embed migrations/38_set_enqueue_workflow_search_path.sql
var migration38SearchPathSQL string

//go:embed migrations/39_create_streams_trigger.sql
var migration39SQL string

//go:embed migrations/40_add_attributes.sql
var migration40SQL string

//go:embed migrations/41_add_schedule_name.sql
var migration41SQL string

//go:embed migrations/42_add_debounce_columns.sql
var migration42SQL string

//go:embed migrations/43_drop_streams_trigger.sql
var migration43SQL string

//go:embed migrations/44_drop_workflow_events_trigger.sql
var migration44SQL string

//go:embed migrations/45_create_partition_dequeue_index.sql
var migration45SQL string

//go:embed migrations/46_create_partition_dequeue_index_v2.sql
var migration46SQL string

//go:embed migrations/47_drop_partition_dequeue_index.sql
var migration47SQL string

//go:embed migrations/100_add_workflow_status_application_name.sql
var migration100SQL string

//go:embed migrations/101_add_queues_application_name.sql
var migration101SQL string

//go:embed migrations/102_add_workflow_schedules_application_name.sql
var migration102SQL string

//go:embed migrations/103_add_application_versions_application_name.sql
var migration103SQL string

//go:embed migrations/104_add_operation_outputs_application_name.sql
var migration104SQL string

//go:embed migrations/105_update_enqueue_workflow.sql
var migration105SQL string

//go:embed migrations/105_set_enqueue_workflow_search_path.sql
var migration105SearchPathSQL string

//go:embed migrations/106_create_application_versions_owner_index.sql
var migration106SQL string

//go:embed migrations/107_create_application_versions_unclaimed_index.sql
var migration107SQL string

//go:embed migrations/108_add_queue_partition_limits.sql
var migration108SQL string

//go:embed migrations/109_create_workflow_payload_tables.sql
var migration109SQL string

//go:embed migrations/110_add_operation_outputs_retention_timestamp.sql
var migration110SQL string

//go:embed migrations/111_create_operation_outputs_retention_index.sql
var migration111SQL string

//go:embed migrations/112_drop_operation_outputs_foreign_key.sql
var migration112SQL string

//go:embed migrations/113_update_enqueue_workflow.sql
var migration113SQL string

//go:embed migrations/113_set_enqueue_workflow_search_path.sql
var migration113SearchPathSQL string

//go:embed migrations/114_drop_notifications_index.sql
var migration114SQL string

//go:embed migrations/115_create_in_flight_index_v2.sql
var migration115SQL string

//go:embed migrations/116_drop_in_flight_index.sql
var migration116SQL string

//go:embed migrations/117_create_partition_dequeue_index_v3.sql
var migration117SQL string

//go:embed migrations/118_drop_partition_dequeue_index_v2.sql
var migration118SQL string

//go:embed migrations/119_create_operation_outputs_completed_at_index_v2.sql
var migration119SQL string

//go:embed migrations/120_drop_operation_outputs_completed_at_index.sql
var migration120SQL string

//go:embed migrations/121_add_notifications_consumed_by_function_id.sql
var migration121SQL string

//go:embed migrations/122_add_workflow_status_deadline_index.sql
var migration122SQL string

//go:embed migrations/123_add_workflow_status_creator_xid.sql
var migration123SQL string

//go:embed migrations/124_create_application_versions_timestamp_index.sql
var migration124SQL string

//go:embed migrations/125_create_application_versions_owner_timestamp_index.sql
var migration125SQL string

//go:embed migrations/126_add_workflow_status_suspend_key.sql
var migration126SQL string

//go:embed migrations/127_create_workflow_status_suspended_index.sql
var migration127SQL string

//go:embed migrations/128_create_workflow_status_deadline_index_v2.sql
var migration128SQL string

//go:embed migrations/129_drop_workflow_status_deadline_index.sql
var migration129SQL string

//go:embed migrations/130_update_send_message.sql
var migration130SQL string

//go:embed migrations/130_set_send_message_search_path.sql
var migration130SearchPathSQL string

//go:embed migrations/131_create_external_objects.sql
var migration131SQL string

//go:embed migrations/132_update_enqueue_workflow.sql
var migration132SQL string

//go:embed migrations/132_set_enqueue_workflow_search_path.sql
var migration132SearchPathSQL string

//go:embed migrations/132_set_workflow_status_timestamp_defaults.sql
var migration132TimestampDefaultsSQL string

//go:embed migrations/133_set_workflow_input_retention_default.sql
var migration133SQL string

//go:embed migrations/134_add_workflow_status_archive_pending.sql
var migration134SQL string

//go:embed migrations/135_create_workflow_status_archive_pending_index.sql
var migration135SQL string

//go:embed migrations/136_add_workflow_status_result_waiter_ids.sql
var migration136SQL string

//go:embed migrations/137_add_workflow_status_object_columns.sql
var migration137SQL string

//go:embed migrations/138_create_durable_object_state.sql
var migration138SQL string

//go:embed migrations/139_add_workflow_schedules_object_columns.sql
var migration139SQL string

//go:embed migrations/140_create_workflow_status_object_index.sql
var migration140SQL string

//go:embed migrations/141_update_enqueue_workflow.sql
var migration141SQL string

//go:embed migrations/141_set_enqueue_workflow_search_path.sql
var migration141SearchPathSQL string

//go:embed migrations/142_create_workflow_status_object_id_index.sql
var migration142SQL string

type MigrationFile struct {
	Version int64
	SQL     string
	Online  bool
}

const SharedMigrationBase = 100

const (
	MigrationTable = "dbos_migrations"

	// Notification channels
	_DBOS_NOTIFICATIONS_CHANNEL   = "dbos_notifications_channel"
	_DBOS_WORKFLOW_EVENTS_CHANNEL = "dbos_workflow_events_channel"
	_DBOS_STREAMS_CHANNEL         = "dbos_streams_channel"

	// Stream sentinel value for closure
	StreamClosedSentinel = "__DBOS_STREAM_CLOSED__"

	// How often a blocked recv/getEvent waiter re-checks the database for a row
	// whose notification it may have missed.
	_NOTIFICATION_FALLBACK_RECHECK_INTERVAL = 60 * time.Second

	// Database retry timeouts
	_DB_CONNECTION_RETRY_BASE_DELAY = 1 * time.Second
	_DB_CONNECTION_RETRY_FACTOR     = 2
	_DB_CONNECTION_MAX_DELAY        = 120 * time.Second
)

// Polling intervals. Tests shorten them.
var (
	// How often a polling handle re-reads its workflow's status.
	DBRetryInterval = 1 * time.Second
	// How often the poller re-checks recv/getEvent waiters when LISTEN/NOTIFY is unavailable.
	NotificationPollInterval = 1 * time.Second
)

// returns the CONCURRENTLY keyword for online index DDL.
func concurrentlyKw(isCockroach bool) string {
	if isCockroach {
		return ""
	}
	return "CONCURRENTLY"
}

// BuildMigrations renders the full list of migrations against the target schema.
func BuildMigrations(schema string, isCockroach bool) []MigrationFile {
	sanitizedSchema := pgx.Identifier{schema}.Sanitize()

	migration1SQLProcessed := fmt.Sprintf(migration1SQL,
		sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema,
		sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema,
		sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema)
	if !isCockroach {
		migration1ListenNotifySQLProcessed := fmt.Sprintf(migration1ListenNotifySQL,
			sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema)
		migration1SQLProcessed = migration1SQLProcessed + "\n" + migration1ListenNotifySQLProcessed
	}

	c := concurrentlyKw(isCockroach)

	// Migration 20 is a Postgres-only function-hardening pass; on CockroachDB
	// it is a no-op (the version row still advances).
	migration20SQLProcessed := ""
	if !isCockroach {
		migration20SQLProcessed = fmt.Sprintf(migration20SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema)
	}

	// Migration 28 drops the legacy uq_workflow_status_queue_name_dedup_id
	// constraint. CockroachDB exposes it as an index (DROP INDEX ... CASCADE);
	// Postgres exposes it as a table constraint (ALTER TABLE DROP CONSTRAINT).
	// This is a fast catalog op, so CONCURRENTLY is not used in either path.
	migration28File := migration28SQL
	if isCockroach {
		migration28File = migration28CockroachSQL
	}
	migration28SQLProcessed := fmt.Sprintf(migration28File, sanitizedSchema)

	// Migration 38 replaces enqueue_workflow with a signature adding
	// authenticated_user, authenticated_roles, and delay_until_epoch_ms. The
	// DROP/CREATE base runs everywhere; the trailing search_path hardening is
	// Postgres-only (CockroachDB rejects ALTER FUNCTION ... SET).
	migration38SQLProcessed := fmt.Sprintf(migration38SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema)
	if !isCockroach {
		migration38SQLProcessed = migration38SQLProcessed + "\n" + fmt.Sprintf(migration38SearchPathSQL, sanitizedSchema)
	}

	// Migration 39 installs the streams notification trigger. Gated on
	// LISTEN/NOTIFY support, mirroring the migration 1 triggers; on CockroachDB
	// it is a no-op (the version row still advances).
	migration39SQLProcessed := ""
	if !isCockroach {
		migration39SQLProcessed = fmt.Sprintf(migration39SQL,
			sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema)
	}

	// Migrations 43 and 44 drop the streams and workflow_events triggers
	// installed by migrations 39 and 1. Both are gated like the triggers they
	// remove: on CockroachDB they were never created, so this is a no-op (the
	// version row still advances).
	migration43SQLProcessed, migration44SQLProcessed := "", ""
	if !isCockroach {
		migration43SQLProcessed = fmt.Sprintf(migration43SQL, sanitizedSchema, sanitizedSchema)
		migration44SQLProcessed = fmt.Sprintf(migration44SQL, sanitizedSchema, sanitizedSchema)
	}

	// Migration 105 replaces enqueue_workflow with a signature adding a
	// trailing application_name. Like migration 38, the DROP/CREATE base runs
	// everywhere and the search_path hardening is Postgres-only.
	migration105SQLProcessed := fmt.Sprintf(migration105SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema)
	if !isCockroach {
		migration105SQLProcessed = migration105SQLProcessed + "\n" + fmt.Sprintf(migration105SearchPathSQL, sanitizedSchema)
	}

	migration113SQLProcessed := fmt.Sprintf(migration113SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema)
	if !isCockroach {
		migration113SQLProcessed = migration113SQLProcessed + "\n" + fmt.Sprintf(migration113SearchPathSQL, sanitizedSchema)
	}

	migration130SQLProcessed := fmt.Sprintf(migration130SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema)
	if !isCockroach {
		migration130SQLProcessed = migration130SQLProcessed + "\n" + fmt.Sprintf(migration130SearchPathSQL, sanitizedSchema)
	}

	migration132SQLProcessed := fmt.Sprintf(migration132SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema)
	if !isCockroach {
		migration132SQLProcessed = migration132SQLProcessed + "\n" + fmt.Sprintf(migration132SearchPathSQL, sanitizedSchema)
	}
	migration132SQLProcessed = migration132SQLProcessed + "\n" + fmt.Sprintf(migration132TimestampDefaultsSQL, sanitizedSchema)

	migration141SQLProcessed := fmt.Sprintf(migration141SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema)
	if !isCockroach {
		migration141SQLProcessed = migration141SQLProcessed + "\n" + fmt.Sprintf(migration141SearchPathSQL, sanitizedSchema)
	}

	return []MigrationFile{
		{Version: 1, SQL: migration1SQLProcessed},
		{Version: 2, SQL: fmt.Sprintf(migration2SQL, sanitizedSchema)},
		{Version: 3, SQL: fmt.Sprintf(migration3SQL, sanitizedSchema)},
		{Version: 4, SQL: fmt.Sprintf(migration4SQL, sanitizedSchema, sanitizedSchema)},
		{Version: 5, SQL: fmt.Sprintf(migration5SQL, sanitizedSchema)},
		{Version: 6, SQL: fmt.Sprintf(migration6SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema)},
		{Version: 7, SQL: fmt.Sprintf(migration7SQL, sanitizedSchema)},
		{Version: 8, SQL: fmt.Sprintf(migration8SQL, sanitizedSchema, sanitizedSchema)},
		{Version: 9, SQL: fmt.Sprintf(migration9SQL, sanitizedSchema)},
		{Version: 10, SQL: fmt.Sprintf(migration10SQL, schema, sanitizedSchema)},
		{Version: 11, SQL: fmt.Sprintf(migration11SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema)},
		{Version: 12, SQL: fmt.Sprintf(migration12SQL, sanitizedSchema, sanitizedSchema)},
		{Version: 13, SQL: fmt.Sprintf(migration13SQL, sanitizedSchema)},
		{Version: 14, SQL: fmt.Sprintf(migration14SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema)},
		{Version: 15, SQL: fmt.Sprintf(migration15SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema)},
		{Version: 16, SQL: fmt.Sprintf(migration16SQL, sanitizedSchema, sanitizedSchema)},
		{Version: 17, SQL: fmt.Sprintf(migration17SQL, sanitizedSchema)},
		{Version: 18, SQL: fmt.Sprintf(migration18SQL, sanitizedSchema)},
		{Version: 19, SQL: fmt.Sprintf(migration19SQL, sanitizedSchema)},
		{Version: 20, SQL: migration20SQLProcessed},
		{Version: 21, SQL: fmt.Sprintf(migration21SQL, sanitizedSchema)},
		{Version: 22, SQL: fmt.Sprintf(migration22SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 23, SQL: fmt.Sprintf(migration23SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 24, SQL: fmt.Sprintf(migration24SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 25, SQL: fmt.Sprintf(migration25SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 26, SQL: fmt.Sprintf(migration26SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 27, SQL: fmt.Sprintf(migration27SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 28, SQL: migration28SQLProcessed},
		{Version: 29, SQL: fmt.Sprintf(migration29SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 30, SQL: fmt.Sprintf(migration30SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 31, SQL: fmt.Sprintf(migration31SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 32, SQL: fmt.Sprintf(migration32SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 33, SQL: fmt.Sprintf(migration33SQL, sanitizedSchema)},
		{Version: 34, SQL: fmt.Sprintf(migration34SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 35, SQL: fmt.Sprintf(migration35SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 36, SQL: fmt.Sprintf(migration36SQL, sanitizedSchema, sanitizedSchema)},
		{Version: 37, SQL: fmt.Sprintf(migration37SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 38, SQL: migration38SQLProcessed},
		{Version: 39, SQL: migration39SQLProcessed},
		{Version: 40, SQL: fmt.Sprintf(migration40SQL, sanitizedSchema, sanitizedSchema)},
		{Version: 41, SQL: fmt.Sprintf(migration41SQL, sanitizedSchema, sanitizedSchema)},
		{Version: 42, SQL: fmt.Sprintf(migration42SQL, sanitizedSchema, sanitizedSchema)},
		{Version: 43, SQL: migration43SQLProcessed},
		{Version: 44, SQL: migration44SQLProcessed},
		{Version: 45, SQL: fmt.Sprintf(migration45SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 46, SQL: fmt.Sprintf(migration46SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 47, SQL: fmt.Sprintf(migration47SQL, c, sanitizedSchema), Online: !isCockroach},
		// Versions from SharedMigrationBase on are defined identically by
		// every DBOS SDK; new migrations must be added to all of them.
		{Version: 100, SQL: fmt.Sprintf(migration100SQL, sanitizedSchema)},
		{Version: 101, SQL: fmt.Sprintf(migration101SQL, sanitizedSchema)},
		{Version: 102, SQL: fmt.Sprintf(migration102SQL, sanitizedSchema)},
		{Version: 103, SQL: fmt.Sprintf(migration103SQL, sanitizedSchema)},
		{Version: 104, SQL: fmt.Sprintf(migration104SQL, sanitizedSchema)},
		{Version: 105, SQL: migration105SQLProcessed},
		{Version: 106, SQL: fmt.Sprintf(migration106SQL, sanitizedSchema)},
		{Version: 107, SQL: fmt.Sprintf(migration107SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 108, SQL: fmt.Sprintf(migration108SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema)},
		{Version: 109, SQL: fmt.Sprintf(migration109SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema, sanitizedSchema)},
		{Version: 110, SQL: fmt.Sprintf(migration110SQL, sanitizedSchema)},
		{Version: 111, SQL: fmt.Sprintf(migration111SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 112, SQL: fmt.Sprintf(migration112SQL, sanitizedSchema, sanitizedSchema)},
		{Version: 113, SQL: migration113SQLProcessed},
		{Version: 114, SQL: fmt.Sprintf(migration114SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 115, SQL: fmt.Sprintf(migration115SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 116, SQL: fmt.Sprintf(migration116SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 117, SQL: fmt.Sprintf(migration117SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 118, SQL: fmt.Sprintf(migration118SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 119, SQL: fmt.Sprintf(migration119SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 120, SQL: fmt.Sprintf(migration120SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 121, SQL: fmt.Sprintf(migration121SQL, sanitizedSchema)},
		{Version: 122, SQL: fmt.Sprintf(migration122SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 123, SQL: fmt.Sprintf(migration123SQL, sanitizedSchema)},
		{Version: 124, SQL: fmt.Sprintf(migration124SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 125, SQL: fmt.Sprintf(migration125SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 126, SQL: fmt.Sprintf(migration126SQL, sanitizedSchema)},
		{Version: 127, SQL: fmt.Sprintf(migration127SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 128, SQL: fmt.Sprintf(migration128SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 129, SQL: fmt.Sprintf(migration129SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 130, SQL: migration130SQLProcessed},
		{Version: 131, SQL: fmt.Sprintf(migration131SQL, sanitizedSchema, sanitizedSchema)},
		{Version: 132, SQL: migration132SQLProcessed},
		{Version: 133, SQL: fmt.Sprintf(migration133SQL, sanitizedSchema)},
		{Version: 134, SQL: fmt.Sprintf(migration134SQL, sanitizedSchema)},
		{Version: 135, SQL: fmt.Sprintf(migration135SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 136, SQL: fmt.Sprintf(migration136SQL, sanitizedSchema)},
		{Version: 137, SQL: fmt.Sprintf(migration137SQL, sanitizedSchema, sanitizedSchema)},
		{Version: 138, SQL: fmt.Sprintf(migration138SQL, sanitizedSchema)},
		{Version: 139, SQL: fmt.Sprintf(migration139SQL, sanitizedSchema, sanitizedSchema, sanitizedSchema)},
		{Version: 140, SQL: fmt.Sprintf(migration140SQL, c, sanitizedSchema), Online: !isCockroach},
		{Version: 141, SQL: migration141SQLProcessed},
		{Version: 142, SQL: fmt.Sprintf(migration142SQL, c, sanitizedSchema), Online: !isCockroach},
	}
}

// currentMigrationVersion reports the version recorded for the schema, or 0 if
// the schema, the migration table, or its version row is missing.
func currentMigrationVersion(ctx context.Context, pool *pgxpool.Pool, schema string) (int64, error) {
	var schemaExists bool
	err := pool.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name = $1)`,
		schema).Scan(&schemaExists)
	if err != nil {
		return 0, fmt.Errorf("failed to check if schema %s exists: %v", schema, err)
	}
	if !schemaExists {
		return 0, nil
	}

	var tableExists bool
	err = pool.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)`,
		schema, MigrationTable).Scan(&tableExists)
	if err != nil {
		return 0, fmt.Errorf("failed to check if migration table exists: %v", err)
	}
	if !tableExists {
		return 0, nil
	}

	var currentVersion int64
	q := fmt.Sprintf("SELECT version FROM %s.%s LIMIT 1", pgx.Identifier{schema}.Sanitize(), MigrationTable)
	err = pool.QueryRow(ctx, q).Scan(&currentVersion)
	if err != nil && err != pgx.ErrNoRows {
		return 0, fmt.Errorf("failed to get current migration version: %v", err)
	}
	return currentVersion, nil
}

// ShouldMigrate reports whether any migration work remains for the schema.
// Returns true if the schema is missing, the dbos_migrations table is missing,
// or the recorded version is behind the latest.
func ShouldMigrate(ctx context.Context, pool *pgxpool.Pool, schema string, isCockroach bool) (bool, error) {
	currentVersion, err := currentMigrationVersion(ctx, pool, schema)
	if err != nil {
		return false, err
	}
	migrations := BuildMigrations(schema, isCockroach)
	return currentVersion < migrations[len(migrations)-1].Version, nil
}

// VerifyMigrations checks the schema is at the version this build requires,
// creating and changing nothing.
func VerifyMigrations(ctx context.Context, pool *pgxpool.Pool, schema string, isCockroach bool, logger *slog.Logger) error {
	currentVersion, err := currentMigrationVersion(ctx, pool, schema)
	if err != nil {
		return err
	}
	migrations := BuildMigrations(schema, isCockroach)
	requiredVersion := migrations[len(migrations)-1].Version
	// A database ahead of this build belongs to a newer peer, which the migration runner also tolerates.
	if currentVersion < requiredVersion {
		databaseLabel := pool.Config().ConnConfig.Database
		if masked, maskErr := MaskPassword(pool.Config().ConnString()); maskErr == nil {
			databaseLabel = masked
		}
		return models.NewUnmigratedDatabaseError(databaseLabel, currentVersion, requiredVersion)
	}
	logger.Debug("System database schema version satisfies the required version", "current_version", currentVersion, "required_version", requiredVersion)
	return nil
}

// CleanupInvalidIndexes drops indexes left in an INVALID state by a prior
// failed CREATE INDEX CONCURRENTLY. Such indexes are not used by the planner
// but block recreating an index of the same name. Must be called before
// retrying an online migration.
func CleanupInvalidIndexes(ctx context.Context, pool *pgxpool.Pool, schema string, logger *slog.Logger) error {
	q := `SELECT i.relname FROM pg_index ix
	      JOIN pg_class i ON i.oid = ix.indexrelid
	      JOIN pg_class t ON t.oid = ix.indrelid
	      JOIN pg_namespace n ON n.oid = t.relnamespace
	      WHERE NOT ix.indisvalid AND n.nspname = $1`
	rows, err := pool.Query(ctx, q, schema)
	if err != nil {
		return fmt.Errorf("failed to list invalid indexes: %v", err)
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return fmt.Errorf("failed to scan invalid index name: %v", err)
		}
		names = append(names, name)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to iterate invalid indexes: %v", err)
	}
	sanitizedSchema := pgx.Identifier{schema}.Sanitize()
	for _, name := range names {
		if logger != nil {
			logger.Warn("dropping invalid index left by a prior failed migration", "schema", schema, "index", name)
		}
		dropQ := fmt.Sprintf(`DROP INDEX CONCURRENTLY IF EXISTS %s.%s`, sanitizedSchema, pgx.Identifier{name}.Sanitize())
		if _, err := pool.Exec(ctx, dropQ); err != nil {
			return fmt.Errorf("failed to drop invalid index %s.%s: %v", schema, name, err)
		}
	}
	return nil
}

func writeMigrationVersion(ctx context.Context, exec interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, schema string, version int64, lastApplied int64) error {
	sanitizedSchema := pgx.Identifier{schema}.Sanitize()
	if lastApplied == 0 {
		insertQuery := fmt.Sprintf("INSERT INTO %s.%s (version) VALUES ($1)", sanitizedSchema, MigrationTable)
		if _, err := exec.Exec(ctx, insertQuery, version); err != nil {
			return fmt.Errorf("failed to insert migration version %d: %v", version, err)
		}
	} else {
		updateQuery := fmt.Sprintf("UPDATE %s.%s SET version = $1", sanitizedSchema, MigrationTable)
		if _, err := exec.Exec(ctx, updateQuery, version); err != nil {
			return fmt.Errorf("failed to update migration version to %d: %v", version, err)
		}
	}
	return nil
}

func RunMigrations(ctx context.Context, pool *pgxpool.Pool, schema string, isCockroach bool, logger *slog.Logger) error {
	migrations := BuildMigrations(schema, isCockroach)
	sanitizedSchema := pgx.Identifier{schema}.Sanitize()

	// Schema + migrations table setup in a single short transaction.
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %v", err)
	}
	defer tx.Rollback(ctx)
	var schemaExists bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name = $1)`,
		schema).Scan(&schemaExists); err != nil {
		return fmt.Errorf("failed to check if schema %s exists: %v", schema, err)
	}
	if !schemaExists {
		createSchemaQuery := fmt.Sprintf("CREATE SCHEMA %s", sanitizedSchema)
		if _, err := tx.Exec(ctx, createSchemaQuery); err != nil {
			return fmt.Errorf("failed to create schema %s: %v", schema, err)
		}
	}
	var migrationTableExists bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)`,
		schema, MigrationTable).Scan(&migrationTableExists); err != nil {
		return fmt.Errorf("failed to check if migration table exists: %v", err)
	}
	if !migrationTableExists {
		createTableQuery := fmt.Sprintf(`CREATE TABLE %s.%s (version BIGINT NOT NULL PRIMARY KEY)`,
			sanitizedSchema, MigrationTable)
		if _, err := tx.Exec(ctx, createTableQuery); err != nil {
			return fmt.Errorf("failed to create migrations table: %v", err)
		}
	}
	var currentVersion int64
	q := fmt.Sprintf("SELECT version FROM %s.%s LIMIT 1", sanitizedSchema, MigrationTable)
	if err := tx.QueryRow(ctx, q).Scan(&currentVersion); err != nil && err != pgx.ErrNoRows {
		return fmt.Errorf("failed to get current migration version: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit migration setup transaction: %v", err)
	}

	// Apply pending migrations one at a time.
	invalidIndexesCleaned := false
	for _, migration := range migrations {
		if migration.Version <= currentVersion {
			continue
		}

		if migration.Online {
			// Online migrations must run outside a transaction so PostgreSQL will accept CREATE/DROP INDEX CONCURRENTLY.
			// Before the first online migration, sweep up any indexes left INVALID by a prior crashed run.
			// The version bump is necessarily a second, non-atomic round-trip. If it fails and must re-run, re-executing the migration has to be safe.
			if !invalidIndexesCleaned {
				if err := CleanupInvalidIndexes(ctx, pool, schema, logger); err != nil {
					return err
				}
				invalidIndexesCleaned = true
			}
			if _, err := pool.Exec(ctx, migration.SQL); err != nil {
				return fmt.Errorf("failed to execute migration %d: %v", migration.Version, err)
			}
			if err := writeMigrationVersion(ctx, pool, schema, migration.Version, currentVersion); err != nil {
				return err
			}
			currentVersion = migration.Version
			continue
		}

		if err := applyCatalogMigration(ctx, pool, schema, sanitizedSchema, migration, isCockroach, currentVersion); err != nil {
			return err
		}
		currentVersion = migration.Version
	}

	return nil
}

// applyCatalogMigration runs a single non-online migration and its version bump in one transaction.
func applyCatalogMigration(
	ctx context.Context,
	pool *pgxpool.Pool,
	schema, sanitizedSchema string,
	migration MigrationFile,
	isCockroach bool,
	currentVersion int64,
) error {
	mtx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction for migration %d: %v", migration.Version, err)
	}
	defer mtx.Rollback(ctx)

	switch {
	case migration.Version == 10 && isCockroach:
		// CockroachDB does not support the DO block used by the Postgres
		// migration file; run the equivalent logic at the application layer
		// inside the same transaction.
		if err := applyCockroachMigration10(ctx, mtx, schema, sanitizedSchema); err != nil {
			return err
		}
	case strings.TrimSpace(migration.SQL) == "":
		// No-op migration (e.g. migration 20 on CockroachDB). Still advance
		// the version row so we don't re-evaluate it next time.
	default:
		if _, err := mtx.Exec(ctx, migration.SQL); err != nil {
			return fmt.Errorf("failed to execute migration %d: %v", migration.Version, err)
		}
	}

	if err := writeMigrationVersion(ctx, mtx, schema, migration.Version, currentVersion); err != nil {
		return err
	}
	if err := mtx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit migration %d: %v", migration.Version, err)
	}
	return nil
}

// applyCockroachMigration10 applies migration 10 on CockroachDB, which does
// not support the DO block used by the Postgres migration file.
func applyCockroachMigration10(ctx context.Context, tx pgx.Tx, schema, sanitizedSchema string) error {
	rows, err := tx.Query(ctx, migration10CheckCockroachSQL, schema)
	if err != nil {
		return fmt.Errorf("failed to check notifications primary key for migration 10: %v", err)
	}
	hasPK := rows.Next()
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("failed to check notifications primary key for migration 10: %v", err)
	}
	if !hasPK {
		alterQuery := fmt.Sprintf(migration10AddCockroachSQL, sanitizedSchema)
		if _, err := tx.Exec(ctx, alterQuery); err != nil {
			return fmt.Errorf("failed to execute migration 10: %v", err)
		}
	}
	return nil
}

// SystemDatabaseBackend connects DBOS to a caller-owned SQL system database.
// Pool and Dialect must be safe for concurrent use and refer to the same
// database throughout the lifetime of the context. DBOS never closes the pool.
// The dialect must support polling (SupportsListenNotify returns false).
type SystemDatabaseBackend interface {
	Pool() Pool
	Dialect() Dialect
	// Migrate brings schema up to date, including on concurrent launches.
	Migrate(ctx context.Context, schema string) error
	// VerifyMigrations checks schema without changing it. Clients and contexts
	// with SkipMigrations set call this instead of Migrate.
	VerifyMigrations(ctx context.Context, schema string) error
}

// NilBackendValue checks for a missing backend, pool, or dialect, including typed nil pointers.
func NilBackendValue(v any) bool {
	rv := reflect.ValueOf(v)
	return v == nil || (rv.Kind() == reflect.Pointer && rv.IsNil())
}

type NewSystemDatabaseInput struct {
	Backend                      SystemDatabaseBackend
	DatabaseURL                  string
	DatabaseSchema               string
	CustomPool                   *pgxpool.Pool
	CustomSqliteDB               *sql.DB
	Logger                       *slog.Logger
	AppName                      string
	ConnectionAppName            string
	StartupTimeout               time.Duration
	IdleTransactionTimeout       time.Duration // idle_in_transaction_session_timeout for a pool we create; zero or less leaves the server's setting
	NotificationCoalesceInterval time.Duration
	DisableListener              bool // hold no LISTEN connection; waiters are woken by polling
	SkipMigrations               bool
	Sharding                     ShardingBackendFactory // When set, builds a sharded system database backend.
	// EncodeScheduledInput serializes the input of a schedule-created workflow
	// (backfill/trigger). Injected by the caller to keep serialization concerns
	// out of the system database.
	EncodeScheduledInput func(ctx context.Context, workflowName, objectName string, scheduledTime time.Time, scheduleContext json.RawMessage) (encoded *string, serialization string, err error)
}

func startupError(ctx context.Context, timeout time.Duration, phase string, pool *pgxpool.Pool, err error) error {
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return err
	}
	if pool != nil {
		stat := pool.Stat()
		if stat.MaxConns() > 0 && stat.AcquiredConns() >= stat.MaxConns() {
			return fmt.Errorf("system database startup timed out after %s while %s: connection pool has no free connections (acquired=%d, max=%d); increase pool capacity or release checked-out connections: %w",
				timeout, phase, stat.AcquiredConns(), stat.MaxConns(), context.DeadlineExceeded)
		}
	}
	return fmt.Errorf("system database startup timed out after %s while %s; check database connectivity, pool capacity, and blocking database locks: %w", timeout, phase, context.DeadlineExceeded)
}

// RenderSQL formats a canonical pg-style query string with sprintf and runs
// it through the dialect's rewrite pass. Use this for every sysDB query that
// must work on both pg and sqlite — it converts $N placeholders to ?N for
// sqlite while leaving pg unchanged.
func (s *SysDB) RenderSQL(format string, args ...any) string {
	return s.dialect.RewriteQuery(fmt.Sprintf(format, args...))
}

// RoundUpUnixMilli is t.UnixMilli() rounded up: a stored deadline is never before the time asked.
func RoundUpUnixMilli(t time.Time) int64 {
	return t.Add(time.Millisecond - 1).UnixMilli()
}

// roundUpMilliseconds is d.Milliseconds() rounded up.
func roundUpMilliseconds(d time.Duration) int64 {
	ms := d / time.Millisecond
	if d%time.Millisecond > 0 {
		ms++
	}
	return int64(ms)
}

// maxEpochMs is the largest value a millisecond column can hold. A deadline that
// would pass it saturates here, as in the other SDKs: a queued timeout from
// another language (Java's Long.MAX_VALUE) must not overflow the dequeue.
const maxEpochMs = "9223372036854775807"

// msToDuration converts stored milliseconds to a Duration, saturating at the
// largest Duration instead of wrapping around to a negative one.
func msToDuration(ms int64) time.Duration {
	if ms > math.MaxInt64/int64(time.Millisecond) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(ms) * time.Millisecond
}

// maxTimeMs is the start of year 9999 UTC: a later time fails Time.MarshalJSON in some time zone.
var maxTimeMs = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()

// msToTime converts stored epoch milliseconds to a Time, clamped at maxTimeMs.
func msToTime(ms int64) time.Time {
	return time.UnixMilli(min(ms, maxTimeMs))
}

const DefaultIdleTransactionTimeout = time.Minute

const MaxIdleTransactionTimeout = time.Duration(math.MaxInt32) * time.Millisecond

func connConfigSetsIdleTransactionTimeout(config *pgx.ConnConfig) bool {
	if _, ok := config.RuntimeParams["idle_in_transaction_session_timeout"]; ok {
		return true
	}
	return strings.Contains(config.RuntimeParams["options"], "idle_in_transaction_session_timeout")
}

// reports whether the connection string specifies pool_max_conns
func connStringSetsPoolMaxConns(connString string) bool {
	if u, err := url.Parse(connString); err == nil && u.Scheme != "" {
		return u.Query().Has("pool_max_conns")
	}
	for field := range strings.FieldsSeq(connString) {
		if strings.HasPrefix(field, "pool_max_conns=") {
			return true
		}
	}
	return false
}

// NewSystemDatabase creates a new SystemDatabase instance and runs migrations,
// or verifies them under SkipMigrations.
func NewSystemDatabase(ctx context.Context, inputs NewSystemDatabaseInput) (SystemDatabase, error) {
	// Dereference fields from inputs
	databaseURL := inputs.DatabaseURL
	databaseSchema := inputs.DatabaseSchema
	customPool := inputs.CustomPool
	customSqliteDB := inputs.CustomSqliteDB
	logger := inputs.Logger

	// Validate that schema is provided
	if databaseSchema == "" {
		return nil, fmt.Errorf("database schema cannot be empty")
	}
	if customPool != nil && customSqliteDB != nil {
		return nil, fmt.Errorf("customPool and customSqliteDB are mutually exclusive")
	}

	if backend := inputs.Backend; backend != nil {
		if customPool != nil || customSqliteDB != nil || databaseURL != "" || inputs.Sharding != nil {
			return nil, errors.New("a custom system database backend requires an unsharded database and no other connection settings")
		}
		if NilBackendValue(backend) {
			return nil, errors.New("system database backend cannot be nil")
		}
		pool, dialect := backend.Pool(), backend.Dialect()
		if NilBackendValue(pool) || NilBackendValue(dialect) || dialect.Name() == "" || dialect.SupportsListenNotify() {
			return nil, errors.New("a custom system database backend requires a pool and a named dialect with LISTEN/NOTIFY disabled")
		}
		migrate, phase := backend.Migrate, "running system database migrations"
		if inputs.SkipMigrations {
			migrate, phase = backend.VerifyMigrations, "verifying system database migrations"
		}
		ctx = WithRetryDialect(ctx, dialect)
		if err := Retry(ctx, func() error { return migrate(ctx, databaseSchema) }, WithRetrierLogger(logger)); err != nil {
			return nil, startupError(ctx, inputs.StartupTimeout, phase, nil, fmt.Errorf("%s: %w", phase, err))
		}
		if err := pool.Ping(ctx); err != nil {
			return nil, startupError(ctx, inputs.StartupTimeout, "pinging the system database", nil, err)
		}
		return newPollingSystemDatabase(inputs, pool, dialect, true), nil
	}

	sharded := inputs.Sharding != nil
	if sharded {
		if customSqliteDB != nil {
			return nil, errors.New("a sharded system database must be Postgres-compatible, not SQLite")
		}
		if customPool == nil {
			if dialectName, err := DetectDialect(databaseURL); err == nil && dialectName == DialectSQLite {
				return nil, errors.New("a sharded system database must be Postgres-compatible, not SQLite")
			}
		}
	}

	// Dispatch sqlite first
	if customSqliteDB != nil {
		systemDB, err := newSqliteSystemDatabase(ctx, inputs)
		if err != nil {
			return nil, startupError(ctx, inputs.StartupTimeout, "initializing the SQLite system database", nil, err)
		}
		return systemDB, nil
	}
	if customPool == nil {
		dialectName, err := DetectDialect(databaseURL)
		if err != nil {
			return nil, err
		}
		if dialectName == DialectSQLite {
			systemDB, err := newSqliteSystemDatabase(ctx, inputs)
			if err != nil {
				return nil, startupError(ctx, inputs.StartupTimeout, "initializing the SQLite system database", nil, err)
			}
			return systemDB, nil
		}
	}

	// Configure a connection pool
	var pool *pgxpool.Pool
	if customPool != nil {
		logger.Info("Using custom database connection pool")
		// Verify the pool is valid
		poolConn, err := customPool.Acquire(ctx)
		if err != nil {
			return nil, startupError(ctx, inputs.StartupTimeout, "acquiring a connection from the custom pool", customPool, fmt.Errorf("failed to validate custom pool: %w", err))
		}
		err = poolConn.Ping(ctx)
		poolConn.Release()
		if err != nil {
			return nil, startupError(ctx, inputs.StartupTimeout, "validating the custom pool", customPool, fmt.Errorf("failed to validate custom pool: %w", err))
		}
		pool = customPool
	} else {
		// Parse the connection string to get a config
		config, err := pgxpool.ParseConfig(databaseURL)
		if err != nil {
			return nil, fmt.Errorf("failed to parse database URL: %v", err)
		}

		// Set pool configuration. pgxpool.ParseConfig already applied a
		// pool_max_conns given in the URL; only default it when absent.
		if !connStringSetsPoolMaxConns(databaseURL) {
			config.MaxConns = 20
		}
		config.MinConns = 0
		config.MaxConnLifetime = time.Hour
		config.MaxConnIdleTime = time.Minute * 5

		// Add acquire timeout to prevent indefinite blocking
		config.ConnConfig.ConnectTimeout = 10 * time.Second

		if config.ConnConfig.RuntimeParams == nil {
			config.ConnConfig.RuntimeParams = make(map[string]string)
		}
		// Set application_name parameter if provided
		if inputs.ConnectionAppName != "" {
			config.ConnConfig.RuntimeParams["application_name"] = inputs.ConnectionAppName
		}
		if inputs.IdleTransactionTimeout > 0 && !connConfigSetsIdleTransactionTimeout(config.ConnConfig) {
			timeoutMs := max(int64(1), (inputs.IdleTransactionTimeout.Nanoseconds()+int64(time.Millisecond)-1)/int64(time.Millisecond))
			config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
				_, err := conn.Exec(ctx, fmt.Sprintf("SET idle_in_transaction_session_timeout = %d", timeoutMs))
				return err
			}
		}

		// Create pool with configuration
		newPool, err := pgxpool.NewWithConfig(ctx, config)
		if err != nil {
			return nil, fmt.Errorf("failed to create connection pool: %v", err)
		}
		pool = newPool
	}

	// Displaying Masked Database URL
	maskedDatabaseURL, err := MaskPassword(pool.Config().ConnString())
	if err != nil {
		logger.Error("Failed to parse database URL", "error", err)
		return nil, fmt.Errorf("failed to parse database URL: %v", err)
	}
	logger.Info("Connecting to system database", "database_url", maskedDatabaseURL, "schema", databaseSchema)

	if customPool == nil && !inputs.SkipMigrations && !sharded { // sharded db must be installed ahead of time.
		// Create the database if it doesn't exist
		if err := Retry(ctx, func() error {
			return createDatabaseIfNotExists(ctx, pool, logger)
		}, WithRetrierLogger(logger)); err != nil {
			pool.Close()
			return nil, startupError(ctx, inputs.StartupTimeout, "connecting to or creating the system database", pool, fmt.Errorf("failed to create database: %w", err))
		}
	}

	// Detect if we're running CockroachDB
	// This must happen after we ensured the database exist
	conn, err := pool.Acquire(ctx)
	if err != nil {
		if customPool == nil {
			pool.Close()
		}
		return nil, startupError(ctx, inputs.StartupTimeout, "acquiring a connection to detect database type", pool, fmt.Errorf("failed to acquire connection to detect database type: %w", err))
	}
	isCockroach := IsCockroachDB(conn.Conn())
	// Release before any error path calls pool.Close(): Close blocks until all
	// acquired connections are returned, so a deferred Release would deadlock.
	conn.Release()
	if isCockroach {
		logger.Info("Detected CockroachDB")
	}

	closePool := func() {
		if customPool == nil {
			pool.Close()
		}
	}

	var sharding ShardingBackend
	if sharded {
		if isCockroach {
			closePool()
			return nil, errors.New("a sharded system database must be Postgres, behind a router such as PgDog or a Citus coordinator, not CockroachDB")
		}
		sharding, err = inputs.Sharding(ctx, ShardingBackendInput{Pool: pool, Schema: databaseSchema, AppName: inputs.AppName, Logger: logger})
		if err != nil {
			closePool()
			return nil, fmt.Errorf("failed to initialize the sharded system database: %w", err)
		}
		migrate, phase := sharding.Migrate, "running sharded system database migrations"
		if inputs.SkipMigrations {
			migrate, phase = sharding.VerifyMigrations, "verifying sharded system database migrations"
		}
		if err := Retry(ctx, func() error { return migrate(ctx) }, WithRetrierLogger(logger)); err != nil {
			closePool()
			if errors.Is(err, context.DeadlineExceeded) {
				return nil, startupError(ctx, inputs.StartupTimeout, phase, pool, err)
			}
			return nil, fmt.Errorf("%s: %w", phase, err)
		}
		// Configuration doesn't specify sharing: is the schema sharded?
	} else if heldSharded, err := holdsShardedSchema(ctx, pool, databaseSchema); err != nil {
		closePool()
		return nil, startupError(ctx, inputs.StartupTimeout, "checking the system database schema", pool, err)
		// The schema is sharded but the configuration doens't request it
	} else if heldSharded {
		closePool()
		return nil, shardedSchemaError(databaseSchema)
	}

	// The sharded schema's migrations are the backend's, run above.
	if !sharded && inputs.SkipMigrations {
		if err := Retry(ctx, func() error {
			return VerifyMigrations(ctx, pool, databaseSchema, isCockroach, logger)
		}, WithRetrierLogger(logger)); err != nil {
			if customPool == nil {
				pool.Close()
			}
			return nil, startupError(ctx, inputs.StartupTimeout, "verifying system database migrations", pool, err)
		}
	} else if !sharded {
		needsMigration, smErr := ShouldMigrate(ctx, pool, databaseSchema, isCockroach)
		if smErr != nil {
			if customPool == nil {
				pool.Close()
			}
			return nil, startupError(ctx, inputs.StartupTimeout, "checking system database migration status", pool, fmt.Errorf("failed to determine migration status: %w", smErr))
		}
		if needsMigration {
			if err := Retry(ctx, func() error {
				return RunMigrations(ctx, pool, databaseSchema, isCockroach, logger)
			}, WithRetrierLogger(logger)); err != nil {
				if customPool == nil {
					pool.Close()
				}
				if errors.Is(err, context.DeadlineExceeded) {
					return nil, err
				}
				return nil, startupError(ctx, inputs.StartupTimeout, "running system database migrations", pool, fmt.Errorf("failed to run migrations: %w", err))
			}
		}
	}

	// Test the connection
	if err := pool.Ping(ctx); err != nil {
		if customPool == nil {
			pool.Close()
		}
		return nil, startupError(ctx, inputs.StartupTimeout, "pinging the system database", pool, fmt.Errorf("failed to ping database: %w", err))
	}

	dialect := Dialect(PostgresDialect{})
	if isCockroach {
		dialect = CockroachDialect{}
	}

	push := dialect.SupportsListenNotify() && !sharded
	coalesceInterval := inputs.NotificationCoalesceInterval
	if coalesceInterval <= 0 {
		coalesceInterval = DefaultNotificationCoalesceInterval
	}

	return &SysDB{
		pool:                         NewPgxPool(pool),
		dialect:                      dialect,
		appName:                      inputs.AppName,
		RecvNotifier:                 newNotifyRegistry(_DBOS_NOTIFICATIONS_CHANNEL, false),
		EventNotifier:                newNotifyRegistry(_DBOS_WORKFLOW_EVENTS_CHANNEL, push),
		streamNotifier:               newNotifyRegistry(_DBOS_STREAMS_CHANNEL, push),
		notificationCoalesceInterval: coalesceInterval,
		encodeScheduledInput:         inputs.EncodeScheduledInput,
		notificationLoopDone:         make(chan struct{}),
		logger:                       logger.With("service", "system_database"),
		schema:                       databaseSchema,
		isCockroachDB:                isCockroach,
		disableListener:              inputs.DisableListener,
		sharded:                      sharded,
		sharding:                     sharding,
		customPool:                   customPool != nil,
	}, nil
}

func newPollingSystemDatabase(inputs NewSystemDatabaseInput, pool Pool, dialect Dialect, custom bool) *SysDB {
	return &SysDB{
		pool:                 pool,
		dialect:              dialect,
		isCockroachDB:        dialect.Name() == DialectCockroach,
		appName:              inputs.AppName,
		RecvNotifier:         newNotifyRegistry(_DBOS_NOTIFICATIONS_CHANNEL, false),
		EventNotifier:        newNotifyRegistry(_DBOS_WORKFLOW_EVENTS_CHANNEL, false),
		streamNotifier:       newNotifyRegistry(_DBOS_STREAMS_CHANNEL, false),
		notificationLoopDone: make(chan struct{}),
		logger:               inputs.Logger.With("service", "system_database"),
		schema:               inputs.DatabaseSchema,
		encodeScheduledInput: inputs.EncodeScheduledInput,
		customPool:           custom,
	}
}

func (s *SysDB) ListenNotifyPool() *pgxpool.Pool {
	if s.dialect == nil || !s.dialect.SupportsListenNotify() || s.sharded {
		return nil
	}
	return PgxPool(s.pool)
}

func (s *SysDB) Schema() string {
	return s.schema
}

// SetPool swaps the underlying pool. Test support only (fault injection);
// must not be called after Launch.
func (s *SysDB) SetPool(p Pool) {
	s.pool = p
}

func (s *SysDB) Launched() bool {
	s.notificationLoopMu.Lock()
	defer s.notificationLoopMu.Unlock()
	return s.launched
}

func (s *SysDB) Pool() Pool {
	return s.pool
}

func (s *SysDB) Dialect() Dialect {
	return s.dialect
}

func (s *SysDB) IsContentionError(err error) bool {
	return s.dialect.IsContentionError(err) || (s.sharding != nil && s.sharding.IsSerializationConflict(err))
}

func (s *SysDB) StreamWakeChannel(ctx context.Context, workflowID, key string) (chan struct{}, func()) {
	payload := waiterPayload(s.resolvedKey(ctx, workflowID), workflowID, key)
	ch := s.streamNotifier.subscribe(payload)
	return ch, func() { s.streamNotifier.unsubscribe(payload, ch) }
}

func (s *SysDB) Launch(ctx context.Context) {
	done := make(chan struct{})
	var notifierDone chan struct{}
	if s.pushesNotifications() {
		notifierDone = make(chan struct{})
	}
	s.notificationLoopMu.Lock()
	s.notificationLoopDone = done
	s.notifierDone = notifierDone
	s.launched = true
	s.notificationLoopMu.Unlock()

	if notifierDone != nil {
		go func() {
			s.notifierLoop(ctx)
			close(notifierDone)
		}()
	}

	if s.disableListener || s.ListenNotifyPool() == nil {
		go func() {
			s.notificationPollerLoop(ctx)
			close(done)
		}()
	} else {
		go func() {
			s.notificationListenerLoop(ctx)
			close(done)
		}()
	}
}

func (s *SysDB) Shutdown(ctx context.Context, timeout time.Duration) []string {
	s.logger.Debug("Shutting down system database")
	var pending []string

	s.notificationLoopMu.Lock()
	launched := s.launched
	done := s.notificationLoopDone
	notifierDone := s.notifierDone
	s.notificationLoopMu.Unlock()
	loopsStopped := true
	if launched {
		// Wait for the notification loop to exit
		// The context should be cancelled prior to calling shutdown
		select {
		case <-done:
		case <-time.After(timeout):
			s.logger.Warn("Notification listener loop did not finish in time", "timeout", timeout)
			pending = append(pending, "notification listener")
			loopsStopped = false
		}
		// Wait for the notifier's final flush before closing the pool, so
		// writes made just before shutdown still wake their waiters.
		if notifierDone != nil {
			select {
			case <-notifierDone:
			case <-time.After(timeout):
				s.logger.Warn("Notifier loop did not finish in time", "timeout", timeout)
				pending = append(pending, "notifier")
				loopsStopped = false
			}
		}
	}

	if s.pool != nil && !s.customPool {
		poolClose := make(chan struct{})
		go func() {
			// Will block until every acquired connection is released
			s.pool.Close()
			close(poolClose)
		}()
		select {
		case <-poolClose:
		case <-time.After(timeout):
			s.logger.Warn("System database connection pool did not close in time", "timeout", timeout)
			pending = append(pending, "connection pool")
		}
	}

	s.RecvNotifier.clear()
	s.EventNotifier.clear()
	s.streamNotifier.clear()

	s.notificationLoopMu.Lock()
	// Stay launched while a background loop is still running so a later
	// Shutdown call waits for it again instead of skipping the check.
	if loopsStopped {
		s.launched = false
	}
	s.notificationLoopMu.Unlock()
	return pending
}

/*******************************/
/******* WORKFLOWS ********/
/*******************************/

type InsertWorkflowResult struct {
	Status            models.WorkflowStatusType
	Name              string
	QueueName         *string
	QueuePartitionKey *string
	Timeout           time.Duration
	WorkflowDeadline  time.Time
	CreatorXID        string
}

type InsertWorkflowStatusDBInput struct {
	Status         models.WorkflowStatus
	Tx             Tx
	CreatorXID     *string
	RejectExisting bool
}

func (s *SysDB) InsertWorkflowStatus(ctx context.Context, input InsertWorkflowStatusDBInput) (*InsertWorkflowResult, error) {
	if input.Tx == nil {
		return nil, errors.New("transaction is required for InsertWorkflowStatus")
	}
	if input.RejectExisting && input.CreatorXID == nil {
		return nil, errors.New("a creator token is required to reject an existing workflow ID")
	}
	// A sharded database stores every workflow under an explicit key, which it never infers.
	var shardKey, parentShardKey string
	if s.sharded {
		if input.Status.ObjectName != "" || input.Status.ObjectID != "" {
			return nil, unsupportedWhenSharded("A workflow on a durable object")
		}
		if input.Status.ShardKey == "" {
			return nil, models.NewInvalidOptionError(fmt.Sprintf(
				"Workflow %s has no shard key. On a sharded system database, start or enqueue every workflow under an "+
					"explicit shard key, with dbos.WithShardKey or dbos.WithEnqueueShardKey", input.Status.ID))
		}
		if input.Status.DeduplicationID != "" {
			return nil, unsupportedWhenSharded("Deduplication (a deduplication ID could only be unique within one shard key)")
		}
		shardKey, parentShardKey = input.Status.ShardKey, input.Status.ParentShardKey
		if parentShardKey == "" && input.Status.ParentWorkflowID != "" {
			var err error
			if parentShardKey, err = s.ownKeyOf(ctx, input.Status.ParentWorkflowID); err != nil {
				return nil, err
			}
		}
	} else if input.Status.ShardKey != "" {
		return nil, errShardKeyUnsharded
	}

	// Set default values
	attempts := 1
	if input.Status.Status == models.WorkflowStatusEnqueued || input.Status.Status == models.WorkflowStatusDelayed {
		attempts = 0
	}

	var delayUntilEpochMs *int64
	if !input.Status.DelayUntil.IsZero() {
		millis := RoundUpUnixMilli(input.Status.DelayUntil)
		delayUntilEpochMs = &millis
	}

	var deadline *int64 = nil
	if !input.Status.Deadline.IsZero() {
		millis := RoundUpUnixMilli(input.Status.Deadline)
		deadline = &millis
	}

	var timeoutMs *int64 = nil
	if input.Status.Timeout > 0 {
		// Round up: the deadline set at dequeue is the start time plus this value.
		millis := roundUpMilliseconds(input.Status.Timeout)
		timeoutMs = &millis
	}

	var applicationVersion *string
	if len(input.Status.ApplicationVersion) > 0 {
		applicationVersion = &input.Status.ApplicationVersion
	}

	var deduplicationID *string
	if len(input.Status.DeduplicationID) > 0 {
		deduplicationID = &input.Status.DeduplicationID
	}

	var queuePartitionKey *string
	if len(input.Status.QueuePartitionKey) > 0 {
		queuePartitionKey = &input.Status.QueuePartitionKey
	}

	var parentWorkflowID *string
	if len(input.Status.ParentWorkflowID) > 0 {
		parentWorkflowID = &input.Status.ParentWorkflowID
	}

	var className *string
	if len(input.Status.ClassName) > 0 {
		className = &input.Status.ClassName
	}

	var attributesJSON *string
	if len(input.Status.Attributes) > 0 {
		marshaled, err := json.Marshal(input.Status.Attributes)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal workflow attributes: %w", err)
		}
		attributesStr := string(marshaled)
		attributesJSON = &attributesStr
	}

	var scheduleName *string
	if len(input.Status.ScheduleName) > 0 {
		scheduleName = &input.Status.ScheduleName
	}

	var debounceDeadlineEpochMs *int64
	if !input.Status.DebounceDeadline.IsZero() {
		millis := RoundUpUnixMilli(input.Status.DebounceDeadline)
		debounceDeadlineEpochMs = &millis
	}

	var queueName *string
	if input.Status.QueueName != "" {
		queueName = &input.Status.QueueName
	}

	// A direct start acquires the fencing token, which can be the same token this process uses to detect its own write.
	var ownerXID *string
	if input.Status.Status == models.WorkflowStatusPending {
		ownerXID = input.CreatorXID
	}

	nowMs := s.dialect.NowMsSQL()

	keyArgs := []any{}
	keyColumns, keyValues := "", ""
	if shardKey != "" {
		keyArgs = append(keyArgs, shardKey)
		keyColumns, keyValues = "shard_key, ", "$31, "
		if parentShardKey != "" {
			keyArgs = append(keyArgs, parentShardKey)
			keyColumns, keyValues = keyColumns+"parent_shard_key, ", keyValues+"$32, "
		}
	}
	query := s.RenderSQL(`INSERT INTO %sworkflow_status (
        `+keyColumns+`workflow_uuid,
        status,
        name,
        queue_name,
        authenticated_user,
        assumed_role,
        authenticated_roles,
        executor_id,
        application_version,
        application_id,
        created_at,
        recovery_attempts,
        updated_at,
        workflow_timeout_ms,
        workflow_deadline_epoch_ms,
        deduplication_id,
        priority,
        queue_partition_key,
        creator_xid,
        owner_xid,
        parent_workflow_id,
        class_name,
        config_name,
        serialization,
        delay_until_epoch_ms,
        attributes,
        schedule_name,
        debounce_deadline_epoch_ms,
        is_debounced,
        application_name,
        object_name,
        object_id
    ) VALUES(`+keyValues+`$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, %s, $11, %s, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30)
    ON CONFLICT (`+s.keyedColumns("workflow_uuid")+`)
        DO UPDATE SET creator_xid = workflow_status.creator_xid
        RETURNING status, name, class_name, config_name, object_name, object_id, queue_name, queue_partition_key, workflow_timeout_ms, workflow_deadline_epoch_ms, creator_xid`, s.dialect.SchemaPrefix(s.schema), nowMs, nowMs)

	var result InsertWorkflowResult
	var timeoutMSResult *int64
	var workflowDeadlineEpochMS *int64
	var creatorXIDReturn *string
	var storedClassName, storedConfigName, storedObjectName, storedObjectID *string

	// Marshal authenticated roles (slice of strings) to JSON for TEXT column
	authenticatedRoles, err := json.Marshal(input.Status.AuthenticatedRoles)

	if err != nil {
		return nil, fmt.Errorf("failed to marshal the authenticated roles: %w", err)
	}

	owner := s.owner()
	if input.Status.ApplicationName != "" { // If already set (e.g., re-enqueue by some other app), don't change ownership.
		owner = &input.Status.ApplicationName
	}

	args := []any{
		input.Status.ID,
		input.Status.Status,
		input.Status.Name,
		queueName,
		input.Status.AuthenticatedUser,
		input.Status.AssumedRole,
		string(authenticatedRoles),
		input.Status.ExecutorID,
		applicationVersion,
		input.Status.ApplicationID,
		attempts,
		timeoutMs,
		deadline,
		deduplicationID,
		input.Status.Priority,
		queuePartitionKey,
		input.CreatorXID,
		ownerXID,
		parentWorkflowID,
		className,
		input.Status.ConfigName,
		input.Status.Serialization,
		delayUntilEpochMs,
		attributesJSON,
		scheduleName,
		debounceDeadlineEpochMs,
		input.Status.IsDebounced,
		owner,
		nonEmpty(input.Status.ObjectName),
		nonEmpty(input.Status.ObjectID),
	}
	err = input.Tx.QueryRow(ctx, query, append(args, keyArgs...)...).Scan(
		&result.Status,
		&result.Name,
		&storedClassName,
		&storedConfigName,
		&storedObjectName,
		&storedObjectID,
		&result.QueueName,
		&result.QueuePartitionKey,
		&timeoutMSResult,
		&workflowDeadlineEpochMS,
		&creatorXIDReturn,
	)
	if creatorXIDReturn != nil {
		result.CreatorXID = *creatorXIDReturn
	}
	if err != nil {
		// Handle unique constraint violation for the deduplication ID (this should be the only case)
		if s.dialect.IsUniqueViolation(err) {
			return nil, models.NewQueueDeduplicatedError(
				input.Status.ID,
				input.Status.QueueName,
				input.Status.DeduplicationID,
			)
		}
		return nil, fmt.Errorf("failed to insert workflow status: %w", err)
	}

	if input.RejectExisting && result.CreatorXID != *input.CreatorXID {
		return nil, models.NewWorkflowIDInUseError(input.Status.ID, result.Status, result.Name)
	}

	// The row must describe the same workflow, field by field in this order. An unset value equals an empty one.
	providedName := input.Status.Name
	if providedName == "" { // A start that names no workflow matches any name.
		providedName = result.Name
	}
	storedClass, providedClass := derefStr(storedClassName), input.Status.ClassName
	if storedClass == "" || providedClass == "" { // A start or a row with no class name matches any class name.
		providedClass = storedClass
	}
	for _, field := range []struct{ label, stored, provided string }{
		{"name", result.Name, providedName},
		{"class name", storedClass, providedClass},
		{"config name", derefStr(storedConfigName), derefStr(input.Status.ConfigName)},
	} {
		if field.stored != field.provided {
			return nil, models.NewUnexpectedWorkflowError(input.Status.ID, fmt.Sprintf("Workflow already exists with a different %s: %s, but the provided %s is: %s", field.label, field.stored, field.label, field.provided))
		}
	}
	// Name and ID compared apart, so no separator in either can make two objects look alike.
	storedObject := [2]string{derefStr(storedObjectName), derefStr(storedObjectID)}
	if providedObject := [2]string{input.Status.ObjectName, input.Status.ObjectID}; storedObject != providedObject {
		return nil, models.NewUnexpectedWorkflowError(input.Status.ID, fmt.Sprintf("Workflow already exists on a different durable object: %s/%s, but the provided object is: %s/%s", storedObject[0], storedObject[1], providedObject[0], providedObject[1]))
	}
	if storedQueue := derefStr(result.QueueName); storedQueue != input.Status.QueueName {
		s.logger.Warn("Workflow already exists in another queue; the queue is not updated", "workflow_id", input.Status.ID, "queue_name", storedQueue, "provided_queue_name", input.Status.QueueName)
	}

	// After the checks above, so a rejected start writes no inputs.
	inputArgs := []any{input.Status.ID, input.Status.Input}
	inputsQuery := s.RenderSQL(`INSERT INTO %sworkflow_input (`+keyColumn(shardKey)+`workflow_uuid, inputs)
		VALUES (`+keyValue(shardKey, &inputArgs)+`$1, $2) ON CONFLICT (`+s.keyedColumns("workflow_uuid")+`) DO NOTHING`, s.dialect.SchemaPrefix(s.schema))
	if _, err := input.Tx.Exec(ctx, inputsQuery, inputArgs...); err != nil {
		return nil, fmt.Errorf("failed to insert workflow inputs: %w", err)
	}

	// Convert timeout milliseconds to time.Duration
	if timeoutMSResult != nil && *timeoutMSResult > 0 {
		result.Timeout = msToDuration(*timeoutMSResult)
	}

	// Convert deadline milliseconds to time.Time
	if workflowDeadlineEpochMS != nil {
		result.WorkflowDeadline = msToTime(*workflowDeadlineEpochMS)
	}

	return &result, nil
}

// ListWorkflowsDBInput represents the input parameters for listing workflows.
type ListWorkflowsDBInput struct {
	WorkflowName       []string
	QueueName          []string
	QueuesOnly         bool
	WorkflowIDPrefix   []string
	WorkflowIDs        []string
	AuthenticatedUser  []string
	StartTime          time.Time
	EndTime            time.Time
	Status             []models.WorkflowStatusType
	ApplicationVersion []string
	ExecutorIDs        []string
	ForkedFrom         []string
	ParentWorkflowID   []string
	DeduplicationID    []string
	CompletedAfter     time.Time
	CompletedBefore    time.Time
	DequeuedAfter      time.Time
	DequeuedBefore     time.Time
	WasForkedFrom      *bool
	IsFork             *bool
	HasParent          *bool
	Attributes         map[string]any
	ScheduleName       []string
	ApplicationName    []string
	IsDebounced        *bool
	ShardKeys          []string
	ParentShardKeys    []string
	ObjectName         []string
	ObjectID           []string
	Limit              *int
	Offset             *int
	SortDesc           bool
	LoadInput          bool
	LoadOutput         bool
	Tx                 Tx
}

// ListWorkflows retrieves a list of workflows based on the provided filters
func (s *SysDB) ListWorkflows(ctx context.Context, input ListWorkflowsDBInput) ([]models.WorkflowStatus, error) {
	if !s.sharded {
		if input.ShardKeys != nil || input.ParentShardKeys != nil {
			return nil, errors.New("filtering by shard key requires a sharded system database")
		}
		for _, id := range input.WorkflowIDs {
			if err := s.rejectShardKey(ctx, id, ""); err != nil {
				return nil, err
			}
		}
		return s.listWorkflows(ctx, input, nil)
	}
	if slices.Contains(input.ShardKeys, "") {
		return nil, models.NewInvalidOptionError("invalid shard key: a shard key must be a non-empty string")
	}
	// Group target workflows by shard
	idGroups := make(map[string][]string)
	for _, id := range input.WorkflowIDs {
		key := s.resolvedKey(ctx, id)
		idGroups[key] = append(idGroups[key], id)
	}
	// With no pagination or a single key, we don't need to massage the pagination parameters to work across shards
	_, keyless := idGroups[""]
	singleKey := (len(input.ShardKeys) == 1) || (len(input.WorkflowIDs) > 0 && len(idGroups) == 1 && !keyless)
	if singleKey || (input.Limit == nil && input.Offset == nil) {
		return s.listWorkflows(ctx, input, idGroups)
	}
	// Across shards, each shard returns up to offset + limit rows; the page is cut
	// from their merge, as the router only concatenates per-shard pages.
	offset := 0
	if input.Offset != nil {
		offset = *input.Offset
	}
	merged := input
	merged.Offset = nil
	if input.Limit != nil {
		upTo := offset + *input.Limit
		merged.Limit = &upTo
	}
	rows, err := s.listWorkflows(ctx, merged, idGroups)
	if err != nil {
		return nil, err
	}
	sort.SliceStable(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.Before(b.CreatedAt) != input.SortDesc
		}
		return (a.ID < b.ID) != input.SortDesc
	})
	if offset >= len(rows) {
		return []models.WorkflowStatus{}, nil
	}
	rows = rows[offset:]
	if input.Limit != nil && *input.Limit < len(rows) {
		rows = rows[:*input.Limit]
	}
	return rows, nil
}

// listWorkflowsQuery builds the statement listWorkflows runs, rendered for the dialect.
func (s *SysDB) listWorkflowsQuery(input ListWorkflowsDBInput, idGroups map[string][]string) (string, []any, error) {
	qb := newQueryBuilder(s.dialect)

	// Build the base query with conditional column selection
	loadColumns := []string{
		"workflow_uuid", "status", "name", "authenticated_user", "assumed_role", "authenticated_roles",
		"executor_id", "created_at", "updated_at", "application_version", "application_id",
		"recovery_attempts", "queue_name", "workflow_timeout_ms", "workflow_deadline_epoch_ms", "started_at_epoch_ms",
		"deduplication_id", "priority", "queue_partition_key", "forked_from", "parent_workflow_id",
		"serialization", "delay_until_epoch_ms", "was_forked_from", "completed_at", "class_name", "config_name",
		"attributes", "schedule_name", "debounce_deadline_epoch_ms", "is_debounced", "application_name",
		"object_name", "object_id",
	}
	if s.sharded {
		loadColumns = append(loadColumns, "shard_key", "parent_shard_key")
	}

	// COALESCE: rows written before the split keep their payloads on workflow_status.
	schemaPrefix := s.dialect.SchemaPrefix(s.schema)
	fromClause := schemaPrefix + "workflow_status"
	joinKey := "(" + s.keyedColumns("workflow_uuid") + ")"
	if input.LoadOutput {
		loadColumns = append(loadColumns,
			"COALESCE(workflow_output.output, workflow_status.output) AS output",
			"COALESCE(workflow_output.error, workflow_status.error) AS error")
		fromClause += " LEFT JOIN " + schemaPrefix + "workflow_output USING " + joinKey
	}
	if input.LoadInput {
		loadColumns = append(loadColumns, "COALESCE(workflow_input.inputs, workflow_status.inputs) AS inputs")
		fromClause += " LEFT JOIN " + schemaPrefix + "workflow_input USING " + joinKey
	}

	baseQuery := fmt.Sprintf("SELECT %s FROM %s", strings.Join(loadColumns, ", "), fromClause)

	// Add filters using query builder
	if len(input.WorkflowName) > 0 {
		qb.addWhereAny("name", input.WorkflowName)
	}
	if len(input.QueueName) > 0 {
		qb.addWhereAny("queue_name", input.QueueName)
	}
	if input.QueuesOnly {
		qb.addWhereIsNotNull("queue_name")
	}
	if len(input.WorkflowIDPrefix) > 0 {
		qb.addWherePrefixAny("workflow_uuid", input.WorkflowIDPrefix)
	}
	if len(input.WorkflowIDs) > 0 {
		if idGroups == nil {
			qb.addWhereAny("workflow_uuid", input.WorkflowIDs)
		} else {
			qb.addWhereKeyedIDs(idGroups)
		}
	}
	if input.ShardKeys != nil {
		qb.addWhereAny("shard_key", input.ShardKeys)
	}
	if input.ParentShardKeys != nil {
		qb.addWhereAny("parent_shard_key", input.ParentShardKeys)
	}
	if len(input.AuthenticatedUser) > 0 {
		qb.addWhereAny("authenticated_user", input.AuthenticatedUser)
	}
	if !input.StartTime.IsZero() {
		qb.addWhereGreaterEqual("created_at", input.StartTime.UnixMilli())
	}
	if !input.EndTime.IsZero() {
		qb.addWhereLessEqual("created_at", input.EndTime.UnixMilli())
	}
	if len(input.Status) > 0 {
		qb.addWhereAny("status", toStrings(input.Status))
	}
	if len(input.ApplicationVersion) > 0 {
		qb.addWhereAny("application_version", input.ApplicationVersion)
	}
	if len(input.ExecutorIDs) > 0 {
		qb.addWhereAny("executor_id", input.ExecutorIDs)
	}
	if len(input.ForkedFrom) > 0 {
		qb.addWhereAny("forked_from", input.ForkedFrom)
	}
	if len(input.ParentWorkflowID) > 0 {
		qb.addWhereAny("parent_workflow_id", input.ParentWorkflowID)
	}
	if len(input.DeduplicationID) > 0 {
		qb.addWhereAny("deduplication_id", input.DeduplicationID)
	}
	if len(input.ScheduleName) > 0 {
		qb.addWhereAny("schedule_name", input.ScheduleName)
	}
	if len(input.ObjectName) > 0 {
		qb.addWhereAny("object_name", input.ObjectName)
	}
	if len(input.ObjectID) > 0 {
		qb.addWhereAny("object_id", input.ObjectID)
	}
	// ID-keyed reads shouldn't be defaulted to this application.
	appNames := input.ApplicationName
	if appNames == nil && len(input.WorkflowIDs) == 0 {
		appNames = s.ObservabilityNames(nil)
	}
	qb.addWhereClaimedBy("application_name", appNames)
	if !input.CompletedAfter.IsZero() {
		qb.addWhereGreaterEqual("completed_at", input.CompletedAfter.UnixMilli())
	}
	if !input.CompletedBefore.IsZero() {
		qb.addWhereLessEqual("completed_at", input.CompletedBefore.UnixMilli())
	}
	// dequeued_after/before filter on started_at_epoch_ms: that column records
	// when a workflow was dequeued and began executing.
	if !input.DequeuedAfter.IsZero() {
		qb.addWhereGreaterEqual("started_at_epoch_ms", input.DequeuedAfter.UnixMilli())
	}
	if !input.DequeuedBefore.IsZero() {
		qb.addWhereLessEqual("started_at_epoch_ms", input.DequeuedBefore.UnixMilli())
	}
	if input.WasForkedFrom != nil {
		qb.addWhere("was_forked_from", *input.WasForkedFrom)
	}
	if input.IsDebounced != nil {
		qb.addWhere("is_debounced", *input.IsDebounced)
	}
	if input.IsFork != nil {
		if *input.IsFork {
			qb.addWhereIsNotNull("forked_from")
		} else {
			qb.addWhereIsNull("forked_from")
		}
	}
	if input.HasParent != nil {
		if *input.HasParent {
			qb.addWhereIsNotNull("parent_workflow_id")
		} else {
			qb.addWhereIsNull("parent_workflow_id")
		}
	}
	if len(input.Attributes) > 0 {
		if !s.dialect.SupportsAttributesContainment() {
			return "", nil, fmt.Errorf("filtering workflows by attributes is not supported on %s; use a Postgres system database to filter by attributes", s.dialect.Name())
		}
		attributesJSON, err := json.Marshal(input.Attributes)
		if err != nil {
			return "", nil, fmt.Errorf("failed to marshal attributes filter: %w", err)
		}
		// JSONB containment (@>), served by the GIN index on the attributes column
		qb.argCounter++
		qb.whereClauses = append(qb.whereClauses, fmt.Sprintf("attributes @> $%d::jsonb", qb.argCounter))
		qb.args = append(qb.args, string(attributesJSON))
	}

	// Build complete query
	var query string
	if len(qb.whereClauses) > 0 {
		query = fmt.Sprintf("%s WHERE %s", baseQuery, strings.Join(qb.whereClauses, " AND "))
	} else {
		query = baseQuery
	}

	// Add sorting
	if input.SortDesc {
		query += " ORDER BY created_at DESC"
	} else {
		query += " ORDER BY created_at ASC"
	}

	// Add limit and offset
	if input.Limit != nil {
		qb.argCounter++
		query += fmt.Sprintf(" LIMIT $%d", qb.argCounter)
		qb.args = append(qb.args, *input.Limit)
	} else if input.Offset != nil {
		query += dialectNoLimitClause(s.dialect)
	}

	if input.Offset != nil {
		qb.argCounter++
		query += fmt.Sprintf(" OFFSET $%d", qb.argCounter)
		qb.args = append(qb.args, *input.Offset)
	}
	return s.dialect.RewriteQuery(query), qb.args, nil
}

func (s *SysDB) listWorkflows(ctx context.Context, input ListWorkflowsDBInput, idGroups map[string][]string) ([]models.WorkflowStatus, error) {
	query, args, err := s.listWorkflowsQuery(input, idGroups)
	if err != nil {
		return nil, err
	}

	// Execute the query against the input tx if provided, else the pool.
	var rows Rows
	if input.Tx != nil {
		rows, err = input.Tx.Query(ctx, query, args...)
	} else {
		rows, err = s.pool.Query(ctx, query, args...)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to execute ListWorkflows query: %w", err)
	}
	defer rows.Close()

	var workflows []models.WorkflowStatus
	for rows.Next() {
		var wf models.WorkflowStatus
		var queueName *string
		var createdAtMs, updatedAtMs int64
		var timeoutMs *int64
		var deadlineMs, startedAtMs *int64
		var outputString, inputString *string
		var errorStr *string
		var deduplicationID *string
		var applicationVersion *string
		var executorID *string
		var authenticatedRoles *string
		var queuePartitionKey *string
		var forkedFrom *string
		var parentWorkflowID *string
		var serialization *string
		var authenticatedUser *string
		var assumedRole *string
		var applicationID *string
		var delayUntilEpochMs *int64
		var completedAtMs *int64
		var className *string
		var attributesJSON *string
		var scheduleName *string
		var debounceDeadlineEpochMs *int64
		var applicationName *string
		var objectName, objectID *string
		var shardKey, parentShardKey *string

		// Build scan arguments dynamically based on loaded columns.
		scanArgs := []any{
			&wf.ID, &wf.Status, &wf.Name, &authenticatedUser, &assumedRole,
			&authenticatedRoles, &executorID, &createdAtMs,
			&updatedAtMs, &applicationVersion, &applicationID,
			&wf.Attempts, &queueName, &timeoutMs,
			&deadlineMs, &startedAtMs, &deduplicationID, &wf.Priority, &queuePartitionKey, &forkedFrom, &parentWorkflowID,
			&serialization, &delayUntilEpochMs, &wf.WasForkedFrom, &completedAtMs, &className, &wf.ConfigName,
			&attributesJSON, &scheduleName, &debounceDeadlineEpochMs, &wf.IsDebounced, &applicationName,
			&objectName, &objectID,
		}
		if s.sharded {
			scanArgs = append(scanArgs, &shardKey, &parentShardKey)
		}

		if input.LoadOutput {
			scanArgs = append(scanArgs, &outputString, &errorStr)
		}
		if input.LoadInput {
			scanArgs = append(scanArgs, &inputString)
		}

		err := rows.Scan(scanArgs...)
		if err != nil {
			return nil, fmt.Errorf("failed to scan workflow row: %w", err)
		}

		if authenticatedUser != nil {
			wf.AuthenticatedUser = *authenticatedUser
		}
		if shardKey != nil {
			wf.ShardKey = *shardKey
		}
		if parentShardKey != nil {
			wf.ParentShardKey = *parentShardKey
		}
		if applicationName != nil {
			wf.ApplicationName = *applicationName
		}
		if className != nil {
			wf.ClassName = *className
		}
		wf.ObjectName, wf.ObjectID = derefStr(objectName), derefStr(objectID)
		if assumedRole != nil {
			wf.AssumedRole = *assumedRole
		}
		if applicationID != nil {
			wf.ApplicationID = *applicationID
		}

		if authenticatedRoles != nil && *authenticatedRoles != "" {
			if err := json.Unmarshal([]byte(*authenticatedRoles), &wf.AuthenticatedRoles); err != nil {
				return nil, fmt.Errorf("failed to unmarshal authenticated_roles: %w", err)
			}
		}

		if queueName != nil && len(*queueName) > 0 {
			wf.QueueName = *queueName
		}

		if executorID != nil && len(*executorID) > 0 {
			wf.ExecutorID = *executorID
		}

		if applicationVersion != nil && len(*applicationVersion) > 0 {
			wf.ApplicationVersion = *applicationVersion
		}

		if deduplicationID != nil && len(*deduplicationID) > 0 {
			wf.DeduplicationID = *deduplicationID
		}

		if queuePartitionKey != nil && len(*queuePartitionKey) > 0 {
			wf.QueuePartitionKey = *queuePartitionKey
		}

		if forkedFrom != nil && len(*forkedFrom) > 0 {
			wf.ForkedFrom = *forkedFrom
		}

		if parentWorkflowID != nil && len(*parentWorkflowID) > 0 {
			wf.ParentWorkflowID = *parentWorkflowID
		}

		if serialization != nil && len(*serialization) > 0 {
			wf.Serialization = *serialization
		}

		if attributesJSON != nil && len(*attributesJSON) > 0 {
			if err := json.Unmarshal([]byte(*attributesJSON), &wf.Attributes); err != nil {
				return nil, fmt.Errorf("failed to unmarshal attributes: %w", err)
			}
		}

		if scheduleName != nil && len(*scheduleName) > 0 {
			wf.ScheduleName = *scheduleName
		}

		// Convert milliseconds to time.Time
		wf.CreatedAt = time.Unix(0, createdAtMs*int64(time.Millisecond))
		wf.UpdatedAt = time.Unix(0, updatedAtMs*int64(time.Millisecond))

		// Convert timeout milliseconds to time.Duration
		if timeoutMs != nil && *timeoutMs > 0 {
			wf.Timeout = msToDuration(*timeoutMs)
		}

		// Convert deadline milliseconds to time.Time
		if deadlineMs != nil {
			wf.Deadline = msToTime(*deadlineMs)
		}

		// Convert started at milliseconds to time.Time
		if startedAtMs != nil {
			wf.StartedAt = time.Unix(0, *startedAtMs*int64(time.Millisecond))
		}

		// Convert delay_until_epoch_ms to time.Time
		if delayUntilEpochMs != nil {
			wf.DelayUntil = time.Unix(0, *delayUntilEpochMs*int64(time.Millisecond))
		}

		// Convert debounce_deadline_epoch_ms to time.Time
		if debounceDeadlineEpochMs != nil {
			wf.DebounceDeadline = time.Unix(0, *debounceDeadlineEpochMs*int64(time.Millisecond))
		}

		// Convert completed_at milliseconds to time.Time
		if completedAtMs != nil {
			wf.CompletedAt = time.Unix(0, *completedAtMs*int64(time.Millisecond))
		}

		// Handle output and error only if loadOutput is true
		if input.LoadOutput {
			// Convert error string to error type if present
			if errorStr != nil && *errorStr != "" {
				wf.Error = errors.New(*errorStr)
			}

			// Return output as encoded *string
			wf.Output = outputString
		}

		// Return input as encoded *string
		if input.LoadInput {
			wf.Input = inputString
		}

		workflows = append(workflows, wf)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over workflow rows: %w", err)
	}

	return workflows, nil
}

// forkDescendants lists every workflow recursively forked from each of the
// given roots, excluding the roots themselves. In a sharded database, the entire fork tree is in one shard.
func (s *SysDB) forkDescendants(ctx context.Context, exec Querier, rootIDs []string, key string) (map[string][]string, error) {
	out := make(map[string][]string, len(rootIDs))
	for _, root := range rootIDs {
		if _, ok := out[root]; ok {
			continue
		}
		out[root] = []string{}
	}
	if len(out) == 0 {
		return out, nil
	}

	roots := make([]string, 0, len(out))
	for root := range out {
		roots = append(roots, root)
	}
	rootsParam, err := encodeArrayParam(s.dialect, roots)
	if err != nil {
		return nil, fmt.Errorf("fork descendants: %w", err)
	}

	schemaPrefix := s.dialect.SchemaPrefix(s.schema)
	rootMatch := dialectAnyClause(s.dialect, "forked_from", 1)
	args := []any{rootsParam}
	rootKey := andKey(key, &args)
	forkKey := ""
	if key != "" {
		forkKey = fmt.Sprintf(" AND w.shard_key = $%d", len(args))
	}
	query := s.RenderSQL(`WITH RECURSIVE fork_tree(root, id) AS (
			SELECT forked_from, workflow_uuid
			FROM %sworkflow_status
			WHERE %s%s
			UNION
			SELECT t.root, w.workflow_uuid
			FROM %sworkflow_status w
			INNER JOIN fork_tree t ON w.forked_from = t.id%s
		)
		SELECT root, id FROM fork_tree WHERE id <> root ORDER BY root, id`,
		schemaPrefix, rootMatch, rootKey, schemaPrefix, forkKey)

	rows, err := exec.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to list fork descendants: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var root, id string
		if err := rows.Scan(&root, &id); err != nil {
			return nil, fmt.Errorf("failed to scan fork descendant: %w", err)
		}
		out[root] = append(out[root], id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating fork descendants: %w", err)
	}
	return out, nil
}

type UpdateWorkflowOutcomeDBInput struct {
	WorkflowID string
	ShardKey   string
	Status     models.WorkflowStatusType
	Output     *string
	ErrStr     string
	OwnerXID   string
	Tx         Tx
}

// UpdateWorkflowOutcome records a workflow's terminal outcome, reporting whether
// the write landed. The write applies only to a PENDING row still owned by OwnerXID.
//
// Returning false means the row was CANCELLED, dead-lettered, already terminal,
// handed to another execution (e.g. by a concurrent resume or recovery), or
// gone entirely.
func (s *SysDB) UpdateWorkflowOutcome(ctx context.Context, input UpdateWorkflowOutcomeDBInput) (bool, error) {
	key, err := s.keyOf(ctx, input.WorkflowID, input.ShardKey)
	if err != nil {
		return false, err
	}
	args := []any{input.Status, input.WorkflowID, models.WorkflowStatusPending, input.OwnerXID}
	query := s.RenderSQL(`UPDATE %sworkflow_status
			  SET status = $1, updated_at = %s, completed_at = %s, deduplication_id = NULL, owner_xid = NULL
			  WHERE workflow_uuid = $2 AND status = $3 AND owner_xid = $4`+andKey(key, &args), s.dialect.SchemaPrefix(s.schema), s.dialect.NowMsSQL(), s.dialect.NowMsSQL())

	var tx Tx
	if input.Tx != nil {
		tx = input.Tx
	} else {
		var err error
		if tx, err = s.pool.BeginTx(ctx, TxOptions{}); err != nil {
			return false, fmt.Errorf("failed to begin workflow outcome transaction: %w", err)
		}
		defer tx.Rollback(ctx)
	}

	if s.wakesResultWaiters() {
		completed, err := s.queryCompleted(ctx, tx, query+` RETURNING workflow_uuid, result_waiter_ids`, args)
		if err != nil {
			return false, fmt.Errorf("failed to update workflow status: %w", err)
		}
		if len(completed) == 0 {
			return false, nil
		}
		if err := s.wakeResultWaiters(ctx, tx, completed); err != nil {
			return false, err
		}
	} else {
		res, err := tx.Exec(ctx, query, args...)
		if err != nil {
			return false, fmt.Errorf("failed to update workflow status: %w", err)
		}
		rowsAffected, err := res.RowsAffected()
		if err != nil {
			return false, fmt.Errorf("failed to check workflow status update: %w", err)
		}
		if rowsAffected == 0 {
			return false, nil
		}
	}
	// If we reach this point, it means that this execution did "win" the race to update the workflow outcome.
	// We must overwrite because a previous execution that was cancelled or dead-lettered may have written an output and error, and we want to ensure that the winning execution's output and error are recorded.
	outputArgs := []any{input.WorkflowID, input.Output, input.ErrStr}
	outputQuery := s.RenderSQL(`INSERT INTO %sworkflow_output (`+keyColumn(key)+`workflow_uuid, output, error)
		VALUES (`+keyValue(key, &outputArgs)+`$1, $2, $3)
		ON CONFLICT (`+s.keyedColumns("workflow_uuid")+`) DO UPDATE SET output = EXCLUDED.output, error = EXCLUDED.error`, s.dialect.SchemaPrefix(s.schema))
	if _, err := tx.Exec(ctx, outputQuery, outputArgs...); err != nil {
		return false, fmt.Errorf("failed to record workflow outcome: %w", err)
	}
	// Commit if we own the txn
	if input.Tx == nil {
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("failed to commit workflow outcome: %w", err)
		}
	}
	return true, nil
}

// ResultSuspendKey is the suspend_key of a workflow SUSPENDED awaiting workflowID's result.
func ResultSuspendKey(workflowID string) string { return "__dbos_result__:" + workflowID }

// WaitFirstSuspendKey is the suspend_key of a workflow SUSPENDED awaiting the first of several workflows.
const WaitFirstSuspendKey = "__dbos_wait_first__"

// completedWorkflow is a row a completing statement returned, with the workflows awaiting its result.
type completedWorkflow struct {
	id      string
	waiters []string
}

// wakesResultWaiters: GetResult refuses to suspend on a sharded system database and on CockroachDB.
func (s *SysDB) wakesResultWaiters() bool {
	return !s.sharded && !s.isCockroachDB
}

// EncodeResultWaiterIDs binds result_waiter_ids for the dialect: an array on Postgres, a JSON array on SQLite.
func EncodeResultWaiterIDs(d Dialect, ids []string) (any, error) {
	if ids == nil {
		return nil, nil
	}
	return encodeArrayParam(d, ids)
}

// ResultWaiterIDs scans result_waiter_ids, which only a direct write can malform: its IDs drop NULL and non-string elements.
type ResultWaiterIDs struct {
	asJSON   bool
	array    []*string
	text     *string
	dropped  int  // elements IDs could not read
	notAList bool // a value IDs could not read as a list
}

func NewResultWaiterIDs(d Dialect) *ResultWaiterIDs {
	return &ResultWaiterIDs{asJSON: !d.SupportsArrayParameters()}
}

// Dest is the scan destination: an array on Postgres, a JSON array on SQLite.
func (r *ResultWaiterIDs) Dest() any {
	if r.asJSON {
		return &r.text
	}
	return &r.array
}

func (r *ResultWaiterIDs) IDs() []string {
	var ids []string
	r.dropped, r.notAList = 0, false
	if !r.asJSON {
		for _, id := range r.array {
			if id != nil {
				ids = append(ids, *id)
			} else {
				r.dropped++
			}
		}
		return ids
	}
	var elements []any
	if r.text == nil {
		return nil
	}
	if json.Unmarshal([]byte(*r.text), &elements) != nil {
		r.notAList = true
		return nil
	}
	for _, element := range elements {
		if id, ok := element.(string); ok {
			ids = append(ids, id)
		} else {
			r.dropped++
		}
	}
	return ids
}

// Unread is what the last IDs call dropped: its count of elements, and whether the value was not a list.
func (r *ResultWaiterIDs) Unread() (dropped int, notAList bool) { return r.dropped, r.notAList }

// queryCompleted runs a completing statement that returns workflow_uuid and result_waiter_ids.
func (s *SysDB) queryCompleted(ctx context.Context, q Querier, query string, args []any) ([]completedWorkflow, error) {
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	var completed []completedWorkflow
	for rows.Next() {
		var id string
		waiters := NewResultWaiterIDs(s.dialect)
		if err := rows.Scan(&id, waiters.Dest()); err != nil {
			_ = rows.Close()
			return nil, err
		}
		ids := waiters.IDs()
		if dropped, notAList := waiters.Unread(); dropped > 0 || notAList {
			s.logger.Warn("Skipped unreadable entries of a completed workflow's result_waiter_ids", "workflow_id", id, "dropped", dropped, "not_a_list", notAList)
		}
		completed = append(completed, completedWorkflow{id: id, waiters: ids})
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return completed, nil
}

func (s *SysDB) wakeResultWaitersQuery(workflowID string, waiters []string) (string, []any, error) {
	ids, err := encodeArrayParam(s.dialect, waiters)
	if err != nil {
		return "", nil, err
	}
	args := []any{ids, models.WorkflowStatusSuspended, ResultSuspendKey(workflowID), WaitFirstSuspendKey}
	// The status is tested in SET, not WHERE, so the planner cannot pick idx_workflow_status_suspended over the primary key.
	query := s.RenderSQL(`UPDATE %sworkflow_status
		SET delay_until_epoch_ms = CASE WHEN status = $2 AND (suspend_key = $3 OR suspend_key = $4) THEN 0 ELSE delay_until_epoch_ms END
		WHERE `+dialectAnyClause(s.dialect, "workflow_uuid", 1), s.dialect.SchemaPrefix(s.schema))
	return query, args, nil
}

// wakeResultWaiters makes the waiters of the completed workflows due, in the transaction that completed them.
func (s *SysDB) wakeResultWaiters(ctx context.Context, q Querier, completed []completedWorkflow) error {
	for _, c := range completed {
		if len(c.waiters) == 0 {
			continue
		}
		query, args, err := s.wakeResultWaitersQuery(c.id, c.waiters)
		if err != nil {
			return err
		}
		if _, err := q.Exec(ctx, query, args...); err != nil {
			return fmt.Errorf("failed to wake the workflows awaiting workflow %s: %w", c.id, err)
		}
	}
	return nil
}

type SetWorkflowAttributesDBInput struct {
	// WorkflowID addresses one workflow. WorkflowIDs, when non-nil, addresses a
	// batch instead (duplicates count once, and an empty batch is a no-op); set
	// one of the two.
	WorkflowID  string
	WorkflowIDs []string
	Attributes  map[string]any
	// Merge shallow-merges top-level keys into the stored object. A nil map is
	// rejected. An empty map leaves an existing object unchanged.
	Merge bool
	// Remove deletes these top-level keys after the set keys are written.
	// Requires Merge, and must not name a key of Attributes. Removing the last
	// key leaves an empty object, not NULL.
	Remove []string
	Tx     Tx
}

// SetWorkflowAttributes replaces the custom attributes attached to existing
// workflows. A nil/empty attributes map clears them (stored as NULL) unless
// Merge is set, in which case top-level keys are shallow-merged and the Remove
// keys deleted. Every addressed workflow is updated in one statement, all or
// nothing: if any is missing, nothing changes and it returns a non-existent
// workflow error whose MissingWorkflowIDs names each missing ID.
func (s *SysDB) SetWorkflowAttributes(ctx context.Context, input SetWorkflowAttributesDBInput) error {
	if input.Merge && input.Attributes == nil {
		return models.NewInvalidOptionError("cannot merge nil into workflow attributes")
	}
	if len(input.Remove) > 0 && !input.Merge {
		return models.NewInvalidOptionError("removing workflow attribute keys requires merge")
	}
	var conflicting []string
	for _, key := range input.Remove {
		if _, ok := input.Attributes[key]; ok {
			conflicting = append(conflicting, strconv.Quote(key))
		}
	}
	if len(conflicting) > 0 {
		return models.NewInvalidOptionError(fmt.Sprintf("workflow attribute keys both set and removed: %s", strings.Join(conflicting, ", ")))
	}
	workflowIDs := []string{input.WorkflowID}
	if input.WorkflowIDs != nil {
		if input.WorkflowID != "" {
			return models.NewInvalidOptionError("set WorkflowID or WorkflowIDs, not both")
		}
		workflowIDs = make([]string, 0, len(input.WorkflowIDs))
		seen := make(map[string]struct{}, len(input.WorkflowIDs))
		for _, id := range input.WorkflowIDs {
			if _, dup := seen[id]; !dup {
				seen[id] = struct{}{}
				workflowIDs = append(workflowIDs, id)
			}
		}
		if len(workflowIDs) == 0 {
			return nil
		}
	}

	key, err := s.singleKeyOf(ctx, workflowIDs, "SetWorkflowAttributes")
	if err != nil {
		return err
	}
	// One ID is bound as itself: SQLite's JSON-encoded list would turn invalid UTF-8 into
	// U+FFFD, and so name another workflow.
	idClause := "workflow_uuid = $1"
	var idsArg any = workflowIDs[0]
	if len(workflowIDs) > 1 {
		idClause = dialectAnyClause(s.dialect, "workflow_uuid", 1)
		idsArg, err = encodeArrayParam(s.dialect, workflowIDs)
		if err != nil {
			return fmt.Errorf("set workflow attributes: %w", err)
		}
	}
	args := []any{idsArg}
	value := "$2"
	if input.Merge {
		var valueArgs []any
		value, valueArgs, err = s.dialect.UpdateJSONObjectSQL("attributes", 2, input.Attributes, input.Remove)
		if err != nil {
			return err
		}
		args = append(args, valueArgs...)
	} else {
		var attributesJSON *string
		if len(input.Attributes) > 0 {
			marshaled, err := json.Marshal(input.Attributes)
			if err != nil {
				return fmt.Errorf("failed to marshal workflow attributes: %w", err)
			}
			attributesStr := string(marshaled)
			attributesJSON = &attributesStr
		}
		args = append(args, attributesJSON)
	}
	query := s.RenderSQL(`UPDATE %sworkflow_status SET attributes = %s, updated_at = %s WHERE %s%s RETURNING workflow_uuid`,
		s.dialect.SchemaPrefix(s.schema), value, s.dialect.NowMsSQL(),
		idClause, andKey(key, &args))

	update := func(q Querier) error {
		rows, err := q.Query(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("failed to update workflow attributes: %w", err)
		}
		updated := make(map[string]struct{}, len(workflowIDs))
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return fmt.Errorf("failed to read updated workflow IDs: %w", err)
			}
			updated[id] = struct{}{}
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("failed to update workflow attributes: %w", err)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("failed to update workflow attributes: %w", err)
		}
		var missing []string
		for _, id := range workflowIDs {
			if _, ok := updated[id]; !ok {
				missing = append(missing, id)
			}
		}
		if len(missing) > 0 {
			return models.NewNonExistentWorkflowsError(missing)
		}
		return nil
	}

	if input.Tx != nil {
		// The caller must discard its transaction's writes on an error, as runAsTxn's savepoint does.
		return update(input.Tx)
	}
	if len(workflowIDs) == 1 {
		// One statement is atomic, and writes nothing if the workflow is missing. Outside an
		// explicit transaction, CockroachDB also retries its conflicts itself.
		return update(s.pool)
	}
	tx, err := s.pool.BeginTx(ctx, TxOptions{})
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := update(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit workflow attributes update: %w", err)
	}
	return nil
}

type CancelWorkflowsDBInput struct {
	CancelChildren bool
	WorkflowIDs    []string
	Tx             Tx
	OwnerXID       string
}

// CancelWorkflows cancels the given workflows and, with CancelChildren, all their
// descendants, one level at a time. Workflows that are already in a terminal state
// (SUCCESS, ERROR, CANCELLED) are left untouched. Returns the subset of input IDs
// that existed in workflow_status (including terminal ones, which are considered
// existing even though they are not updated).
func (s *SysDB) CancelWorkflows(ctx context.Context, input CancelWorkflowsDBInput) ([]string, error) {
	if len(input.WorkflowIDs) == 0 {
		return nil, nil
	}
	tx := input.Tx
	if s.sharded {
		// In a sharded database, we run one cancel query per shard key, outside any caller transaction
		tx = nil
	}
	q := Querier(s.pool)
	if tx != nil {
		q = tx
	}
	var found []string
	err := s.applyByLevel(ctx, q, input.WorkflowIDs, input.CancelChildren, "CancelWorkflows", func(ctx context.Context, key string, ids []string, root bool) error {
		cancelled, err := s.cancelWorkflowIDs(ctx, tx, ids, input.OwnerXID, key)
		if root {
			found = cancelled
		}
		return err
	})
	return found, err
}

func (s *SysDB) cancelWorkflowIDs(ctx context.Context, tx Tx, workflowIDs []string, ownerXID, key string) ([]string, error) {
	if tx == nil && s.wakesResultWaiters() {
		// The wake runs in the cancel's transaction, under the cancelled rows' locks.
		localTx, err := s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return nil, fmt.Errorf("failed to begin transaction: %w", err)
		}
		defer localTx.Rollback(ctx)
		found, err := s.cancelWorkflowIDs(ctx, localTx, workflowIDs, ownerXID, key)
		if err != nil {
			return nil, err
		}
		if err := localTx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("failed to commit cancel workflows tx: %w", err)
		}
		return found, nil
	}
	input := struct {
		Tx          Tx
		WorkflowIDs []string
	}{Tx: tx, WorkflowIDs: workflowIDs}
	schemaPrefix := s.dialect.SchemaPrefix(s.schema)
	anyClause := dialectAnyClause(s.dialect, "workflow_uuid", 2)
	nowMs := s.dialect.NowMsSQL()
	encodedIDs, err := encodeArrayParam(s.dialect, workflowIDs)
	if err != nil {
		return nil, fmt.Errorf("cancel workflows: %w", err)
	}
	args := []any{
		models.WorkflowStatusCancelled,
		encodedIDs,
		models.WorkflowStatusSuccess,
		models.WorkflowStatusError,
		models.WorkflowStatusCancelled,
	}
	ownerClause := ""
	if ownerXID != "" {
		ownerClause = " AND owner_xid = $6"
		args = append(args, ownerXID)
	}
	keyClause := andKey(key, &args)
	anyClause += keyClause

	// Dialects without data-modifying CTEs (sqlite) split the pg single-statement CTE into an
	// UPDATE then a SELECT, in the transaction the wake runs in (SQLite always wakes result waiters).
	if !s.dialect.SupportsDataModifyingCTE() {
		updateQuery := s.RenderSQL(`UPDATE %sworkflow_status
			SET status = $1, updated_at = %s, completed_at = %s, started_at_epoch_ms = NULL,
			    deduplication_id = NULL, owner_xid = NULL, suspend_key = NULL
			WHERE %s AND status NOT IN ($3, $4, $5)%s`, schemaPrefix, nowMs, nowMs, anyClause, ownerClause)
		selectAnyClause := dialectAnyClause(s.dialect, "workflow_uuid", 1)
		selectQuery := s.RenderSQL(`SELECT workflow_uuid FROM %sworkflow_status WHERE %s`, schemaPrefix, selectAnyClause)

		runner := input.Tx
		completed, err := s.queryCompleted(ctx, runner, updateQuery+` RETURNING workflow_uuid, result_waiter_ids`, args)
		if err != nil {
			return nil, fmt.Errorf("failed to cancel workflows: %w", err)
		}
		if err := s.wakeResultWaiters(ctx, runner, completed); err != nil {
			return nil, err
		}
		rows, err := runner.Query(ctx, selectQuery, args[1])
		if err != nil {
			return nil, fmt.Errorf("failed to list cancelled workflow ids: %w", err)
		}
		found := make([]string, 0, len(input.WorkflowIDs))
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				scanErr := fmt.Errorf("failed to scan cancelled workflow id: %w", err)
				if cerr := rows.Close(); cerr != nil {
					return nil, errors.Join(scanErr, fmt.Errorf("close rows: %w", cerr))
				}
				return nil, scanErr
			}
			found = append(found, id)
		}
		if cerr := rows.Close(); cerr != nil {
			return nil, fmt.Errorf("failed to close cancelled workflow rows: %w", cerr)
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("failed to read cancelled workflow ids: %w", err)
		}
		return found, nil
	}

	query := s.RenderSQL(`WITH existing AS (
			SELECT workflow_uuid FROM %sworkflow_status WHERE %s
		), updated AS (
			UPDATE %sworkflow_status
			SET status = $1, updated_at = %s, completed_at = %s, started_at_epoch_ms = NULL,
			    deduplication_id = NULL, owner_xid = NULL, suspend_key = NULL
			WHERE %s AND status NOT IN ($3, $4, $5)%s
			RETURNING workflow_uuid
		)
		SELECT workflow_uuid FROM existing`, schemaPrefix, anyClause, schemaPrefix, nowMs, nowMs, anyClause, ownerClause)

	if s.wakesResultWaiters() {
		query = s.RenderSQL(`WITH existing AS (
			SELECT workflow_uuid FROM %sworkflow_status WHERE %s
		), updated AS (
			UPDATE %sworkflow_status
			SET status = $1, updated_at = %s, completed_at = %s, started_at_epoch_ms = NULL,
			    deduplication_id = NULL, owner_xid = NULL, suspend_key = NULL
			WHERE %s AND status NOT IN ($3, $4, $5)%s
			RETURNING workflow_uuid, result_waiter_ids
		)
		SELECT existing.workflow_uuid, updated.result_waiter_ids FROM existing LEFT JOIN updated USING (workflow_uuid)`,
			schemaPrefix, anyClause, schemaPrefix, nowMs, nowMs, anyClause, ownerClause)
		completed, err := s.queryCompleted(ctx, input.Tx, query, args)
		if err != nil {
			return nil, fmt.Errorf("failed to cancel workflows: %w", err)
		}
		if err := s.wakeResultWaiters(ctx, input.Tx, completed); err != nil {
			return nil, err
		}
		found := make([]string, 0, len(completed))
		for _, c := range completed {
			found = append(found, c.id)
		}
		return found, nil
	}

	var rows Rows
	if input.Tx != nil {
		rows, err = input.Tx.Query(ctx, query, args...)
	} else {
		rows, err = s.pool.Query(ctx, query, args...)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to cancel workflows: %w", err)
	}
	defer rows.Close()

	found := make([]string, 0, len(input.WorkflowIDs))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("failed to scan cancelled workflow id: %w", err)
		}
		found = append(found, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read cancelled workflow ids: %w", err)
	}
	return found, nil
}

type DeleteWorkflowsDBInput struct {
	WorkflowIDs    []string
	DeleteChildren bool
	Tx             Tx
}

// Keyed by workflow_uuid with no foreign key on workflow_status.
var payloadTables = []string{"workflow_input", "workflow_output", "operation_outputs"}

// AdvisoryLockKey derives a pg advisory lock key from a name.
func AdvisoryLockKey(name string) int64 {
	sum := sha256.Sum256([]byte(name))
	return int64(binary.BigEndian.Uint64(sum[:8])) // #nosec G115 -- the sign flip is the point: the key is a signed bigint
}

// DeleteWorkflows deletes the given workflows and, with DeleteChildren, all their
// descendants, one level at a time.
func (s *SysDB) DeleteWorkflows(ctx context.Context, input DeleteWorkflowsDBInput) error {
	if len(input.WorkflowIDs) == 0 {
		return nil
	}
	tx := input.Tx
	if s.sharded {
		// In a sharded database, each shard key's delete runs in a transaction of its own
		tx = nil
	} else if tx == nil {
		// If no transaction is provided, create one so the entire operation is atomic
		var err error
		tx, err = s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return fmt.Errorf("failed to begin transaction for deleteWorkflows: %w", err)
		}
		defer tx.Rollback(ctx)
	}
	q := Querier(s.pool)
	if tx != nil {
		q = tx
	}

	if err := s.applyByLevel(ctx, q, input.WorkflowIDs, input.DeleteChildren, "DeleteWorkflows", func(ctx context.Context, key string, ids []string, _ bool) error {
		return s.deleteWorkflowIDs(ctx, tx, ids, key)
	}); err != nil {
		return err
	}

	// If we created the transaction internally, commit it
	if tx != nil && input.Tx == nil {
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("failed to commit deleteWorkflows transaction: %w", err)
		}
	}

	return nil
}

// deleteWorkflowIDs deletes workflowIDs and their payloads, all under key when sharded,
// in tx or, without one, in a transaction of its own.
func (s *SysDB) deleteWorkflowIDs(ctx context.Context, tx Tx, workflowIDs []string, key string) error {
	if tx == nil {
		tx, err := s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return fmt.Errorf("failed to begin transaction for deleteWorkflows: %w", err)
		}
		defer tx.Rollback(ctx)
		if err := s.deleteWorkflowIDs(ctx, tx, workflowIDs, key); err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("failed to commit deleteWorkflows transaction: %w", err)
		}
		return nil
	}
	// Delete all matching workflows regardless of their state
	encodedIDs, err := encodeArrayParam(s.dialect, workflowIDs)
	if err != nil {
		return fmt.Errorf("delete workflows: %w", err)
	}
	args := []any{encodedIDs}
	where := dialectAnyClause(s.dialect, "workflow_uuid", 1) + andKey(key, &args)
	// No foreign key: the status delete does not cascade.
	for _, table := range payloadTables {
		deleteQuery := s.RenderSQL(`DELETE FROM %s`+table+` WHERE `+where, s.dialect.SchemaPrefix(s.schema))
		if _, err := tx.Exec(ctx, deleteQuery, args...); err != nil {
			return fmt.Errorf("failed to delete workflow(s) from %s: %w", table, err)
		}
	}
	deleteQuery := s.RenderSQL(`DELETE FROM %sworkflow_status WHERE `+where, s.dialect.SchemaPrefix(s.schema))
	if _, err := tx.Exec(ctx, deleteQuery, args...); err != nil {
		return fmt.Errorf("failed to delete workflow(s): %w", err)
	}
	return nil
}

// keyedWorkflow is one workflow's address on a sharded system database.
type keyedWorkflow struct {
	id  string
	key string
}

// idsByKey groups workflow IDs by shard key, with the keys in order of first appearance.
func idsByKey(workflows []keyedWorkflow) ([]string, map[string][]string) {
	var keys []string
	byKey := make(map[string][]string)
	for _, w := range workflows {
		if _, ok := byKey[w.key]; !ok {
			keys = append(keys, w.key)
		}
		byKey[w.key] = append(byKey[w.key], w.id)
	}
	return keys, byKey
}

// singleKeyOf is the one shard key a batch acts under. A batch spanning keys is
// refused, as no single transaction could apply it all-or-nothing.
func (s *SysDB) singleKeyOf(ctx context.Context, workflowIDs []string, operation string) (string, error) {
	key := ""
	for _, id := range workflowIDs {
		k, err := s.keyOf(ctx, id)
		if err != nil {
			return "", err
		}
		if key != "" && k != key {
			return "", models.NewInvalidOptionError(fmt.Sprintf(
				"On a sharded system database, one %s acts only on workflows under a single shard key; %s each key's workflows separately",
				operation, operation))
		}
		key = k
	}
	return key, nil
}

// applyByLevel applies to the listed workflows, which share one shard key, then with
// descend to their descendants, which may live under any key: each level is applied
// before its children are read through q, so a running parent is stopped before the
// walk looks for children it could still add. Each key's workflows of a level are
// applied together.
func (s *SysDB) applyByLevel(ctx context.Context, q Querier, workflowIDs []string, descend bool, operation string, apply func(ctx context.Context, key string, ids []string, root bool) error) error {
	rootKey, err := s.singleKeyOf(ctx, workflowIDs, operation)
	if err != nil {
		return err
	}
	level := make([]keyedWorkflow, 0, len(workflowIDs))
	visited := make(map[keyedWorkflow]struct{}, len(workflowIDs))
	for _, id := range workflowIDs {
		w := keyedWorkflow{id: id, key: rootKey}
		if _, seen := visited[w]; !seen {
			visited[w] = struct{}{}
			level = append(level, w)
		}
	}
	root := true
	for len(level) > 0 {
		keys, byKey := idsByKey(level)
		for _, key := range keys {
			if err := apply(WithShardKeyScope(ctx, key), key, byKey[key], root); err != nil {
				return err
			}
		}
		if !descend {
			return nil
		}
		root = false
		children, err := s.childrenOf(ctx, q, level)
		if err != nil {
			return err
		}
		level = level[:0]
		for _, child := range children {
			if _, seen := visited[child]; !seen {
				visited[child] = struct{}{}
				level = append(level, child)
			}
		}
	}
	return nil
}

// childrenOf lists the direct children of these workflows through q. On a sharded
// database a child may live under any key, so the read is keyless and matches each
// parent's key.
func (s *SysDB) childrenOf(ctx context.Context, q Querier, parents []keyedWorkflow) ([]keyedWorkflow, error) {
	if len(parents) == 0 {
		return nil, nil
	}
	table := s.dialect.SchemaPrefix(s.schema) + "workflow_status"
	keys, byKey := idsByKey(parents)
	var query string
	var args []any
	if s.sharded {
		ors := make([]string, 0, len(keys))
		for _, key := range keys {
			args = append(args, key, byKey[key])
			ors = append(ors, fmt.Sprintf("(parent_shard_key = $%d AND parent_workflow_id = ANY($%d))", len(args)-1, len(args)))
		}
		query = s.RenderSQL(`SELECT workflow_uuid, shard_key FROM %s WHERE %s`, table, strings.Join(ors, " OR "))
	} else {
		// The only key is "", and the children have none to read.
		ids, err := encodeArrayParam(s.dialect, byKey[""])
		if err != nil {
			return nil, fmt.Errorf("failed to list child workflows: %w", err)
		}
		args = []any{ids}
		query = s.RenderSQL(`SELECT workflow_uuid, '' FROM %s WHERE %s`, table, dialectAnyClause(s.dialect, "parent_workflow_id", 1))
	}
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to list child workflows: %w", err)
	}
	defer rows.Close()
	var children []keyedWorkflow
	for rows.Next() {
		var child keyedWorkflow
		if err := rows.Scan(&child.id, &child.key); err != nil {
			return nil, fmt.Errorf("failed to scan child workflow: %w", err)
		}
		children = append(children, child)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read child workflows: %w", err)
	}
	return children, nil
}

type GetWorkflowChildrenDBInput struct {
	WorkflowID string
	Tx         Tx
}

// GetWorkflowChildren retrieves all descendant workflows of the given parent workflow
// (breadth-first) within the same transaction.
func (s *SysDB) GetWorkflowChildren(ctx context.Context, input GetWorkflowChildrenDBInput) ([]models.WorkflowStatus, error) {
	if s.sharded {
		return s.shardedWorkflowChildren(ctx, input.WorkflowID)
	}
	if err := s.rejectShardKey(ctx, input.WorkflowID, ""); err != nil {
		return nil, err
	}

	children, err := s.ListWorkflows(ctx, ListWorkflowsDBInput{
		ParentWorkflowID: []string{input.WorkflowID},
		Tx:               input.Tx,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get children of workflow %s: %w", input.WorkflowID, err)
	}

	queue := make([]string, 0, len(children))
	for _, child := range children {
		queue = append(queue, child.ID)
	}
	for len(queue) > 0 {
		parentID := queue[0]
		queue = queue[1:]

		grandchildren, err := s.ListWorkflows(ctx, ListWorkflowsDBInput{
			ParentWorkflowID: []string{parentID},
			Tx:               input.Tx,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to get children of workflow %s: %w", parentID, err)
		}
		for _, gc := range grandchildren {
			children = append(children, gc)
			queue = append(queue, gc.ID)
		}
	}

	return children, nil
}

// shardedWorkflowChildren walks a workflow's descendants by (ID, shard key), as a
// child ID is unique only within its key.
func (s *SysDB) shardedWorkflowChildren(ctx context.Context, workflowID string) ([]models.WorkflowStatus, error) {
	key, err := s.keyOf(ctx, workflowID)
	if err != nil {
		return nil, err
	}
	level := []keyedWorkflow{{id: workflowID, key: key}}
	visited := map[keyedWorkflow]struct{}{level[0]: {}}
	var children []models.WorkflowStatus
	for len(level) > 0 {
		found, err := s.childrenOf(ctx, s.pool, level)
		if err != nil {
			return nil, fmt.Errorf("failed to get children of workflow %s: %w", workflowID, err)
		}
		level = level[:0]
		for _, child := range found {
			if _, seen := visited[child]; seen {
				continue
			}
			visited[child] = struct{}{}
			level = append(level, child)
			statuses, err := s.ListWorkflows(ctx, ListWorkflowsDBInput{WorkflowIDs: []string{child.id}, ShardKeys: []string{child.key}})
			if err != nil {
				return nil, fmt.Errorf("failed to get child workflow %s: %w", child.id, err)
			}
			children = append(children, statuses...)
		}
	}
	return children, nil
}

type ResumeWorkflowsDBInput struct {
	WorkflowIDs       []string
	QueueName         string
	QueuePartitionKey string
	Tx                Tx
}

// ResumeWorkflows re-enqueues the given workflows onto the specified queue and partition key,
// each keeping its own where unset (the internal queue if it has none). It returns the subset
// of IDs that existed in workflow_status; IDs in terminal states are considered existing even
// though they are not updated.
func (s *SysDB) ResumeWorkflows(ctx context.Context, input ResumeWorkflowsDBInput) ([]string, error) {
	if len(input.WorkflowIDs) == 0 {
		return nil, nil
	}

	key, err := s.singleKeyOf(ctx, input.WorkflowIDs, "ResumeWorkflows")
	if err != nil {
		return nil, err
	}
	schemaPrefix := s.dialect.SchemaPrefix(s.schema)
	anyClause := dialectAnyClause(s.dialect, "workflow_uuid", 4)
	nowMs := s.dialect.NowMsSQL()

	// Unset, the queue and partition key stay the row's own.
	queueName := input.QueueName
	queueSet := "queue_name = $2"
	if queueName == "" {
		queueName = models.InternalQueueName
		// NULLIF: legacy rows stored not-enqueued as '' rather than NULL
		queueSet = "queue_name = COALESCE(NULLIF(queue_name, ''), $2)"
	}

	encodedIDs, err := encodeArrayParam(s.dialect, input.WorkflowIDs)
	if err != nil {
		return nil, fmt.Errorf("resume workflows: %w", err)
	}

	args := []any{
		models.WorkflowStatusEnqueued,
		queueName,
		0,
		encodedIDs,
		models.WorkflowStatusSuccess,
		models.WorkflowStatusError,
	}
	if input.QueuePartitionKey != "" {
		args = append(args, input.QueuePartitionKey)
		queueSet += fmt.Sprintf(", queue_partition_key = $%d", len(args))
	}
	anyClause += andKey(key, &args)

	// Dialects without data-modifying CTEs (sqlite) split the pg
	// single-statement CTE into two statements (UPDATE then SELECT).
	// Needs repeatable read. Reuse the caller's tx when supplied.
	if !s.dialect.SupportsDataModifyingCTE() {
		updateQuery := s.RenderSQL(`UPDATE %sworkflow_status
			SET status = $1, %s, recovery_attempts = $3,
			    workflow_deadline_epoch_ms = NULL, deduplication_id = NULL, owner_xid = NULL, suspend_key = NULL,
			    started_at_epoch_ms = NULL, updated_at = %s, completed_at = NULL
			WHERE %s AND status NOT IN ($5, $6)`, schemaPrefix, queueSet, nowMs, anyClause)
		selectAnyClause := dialectAnyClause(s.dialect, "workflow_uuid", 1)
		selectQuery := s.RenderSQL(`SELECT workflow_uuid FROM %sworkflow_status WHERE %s`, schemaPrefix, selectAnyClause)

		var runner Querier
		var localTx Tx
		if input.Tx != nil {
			runner = input.Tx
		} else {
			tx, err := s.pool.BeginTx(ctx, TxOptions{IsoLevel: s.dialect.SnapshotIsolation()})
			if err != nil {
				return nil, fmt.Errorf("failed to begin transaction: %w", err)
			}
			defer tx.Rollback(ctx)
			localTx = tx
			runner = tx
		}

		if _, err := runner.Exec(ctx, updateQuery, args...); err != nil {
			return nil, fmt.Errorf("failed to resume workflows: %w", err)
		}
		rows, err := runner.Query(ctx, selectQuery, args[3])
		if err != nil {
			return nil, fmt.Errorf("failed to list resumed workflow ids: %w", err)
		}
		found := make([]string, 0, len(input.WorkflowIDs))
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				scanErr := fmt.Errorf("failed to scan resumed workflow id: %w", err)
				if cerr := rows.Close(); cerr != nil {
					return nil, errors.Join(scanErr, fmt.Errorf("close rows: %w", cerr))
				}
				return nil, scanErr
			}
			found = append(found, id)
		}
		if cerr := rows.Close(); cerr != nil {
			return nil, fmt.Errorf("failed to close resumed workflow rows: %w", cerr)
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("failed to read resumed workflow ids: %w", err)
		}
		if localTx != nil {
			if err := localTx.Commit(ctx); err != nil {
				return nil, fmt.Errorf("failed to commit resume workflows tx: %w", err)
			}
		}
		return found, nil
	}

	query := s.RenderSQL(`WITH existing AS (
			SELECT workflow_uuid FROM %sworkflow_status WHERE %s
		), updated AS (
			UPDATE %sworkflow_status
			SET status = $1, %s, recovery_attempts = $3,
			    workflow_deadline_epoch_ms = NULL, deduplication_id = NULL, owner_xid = NULL, suspend_key = NULL,
			    started_at_epoch_ms = NULL, updated_at = %s, completed_at = NULL
			WHERE %s AND status NOT IN ($5, $6)
			RETURNING workflow_uuid
		)
		SELECT workflow_uuid FROM existing`, schemaPrefix, anyClause, schemaPrefix, queueSet, nowMs, anyClause)

	var rows Rows
	if input.Tx != nil {
		rows, err = input.Tx.Query(ctx, query, args...)
	} else {
		rows, err = s.pool.Query(ctx, query, args...)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to resume workflows: %w", err)
	}
	defer rows.Close()

	found := make([]string, 0, len(input.WorkflowIDs))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("failed to scan resumed workflow id: %w", err)
		}
		found = append(found, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read resumed workflow ids: %w", err)
	}
	return found, nil
}

type ForkWorkflowsDBInput struct {
	OriginalWorkflowIDs []string
	ForkedWorkflowIDs   []string // Optional: must match originalWorkflowIDs in length if set; empty entries are auto-generated
	StartSteps          []int
	ApplicationVersion  string
	QueueName           string
	QueuePartitionKey   string
	Timeout             time.Duration
	ReplacementChildren map[string]string
	Tx                  Tx
}

func (s *SysDB) ForkWorkflows(ctx context.Context, input ForkWorkflowsDBInput) ([]string, error) {
	if len(input.OriginalWorkflowIDs) == 0 {
		return []string{}, nil
	}
	if len(input.StartSteps) != len(input.OriginalWorkflowIDs) {
		return nil, errors.New("originalWorkflowIDs and startSteps must have the same length")
	}
	if len(input.ForkedWorkflowIDs) > 0 && len(input.ForkedWorkflowIDs) != len(input.OriginalWorkflowIDs) {
		return nil, errors.New("originalWorkflowIDs and forkedWorkflowIDs must have the same length")
	}

	// Validate start steps and generate forked workflow IDs where not provided
	forkedWorkflowIDs := make([]string, len(input.OriginalWorkflowIDs))
	for i := range input.OriginalWorkflowIDs {
		if input.StartSteps[i] < 0 {
			return nil, fmt.Errorf("startStep must be >= 0, got %d", input.StartSteps[i])
		}
		if len(input.ForkedWorkflowIDs) > 0 && input.ForkedWorkflowIDs[i] != "" {
			forkedWorkflowIDs[i] = input.ForkedWorkflowIDs[i]
		} else {
			forkedWorkflowIDs[i] = uuid.New().String()
		}
	}

	// Forks live under their originals' shard key, which one fork call shares.
	key, err := s.singleKeyOf(ctx, input.OriginalWorkflowIDs, "ForkWorkflows")
	if err != nil {
		return nil, err
	}
	if key != "" {
		ctx = WithShardKeyScope(ctx, key)
	}

	tx := input.Tx
	ownTx := tx == nil
	if ownTx {
		var err error
		tx, err = s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return nil, fmt.Errorf("failed to begin fork transaction: %w", err)
		}
		defer tx.Rollback(ctx)
	}
	execCtx := tx.Exec

	// Get the original workflow statuses in one query. Use the same tx so the
	// read sees the pre-fork state consistently with the writes below.
	listInput := ListWorkflowsDBInput{
		WorkflowIDs: input.OriginalWorkflowIDs,
		LoadInput:   true,
		Tx:          tx,
	}
	wfs, err := s.ListWorkflows(ctx, listInput)
	if err != nil {
		return nil, fmt.Errorf("failed to list workflows: %w", err)
	}
	statusByID := make(map[string]models.WorkflowStatus, len(wfs))
	for _, wf := range wfs {
		statusByID[wf.ID] = wf
	}
	for _, id := range input.OriginalWorkflowIDs {
		if _, ok := statusByID[id]; !ok {
			return nil, models.NewNonExistentWorkflowError(id)
		}
	}

	// Bulk insert all forked workflow status rows in one statement, each with
	// the same initial values as its original.
	insertColumns := []string{
		"workflow_uuid", "status", "name", "authenticated_user", "assumed_role",
		"authenticated_roles", "application_version", "application_id", "queue_name",
		"queue_partition_key", "priority", "recovery_attempts",
		"forked_from", "serialization", "class_name", "config_name", "attributes",
		"application_name", "object_name", "object_id",
	}
	// Compute the timeout. Deadline is set on dequeue
	var timeoutMs *int64
	if input.Timeout > 0 {
		millis := roundUpMilliseconds(input.Timeout)
		timeoutMs = &millis
		insertColumns = append(insertColumns, "workflow_timeout_ms")
	}
	forkOwners := make(map[string]*string, len(input.OriginalWorkflowIDs))
	valueRows := make([]string, len(input.OriginalWorkflowIDs))
	insertArgs := make([]any, 0, len(input.OriginalWorkflowIDs)*len(insertColumns))
	inputRows := make([]string, len(input.OriginalWorkflowIDs))
	inputArgs := make([]any, 0, len(input.OriginalWorkflowIDs)*2)
	nowMs := s.dialect.NowMsSQL()
	for i, originalWorkflowID := range input.OriginalWorkflowIDs {
		originalWorkflow := statusByID[originalWorkflowID]
		inputRows[i] = fmt.Sprintf("($%d, $%d)", i*2+1, i*2+2)
		inputArgs = append(inputArgs, forkedWorkflowIDs[i], originalWorkflow.Input) // encoded

		// Forks inherit the original workflow's owner and claims unclaimed workflows.
		forkOwner := s.owner()
		if originalWorkflow.ApplicationName != "" {
			sourceOwner := originalWorkflow.ApplicationName
			forkOwner = &sourceOwner
		}
		forkOwners[forkedWorkflowIDs[i]] = forkOwner

		// Determine the application version to use
		appVersion := originalWorkflow.ApplicationVersion
		if input.ApplicationVersion != "" {
			appVersion = input.ApplicationVersion
		}

		// A fork inherits its original's queue, partition key, and priority, except what is passed.
		queueName := input.QueueName
		if queueName == "" {
			queueName = originalWorkflow.QueueName
		}
		if queueName == "" {
			queueName = models.InternalQueueName
		}
		var queuePartitionKey any
		if input.QueuePartitionKey != "" {
			queuePartitionKey = input.QueuePartitionKey
		} else if originalWorkflow.QueuePartitionKey != "" {
			queuePartitionKey = originalWorkflow.QueuePartitionKey
		}

		// Marshal authenticated roles (slice of strings) to JSON for TEXT column
		authenticatedRoles, err := json.Marshal(originalWorkflow.AuthenticatedRoles)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal the authenticated roles: %w", err)
		}

		var className any
		if originalWorkflow.ClassName != "" {
			className = originalWorkflow.ClassName
		}

		var attributesJSON any
		if len(originalWorkflow.Attributes) > 0 {
			marshaled, err := json.Marshal(originalWorkflow.Attributes)
			if err != nil {
				return nil, fmt.Errorf("failed to marshal workflow attributes: %w", err)
			}
			attributesJSON = string(marshaled)
		}

		placeholders := make([]string, len(insertColumns))
		for j := range placeholders {
			placeholders[j] = fmt.Sprintf("$%d", i*len(insertColumns)+j+1)
		}
		valueRows[i] = "(" + strings.Join(placeholders, ", ") + ", " + nowMs + ", " + nowMs + ")"
		insertArgs = append(insertArgs,
			forkedWorkflowIDs[i],
			models.WorkflowStatusEnqueued,
			originalWorkflow.Name,
			originalWorkflow.AuthenticatedUser,
			originalWorkflow.AssumedRole,
			string(authenticatedRoles),
			appVersion,
			originalWorkflow.ApplicationID,
			queueName,
			queuePartitionKey,
			originalWorkflow.Priority,
			0,
			originalWorkflowID, // forked_from
			originalWorkflow.Serialization,
			className,
			originalWorkflow.ConfigName,
			attributesJSON,
			forkOwner,
			nonEmpty(originalWorkflow.ObjectName),
			nonEmpty(originalWorkflow.ObjectID))
		if timeoutMs != nil {
			insertArgs = append(insertArgs, *timeoutMs)
		}
	}
	if key != "" {
		perRow := len(insertColumns)
		placeholders := make([]string, perRow)
		for j := range placeholders {
			placeholders[j] = fmt.Sprintf("$%d", j+2)
		}
		statusQuery := s.RenderSQL(`INSERT INTO %sworkflow_status (shard_key, `+strings.Join(insertColumns, ", ")+`, created_at, updated_at)
		VALUES ($1, `+strings.Join(placeholders, ", ")+`, `+nowMs+`, `+nowMs+`)`, s.dialect.SchemaPrefix(s.schema))
		inputQuery := s.RenderSQL(`INSERT INTO %sworkflow_input (shard_key, workflow_uuid, inputs) VALUES ($1, $2, $3)`, s.dialect.SchemaPrefix(s.schema))
		for i := range input.OriginalWorkflowIDs {
			row := append([]any{key}, insertArgs[i*perRow:(i+1)*perRow]...)
			if _, err = execCtx(ctx, statusQuery, row...); err != nil {
				return nil, fmt.Errorf("failed to insert forked workflow status: %w", err)
			}
			if _, err = execCtx(ctx, inputQuery, key, inputArgs[i*2], inputArgs[i*2+1]); err != nil {
				return nil, fmt.Errorf("failed to insert forked workflow input: %w", err)
			}
		}
	} else {
		insertQuery := s.RenderSQL(`INSERT INTO %sworkflow_status (`+strings.Join(insertColumns, ", ")+`, created_at, updated_at)
		VALUES `+strings.Join(valueRows, ", "), s.dialect.SchemaPrefix(s.schema))
		if _, err = execCtx(ctx, insertQuery, insertArgs...); err != nil {
			return nil, fmt.Errorf("failed to insert forked workflow statuses: %w", err)
		}
		insertInputsQuery := s.RenderSQL(`INSERT INTO %sworkflow_input (workflow_uuid, inputs)
		VALUES `+strings.Join(inputRows, ", "), s.dialect.SchemaPrefix(s.schema))
		if _, err = execCtx(ctx, insertInputsQuery, inputArgs...); err != nil {
			return nil, fmt.Errorf("failed to insert forked workflow inputs: %w", err)
		}
	}

	// For workflows forked from a step > 0, copy checkpoints, events, and streams.
	// A UNION ALL mapping of (orig_id, fork_id, start_step) makes each table copy
	// a single statement regardless of batch size.
	mappingBranches := make([]string, 0, len(input.OriginalWorkflowIDs))
	mappingArgs := make([]any, 0, len(input.OriginalWorkflowIDs)*4)
	for i, originalWorkflowID := range input.OriginalWorkflowIDs {
		if input.StartSteps[i] <= 0 {
			continue
		}
		base := len(mappingArgs)
		mappingBranches = append(mappingBranches, fmt.Sprintf(
			"SELECT CAST($%d AS TEXT) AS orig_id, CAST($%d AS TEXT) AS fork_id, CAST($%d AS INTEGER) AS start_step, CAST($%d AS TEXT) AS owner",
			base+1, base+2, base+3, base+4))
		mappingArgs = append(mappingArgs, originalWorkflowID, forkedWorkflowIDs[i], input.StartSteps[i], forkOwners[forkedWorkflowIDs[i]])
	}

	if len(mappingBranches) > 0 {
		mapping := "(" + strings.Join(mappingBranches, " UNION ALL ") + ") AS m"
		// In a sharded, specify the shard key for each of the state copy
		copyKeyColumn := keyColumn(key)
		copyKeySelect := func(alias string) string {
			if key == "" {
				return ""
			}
			return alias + ".shard_key, "
		}
		copyKeyWhere := func(alias string, args []any) ([]any, string) {
			if key == "" {
				return args, ""
			}
			args = append(slices.Clone(args), key)
			return args, fmt.Sprintf(" WHERE %s.shard_key = $%d", alias, len(args))
		}

		// Redirect recorded child workflow IDs to their replacements, if any.
		childWorkflowIDExpr := "oo.child_workflow_id"
		outputArgs := mappingArgs
		if len(input.ReplacementChildren) > 0 {
			if key != "" {
				// The replacement map names children by ID alone. Refuse it if a replaced ID appears
				// in the forked steps under more than one shard key, since it can't tell which one to replace.
				replaced := make([]string, 0, len(input.ReplacementChildren))
				for oldID := range input.ReplacementChildren {
					replaced = append(replaced, oldID)
				}
				checkArgs := append(slices.Clone(mappingArgs), key, replaced)
				checkQuery := s.RenderSQL(`SELECT oo.child_workflow_id FROM `+mapping+`
				JOIN %soperation_outputs oo ON oo.workflow_uuid = m.orig_id AND oo.function_id < m.start_step
				WHERE oo.shard_key = $`+fmt.Sprint(len(checkArgs)-1)+` AND oo.child_workflow_id = ANY($`+fmt.Sprint(len(checkArgs))+`)
				GROUP BY oo.child_workflow_id HAVING COUNT(DISTINCT oo.child_shard_key) > 1 LIMIT 1`, s.dialect.SchemaPrefix(s.schema))
				var ambiguous string
				err := tx.QueryRow(ctx, checkQuery, checkArgs...).Scan(&ambiguous)
				if err == nil {
					return nil, models.NewInvalidOptionError(fmt.Sprintf(
						"Can't replace child workflow %s: the forked steps refer to children with that ID under more than one shard key", ambiguous))
				}
				if !errors.Is(err, ErrNoRows) {
					return nil, fmt.Errorf("failed to check replacement children: %w", err)
				}
			}
			outputArgs = slices.Clone(mappingArgs)
			whenClauses := make([]string, 0, len(input.ReplacementChildren))
			for oldID, newID := range input.ReplacementChildren {
				base := len(outputArgs)
				whenClauses = append(whenClauses, fmt.Sprintf("WHEN oo.child_workflow_id = $%d THEN CAST($%d AS TEXT)", base+1, base+2))
				outputArgs = append(outputArgs, oldID, newID)
			}
			childWorkflowIDExpr = "CASE " + strings.Join(whenClauses, " ") + " ELSE oo.child_workflow_id END"
		}

		// A replacement child is a fork, so it shares the replaced child's key.
		childKeyColumn, childKeyValue := "", ""
		if key != "" {
			childKeyColumn, childKeyValue = ", child_shard_key", ", oo.child_shard_key"
		}
		outputArgs, outputsWhere := copyKeyWhere("oo", outputArgs)
		copyOutputsQuery := s.RenderSQL(`INSERT INTO %soperation_outputs
			(`+copyKeyColumn+`workflow_uuid, function_id, output, error, function_name, child_workflow_id, started_at_epoch_ms, completed_at_epoch_ms, serialization, application_name`+childKeyColumn+`)
			SELECT `+copyKeySelect("oo")+`m.fork_id, oo.function_id, oo.output, oo.error, oo.function_name, `+childWorkflowIDExpr+`, oo.started_at_epoch_ms, oo.completed_at_epoch_ms, oo.serialization, m.owner`+childKeyValue+`
			FROM `+mapping+`
			JOIN %soperation_outputs oo ON oo.workflow_uuid = m.orig_id AND oo.function_id < m.start_step`+outputsWhere,
			s.dialect.SchemaPrefix(s.schema), s.dialect.SchemaPrefix(s.schema))
		if _, err = execCtx(ctx, copyOutputsQuery, outputArgs...); err != nil {
			return nil, fmt.Errorf("failed to copy operation outputs: %w", err)
		}

		historyArgs, historyWhere := copyKeyWhere("h", mappingArgs)
		copyEventsHistoryQuery := s.RenderSQL(`INSERT INTO %sworkflow_events_history
			(`+copyKeyColumn+`workflow_uuid, function_id, key, value, serialization)
			SELECT `+copyKeySelect("h")+`m.fork_id, h.function_id, h.key, h.value, h.serialization
			FROM `+mapping+`
			JOIN %sworkflow_events_history h ON h.workflow_uuid = m.orig_id AND h.function_id < m.start_step`+historyWhere,
			s.dialect.SchemaPrefix(s.schema), s.dialect.SchemaPrefix(s.schema))
		if _, err = execCtx(ctx, copyEventsHistoryQuery, historyArgs...); err != nil {
			return nil, fmt.Errorf("failed to copy workflow events history: %w", err)
		}

		// Copy only the latest version of each event (highest function_id per key) into workflow_events.
		rankedKey := ""
		if key != "" {
			rankedKey = "h.shard_key AS shard_key, "
		}
		copyLatestEventsQuery := s.RenderSQL(`INSERT INTO %sworkflow_events (`+copyKeyColumn+`workflow_uuid, key, value, serialization)
			SELECT `+copyKeyColumn+`workflow_uuid, key, value, serialization FROM (
				SELECT `+rankedKey+`m.fork_id AS workflow_uuid, h.key AS key, h.value AS value, h.serialization AS serialization,
					ROW_NUMBER() OVER (PARTITION BY m.fork_id, h.key ORDER BY h.function_id DESC) AS rn
				FROM `+mapping+`
				JOIN %sworkflow_events_history h ON h.workflow_uuid = m.orig_id AND h.function_id < m.start_step`+historyWhere+`
			) ranked WHERE rn = 1`,
			s.dialect.SchemaPrefix(s.schema), s.dialect.SchemaPrefix(s.schema))
		if _, err = execCtx(ctx, copyLatestEventsQuery, historyArgs...); err != nil {
			return nil, fmt.Errorf("failed to copy latest workflow events: %w", err)
		}

		streamArgs, streamWhere := copyKeyWhere("st", mappingArgs)
		copyStreamsQuery := s.RenderSQL(`INSERT INTO %sstreams
			(`+copyKeyColumn+`workflow_uuid, key, value, "offset", function_id, serialization)
			SELECT `+copyKeySelect("st")+`m.fork_id, st.key, st.value, st."offset", st.function_id, st.serialization
			FROM `+mapping+`
			JOIN %sstreams st ON st.workflow_uuid = m.orig_id AND st.function_id < m.start_step`+streamWhere,
			s.dialect.SchemaPrefix(s.schema), s.dialect.SchemaPrefix(s.schema))
		if _, err = execCtx(ctx, copyStreamsQuery, streamArgs...); err != nil {
			return nil, fmt.Errorf("failed to copy streams: %w", err)
		}
	}

	// Mark the original workflows as having been forked from.
	markIDs, err := encodeArrayParam(s.dialect, input.OriginalWorkflowIDs)
	if err != nil {
		return nil, err
	}
	markArgs := []any{markIDs}
	markForkedQuery := s.RenderSQL(`UPDATE %sworkflow_status SET was_forked_from = TRUE WHERE `+dialectAnyClause(s.dialect, "workflow_uuid", 1)+andKey(key, &markArgs), s.dialect.SchemaPrefix(s.schema))
	if _, err = execCtx(ctx, markForkedQuery, markArgs...); err != nil {
		return nil, fmt.Errorf("failed to mark original workflows as forked: %w", err)
	}

	if ownTx {
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("failed to commit fork transaction: %w", err)
		}
	}
	return forkedWorkflowIDs, nil
}

type RewindWorkflowsDBInput struct {
	WorkflowIDs        []string // Parallel to StartSteps
	StartSteps         []int    // Each workflow's step to rewind to, numbered from 0
	ApplicationVersion string   // Empty keeps each workflow's own
	QueueName          string   // Empty keeps each workflow's own queue, or the internal queue if it has none
	QueuePartitionKey  string   // Empty keeps each workflow's own partition key
	Tx                 Tx
}

// RewindWorkflows drops each workflow's history from its start step onwards and
// re-enqueues it under the same workflow ID, so a replay re-executes everything from
// that step. It is all or nothing: a missing or active workflow refuses the whole batch.
//
// Unlike ForkWorkflows it writes no new workflow: peers keep addressing the same ID,
// and the workflow's mailbox, events, and streams are not copied anywhere. Unlike
// ResumeWorkflows it applies to terminal workflows -- rewinding a SUCCESS or ERROR
// workflow is the point -- and only to those: an active workflow must be cancelled first.
//
//   - Events published at or past the cut are rolled back to the last value published
//     below it, using workflow_events_history as an undo log. Events published after
//     are discarded.
//   - Messages the discarded run consumed at or past the cut are deleted, and so is
//     every unconsumed message, whenever it was sent.
//   - Stream entries are untouched.
//
// A replayed Send still duplicates into its destination's mailbox; that side effect
// lands in another workflow's history, which this rewind does not own.
func (s *SysDB) RewindWorkflows(ctx context.Context, input RewindWorkflowsDBInput) error {
	workflowIDs, startSteps, err := RewindTargets(input.WorkflowIDs, input.StartSteps)
	if err != nil || len(workflowIDs) == 0 {
		return err
	}
	key, err := s.singleKeyOf(ctx, workflowIDs, "RewindWorkflows")
	if err != nil {
		return err
	}

	tx := input.Tx
	ownTx := tx == nil
	if ownTx {
		tx, err = s.pool.BeginTx(ctx, TxOptions{IsoLevel: s.dialect.SnapshotIsolation()})
		if err != nil {
			return fmt.Errorf("failed to begin rewind transaction: %w", err)
		}
		defer tx.Rollback(ctx)
	}

	statuses, err := s.rewindableStatuses(ctx, tx, key, workflowIDs)
	if err != nil {
		return err
	}
	for i, workflowID := range workflowIDs {
		if err := s.rewindWorkflowTx(ctx, tx, key, workflowID, startSteps[i], statuses[workflowID], input); err != nil {
			return err
		}
	}

	if ownTx {
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("failed to commit rewind transaction: %w", err)
		}
	}
	return nil
}

// CheckRewindable refuses, naming the workflow, if any of the workflows is missing or
// active. It changes nothing, and reads through tx when given one.
func (s *SysDB) CheckRewindable(ctx context.Context, workflowIDs []string, tx Tx) error {
	if len(workflowIDs) == 0 {
		return nil
	}
	key, err := s.singleKeyOf(ctx, workflowIDs, "CheckRewindable")
	if err != nil {
		return err
	}
	var q Querier = s.pool
	if tx != nil {
		q = tx
	}
	_, err = s.rewindableStatuses(ctx, q, key, workflowIDs)
	return err
}

// RewindTargets is a batch rewind's workflows and start steps: each workflow once,
// with the start step of its first listing, in ID order.
func RewindTargets(workflowIDs []string, startSteps []int) ([]string, []int, error) {
	if len(workflowIDs) != len(startSteps) {
		return nil, nil, models.NewInvalidOptionError("workflowIDs and startSteps must have the same length")
	}
	firstStep := make(map[string]int, len(workflowIDs))
	for i, workflowID := range workflowIDs {
		if startSteps[i] < 0 {
			return nil, nil, models.NewInvalidOptionError(fmt.Sprintf("startStep must be >= 0, got %d", startSteps[i]))
		}
		if _, ok := firstStep[workflowID]; !ok {
			firstStep[workflowID] = startSteps[i]
		}
	}
	ids := slices.Sorted(maps.Keys(firstStep))
	steps := make([]int, len(ids))
	for i, workflowID := range ids {
		steps[i] = firstStep[workflowID]
	}
	return ids, steps, nil
}

// RewindRefusal is the error refusing to rewind a workflow in status, or nil when a
// workflow in that status can be rewound.
func RewindRefusal(workflowID string, status models.WorkflowStatusType) error {
	switch status {
	case models.WorkflowStatusPending, models.WorkflowStatusEnqueued, models.WorkflowStatusDelayed, models.WorkflowStatusSuspended:
		return fmt.Errorf(
			"cannot rewind workflow %s while it is %s: only a workflow in a terminal state can be rewound, so cancel it first",
			workflowID, status)
	}
	return nil
}

// rewindableStatuses reads every workflow's status in one query, refusing a missing or
// active one. It takes no locks: rewindWorkflowTx's guarded update catches a later change.
func (s *SysDB) rewindableStatuses(ctx context.Context, q Querier, key string, workflowIDs []string) (map[string]string, error) {
	idsParam, err := encodeArrayParam(s.dialect, workflowIDs)
	if err != nil {
		return nil, err
	}
	args := []any{idsParam}
	query := s.RenderSQL(`SELECT workflow_uuid, status FROM %sworkflow_status WHERE `+
		dialectAnyClause(s.dialect, "workflow_uuid", 1)+andKey(key, &args), s.dialect.SchemaPrefix(s.schema))
	rows, err := q.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to read workflow statuses: %w", err)
	}
	defer rows.Close()
	statuses := make(map[string]string, len(workflowIDs))
	for rows.Next() {
		var workflowID, status string
		if err := rows.Scan(&workflowID, &status); err != nil {
			return nil, fmt.Errorf("failed to scan workflow status: %w", err)
		}
		statuses[workflowID] = status
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read workflow statuses: %w", err)
	}
	for _, workflowID := range workflowIDs {
		status, ok := statuses[workflowID]
		if !ok {
			return nil, models.NewNonExistentWorkflowError(workflowID)
		}
		if err := RewindRefusal(workflowID, models.WorkflowStatusType(status)); err != nil {
			return nil, err
		}
	}
	return statuses, nil
}

// rewindWorkflowTx runs a rewind's statements in tx, for a workflow already read to be
// in status, with the batch's version and queue overrides. The re-enqueue only applies
// while the workflow is still in status.
func (s *SysDB) rewindWorkflowTx(ctx context.Context, tx Tx, key, workflowID string, startStep int, status string, batch RewindWorkflowsDBInput) error {
	schemaPrefix := s.dialect.SchemaPrefix(s.schema)
	// Every statement below binds the workflow ID as $1, the start step as $2, and the key last.
	keyed := func(alias string, args ...any) ([]any, string) {
		if key == "" {
			return args, ""
		}
		args = append(args, key)
		column := "shard_key"
		if alias != "" {
			column = alias + ".shard_key"
		}
		return args, fmt.Sprintf(" AND %s = $%d", column, len(args))
	}

	// Roll workflow_events back to the value each key held below the cut, using
	// workflow_events_history as an undo log.

	// First unpublish every key the discarded run touched.
	stepArgs, eventsKey := keyed("", workflowID, startStep)
	_, discardedKey := keyed("discarded", workflowID, startStep)
	unpublishQuery := s.RenderSQL(`DELETE FROM %sworkflow_events
		WHERE workflow_uuid = $1`+eventsKey+` AND EXISTS (
			SELECT 1 FROM %sworkflow_events_history discarded
			WHERE discarded.workflow_uuid = $1`+discardedKey+` AND discarded.key = %sworkflow_events.key
			  AND discarded.function_id >= $2
		)`, schemaPrefix, schemaPrefix, schemaPrefix)
	if _, err := tx.Exec(ctx, unpublishQuery, stepArgs...); err != nil {
		return fmt.Errorf("failed to unpublish events for workflow %s: %w", workflowID, err)
	}

	// Then restore those keys, if any, to the last value published below the cut.
	// A key the discarded run published for the first time has no surviving row, so
	// it stays unpublished.
	_, historyKey := keyed("h", workflowID, startStep)
	survivingKey := ""
	if key != "" {
		survivingKey = "h.shard_key, "
	}
	restoreQuery := s.RenderSQL(`INSERT INTO %sworkflow_events (`+keyColumn(key)+`workflow_uuid, key, value, serialization)
		SELECT `+keyColumn(key)+`workflow_uuid, key, value, serialization FROM (
			SELECT `+survivingKey+`h.workflow_uuid, h.key, h.value, h.serialization,
				ROW_NUMBER() OVER (PARTITION BY h.key ORDER BY h.function_id DESC) AS rn
			FROM %sworkflow_events_history h
			WHERE h.workflow_uuid = $1`+historyKey+` AND h.function_id < $2 AND EXISTS (
				SELECT 1 FROM %sworkflow_events_history discarded
				WHERE discarded.workflow_uuid = $1`+discardedKey+` AND discarded.key = h.key
				  AND discarded.function_id >= $2
			)
		) surviving WHERE rn = 1`, schemaPrefix, schemaPrefix, schemaPrefix)
	if _, err := tx.Exec(ctx, restoreQuery, stepArgs...); err != nil {
		return fmt.Errorf("failed to restore events for workflow %s: %w", workflowID, err)
	}

	// Drop the recorded outcome so the replay's is the only one readers can see.
	outputArgs, outputKey := keyed("", workflowID)
	outputQuery := s.RenderSQL(`DELETE FROM %sworkflow_output WHERE workflow_uuid = $1`+outputKey, schemaPrefix)
	if _, err := tx.Exec(ctx, outputQuery, outputArgs...); err != nil {
		return fmt.Errorf("failed to delete output of workflow %s: %w", workflowID, err)
	}

	// Clear up streams closed sentinels.
	reopenArgs, reopenKey := keyed("", workflowID, startStep, StreamClosedSentinel)
	reopenQuery := s.RenderSQL(`DELETE FROM %sstreams
		WHERE workflow_uuid = $1 AND function_id >= $2 AND value = $3`+reopenKey, schemaPrefix)
	if _, err := tx.Exec(ctx, reopenQuery, reopenArgs...); err != nil {
		return fmt.Errorf("failed to reopen streams for workflow %s: %w", workflowID, err)
	}

	// delete operation_outputs and workflow_events_history
	for _, table := range []string{"operation_outputs", "workflow_events_history"} {
		deleteQuery := s.RenderSQL(`DELETE FROM %s`+table+` WHERE workflow_uuid = $1 AND function_id >= $2`+eventsKey, schemaPrefix)
		if _, err := tx.Exec(ctx, deleteQuery, stepArgs...); err != nil {
			return fmt.Errorf("failed to delete %s for workflow %s: %w", table, workflowID, err)
		}
	}

	// Delete messages consumed or received after the rewind point
	consumedQuery := s.RenderSQL(`DELETE FROM %snotifications
		WHERE destination_uuid = $1 AND (consumed_by_function_id >= $2 OR consumed = false)`+eventsKey, schemaPrefix)
	if _, err := tx.Exec(ctx, consumedQuery, stepArgs...); err != nil {
		return fmt.Errorf("failed to delete consumed notifications for workflow %s: %w", workflowID, err)
	}

	// Re-enqueue the workflow. An empty applicationVersion leaves the recorded one in place.
	args := []any{models.WorkflowStatusEnqueued, time.Now().UnixMilli(), workflowID, status}
	bind := func(value any) string {
		args = append(args, value)
		return fmt.Sprintf("$%d", len(args))
	}
	set := ""
	if batch.QueueName != "" {
		set += ", queue_name = " + bind(batch.QueueName)
	} else {
		// NULLIF: legacy rows stored not-enqueued as '' rather than NULL
		set += ", queue_name = COALESCE(NULLIF(queue_name, ''), " + bind(models.InternalQueueName) + ")"
	}
	if batch.QueuePartitionKey != "" {
		set += ", queue_partition_key = " + bind(batch.QueuePartitionKey)
	}
	if batch.ApplicationVersion != "" {
		set += ", application_version = " + bind(batch.ApplicationVersion)
	}
	// Clear output and error too: rows written before the workflow_output split keep their
	// outcome on workflow_status, and reads fall back to it.
	updateQuery := s.RenderSQL(`UPDATE %sworkflow_status
		SET status = $1, recovery_attempts = 0, output = NULL, error = NULL,
		    workflow_deadline_epoch_ms = NULL, deduplication_id = NULL, owner_xid = NULL, suspend_key = NULL,
		    started_at_epoch_ms = NULL, completed_at = NULL, updated_at = $2`+set+`
		WHERE workflow_uuid = $3 AND status = $4`+andKey(key, &args), schemaPrefix)
	result, err := tx.Exec(ctx, updateQuery, args...)
	if err != nil {
		return fmt.Errorf("failed to re-enqueue rewound workflow %s: %w", workflowID, err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to read rows affected after rewinding workflow %s: %w", workflowID, err)
	}
	if n == 0 {
		return models.NewUnexpectedWorkflowError(workflowID,
			fmt.Sprintf("status likely changed from %s while rewinding; retry the rewind", status))
	}
	return nil
}

type AwaitWorkflowResultOutput struct {
	Output        *string
	Serialization string
	ErrStr        *string
}

// ContextInterruptionError restates a context interruption as a DBOS *Error that
// carries a cause (ctx.Err() and context.Cause(ctx) in the message if it exists).
func ContextInterruptionError(ctx context.Context, workflowID, message string) error {
	ctxErr := ctx.Err()
	if ctxErr == nil {
		return nil
	}
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, ctxErr) {
		message = fmt.Sprintf("%s (%s)", message, cause)
	}
	return models.NewTimeoutError(workflowID, "", message, ctxErr)
}

// AwaitWorkflowResult polls the workflow's row until it reaches a terminal
// status. A missing row normally means the workflow has not been inserted yet,
// so the poll keeps waiting for it to appear. Callers that know the row must
// already exist (e.g. a run parking on an outcome it just failed to write) pass
// failIfMissing to get a NonExistentWorkflow error instead of polling forever.
func (s *SysDB) AwaitWorkflowResult(ctx context.Context, workflowID string, pollInterval time.Duration, failIfMissing bool) (*AwaitWorkflowResultOutput, error) {
	key, err := s.keyOf(ctx, workflowID)
	if err != nil {
		return nil, err
	}
	args := []any{workflowID}
	query := s.RenderSQL(`SELECT status,
			COALESCE(workflow_output.output, workflow_status.output),
			COALESCE(workflow_output.error, workflow_status.error),
			recovery_attempts, serialization
		FROM %sworkflow_status LEFT JOIN %sworkflow_output USING (`+s.keyedColumns("workflow_uuid")+`)
		WHERE workflow_uuid = $1`+andKey(key, &args), s.dialect.SchemaPrefix(s.schema), s.dialect.SchemaPrefix(s.schema))
	var status models.WorkflowStatusType
	if pollInterval <= 0 {
		pollInterval = DBRetryInterval
	}
	for {
		select {
		case <-ctx.Done():
			return nil, ContextInterruptionError(ctx, workflowID, "timed out awaiting workflow result")
		default:
		}

		row := s.pool.QueryRow(ctx, query, args...)
		var outputString *string
		var errorStr *string
		var attempts int
		var serialization *string
		err := row.Scan(&status, &outputString, &errorStr, &attempts, &serialization)
		if err != nil {
			if err == pgx.ErrNoRows {
				if failIfMissing {
					return nil, models.NewNonExistentWorkflowError(workflowID)
				}
				time.Sleep(pollInterval)
				continue
			}
			if ctx.Err() != nil {
				return nil, ContextInterruptionError(ctx, workflowID, "timed out awaiting workflow result")
			}
			return nil, fmt.Errorf("failed to query workflow status: %w", err)
		}

		var storedSerialization string
		if serialization != nil {
			storedSerialization = *serialization
		}
		result := &AwaitWorkflowResultOutput{Output: outputString, Serialization: storedSerialization}

		switch status {
		case models.WorkflowStatusSuccess, models.WorkflowStatusError:
			if errorStr != nil && len(*errorStr) > 0 {
				result.ErrStr = errorStr
			}
			return result, nil
		case models.WorkflowStatusCancelled:
			return result, models.NewAwaitedWorkflowCancelledError(workflowID)
		case models.WorkflowStatusMaxRecoveryAttemptsExceeded:
			return result, models.NewDeadLetterQueueError(workflowID, attempts-2)
		default:
			time.Sleep(pollInterval)
		}
	}
}

// CheckWorkflowResult is one read of AwaitWorkflowResult's loop.
func (s *SysDB) CheckWorkflowResult(ctx context.Context, workflowID string) (*AwaitWorkflowResultOutput, bool, error) {
	key, err := s.keyOf(ctx, workflowID)
	if err != nil {
		return nil, false, err
	}
	args := []any{workflowID}
	query := s.RenderSQL(`SELECT status,
			COALESCE(workflow_output.output, workflow_status.output),
			COALESCE(workflow_output.error, workflow_status.error),
			recovery_attempts, serialization
		FROM %sworkflow_status LEFT JOIN %sworkflow_output USING (`+s.keyedColumns("workflow_uuid")+`)
		WHERE workflow_uuid = $1`+andKey(key, &args), s.dialect.SchemaPrefix(s.schema), s.dialect.SchemaPrefix(s.schema))
	var status models.WorkflowStatusType
	var outputString, errorStr, serialization *string
	var attempts int
	if err := s.pool.QueryRow(ctx, query, args...).Scan(&status, &outputString, &errorStr, &attempts, &serialization); err != nil {
		if err == pgx.ErrNoRows {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("failed to query workflow status: %w", err)
	}
	result := &AwaitWorkflowResultOutput{Output: outputString}
	if serialization != nil {
		result.Serialization = *serialization
	}
	switch status {
	case models.WorkflowStatusSuccess, models.WorkflowStatusError:
		if errorStr != nil && len(*errorStr) > 0 {
			result.ErrStr = errorStr
		}
		return result, true, nil
	case models.WorkflowStatusCancelled:
		return result, true, models.NewAwaitedWorkflowCancelledError(workflowID)
	case models.WorkflowStatusMaxRecoveryAttemptsExceeded:
		return result, true, models.NewDeadLetterQueueError(workflowID, attempts-2)
	default:
		return nil, false, nil
	}
}

// CompletedStatuses are the statuses of a workflow that is complete. A status not listed, one this
// version does not know included, is of a workflow that is not.
var CompletedStatuses = []models.WorkflowStatusType{
	models.WorkflowStatusSuccess,
	models.WorkflowStatusError,
	models.WorkflowStatusCancelled,
	models.WorkflowStatusMaxRecoveryAttemptsExceeded,
}

type CheckCompletedDBInput struct {
	WorkflowIDs []string
	ShardKey    string // The key every workflow lives under; required on a sharded system database, an error otherwise
}

// CheckFirstWorkflowID returns any one of the workflows that is complete, if one is. A missing workflow is not.
func (s *SysDB) CheckFirstWorkflowID(ctx context.Context, input CheckCompletedDBInput) (string, bool, error) {
	if len(input.WorkflowIDs) == 0 {
		return "", false, nil
	}
	query, args, err := s.completedWorkflowsQuery(input)
	if err != nil {
		return "", false, err
	}
	var workflowID string
	if err := s.pool.QueryRow(ctx, query+" LIMIT 1", args...).Scan(&workflowID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("failed to query the first completed workflow: %w", err)
	}
	return workflowID, true, nil
}

// CheckCompletedWorkflowIDs returns those of the workflows that are complete. A missing workflow is not.
func (s *SysDB) CheckCompletedWorkflowIDs(ctx context.Context, input CheckCompletedDBInput) ([]string, error) {
	if len(input.WorkflowIDs) == 0 {
		return nil, nil
	}
	query, args, err := s.completedWorkflowsQuery(input)
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query completed workflows: %w", err)
	}
	defer rows.Close()
	var completed []string
	for rows.Next() {
		var workflowID string
		if err := rows.Scan(&workflowID); err != nil {
			return nil, fmt.Errorf("failed to scan a completed workflow: %w", err)
		}
		completed = append(completed, workflowID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating completed workflows: %w", err)
	}
	return completed, nil
}

// completedWorkflowsQuery selects the IDs of the workflows that are complete, under one shard key so a router can route it.
func (s *SysDB) completedWorkflowsQuery(input CheckCompletedDBInput) (string, []any, error) {
	if s.sharded && input.ShardKey == "" {
		return "", nil, errNoShardKeyFor(input.WorkflowIDs[0])
	}
	if !s.sharded && input.ShardKey != "" {
		return "", nil, errShardKeyUnsharded
	}
	ids, err := encodeArrayParam(s.dialect, input.WorkflowIDs)
	if err != nil {
		return "", nil, err
	}
	statuses, err := encodeArrayParam(s.dialect, toStrings(CompletedStatuses))
	if err != nil {
		return "", nil, err
	}
	args := []any{ids, statuses}
	query := s.RenderSQL(`SELECT workflow_uuid FROM %sworkflow_status
		WHERE `+dialectAnyClause(s.dialect, "workflow_uuid", 1)+` AND `+dialectAnyClause(s.dialect, "status", 2)+andKey(input.ShardKey, &args),
		s.dialect.SchemaPrefix(s.schema))
	return query, args, nil
}

// checkOwner fails with a conflicting-ID error unless ownerXID still owns the workflow.
// The row stays locked for no key update, until commit, so a hand-off (cancel, resume, recovery) cannot
// land between this check and the caller's write.
func (s *SysDB) checkOwner(ctx context.Context, q Querier, workflowID, ownerXID string, key ...string) error {
	return s.checkOwnerLocked(ctx, q, workflowID, ownerXID, s.dialect.LockNoKeyUpdate(), key...)
}

func (s *SysDB) CheckOwnerInTx(ctx context.Context, q Querier, workflowID, ownerXID, key string) error {
	return s.checkOwner(ctx, q, workflowID, ownerXID, key)
}

func (s *SysDB) LockOwner(ctx context.Context, q Querier, workflowID, ownerXID, key string) error {
	return s.checkOwnerLocked(ctx, q, workflowID, ownerXID, s.dialect.LockUpdate(), key)
}

func (s *SysDB) checkOwnerLocked(ctx context.Context, q Querier, workflowID, ownerXID, lock string, key ...string) error {
	ownKey := ""
	if len(key) > 0 {
		ownKey = key[0]
	}
	if ownKey == "" && s.sharded {
		var err error
		if ownKey, err = s.ownKeyOf(ctx, workflowID); err != nil {
			return err
		}
	}
	args := []any{workflowID}
	query := s.RenderSQL(`SELECT owner_xid FROM %sworkflow_status WHERE workflow_uuid = $1`+andKey(ownKey, &args)+` `+lock, s.dialect.SchemaPrefix(s.schema))
	var current *string
	if err := q.QueryRow(ctx, query, args...).Scan(&current); err != nil && err != pgx.ErrNoRows {
		return fmt.Errorf("failed to check workflow owner: %w", err)
	}
	if current == nil || *current != ownerXID {
		return models.NewWorkflowConflictIDError(workflowID)
	}
	return nil
}

func (s *SysDB) CheckOwner(ctx context.Context, workflowID, ownerXID string) error {
	if ownerXID == "" {
		return nil
	}
	return Retry(ctx, func() error {
		tx, err := s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return fmt.Errorf("failed to begin owner check transaction: %w", err)
		}
		defer tx.Rollback(ctx)
		return s.checkOwner(ctx, tx, workflowID, ownerXID)
	}, WithRetrierLogger(s.logger))
}

type RecordOperationResultDBInput struct {
	WorkflowID      string
	ShardKey        string
	ChildWorkflowID string
	ChildShardKey   string
	StepID          int
	StepName        string
	Output          *string
	ErrStr          *string
	Tx              Tx
	StartedAt       time.Time
	CompletedAt     time.Time
	Serialization   string
	OwnerXID        string
	probeInserted   *bool
	trackCommit     bool
}

// ResolveOperationCommit waits for the original transaction at the operation
// checkpoint's unique key. The probe rolls back. Inserting the key proves that
// the previous transaction did not commit; a conflict identifies its result.
func ResolveOperationCommit(ctx context.Context, s SystemDatabase, input RecordOperationResultDBInput) (*RecordedResult, error) {
	tx, err := s.Pool().BeginTx(ctx, TxOptions{IsoLevel: IsoLevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))

	var inserted bool
	input.Tx, input.probeInserted = tx, &inserted
	if err := s.RecordOperationResult(ctx, input); err != nil || inserted {
		return nil, err
	}
	recorded, err := s.CheckOperationExecution(ctx, CheckOperationExecutionDBInput{
		WorkflowID: input.WorkflowID, ShardKey: input.ShardKey, StepID: input.StepID, StepName: input.StepName, Tx: tx,
	})
	if err == nil && recorded == nil {
		return nil, errors.New("operation checkpoint disappeared after the commit probe")
	}
	return recorded, err
}

// RecordOperationResultTrackingCommit distinguishes a failed COMMIT from an
// error preparing the checkpoint.
func RecordOperationResultTrackingCommit(ctx context.Context, s SystemDatabase, input RecordOperationResultDBInput) error {
	input.trackCommit = true
	return s.RecordOperationResult(ctx, input)
}

// OperationCommitError is returned when writing a checkpoint succeeded but the
// transaction's Commit returned an error.
// Its cause may establish an abort.
type OperationCommitError struct{ cause error }

func (e *OperationCommitError) Error() string { return e.cause.Error() }
func (e *OperationCommitError) Unwrap() error { return e.cause }

// RecordOperationResult checkpoints a step outcome, provided OwnerXID still owns
// the workflow. A checkpoint already existing at (workflow_uuid, function_id) is
// disambiguated by content:
//   - identical to input (including the caller's timestamps) → our own earlier
//     write whose commit ack was lost; the retry is a no-op success.
//   - different function name → determinism violation (ErrorCodeUnexpectedStep).
//   - anything else → the owning execution recorded this step ID before, with
//     different content (ErrorCodeStepNondeterminism): the fence rules out a
//     concurrent execution, so this is our own doing or an executor that does
//     not fence.
//
// ON CONFLICT DO NOTHING (instead of letting the unique violation surface)
// keeps a caller-owned transaction healthy so it can still be used or rolled
// back cleanly after the conflict.
func (s *SysDB) RecordOperationResult(ctx context.Context, input RecordOperationResultDBInput) error {
	startedAtMs := input.StartedAt.UnixMilli()
	completedAtMs := input.CompletedAt.UnixMilli()

	// The child's key is resolved before the recorder's own, which a same-ID child would share.
	childKey := input.ChildShardKey
	if childKey == "" && input.ChildWorkflowID != "" {
		childKey = s.resolvedKey(ctx, input.ChildWorkflowID)
	}
	key := input.ShardKey
	if key == "" {
		var err error
		if key, err = s.ownKeyOf(ctx, input.WorkflowID); err != nil {
			return err
		}
	}

	columns := []string{"workflow_uuid", "function_id", "output", "error", "function_name", "started_at_epoch_ms", "completed_at_epoch_ms", "serialization", "application_name"}
	placeholders := []string{"$1", "$2", "$3", "$4", "$5", "$6", "$7", "$8", "$9"}
	args := []any{input.WorkflowID, input.StepID, input.Output, input.ErrStr, input.StepName, startedAtMs, completedAtMs, input.Serialization, s.owner()}
	argCounter := 9

	if input.ChildWorkflowID != "" {
		columns = append(columns, "child_workflow_id")
		argCounter++
		placeholders = append(placeholders, fmt.Sprintf("$%d", argCounter))
		args = append(args, input.ChildWorkflowID)
		if s.sharded && childKey != "" {
			columns = append(columns, "child_shard_key")
			argCounter++
			placeholders = append(placeholders, fmt.Sprintf("$%d", argCounter))
			args = append(args, childKey)
		}
	}
	if key != "" {
		columns = append(columns, "shard_key")
		argCounter++
		placeholders = append(placeholders, fmt.Sprintf("$%d", argCounter))
		args = append(args, key)
	}

	query := s.RenderSQL(`INSERT INTO %soperation_outputs (%s) VALUES (%s)
		ON CONFLICT (`+s.keyedColumns("workflow_uuid, function_id")+`) DO NOTHING`,
		s.dialect.SchemaPrefix(s.schema), strings.Join(columns, ", "), strings.Join(placeholders, ", "))

	querier := input.Tx
	if querier == nil {
		tx, err := s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return fmt.Errorf("failed to begin operation result transaction: %w", err)
		}
		defer tx.Rollback(ctx)
		querier = tx
	}

	if err := s.checkOwner(ctx, querier, input.WorkflowID, input.OwnerXID, key); err != nil {
		return err
	}

	result, err := querier.Exec(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to read rows affected after recording operation result: %w", err)
	}
	if input.probeInserted != nil {
		*input.probeInserted = n > 0
		return nil
	}
	if n > 0 {
		if input.Tx == nil {
			err := querier.Commit(ctx)
			if err != nil && input.trackCommit {
				return &OperationCommitError{cause: err}
			}
			return err
		}
		return nil
	}

	selectArgs := []any{input.WorkflowID, input.StepID}
	selectQuery := s.RenderSQL(`SELECT output, error, function_name, serialization, child_workflow_id, started_at_epoch_ms, completed_at_epoch_ms
		FROM %soperation_outputs
		WHERE workflow_uuid = $1 AND function_id = $2`+andKey(key, &selectArgs), s.dialect.SchemaPrefix(s.schema))
	var storedOutput *string
	var storedError *string
	var storedFunctionName string
	var storedSerialization *string
	var storedChildID *string
	var storedStartedAtMs *int64
	var storedCompletedAtMs *int64
	err = querier.QueryRow(ctx, selectQuery, selectArgs...).Scan(
		&storedOutput, &storedError, &storedFunctionName, &storedSerialization, &storedChildID, &storedStartedAtMs, &storedCompletedAtMs)
	if err != nil {
		if err == pgx.ErrNoRows {
			// This should only happen if the conflicting row was deleted, e.g., during GC
			return fmt.Errorf("step %d of workflow %s conflicted with an existing checkpoint that is no longer there", input.StepID, input.WorkflowID)
		}
		return fmt.Errorf("failed to read existing operation result: %w", err)
	}
	// Our own earlier write (commit succeeded but its ack was lost) is identical
	// to the input, including the caller-supplied timestamps: the retry already
	// happened, report success.
	sameWrite := input.StepName == storedFunctionName &&
		nullableStrEq(storedOutput, input.Output) &&
		nullableStrEq(storedError, input.ErrStr) &&
		nullableStrEq(storedSerialization, &input.Serialization) &&
		derefStr(storedChildID) == input.ChildWorkflowID &&
		storedStartedAtMs != nil && *storedStartedAtMs == startedAtMs &&
		storedCompletedAtMs != nil && *storedCompletedAtMs == completedAtMs
	if sameWrite {
		return nil
	}
	if input.StepName != storedFunctionName {
		return models.NewUnexpectedStepError(input.WorkflowID, input.StepID, input.StepName, storedFunctionName)
	}
	return models.NewStepNondeterminismError(input.WorkflowID, input.StepID)
}

// GetWorkflowOwner returns the workflow's current ownership token; nil if unowned or missing.
func (s *SysDB) GetWorkflowOwner(ctx context.Context, workflowID string) (*string, error) {
	key, err := s.ownKeyOf(ctx, workflowID)
	if err != nil {
		return nil, err
	}
	args := []any{workflowID}
	query := s.RenderSQL(`SELECT owner_xid FROM %sworkflow_status WHERE workflow_uuid = $1`+andKey(key, &args), s.dialect.SchemaPrefix(s.schema))
	var owner *string
	if err := s.pool.QueryRow(ctx, query, args...).Scan(&owner); err != nil && err != pgx.ErrNoRows {
		return nil, fmt.Errorf("failed to read workflow owner: %w", err)
	}
	return owner, nil
}

// nullableStrEq compares two nullable strings, treating NULL and "" as equal.
func nullableStrEq(a, b *string) bool {
	return derefStr(a) == derefStr(b)
}

func derefStr(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

/*******************************/
/******* CHILD WORKFLOWS ********/
/*******************************/

type RecordChildWorkflowDBInput struct {
	ParentWorkflowID string
	ParentShardKey   string
	ParentOwnerXID   string
	ChildWorkflowID  string
	ChildShardKey    string
	StepID           int
	StepName         string
	StartedAt        time.Time
	Tx               Tx
}

// RecordChildWorkflow records the child as the parent's step, provided ParentOwnerXID still owns the parent's execution.
func (s *SysDB) RecordChildWorkflow(ctx context.Context, input RecordChildWorkflowDBInput) error {
	// Idempotent: a retry after a lost commit ack (or a concurrent recovery of
	// the parent) re-inserts the same row; only a *different* child at the same
	// step is a determinism violation. ON CONFLICT DO NOTHING raises no error,
	// so a duplicate never aborts the caller's transaction; on conflict, read
	// back the recorded child and compare.
	key := input.ParentShardKey
	if key == "" {
		var err error
		if key, err = s.ownKeyOf(ctx, input.ParentWorkflowID); err != nil {
			return err
		}
	}
	args := []any{input.ParentWorkflowID, input.StepID, input.StepName, input.ChildWorkflowID, input.StartedAt.UnixMilli(), s.owner()}
	keyColumns, keyValues := "", ""
	if key != "" {
		args = append(args, key, input.ChildShardKey)
		keyColumns, keyValues = ", shard_key, child_shard_key", ", $7, NULLIF($8, '')"
	}
	query := s.RenderSQL(`INSERT INTO %soperation_outputs
            (workflow_uuid, function_id, function_name, child_workflow_id, started_at_epoch_ms, application_name`+keyColumns+`)
            VALUES ($1, $2, $3, $4, $5, $6`+keyValues+`)
            ON CONFLICT (`+s.keyedColumns("workflow_uuid, function_id")+`) DO NOTHING`, s.dialect.SchemaPrefix(s.schema))

	querier := input.Tx
	if querier == nil {
		tx, err := s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return fmt.Errorf("failed to begin child workflow transaction: %w", err)
		}
		defer tx.Rollback(ctx)
		querier = tx
	}

	if err := s.checkOwner(ctx, querier, input.ParentWorkflowID, input.ParentOwnerXID, key); err != nil {
		return err
	}

	result, err := querier.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("failed to record child workflow: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to read rows affected after recording child workflow: %w", err)
	}
	if n == 0 {
		selectArgs := []any{input.ParentWorkflowID, input.StepID}
		selectQuery := s.RenderSQL(`SELECT child_workflow_id
              FROM %soperation_outputs
              WHERE workflow_uuid = $1 AND function_id = $2`+andKey(key, &selectArgs), s.dialect.SchemaPrefix(s.schema))
		var recordedChildID *string
		if err := querier.QueryRow(ctx, selectQuery, selectArgs...).Scan(&recordedChildID); err != nil {
			return fmt.Errorf("failed to check existing child workflow record: %w", err)
		}
		if recordedChildID == nil || *recordedChildID != input.ChildWorkflowID {
			recorded := "<nil>"
			if recordedChildID != nil {
				recorded = *recordedChildID
			}
			return models.NewUnexpectedStepError(input.ParentWorkflowID, input.StepID, input.ChildWorkflowID, recorded)
		}
	}

	if input.Tx == nil {
		return querier.Commit(ctx)
	}
	return nil
}

// ChildWorkflowRecord is what a parent recorded when starting a child at a step: the child's ID, or the error the start failed with.
type ChildWorkflowRecord struct {
	ChildWorkflowID *string
	ChildShardKey   string // The key the child was recorded under; empty unsharded
	ErrStr          *string
}

// CheckChildWorkflow returns the record at the parent's step, or nil if the step is not recorded.
func (s *SysDB) CheckChildWorkflow(ctx context.Context, workflowID string, functionID int, functionName string) (*ChildWorkflowRecord, error) {
	key, err := s.ownKeyOf(ctx, workflowID)
	if err != nil {
		return nil, err
	}
	args := []any{workflowID, functionID}
	childKeyColumn := ", NULL"
	if key != "" {
		childKeyColumn = ", child_shard_key"
	}
	query := s.RenderSQL(`SELECT child_workflow_id, error, function_name`+childKeyColumn+`
              FROM %soperation_outputs
              WHERE workflow_uuid = $1 AND function_id = $2`+andKey(key, &args), s.dialect.SchemaPrefix(s.schema))

	var record ChildWorkflowRecord
	var recordedFunctionName string
	var childKey *string
	err = s.pool.QueryRow(ctx, query, args...).Scan(&record.ChildWorkflowID, &record.ErrStr, &recordedFunctionName, &childKey)
	record.ChildShardKey = derefStr(childKey)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to check child workflow: %w", err)
	}

	// A function is already recorded at this step ID. If it was invoked under a
	// different name than on the original execution, the workflow is
	// non-deterministic (a different child workflow or step is being called).
	if functionName != recordedFunctionName {
		return nil, models.NewUnexpectedStepError(workflowID, functionID, functionName, recordedFunctionName)
	}

	return &record, nil
}

// GetDeduplicatedWorkflow returns the ID of the workflow currently holding the
// deduplication slot for (queueName, deduplicationID), or nil if the slot is free.
// It reads in tx when tx is not nil.
func (s *SysDB) GetDeduplicatedWorkflow(ctx context.Context, tx Tx, queueName, deduplicationID string) (*string, error) {
	if s.sharded {
		return nil, unsupportedWhenSharded("Deduplication (a deduplication ID could only be unique within one shard key)")
	}
	query := s.RenderSQL(`SELECT workflow_uuid
              FROM %sworkflow_status
              WHERE queue_name = $1 AND deduplication_id = $2`, s.dialect.SchemaPrefix(s.schema))

	var db Querier = s.pool
	if tx != nil {
		db = tx
	}
	var workflowID *string
	err := db.QueryRow(ctx, query, queueName, deduplicationID).Scan(&workflowID)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get deduplicated workflow: %w", err)
	}

	return workflowID, nil
}

/*******************************/
/******* STEPS ********/
/*******************************/

type RecordedResult struct {
	Output          *string
	ErrStr          *string
	Serialization   string
	ChildWorkflowID string
	ChildShardKey   string
}

type CheckOperationExecutionDBInput struct {
	WorkflowID string
	ShardKey   string
	StepID     int
	StepName   string
	Tx         Tx
}

func (s *SysDB) CheckOperationExecution(ctx context.Context, input CheckOperationExecutionDBInput) (*RecordedResult, error) {
	var tx Tx
	var err error

	// Use provided transaction or create a new one
	if input.Tx != nil {
		tx = input.Tx
	} else {
		tx, err = s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return nil, fmt.Errorf("failed to begin transaction: %w", err)
		}
		defer tx.Rollback(ctx) // We don't need to commit this transaction -- it is just useful for having READ COMMITTED across the reads
	}

	key := input.ShardKey
	if key == "" {
		if key, err = s.ownKeyOf(ctx, input.WorkflowID); err != nil {
			return nil, err
		}
	}
	statusArgs := []any{input.WorkflowID}
	stepArgs := []any{input.WorkflowID, input.StepID}
	childKeyColumn := "NULL"
	if key != "" {
		childKeyColumn = "child_shard_key"
	}

	// First query: Retrieve the workflow status
	workflowStatusQuery := s.RenderSQL(`SELECT status FROM %sworkflow_status WHERE workflow_uuid = $1`+andKey(key, &statusArgs), s.dialect.SchemaPrefix(s.schema))

	// Second query: Retrieve operation outputs if they exist
	stepOutputQuery := s.RenderSQL(`SELECT output, error, function_name, serialization, child_workflow_id, `+childKeyColumn+`
							 FROM %soperation_outputs
							 WHERE workflow_uuid = $1 AND function_id = $2`+andKey(key, &stepArgs), s.dialect.SchemaPrefix(s.schema))

	var workflowStatus models.WorkflowStatusType

	// Execute first query to get workflow status
	err = tx.QueryRow(ctx, workflowStatusQuery, statusArgs...).Scan(&workflowStatus)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, models.NewNonExistentWorkflowError(input.WorkflowID)
		}
		return nil, fmt.Errorf("failed to get workflow status: %w", err)
	}

	// If the workflow is cancelled, raise the exception
	if workflowStatus == models.WorkflowStatusCancelled {
		return nil, models.NewWorkflowCancelledError(input.WorkflowID, nil)
	}

	// Execute second query to get operation outputs
	var outputString *string
	var errorStr *string
	var recordedFunctionName string
	var serialization *string
	var childWorkflowID, childShardKey *string

	err = tx.QueryRow(ctx, stepOutputQuery, stepArgs...).Scan(&outputString, &errorStr, &recordedFunctionName, &serialization, &childWorkflowID, &childShardKey)

	// If there are no operation outputs, return nil
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get operation outputs: %w", err)
	}

	// If the provided and recorded function name are different, return an error
	if input.StepName != recordedFunctionName {
		return nil, models.NewUnexpectedStepError(input.WorkflowID, input.StepID, input.StepName, recordedFunctionName)
	}

	var storedSerialization string
	if serialization != nil {
		storedSerialization = *serialization
	}
	var recordedErrStr *string
	if errorStr != nil && *errorStr != "" {
		recordedErrStr = errorStr
	}
	result := &RecordedResult{
		Output:          outputString,
		ErrStr:          recordedErrStr,
		Serialization:   storedSerialization,
		ChildWorkflowID: derefStr(childWorkflowID),
		ChildShardKey:   derefStr(childShardKey),
	}
	return result, nil
}

// StepRow is a workflow step as stored in operation_outputs.
type StepRow struct {
	StepID          int       `json:"function_id"`                 // The sequential ID of the step within the workflow
	StepName        string    `json:"function_name"`               // The name of the step function
	Output          *string   `json:"output,omitempty"`            // The output returned by the step (if any)
	ChildWorkflowID string    `json:"child_workflow_id,omitempty"` // The ID of a child workflow spawned by this step (if applicable)
	ChildShardKey   string    `json:"child_shard_key,omitempty"`   // That child workflow's shard key; empty on an unsharded system database
	StartedAt       time.Time `json:"started_at,omitzero"`         // When the step execution started
	CompletedAt     time.Time `json:"completed_at,omitzero"`       // When the step execution completed
	Serialization   string    `json:"serialization,omitempty"`     // The serialization format used for this step
	Error           *string   `json:"error,omitempty"`             // The stored, still-encoded error (if any)
}

type GetWorkflowStepsInput struct {
	WorkflowID string
	LoadOutput bool
	Limit      *int
	Offset     *int
}

func (s *SysDB) GetWorkflowSteps(ctx context.Context, input GetWorkflowStepsInput) ([]StepRow, error) {
	key, err := s.keyOf(ctx, input.WorkflowID)
	if err != nil {
		return nil, err
	}
	childKeyColumn := "NULL"
	if key != "" {
		childKeyColumn = "child_shard_key"
	}
	loadColumns := []string{"function_id", "function_name", "error", "child_workflow_id", "started_at_epoch_ms", "completed_at_epoch_ms", "serialization", childKeyColumn}
	if input.LoadOutput {
		loadColumns = append(loadColumns, "output")
	}
	args := []any{input.WorkflowID}
	query := fmt.Sprintf(`SELECT `+strings.Join(loadColumns, ", ")+`
			  FROM %soperation_outputs
			  WHERE workflow_uuid = $1`+andKey(key, &args)+`
			  ORDER BY function_id ASC`, s.dialect.SchemaPrefix(s.schema))

	if input.Limit != nil {
		args = append(args, *input.Limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	} else if input.Offset != nil {
		query += dialectNoLimitClause(s.dialect)
	}
	if input.Offset != nil {
		args = append(args, *input.Offset)
		query += fmt.Sprintf(" OFFSET $%d", len(args))
	}

	rows, err := s.pool.Query(ctx, s.dialect.RewriteQuery(query), args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query workflow steps: %w", err)
	}
	defer rows.Close()

	var steps []StepRow
	for rows.Next() {
		var step StepRow
		var outputString *string
		var errorString *string
		var childWorkflowID *string
		var startedAtMs, completedAtMs *int64
		var serialization *string
		var childShardKey *string

		scanArgs := []any{&step.StepID, &step.StepName, &errorString, &childWorkflowID, &startedAtMs, &completedAtMs, &serialization, &childShardKey}
		if input.LoadOutput {
			scanArgs = append(scanArgs, &outputString)
		}
		err := rows.Scan(scanArgs...)
		if err != nil {
			return nil, fmt.Errorf("failed to scan step row: %w", err)
		}

		// Convert timestamps from milliseconds to time.Time
		if startedAtMs != nil {
			step.StartedAt = time.Unix(0, *startedAtMs*int64(time.Millisecond))
		}
		if completedAtMs != nil {
			step.CompletedAt = time.Unix(0, *completedAtMs*int64(time.Millisecond))
		}

		// Return output as encoded string if loadOutput is true
		if input.LoadOutput {
			step.Output = outputString
		}

		var storedSerialization string
		if serialization != nil {
			storedSerialization = *serialization
		}
		step.Serialization = storedSerialization
		// Keep the stored error, if any, still encoded
		if errorString != nil && *errorString != "" {
			step.Error = errorString
		}

		// Set child workflow ID if present
		if childWorkflowID != nil {
			step.ChildWorkflowID = *childWorkflowID
		}
		step.ChildShardKey = derefStr(childShardKey)

		steps = append(steps, step)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over step rows: %w", err)
	}

	return steps, nil
}

// WorkflowAggregateRow is a single row of a workflow aggregate query result.
// Group maps each grouping column name (e.g. "status", "name", "time_bucket") to its
// stringified value, with nil entries for grouping columns that were NULL for that row.
// Count, MinCreatedAt, MaxQueueWaitMs and MaxTotalLatencyMs are pointers because the caller
// selects which aggregates to compute; an unselected aggregate is nil (serialized as null,
// matching the other SDKs). MinCreatedAt is an epoch-ms timestamp; the latency fields are
// in milliseconds.
type WorkflowAggregateRow struct {
	Group             map[string]*string `json:"group"`
	Count             *int64             `json:"count"`
	MinCreatedAt      *int64             `json:"min_created_at"`
	MaxQueueWaitMs    *int64             `json:"max_queue_wait_ms"`
	MaxTotalLatencyMs *int64             `json:"max_total_latency_ms"`
}

// _DEFAULT_AGGREGATES_LIMIT caps the number of group rows returned by getWorkflowAggregates
// when the caller does not provide an override.
const _DEFAULT_AGGREGATES_LIMIT = 10_000_000

// GetWorkflowAggregatesDBInput represents the input parameters for getting workflow aggregates.
type GetWorkflowAggregatesDBInput struct {
	GroupByStatus             bool
	GroupByName               bool
	GroupByQueueName          bool
	GroupByExecutorID         bool
	GroupByApplicationVersion bool
	GroupByApplicationName    bool
	GroupByObjectName         bool
	SelectCount               bool
	SelectMinCreatedAt        bool
	SelectMaxQueueWaitMs      bool
	SelectMaxTotalLatencyMs   bool
	TimeBucketSizeMs          int64 // 0 disables time bucketing
	Status                    []models.WorkflowStatusType
	StartTime                 time.Time
	EndTime                   time.Time
	CompletedAfter            time.Time
	CompletedBefore           time.Time
	DequeuedAfter             time.Time
	DequeuedBefore            time.Time
	WorkflowName              []string
	ApplicationVersion        []string
	ExecutorID                []string
	QueueName                 []string
	WorkflowIDPrefix          []string
	WorkflowIDs               []string
	AuthenticatedUser         []string
	ForkedFrom                []string
	ParentWorkflowID          []string
	ApplicationName           []string
	ObjectName                []string
	ObjectID                  []string
	WasForkedFrom             *bool
	IsFork                    *bool
	HasParent                 *bool
	Attributes                map[string]any
	Limit                     int64 // 0 means use _DEFAULT_AGGREGATES_LIMIT
	Tx                        Tx
}

func (s *SysDB) GetWorkflowAggregates(ctx context.Context, input GetWorkflowAggregatesDBInput) ([]WorkflowAggregateRow, error) {
	if input.TimeBucketSizeMs < 0 {
		return nil, errors.New("timeBucketSizeMs must be > 0")
	}

	// Build group columns from boolean flags
	type groupCol struct {
		name string
		expr string
	}
	var groups []groupCol
	if input.GroupByStatus {
		groups = append(groups, groupCol{name: "status", expr: "status"})
	}
	if input.GroupByName {
		groups = append(groups, groupCol{name: "name", expr: "name"})
	}
	if input.GroupByQueueName {
		groups = append(groups, groupCol{name: "queue_name", expr: "queue_name"})
	}
	if input.GroupByExecutorID {
		groups = append(groups, groupCol{name: "executor_id", expr: "executor_id"})
	}
	if input.GroupByApplicationVersion {
		groups = append(groups, groupCol{name: "application_version", expr: "application_version"})
	}
	if input.GroupByApplicationName {
		groups = append(groups, groupCol{name: "application_name", expr: "application_name"})
	}
	if input.GroupByObjectName {
		groups = append(groups, groupCol{name: "object_name", expr: "object_name"})
	}

	qb := newQueryBuilder(s.dialect)

	if input.TimeBucketSizeMs > 0 {
		// CockroachDB infers a placeholder's type from its first use and refuses
		// to reuse the same $n in two contexts with different types (here decimal
		// for the division, then int for the multiplication). Bind the bucket size
		// twice so each occurrence gets its own placeholder.
		qb.argCounter++
		divArg := qb.argCounter
		qb.args = append(qb.args, input.TimeBucketSizeMs)
		qb.argCounter++
		mulArg := qb.argCounter
		qb.args = append(qb.args, input.TimeBucketSizeMs)
		var expr string
		if s.dialect.SupportsArrayParameters() {
			// pg/CRDB: cast to numeric so FLOOR returns a true floor (not int trunc).
			expr = fmt.Sprintf("(CAST(FLOOR(created_at::numeric / $%d) AS BIGINT) * $%d)", divArg, mulArg)
		} else {
			// sqlite: created_at is INTEGER; INT/INT already truncates toward zero
			// which is FLOOR for non-negative epoch ms.
			expr = fmt.Sprintf("((created_at / $%d) * $%d)", divArg, mulArg)
		}
		groups = append(groups, groupCol{name: "time_bucket", expr: expr})
	}

	if len(groups) == 0 {
		return nil, errors.New("at least one group_by flag must be set, or a time bucket size provided")
	}

	// Apply filters using the query builder
	if len(input.Status) > 0 {
		qb.addWhereAny("status", toStrings(input.Status))
	}
	if !input.StartTime.IsZero() {
		qb.addWhereGreaterEqual("created_at", input.StartTime.UnixMilli())
	}
	if !input.EndTime.IsZero() {
		qb.addWhereLessEqual("created_at", input.EndTime.UnixMilli())
	}
	if len(input.WorkflowName) > 0 {
		qb.addWhereAny("name", input.WorkflowName)
	}
	if len(input.ApplicationVersion) > 0 {
		qb.addWhereAny("application_version", input.ApplicationVersion)
	}
	if len(input.ExecutorID) > 0 {
		qb.addWhereAny("executor_id", input.ExecutorID)
	}
	if len(input.QueueName) > 0 {
		qb.addWhereAny("queue_name", input.QueueName)
	}
	if len(input.WorkflowIDPrefix) > 0 {
		qb.addWherePrefixAny("workflow_uuid", input.WorkflowIDPrefix)
	}
	if len(input.WorkflowIDs) > 0 {
		qb.addWhereAny("workflow_uuid", input.WorkflowIDs)
	}
	if len(input.AuthenticatedUser) > 0 {
		qb.addWhereAny("authenticated_user", input.AuthenticatedUser)
	}
	if len(input.ForkedFrom) > 0 {
		qb.addWhereAny("forked_from", input.ForkedFrom)
	}
	if len(input.ParentWorkflowID) > 0 {
		qb.addWhereAny("parent_workflow_id", input.ParentWorkflowID)
	}
	if len(input.ObjectName) > 0 {
		qb.addWhereAny("object_name", input.ObjectName)
	}
	if len(input.ObjectID) > 0 {
		qb.addWhereAny("object_id", input.ObjectID)
	}
	if input.WasForkedFrom != nil {
		qb.addWhere("was_forked_from", *input.WasForkedFrom)
	}
	if input.IsFork != nil {
		if *input.IsFork {
			qb.addWhereIsNotNull("forked_from")
		} else {
			qb.addWhereIsNull("forked_from")
		}
	}
	if input.HasParent != nil {
		if *input.HasParent {
			qb.addWhereIsNotNull("parent_workflow_id")
		} else {
			qb.addWhereIsNull("parent_workflow_id")
		}
	}
	if len(input.Attributes) > 0 {
		if !s.dialect.SupportsAttributesContainment() {
			return nil, fmt.Errorf("filtering workflows by attributes is not supported on %s; use a Postgres system database to filter by attributes", s.dialect.Name())
		}
		attributesJSON, err := json.Marshal(input.Attributes)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal attributes filter: %w", err)
		}
		// JSONB containment (@>), served by the GIN index on the attributes column
		qb.argCounter++
		qb.whereClauses = append(qb.whereClauses, fmt.Sprintf("attributes @> $%d::jsonb", qb.argCounter))
		qb.args = append(qb.args, string(attributesJSON))
	}
	// completed_after/before filter on completed_at; dequeued_after/before on
	// started_at_epoch_ms (the dequeue timestamp). Both are epoch-ms columns.
	if !input.CompletedAfter.IsZero() {
		qb.addWhereGreaterEqual("completed_at", input.CompletedAfter.UnixMilli())
	}
	if !input.CompletedBefore.IsZero() {
		qb.addWhereLessEqual("completed_at", input.CompletedBefore.UnixMilli())
	}
	if !input.DequeuedAfter.IsZero() {
		qb.addWhereGreaterEqual("started_at_epoch_ms", input.DequeuedAfter.UnixMilli())
	}
	if !input.DequeuedBefore.IsZero() {
		qb.addWhereLessEqual("started_at_epoch_ms", input.DequeuedBefore.UnixMilli())
	}
	qb.addWhereClaimedBy("application_name", s.ObservabilityNames(input.ApplicationName))

	// Build select aggregates. MAX/MIN ignore NULLs, so workflows missing a
	// started_at_epoch_ms or completed_at drop out of the queue-wait / latency maxima.
	type selectCol struct {
		name string
		expr string
	}
	var selects []selectCol
	if input.SelectCount {
		selects = append(selects, selectCol{name: "count", expr: "COUNT(*)"})
	}
	if input.SelectMinCreatedAt {
		selects = append(selects, selectCol{name: "min_created_at", expr: "MIN(created_at)"})
	}
	if input.SelectMaxQueueWaitMs {
		selects = append(selects, selectCol{name: "max_queue_wait_ms", expr: "MAX(started_at_epoch_ms - created_at)"})
	}
	if input.SelectMaxTotalLatencyMs {
		selects = append(selects, selectCol{name: "max_total_latency_ms", expr: "MAX(completed_at - created_at)"})
	}
	if len(selects) == 0 {
		return nil, errors.New("at least one select_ flag must be set")
	}

	// Build SELECT clause: each group expression aliased to "g0", "g1", ... so the position is stable
	// regardless of whether the expression is a column or a CAST(...) expression.
	selectParts := make([]string, 0, len(groups)+len(selects))
	groupParts := make([]string, 0, len(groups))
	for i, g := range groups {
		alias := fmt.Sprintf("g%d", i)
		selectParts = append(selectParts, fmt.Sprintf("%s AS %s", g.expr, alias))
		groupParts = append(groupParts, g.expr)
	}
	for i, sel := range selects {
		selectParts = append(selectParts, fmt.Sprintf("%s AS s%d", sel.expr, i))
	}

	query := fmt.Sprintf("SELECT %s FROM %sworkflow_status",
		strings.Join(selectParts, ", "),
		s.dialect.SchemaPrefix(s.schema))
	if len(qb.whereClauses) > 0 {
		query += " WHERE " + strings.Join(qb.whereClauses, " AND ")
	}
	query += " GROUP BY " + strings.Join(groupParts, ", ")
	limit := input.Limit
	if limit <= 0 {
		limit = _DEFAULT_AGGREGATES_LIMIT
	}
	query += fmt.Sprintf(" LIMIT %d", limit)

	var rows Rows
	var err error
	if input.Tx != nil {
		rows, err = input.Tx.Query(ctx, query, qb.args...)
	} else {
		rows, err = s.pool.Query(ctx, query, qb.args...)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to execute getWorkflowAggregates query: %w", err)
	}
	defer rows.Close()

	results := make([]WorkflowAggregateRow, 0)
	for rows.Next() {
		// Scan each group column as nullable string, plus each selected aggregate as nullable int64.
		groupVals := make([]any, len(groups))
		for i := range groups {
			var v *string
			groupVals[i] = &v
		}
		selectVals := make([]any, len(selects))
		for i := range selects {
			var v *int64
			selectVals[i] = &v
		}
		scanArgs := append(append([]any{}, groupVals...), selectVals...)
		if err := rows.Scan(scanArgs...); err != nil {
			return nil, fmt.Errorf("failed to scan workflow aggregate row: %w", err)
		}
		groupMap := make(map[string]*string, len(groups))
		for i, g := range groups {
			groupMap[g.name] = *(groupVals[i].(**string))
		}
		row := WorkflowAggregateRow{Group: groupMap}
		for i, sel := range selects {
			val := *(selectVals[i].(**int64))
			switch sel.name {
			case "count":
				row.Count = val
			case "min_created_at":
				row.MinCreatedAt = val
			case "max_queue_wait_ms":
				row.MaxQueueWaitMs = val
			case "max_total_latency_ms":
				row.MaxTotalLatencyMs = val
			}
		}
		results = append(results, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over workflow aggregate rows: %w", err)
	}

	return results, nil
}

// StepAggregateRow is a single row of a step aggregate query result.
// Group maps each grouping column name (e.g. "function_name", "status", "time_bucket") to its
// stringified value, with nil entries for grouping columns that were NULL for that row.
// Count and MaxDurationMs are pointers because the caller selects which aggregates to compute;
// an unselected aggregate is nil (serialized as null, matching the other SDKs).
type StepAggregateRow struct {
	Group         map[string]*string `json:"group"`
	Count         *int64             `json:"count"`
	MaxDurationMs *int64             `json:"max_duration_ms"`
}

// GetStepAggregatesDBInput represents the input parameters for getting step aggregates.
type GetStepAggregatesDBInput struct {
	GroupByFunctionName bool
	GroupByStatus       bool
	SelectCount         bool
	SelectMaxDurationMs bool
	TimeBucketSizeMs    int64 // 0 disables time bucketing
	Status              []string
	FunctionName        []string
	WorkflowIDPrefix    []string
	CompletedAfter      time.Time
	CompletedBefore     time.Time
	ApplicationName     []string
	Limit               int64
	Tx                  Tx
}

// statusExpr derives a step's status from operation_outputs: rows with a NULL error are
// SUCCESS, otherwise ERROR. operation_outputs has no explicit status column.
const stepStatusExpr = "(CASE WHEN error IS NULL THEN 'SUCCESS' ELSE 'ERROR' END)"

func (s *SysDB) GetStepAggregates(ctx context.Context, input GetStepAggregatesDBInput) ([]StepAggregateRow, error) {
	if input.TimeBucketSizeMs < 0 {
		return nil, errors.New("timeBucketSizeMs must be > 0")
	}

	type groupCol struct {
		name string
		expr string
	}
	var groups []groupCol
	if input.GroupByFunctionName {
		groups = append(groups, groupCol{name: "function_name", expr: "function_name"})
	}
	if input.GroupByStatus {
		groups = append(groups, groupCol{name: "status", expr: stepStatusExpr})
	}

	qb := newQueryBuilder(s.dialect)

	if input.TimeBucketSizeMs > 0 {
		// Bucket on completed_at_epoch_ms, the indexed timestamp on this table.
		// Bind the bucket size twice: see getWorkflowAggregates for why CockroachDB
		// requires a distinct placeholder per type context.
		qb.argCounter++
		divArg := qb.argCounter
		qb.args = append(qb.args, input.TimeBucketSizeMs)
		qb.argCounter++
		mulArg := qb.argCounter
		qb.args = append(qb.args, input.TimeBucketSizeMs)
		var expr string
		if s.dialect.SupportsArrayParameters() {
			expr = fmt.Sprintf("(CAST(FLOOR(completed_at_epoch_ms::numeric / $%d) AS BIGINT) * $%d)", divArg, mulArg)
		} else {
			expr = fmt.Sprintf("((completed_at_epoch_ms / $%d) * $%d)", divArg, mulArg)
		}
		groups = append(groups, groupCol{name: "time_bucket", expr: expr})
	}

	if len(groups) == 0 {
		return nil, errors.New("at least one group_by flag must be set, or a time bucket size provided")
	}

	// Build select aggregates. MAX ignores NULLs, so rows without start/complete
	// timestamps (child-workflow and getResult markers) drop out of the duration max.
	type selectCol struct {
		name string
		expr string
	}
	var selects []selectCol
	if input.SelectCount {
		selects = append(selects, selectCol{name: "count", expr: "COUNT(*)"})
	}
	if input.SelectMaxDurationMs {
		selects = append(selects, selectCol{name: "max_duration_ms", expr: "MAX(completed_at_epoch_ms - started_at_epoch_ms)"})
	}
	if len(selects) == 0 {
		return nil, errors.New("at least one select_ flag must be set")
	}

	// Apply filters
	if len(input.Status) > 0 {
		qb.addWhereAny(stepStatusExpr, input.Status)
	}
	if len(input.FunctionName) > 0 {
		qb.addWhereAny("function_name", input.FunctionName)
	}
	if len(input.WorkflowIDPrefix) > 0 {
		qb.addWherePrefixAny("workflow_uuid", input.WorkflowIDPrefix)
	}
	if !input.CompletedAfter.IsZero() {
		qb.addWhereGreaterEqual("completed_at_epoch_ms", input.CompletedAfter.UnixMilli())
	}
	if !input.CompletedBefore.IsZero() {
		qb.addWhereLessEqual("completed_at_epoch_ms", input.CompletedBefore.UnixMilli())
	}
	qb.addWhereClaimedBy("application_name", s.ObservabilityNames(input.ApplicationName))

	// Build SELECT clause: group expressions aliased to "g0", "g1", ... so position is stable.
	selectParts := make([]string, 0, len(groups)+len(selects))
	groupParts := make([]string, 0, len(groups))
	for i, g := range groups {
		alias := fmt.Sprintf("g%d", i)
		selectParts = append(selectParts, fmt.Sprintf("%s AS %s", g.expr, alias))
		groupParts = append(groupParts, g.expr)
	}
	for i, sel := range selects {
		selectParts = append(selectParts, fmt.Sprintf("%s AS s%d", sel.expr, i))
	}

	query := fmt.Sprintf("SELECT %s FROM %soperation_outputs",
		strings.Join(selectParts, ", "),
		s.dialect.SchemaPrefix(s.schema))
	if len(qb.whereClauses) > 0 {
		query += " WHERE " + strings.Join(qb.whereClauses, " AND ")
	}
	query += " GROUP BY " + strings.Join(groupParts, ", ")
	limit := input.Limit
	if limit <= 0 {
		limit = _DEFAULT_AGGREGATES_LIMIT
	}
	query += fmt.Sprintf(" LIMIT %d", limit)

	var rows Rows
	var err error
	if input.Tx != nil {
		rows, err = input.Tx.Query(ctx, query, qb.args...)
	} else {
		rows, err = s.pool.Query(ctx, query, qb.args...)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to execute getStepAggregates query: %w", err)
	}
	defer rows.Close()

	results := make([]StepAggregateRow, 0)
	for rows.Next() {
		groupVals := make([]any, len(groups))
		for i := range groups {
			var v *string
			groupVals[i] = &v
		}
		selectVals := make([]any, len(selects))
		for i := range selects {
			var v *int64
			selectVals[i] = &v
		}
		scanArgs := append(append([]any{}, groupVals...), selectVals...)
		if err := rows.Scan(scanArgs...); err != nil {
			return nil, fmt.Errorf("failed to scan step aggregate row: %w", err)
		}
		groupMap := make(map[string]*string, len(groups))
		for i, g := range groups {
			groupMap[g.name] = *(groupVals[i].(**string))
		}
		row := StepAggregateRow{Group: groupMap}
		for i, sel := range selects {
			val := *(selectVals[i].(**int64))
			switch sel.name {
			case "count":
				row.Count = val
			case "max_duration_ms":
				row.MaxDurationMs = val
			}
		}
		results = append(results, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over step aggregate rows: %w", err)
	}

	return results, nil
}

/****************************************/
/******* PATCHES ********/
/****************************************/

type PatchDBInput struct {
	WorkflowID string
	StepID     int
	PatchName  string
	OwnerXID   string
}

func (s *SysDB) DoesPatchExists(ctx context.Context, input PatchDBInput) (string, error) {
	return s.checkpointName(ctx, s.pool, input)
}

func (s *SysDB) checkpointName(ctx context.Context, q Querier, input PatchDBInput) (string, error) {
	key, err := s.ownKeyOf(ctx, input.WorkflowID)
	if err != nil {
		return "", err
	}
	var functionName string
	args := []any{input.WorkflowID, input.StepID}
	query := s.RenderSQL(`SELECT function_name FROM %soperation_outputs WHERE workflow_uuid = $1 AND function_id = $2`+andKey(key, &args), s.dialect.SchemaPrefix(s.schema))
	return functionName, q.QueryRow(ctx, query, args...).Scan(&functionName)
}

func (s *SysDB) checkpointAtOrAfter(ctx context.Context, q Querier, input PatchDBInput, key string) (int, string, error) {
	var functionID int
	var functionName string
	args := []any{input.WorkflowID, input.StepID}
	query := s.RenderSQL(`SELECT function_id, function_name FROM %soperation_outputs
		WHERE workflow_uuid = $1 AND function_id >= $2`+andKey(key, &args)+`
		ORDER BY function_id LIMIT 1`, s.dialect.SchemaPrefix(s.schema))
	err := q.QueryRow(ctx, query, args...).Scan(&functionID, &functionName)
	return functionID, functionName, err
}

// Patch decides whether the execution takes the patched path at input.StepID.
// If the history ends before this point, it inserts the patch marker and returns true.
// If the history goes at or beyond this point, it checks whether the step recorded
// at input.StepID matches the patch name: if that's the case, we are dealing with a new, patched
// execution being replayed and say so. Otherwise, we return "false", so the higher level API
// knows we are dealing with an older version of the code, and skips the patch step.
func (s *SysDB) Patch(ctx context.Context, input PatchDBInput) (bool, error) {
	key, err := s.ownKeyOf(ctx, input.WorkflowID)
	if err != nil {
		return false, err
	}
	tx, err := s.pool.BeginTx(ctx, TxOptions{})
	if err != nil {
		return false, fmt.Errorf("failed to begin patch transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	functionID, functionName, err := s.checkpointAtOrAfter(ctx, tx, input, key)
	if err != nil {
		// No result means this is a new workflow, or an existing workflow that has not reached this step yet
		// Insert the patch marker and return true
		if errors.Is(err, pgx.ErrNoRows) {
			if err := s.checkOwner(ctx, tx, input.WorkflowID, input.OwnerXID, key); err != nil {
				return false, err
			}
			args := []any{input.WorkflowID, input.StepID, input.PatchName}
			insertQuery := s.RenderSQL(`INSERT INTO %soperation_outputs (`+keyColumn(key)+`workflow_uuid, function_id, function_name) VALUES (`+keyValue(key, &args)+`$1, $2, $3)`, s.dialect.SchemaPrefix(s.schema))
			if _, err := tx.Exec(ctx, insertQuery, args...); err != nil {
				return false, fmt.Errorf("failed to insert patch marker: %w", err)
			}
			return true, tx.Commit(ctx)
		}
		return false, fmt.Errorf("failed to check for patch: %w", err)
	}

	// A step that matches the patch name is a replay of a new, patched execution.
	// Otherwise this is an old execution.
	return functionID == input.StepID && functionName == input.PatchName, nil
}

/****************************************/
/******* WORKFLOW COMMUNICATIONS ********/
/****************************************/

func (s *SysDB) notificationListenerLoop(ctx context.Context) {
	defer func() {
		s.logger.Debug("Notification listener loop exiting")
	}()

	pgxPool := s.ListenNotifyPool()
	if pgxPool == nil {
		s.logger.Error("Notification listener loop started without a pgx-backed pool; aborting")
		return
	}

	acquire := func(ctx context.Context) (*pgxpool.Conn, error) {
		// Acquire a connection from the pool and set up LISTEN on the notifications channels
		pc, err := pgxPool.Acquire(ctx)
		if err != nil {
			return nil, err
		}
		tx, err := pc.Begin(ctx)
		if err != nil {
			pc.Release()
			return nil, err
		}
		for _, channel := range []string{_DBOS_NOTIFICATIONS_CHANNEL, _DBOS_WORKFLOW_EVENTS_CHANNEL, _DBOS_STREAMS_CHANNEL} {
			if _, err = tx.Exec(ctx, fmt.Sprintf("LISTEN %s", channel)); err != nil {
				rErr := tx.Rollback(ctx)
				if rErr != nil {
					s.logger.Error("Failed to rollback transaction after LISTEN error", "error", rErr)
				}
				pc.Release()
				return nil, err
			}
		}
		if err = tx.Commit(ctx); err != nil {
			rErr := tx.Rollback(ctx)
			if rErr != nil {
				s.logger.Error("Failed to rollback transaction after COMMIT error", "error", rErr)
			}
			pc.Release()
			return nil, err
		}
		return pc, nil
	}

	s.logger.Debug("DBOS: Starting notification listener loop")

	poolConn, err := RetryWithResult(ctx, func() (*pgxpool.Conn, error) {
		return acquire(ctx)
	}, WithRetrierLogger(s.logger))
	if err != nil {
		s.logger.Error("Failed to acquire listener connection", "error", err)
		return
	}
	// Close the connection rather than hand it back subscribed.
	// A custom pool that outlives shutdown would carry it over.
	defer func() {
		if poolConn == nil {
			return
		}
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		if err := poolConn.Conn().Close(closeCtx); err != nil {
			s.logger.Debug("Error closing notification listener connection", "error", err)
		}
		poolConn.Release()
	}()

	retryAttempt := 0
	for {
		// Block until a notification is received. OnNotification will be called when a notification is received.
		// WaitForNotification handles context cancellation: https://github.com/jackc/pgx/blob/15bca4a4e14e0049777c1245dba4c16300fe4fd0/pgconn/pgconn.go#L1050
		n, err := poolConn.Conn().WaitForNotification(ctx)
		if err != nil {
			// Context cancellation -> graceful exit
			if ctx.Err() != nil {
				s.logger.Debug("Notification listener exiting (context canceled", "cause", context.Cause(ctx), "error", err)
				return
			}
			// If the underlying connection is closed, attempt to re-acquire a new one
			if poolConn.Conn().IsClosed() {
				s.logger.Debug("Notification listener connection closed. re-acquiring")
				poolConn.Release()
				poolConn = nil
				for {
					if ctx.Err() != nil {
						s.logger.Debug("Notification listener exiting (context canceled)", "cause", context.Cause(ctx), "error", err)
						return
					}
					poolConn, err = acquire(ctx)
					if err == nil {
						retryAttempt = 0
						break
					}
					s.logger.Debug("failed to re-acquire connection for notification listener", "error", err)
					if !WaitForRetry(ctx, ConnectionRetryBackoff.DelayFor(retryAttempt+1)) {
						return
					}
					retryAttempt++
				}
				// The connection is re-acquired. Wake all waiters so they re-poll the
				// database for a value whose notification may have been missed.
				s.RecvNotifier.notifyAll()
				s.EventNotifier.notifyAll()
				continue
			}
			// Other transient errors. Backoff and continue on same conn
			s.logger.Error("Error waiting for notification", "error", err)
			if !WaitForRetry(ctx, ConnectionRetryBackoff.DelayFor(retryAttempt+1)) {
				return
			}
			retryAttempt++
			continue
		}

		// Success: reduce backoff pressure
		if retryAttempt > 0 {
			retryAttempt--
		}

		switch n.Channel {
		case _DBOS_NOTIFICATIONS_CHANNEL:
			s.RecvNotifier.notify(n.Payload)
		case _DBOS_WORKFLOW_EVENTS_CHANNEL:
			s.EventNotifier.notify(n.Payload)
		case _DBOS_STREAMS_CHANNEL:
			s.streamNotifier.notify(n.Payload)
		}
	}
}

func (s *SysDB) notificationPollerLoop(ctx context.Context) {
	defer func() {
		s.logger.Debug("Notification poller loop exiting")
	}()

	s.logger.Debug("DBOS: Starting notification poller loop")

	ticker := time.NewTicker(NotificationPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			s.logger.Debug("Notification poller exiting (context canceled)", "cause", context.Cause(ctx))
			return
		case <-ticker.C:
			s.pollNotifications(ctx)
			s.pollEvents(ctx)
		}
	}
}

func (s *SysDB) pollNotifications(ctx context.Context) {
	// Iterate through all registered notification payloads
	for _, payload := range s.RecvNotifier.payloads() {
		// Parse payload: format is "destinationID::topic", prefixed by its shard key when sharded
		key, destinationID, topic, ok := s.splitWaiterPayload(payload)
		if !ok {
			s.logger.Warn("Invalid notification payload format", "payload", payload)
			continue
		}

		// Query database to check if an unconsumed notification exists
		args := []any{destinationID, topic}
		query := s.RenderSQL(`SELECT EXISTS (SELECT 1 FROM %snotifications WHERE destination_uuid = $1 AND topic = $2 AND consumed = false`+andKey(key, &args)+`)`, s.dialect.SchemaPrefix(s.schema))
		var exists bool
		err := s.pool.QueryRow(ctx, query, args...).Scan(&exists)
		if err != nil {
			s.logger.Warn("Failed to poll notification", "payload", payload, "error", err)
			continue
		}

		// If a notification exists, wake the waiters so they re-check.
		if exists {
			s.RecvNotifier.notify(payload)
		}
	}
}

func (s *SysDB) pollEvents(ctx context.Context) {
	// Iterate through all registered event payloads
	for _, payload := range s.EventNotifier.payloads() {
		// Parse payload: format is "targetWorkflowID::key", prefixed by its shard key when sharded
		key, targetWorkflowID, eventKey, ok := s.splitWaiterPayload(payload)
		if !ok {
			s.logger.Warn("Invalid event payload format", "payload", payload)
			continue
		}

		// Query database to check if event exists
		args := []any{targetWorkflowID, eventKey}
		query := s.RenderSQL(`SELECT EXISTS (SELECT 1 FROM %sworkflow_events WHERE workflow_uuid = $1 AND key = $2`+andKey(key, &args)+`)`, s.dialect.SchemaPrefix(s.schema))
		var exists bool
		err := s.pool.QueryRow(ctx, query, args...).Scan(&exists)
		if err != nil {
			s.logger.Warn("Failed to poll event", "payload", payload, "error", err)
			continue
		}

		// If the event exists, wake the waiters so they re-check.
		if exists {
			s.EventNotifier.notify(payload)
		}
	}
}

const NullTopic = "__null__topic__"

const (
	_NOTIFICATION_COLUMNS = 5
	_SEND_CHUNK_SIZE      = 5000
)

// WorkflowSendRow is one notification to insert. Message must be *string (already encoded).
type WorkflowSendRow struct {
	DestinationID  string
	Message        any
	Topic          string
	Serialization  string
	IdempotencyKey string
	ShardKey       string
}

type WorkflowSendInput struct {
	Messages    []WorkflowSendRow
	Tx          Tx
	SendToForks bool
}

// Send inserts one or more notifications and wakes the suspended receivers among their
// destinations, in one transaction.
// Can be called both within a workflow (as a step) or outside a workflow (directly).
// When called within a workflow: durability and the function run in the same transaction, and we forbid nested step execution.
func (s *SysDB) Send(ctx context.Context, input WorkflowSendInput) error {
	if len(input.Messages) == 0 {
		return nil
	}
	for i, m := range input.Messages {
		if _, ok := m.Message.(*string); !ok {
			return fmt.Errorf("message[%d] must be a pointer to a string", i)
		}
	}

	key := ""
	for _, m := range input.Messages {
		k, err := s.keyOf(ctx, m.DestinationID, m.ShardKey)
		if err != nil {
			if s.sharded && m.ShardKey == "" {
				return models.NewInvalidOptionError(fmt.Sprintf(
					"Message to workflow %s has no shard key. On a sharded system database, pass the destination's shard key", m.DestinationID))
			}
			return err
		}
		if key != "" && k != key {
			return models.NewInvalidOptionError(
				"On a sharded system database, one SendBulk sends only to destinations under a single shard key; send to each key separately")
		}
		key = k
	}

	tx := input.Tx
	if tx == nil {
		var err error
		tx, err = s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return fmt.Errorf("failed to begin transaction for send: %w", err)
		}
		defer tx.Rollback(ctx)
	}
	var exec Querier = tx

	if input.SendToForks {
		var err error
		if input.Messages, err = s.expandToForks(ctx, exec, input.Messages, key); err != nil {
			return err
		}
	}

	// Keep the original set for wakeReceivers, including idempotent retries.
	messages, err := s.pendingNotifications(ctx, exec, input.Messages, key)
	if err != nil {
		return err
	}
	if key != "" {
		// Each message is its own single-row statement, which a router can route.
		query := s.RenderSQL(`INSERT INTO %snotifications (shard_key, destination_uuid, topic, message, serialization, message_uuid, created_at_epoch_ms)
			VALUES ($1, $2, $3, $4, $5, $6, %s)
			ON CONFLICT (shard_key, message_uuid) DO NOTHING`, s.dialect.SchemaPrefix(s.schema), s.dialect.NowMsSQL())
		for _, m := range messages {
			topic, messageUUID := notificationTopic(m), NotificationID(m.IdempotencyKey, m.DestinationID)
			if _, err := exec.Exec(ctx, query, key, m.DestinationID, topic, m.Message, m.Serialization, messageUUID); err != nil {
				return s.notificationInsertError(err, []WorkflowSendRow{m})
			}
		}
	} else if len(messages) > 0 && s.dialect.SupportsArrayParameters() {
		if err := s.insertNotificationsArrays(ctx, exec, messages); err != nil {
			return err
		}
	} else {
		for start := 0; start < len(messages); start += _SEND_CHUNK_SIZE {
			end := min(start+_SEND_CHUNK_SIZE, len(messages))
			if err := s.insertNotificationChunk(ctx, exec, messages[start:end]); err != nil {
				return err
			}
		}
	}

	if err := s.wakeReceivers(ctx, exec, input.Messages, key); err != nil {
		return err
	}

	if input.Tx == nil {
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("failed to commit send transaction: %w", err)
		}
	}
	return nil
}

// Signal SUSPENDED receivers can be resumed by setting their delayed_until epoch to 0
func (s *SysDB) wakeReceivers(ctx context.Context, exec Querier, msgs []WorkflowSendRow, key string) error {
	query, args, err := s.wakeReceiversQuery(msgs, key)
	if err != nil {
		return err
	}
	if _, err := exec.Exec(ctx, query, args...); err != nil {
		return fmt.Errorf("failed to wake suspended receivers: %w", err)
	}
	return nil
}

func (s *SysDB) wakeReceiversQuery(msgs []WorkflowSendRow, key string) (string, []any, error) {
	dests := make([]string, 0, len(msgs))
	topics := make([]string, 0, len(msgs))
	for _, m := range msgs {
		dests = append(dests, m.DestinationID)
		topics = append(topics, notificationTopic(m))
	}
	slices.Sort(dests)
	slices.Sort(topics)
	encodedDests, err := encodeArrayParam(s.dialect, slices.Compact(dests))
	if err != nil {
		return "", nil, fmt.Errorf("wake receivers: %w", err)
	}
	encodedTopics, err := encodeArrayParam(s.dialect, slices.Compact(topics))
	if err != nil {
		return "", nil, fmt.Errorf("wake receivers: %w", err)
	}
	args := []any{encodedDests, encodedTopics, models.WorkflowStatusSuspended}
	// Status is tested in SET, not WHERE, so the planner cannot scan idx_workflow_status_suspended.
	query := s.RenderSQL(`UPDATE %sworkflow_status SET delay_until_epoch_ms = CASE WHEN status = $3 THEN 0 ELSE delay_until_epoch_ms END
		WHERE `+dialectAnyClause(s.dialect, "workflow_uuid", 1)+` AND `+dialectAnyClause(s.dialect, "suspend_key", 2)+andKey(key, &args),
		s.dialect.SchemaPrefix(s.schema))
	return query, args, nil
}

// expandToForks returns msgs with, after each message, one copy per workflow
// recursively forked from its destination. The copies share the Message pointer.
func (s *SysDB) expandToForks(ctx context.Context, exec Querier, msgs []WorkflowSendRow, key string) ([]WorkflowSendRow, error) {
	roots := make([]string, 0, len(msgs))
	for _, m := range msgs {
		roots = append(roots, m.DestinationID)
	}
	descendants, err := s.forkDescendants(ctx, exec, roots, key)
	if err != nil {
		return nil, err
	}
	expanded := make([]WorkflowSendRow, 0, len(msgs))
	for _, m := range msgs {
		expanded = append(expanded, m)
		for _, id := range descendants[m.DestinationID] {
			fork := m
			fork.DestinationID = id
			expanded = append(expanded, fork)
		}
	}
	return expanded, nil
}

func notificationTopic(m WorkflowSendRow) string {
	if len(m.Topic) > 0 {
		return m.Topic
	}
	return NullTopic
}

// NotificationID returns the persisted identity of a Send. Frame by byte
// length so even overlapping delimiters and arbitrary Unicode are unambiguous.
// The fixed-size ID contains no "::" and cannot be a legacy Go ID or a UUID.
func NotificationID(key, destination string) string {
	if key == "" {
		return uuid.NewString()
	}
	h := sha256.New()
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(key)))
	h.Write(size[:])
	h.Write([]byte(key))
	h.Write([]byte(destination))
	return fmt.Sprintf("dbos-v2:%x", h.Sum(nil))
}

// pendingNotifications recognizes legacy rows in place, including consumed
// ones. Legacy writers must be fenced before upgrading (see docs/notification-upgrade.md).
// All concurrent new sends contend on the same unique ID at INSERT.
func (s *SysDB) pendingNotifications(ctx context.Context, tx Querier, msgs []WorkflowSendRow, shard string) ([]WorkflowSendRow, error) {
	var ids []string
	for _, m := range msgs {
		if m.IdempotencyKey != "" {
			ids = append(ids, m.IdempotencyKey+"::"+m.DestinationID, NotificationID(m.IdempotencyKey, m.DestinationID))
		}
	}
	if len(ids) == 0 {
		return msgs, nil
	}
	encoded, err := encodeArrayParam(s.dialect, ids)
	if err != nil {
		return nil, err
	}
	args := []any{encoded}
	query := s.RenderSQL(`SELECT message_uuid, destination_uuid FROM %snotifications WHERE `+
		dialectAnyClause(s.dialect, "message_uuid", 1)+andKey(shard, &args), s.dialect.SchemaPrefix(s.schema))
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("check notification identities: %w", err)
	}
	defer rows.Close()
	stored := make(map[string]string)
	for rows.Next() {
		var id, dest string
		if err := rows.Scan(&id, &dest); err != nil {
			return nil, err
		}
		stored[id] = dest
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(stored) == 0 {
		return msgs, nil
	}

	pending := make([]WorkflowSendRow, 0, len(msgs))
	for _, m := range msgs {
		if m.IdempotencyKey != "" {
			// The stored destination disambiguates all possible splits of a legacy ID.
			dest, found := stored[m.IdempotencyKey+"::"+m.DestinationID]
			legacy := found && dest == m.DestinationID
			id := NotificationID(m.IdempotencyKey, m.DestinationID)
			if owner, ok := stored[id]; ok {
				if owner != m.DestinationID || legacy {
					return nil, fmt.Errorf("conflicting notification identities for %s", id)
				}
				continue
			}
			if legacy {
				continue
			}
		}
		pending = append(pending, m)
	}
	return pending, nil
}

func (s *SysDB) insertNotificationsArrays(ctx context.Context, exec Querier, msgs []WorkflowSendRow) error {
	n := len(msgs)
	dests := make([]string, n)
	topics := make([]string, n)
	messages := make([]string, n)
	serializations := make([]string, n)
	uuids := make([]string, n)
	for i, m := range msgs {
		dests[i] = m.DestinationID
		topics[i], uuids[i] = notificationTopic(m), NotificationID(m.IdempotencyKey, m.DestinationID)
		messages[i] = *m.Message.(*string)
		serializations[i] = m.Serialization
	}

	insertQuery := s.RenderSQL(`INSERT INTO %snotifications (destination_uuid, topic, message, serialization, message_uuid, created_at_epoch_ms)
		SELECT *, %s FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[])
		ON CONFLICT (message_uuid) DO NOTHING`, s.dialect.SchemaPrefix(s.schema), s.dialect.NowMsSQL())

	if _, err := exec.Exec(ctx, insertQuery, dests, topics, messages, serializations, uuids); err != nil {
		return s.notificationInsertError(err, msgs)
	}
	return nil
}

func (s *SysDB) insertNotificationChunk(ctx context.Context, exec Querier, msgs []WorkflowSendRow) error {
	const nCols = _NOTIFICATION_COLUMNS
	nowMs := s.dialect.NowMsSQL()
	valueRows := make([]string, 0, len(msgs))
	args := make([]any, 0, len(msgs)*nCols)
	for _, m := range msgs {
		topic, messageUUID := notificationTopic(m), NotificationID(m.IdempotencyKey, m.DestinationID)
		base := len(args)
		placeholders := make([]string, nCols)
		for j := range nCols {
			placeholders[j] = fmt.Sprintf("$%d", base+j+1)
		}
		valueRows = append(valueRows, "("+strings.Join(placeholders, ", ")+", "+nowMs+")")
		args = append(args, m.DestinationID, topic, m.Message, m.Serialization, messageUUID)
	}

	insertQuery := s.RenderSQL(
		`INSERT INTO %snotifications (destination_uuid, topic, message, serialization, message_uuid, created_at_epoch_ms) VALUES `+
			strings.Join(valueRows, ", ")+` ON CONFLICT (message_uuid) DO NOTHING`,
		s.dialect.SchemaPrefix(s.schema))

	if _, err := exec.Exec(ctx, insertQuery, args...); err != nil {
		return s.notificationInsertError(err, msgs)
	}
	return nil
}

func (s *SysDB) notificationInsertError(err error, msgs []WorkflowSendRow) error {
	if !s.dialect.IsForeignKeyViolation(err) {
		s.logger.Error("failed to insert notifications", "error", err, "count", len(msgs))
		return fmt.Errorf("failed to insert notification: %w", err)
	}
	dests := make([]string, 0, len(msgs))
	for _, m := range msgs {
		dests = append(dests, m.DestinationID)
	}
	slices.Sort(dests)
	return &models.Error{
		Message: fmt.Sprintf("one of the workflows %s does not exist", strings.Join(slices.Compact(dests), ", ")),
		Code:    models.ErrorCodeNonExistentWorkflow,
	}
}

// NotificationWaiter tracks a waiter registered for a notification (recv message or workflow event).
type NotificationWaiter struct {
	Pending bool                                   // the awaited row already existed at registration time
	Wait    func(deadline time.Time) (bool, error) // block until the row is pending or the deadline passes; true means timeout
	Release func()                                 // unregister the waiter; must be called after the result is read (or on abandonment)
}

func (s *SysDB) notificationWait(ctx context.Context, opName, payload string, registry *notifyRegistry, ch <-chan struct{}, recheck func(context.Context) (bool, error)) func(deadline time.Time) (bool, error) {
	return func(deadline time.Time) (bool, error) {
		// The caller has already probed and found nothing; any notify since then is
		// buffered in ch, so wait for a wake before rechecking. The deadline bounds
		// recheck's retries so a DB outage cannot block past the timeout.
		waitCtx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		// Safety net for a wakeup that never arrives (needed only on a channel with batch pg_notify)
		// The NOTIFY is emitted by the notifier loop after the write commits, so a writer dying in between leaves none behind.
		var fallback <-chan time.Time
		if registry.pushes() {
			ticker := time.NewTicker(_NOTIFICATION_FALLBACK_RECHECK_INTERVAL)
			defer ticker.Stop()
			fallback = ticker.C
		}
		for {
			select {
			case <-ch:
				// A notification or reconnect repoll fired; re-check.
			case <-fallback:
				// Fallback re-check; see above.
			case <-waitCtx.Done():
				if err := ctx.Err(); err != nil {
					s.logger.Warn(opName+" context cancelled", "payload", payload, "cause", context.Cause(ctx))
					return false, err
				}
				s.logger.Warn(opName+" timeout reached", "payload", payload, "deadline", deadline)
				return true, nil
			}
			found, err := recheck(waitCtx)
			if err != nil {
				if cerr := ctx.Err(); cerr != nil {
					s.logger.Warn(opName+" context cancelled", "payload", payload, "cause", context.Cause(ctx))
					return false, cerr
				}
				if waitCtx.Err() != nil {
					s.logger.Warn(opName+" timeout reached", "payload", payload, "deadline", deadline)
					return true, nil
				}
				return false, err
			}
			if found {
				return false, nil
			}
		}
	}
}

// StartRecvListener registers the calling workflow as a receiver for
// (destinationID, topic) and checks whether a message is already pending.
func (s *SysDB) StartRecvListener(ctx context.Context, destinationID, topic string) (*NotificationWaiter, error) {
	key, err := s.ownKeyOf(ctx, destinationID)
	if err != nil {
		return nil, err
	}
	payload := waiterPayload(key, destinationID, topic)
	ch := s.RecvNotifier.subscribe(payload)
	release := func() { s.RecvNotifier.unsubscribe(payload, ch) }

	// recheck reports whether an unconsumed message is pending; it is used both for
	// the initial "already pending?" probe and by the wait loop after each wake.
	args := []any{destinationID, topic}
	query := s.RenderSQL(`SELECT EXISTS (SELECT 1 FROM %snotifications WHERE destination_uuid = $1 AND topic = $2 AND consumed = false`+andKey(key, &args)+`)`, s.dialect.SchemaPrefix(s.schema))
	recheck := func(ctx context.Context) (bool, error) {
		return RetryWithResult(ctx, func() (bool, error) {
			var found bool
			if err := s.pool.QueryRow(ctx, query, args...).Scan(&found); err != nil {
				return false, fmt.Errorf("failed to check message: %w", err)
			}
			return found, nil
		}, WithRetrierLogger(s.logger))
	}
	exists, err := recheck(ctx)
	if err != nil {
		release()
		return nil, err
	}
	wait := s.notificationWait(ctx, "Recv()", payload, s.RecvNotifier, ch, recheck)

	return &NotificationWaiter{Pending: exists, Wait: wait, Release: release}, nil
}

// ConsumeMessage finds the oldest unconsumed message for (destinationID, topic) and
// atomically marks it consumed. Returns a nil message if none is pending.
func (s *SysDB) ConsumeMessage(ctx context.Context, tx Tx, destinationID, topic string, functionID int) (*string, *string, error) {
	key, err := s.ownKeyOf(ctx, destinationID)
	if err != nil {
		return nil, nil, err
	}
	args := []any{destinationID, topic, functionID}
	keyClause := andKey(key, &args)
	// Use message_uuid so we update exactly one row; created_at_epoch_ms can match multiple rows when inserts occur in the same millisecond.
	query := s.RenderSQL(`
    WITH oldest_entry AS (
        SELECT message_uuid
        FROM %snotifications
        WHERE destination_uuid = $1 AND topic = $2 AND consumed = false`+keyClause+`
        ORDER BY created_at_epoch_ms ASC
        LIMIT 1
    )
    UPDATE %snotifications
    SET consumed = true, consumed_by_function_id = $3
    WHERE message_uuid = (SELECT message_uuid FROM oldest_entry)`+keyClause+`
    RETURNING message, serialization`, s.dialect.SchemaPrefix(s.schema), s.dialect.SchemaPrefix(s.schema))

	var messageString *string
	var msgSerialization *string
	err = tx.QueryRow(ctx, query, args...).Scan(&messageString, &msgSerialization)
	if err != nil && err != pgx.ErrNoRows {
		return nil, nil, fmt.Errorf("failed to consume message: %w", err)
	}
	return messageString, msgSerialization, nil
}

type WorkflowSetEventInput struct {
	Key           string
	Message       any
	Tx            Tx
	Serialization string
	WorkflowID    string // Workflow that owns the event (resolved by the caller from context)
	ShardKey      string
	StepID        int
	OwnerXID      string
}

func (s *SysDB) SetEvent(ctx context.Context, input WorkflowSetEventInput) error {
	if _, ok := input.Message.(*string); !ok {
		return fmt.Errorf("message must be a pointer to a string")
	}

	querier := input.Tx
	if querier == nil {
		tx, err := s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return fmt.Errorf("failed to begin set event transaction: %w", err)
		}
		defer tx.Rollback(ctx)
		querier = tx
	}

	key := input.ShardKey
	if key == "" {
		var err error
		if key, err = s.ownKeyOf(ctx, input.WorkflowID); err != nil {
			return err
		}
	}

	// input.Message is already encoded *string from the typed layer
	// Insert or update the event using UPSERT
	eventArgs := []any{input.WorkflowID, input.Key, input.Message, input.Serialization}
	insertQuery := s.RenderSQL(`INSERT INTO %sworkflow_events (`+keyColumn(key)+`workflow_uuid, key, value, serialization)
					VALUES (`+keyValue(key, &eventArgs)+`$1, $2, $3, $4)
					ON CONFLICT (`+s.keyedColumns("workflow_uuid, key")+`)
					DO UPDATE SET value = EXCLUDED.value, serialization = EXCLUDED.serialization`, s.dialect.SchemaPrefix(s.schema))

	if _, err := querier.Exec(ctx, insertQuery, eventArgs...); err != nil {
		return fmt.Errorf("failed to insert event: %w", err)
	}

	// Record event in workflow_events_history
	historyArgs := []any{input.WorkflowID, input.StepID, input.Key, input.Message, input.Serialization}
	insertHistoryQuery := s.RenderSQL(`INSERT INTO %sworkflow_events_history (`+keyColumn(key)+`workflow_uuid, function_id, key, value, serialization)
					VALUES (`+keyValue(key, &historyArgs)+`$1, $2, $3, $4, $5)
					ON CONFLICT (`+s.keyedColumns("workflow_uuid, function_id, key")+`)
					DO UPDATE SET value = EXCLUDED.value, serialization = EXCLUDED.serialization`, s.dialect.SchemaPrefix(s.schema))

	if _, err := querier.Exec(ctx, insertHistoryQuery, historyArgs...); err != nil {
		return err
	}

	if input.Tx != nil {
		return nil
	}
	// Check ownership after the writes to ensure the workflow is still owned by the caller.
	// We do the check after the write to not deadlock with a concurrent workflow competing to write on the same key outside of a step
	// (they do: txnal step -> record operation result, which checks the ownership with a lock on wf status table)
	if err := s.checkOwner(ctx, querier, input.WorkflowID, input.OwnerXID, key); err != nil {
		return err
	}
	return querier.Commit(ctx)
}

// StartEventListener registers the caller as a waiter for the (targetWorkflowID, key)
// event and checks whether the event is already set. Unlike recv, multiple waiters
// may listen for the same event.
func (s *SysDB) StartEventListener(ctx context.Context, targetWorkflowID, key string) (*NotificationWaiter, error) {
	shardKey, err := s.keyOf(ctx, targetWorkflowID)
	if err != nil {
		return nil, err
	}
	payload := waiterPayload(shardKey, targetWorkflowID, key)
	ch := s.EventNotifier.subscribe(payload)
	release := func() { s.EventNotifier.unsubscribe(payload, ch) }

	// recheck reports whether the event is set; it is used both for the initial
	// "already set?" probe and by the wait loop after each wake.
	args := []any{targetWorkflowID, key}
	query := s.RenderSQL(`SELECT EXISTS (SELECT 1 FROM %sworkflow_events WHERE workflow_uuid = $1 AND key = $2`+andKey(shardKey, &args)+`)`, s.dialect.SchemaPrefix(s.schema))
	recheck := func(ctx context.Context) (bool, error) {
		return RetryWithResult(ctx, func() (bool, error) {
			var found bool
			if err := s.pool.QueryRow(ctx, query, args...).Scan(&found); err != nil {
				return false, fmt.Errorf("failed to check event: %w", err)
			}
			return found, nil
		}, WithRetrierLogger(s.logger))
	}
	exists, err := recheck(ctx)
	if err != nil {
		release()
		return nil, err
	}
	wait := s.notificationWait(ctx, "GetEvent()", payload, s.EventNotifier, ch, recheck)

	return &NotificationWaiter{Pending: exists, Wait: wait, Release: release}, nil
}

// GetEventValue reads the current value and serialization for (targetWorkflowID, key)
// from the workflow_events table. Returns a nil value if the event is not set.
// A nil Querier defaults to the pool (for callers outside a transaction).
func (s *SysDB) GetEventValue(ctx context.Context, q Querier, targetWorkflowID, key string) (*string, *string, error) {
	if q == nil {
		q = s.pool
	}
	shardKey, err := s.keyOf(ctx, targetWorkflowID)
	if err != nil {
		return nil, nil, err
	}
	args := []any{targetWorkflowID, key}
	query := s.RenderSQL(`SELECT value, serialization FROM %sworkflow_events WHERE workflow_uuid = $1 AND key = $2`+andKey(shardKey, &args), s.dialect.SchemaPrefix(s.schema))
	var value *string
	var serialization *string
	err = q.QueryRow(ctx, query, args...).Scan(&value, &serialization)
	if err != nil && err != pgx.ErrNoRows {
		return nil, nil, fmt.Errorf("failed to query workflow event: %w", err)
	}
	return value, serialization, nil
}

/*******************************/
/******* STREAMS ********/
/*******************************/

type WriteStreamDBInput struct {
	Key           string
	Value         *string // Already serialized
	Tx            Tx
	Serialization string
	WorkflowID    string // Workflow that owns the stream (resolved by the caller from context)
	ShardKey      string
	StepID        int // Step ID for this write (the enclosing transaction step's ID)
	OwnerXID      string
}

type ReadStreamDBInput struct {
	WorkflowID string
	Key        string
	FromOffset int
}

type StreamEntry struct {
	Key           string
	Value         string
	Offset        int
	Serialization string
}

func (s *SysDB) WriteStream(ctx context.Context, input WriteStreamDBInput) error {
	querier := input.Tx
	if querier == nil {
		tx, err := s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return fmt.Errorf("failed to begin write stream transaction: %w", err)
		}
		defer tx.Rollback(ctx)
		querier = tx
	}

	schema := s.dialect.SchemaPrefix(s.schema)
	shardKey := input.ShardKey
	if shardKey == "" {
		var err error
		if shardKey, err = s.ownKeyOf(ctx, input.WorkflowID); err != nil {
			return err
		}
	}

	checkArgs := []any{input.WorkflowID, input.Key, StreamClosedSentinel}
	checkClosedQuery := s.RenderSQL(`SELECT 1 FROM %sstreams
		WHERE workflow_uuid = $1 AND key = $2 AND value = $3`+andKey(shardKey, &checkArgs)+` LIMIT 1`,
		schema)

	// Sharded, the key binds as $6: a column the router reads off the select list, and a predicate.
	insertArgs := []any{input.WorkflowID, input.Key, input.Value, input.StepID, input.Serialization}
	insertKeyColumn, insertKeyValue, insertKeyWhere := "", "", ""
	if shardKey != "" {
		insertArgs = append(insertArgs, shardKey)
		insertKeyColumn, insertKeyValue, insertKeyWhere = "shard_key, ", "$6, ", " AND shard_key = $6"
	}
	insertQuery := s.RenderSQL(`INSERT INTO %sstreams (`+insertKeyColumn+`workflow_uuid, key, value, "offset", function_id, serialization)
		SELECT `+insertKeyValue+`$1, $2, $3, COALESCE(
			(SELECT MAX("offset") FROM %sstreams WHERE workflow_uuid = $1 AND key = $2`+insertKeyWhere+`), -1
		) + 1, $4, $5`,
		schema, schema)

	var exists int
	err := querier.QueryRow(ctx, checkClosedQuery, checkArgs...).Scan(&exists)
	if err == nil && exists == 1 {
		return fmt.Errorf("stream '%s' is already closed", input.Key)
	} else if err != nil && err != pgx.ErrNoRows {
		return fmt.Errorf("failed to check stream status: %w", err)
	}

	if _, err := querier.Exec(ctx, insertQuery, insertArgs...); err != nil {
		return fmt.Errorf("failed to insert stream entry: %w", err)
	}

	if input.Tx != nil {
		return nil
	}
	// Check ownership after the writes to ensure the workflow is still owned by the caller.
	// We do the check after the write to not deadlock with a concurrent workflow competing to write on the same key outside of a step
	// (they do: txnal step -> record operation result, which checks the ownership with a lock on wf status table)
	if err := s.checkOwner(ctx, querier, input.WorkflowID, input.OwnerXID, shardKey); err != nil {
		return err
	}
	return querier.Commit(ctx)
}

// ReadStream reads stream entries starting from a given offset.
// Returns the entries, whether the stream is closed, and any error.
func (s *SysDB) ReadStream(ctx context.Context, input ReadStreamDBInput) ([]StreamEntry, bool, error) {
	key, err := s.keyOf(ctx, input.WorkflowID)
	if err != nil {
		return nil, false, err
	}
	args := []any{input.WorkflowID, input.Key, input.FromOffset}
	query := s.RenderSQL(`SELECT value, "offset", serialization FROM %sstreams
		WHERE workflow_uuid = $1 AND key = $2 AND "offset" >= $3`+andKey(key, &args)+`
		ORDER BY "offset" ASC`,
		s.dialect.SchemaPrefix(s.schema))

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, false, fmt.Errorf("failed to query stream: %w", err)
	}
	defer rows.Close()

	var entries []StreamEntry
	closed := false

	for rows.Next() {
		var value string
		var offset int
		var serialization *string
		if err := rows.Scan(&value, &offset, &serialization); err != nil {
			return nil, false, fmt.Errorf("failed to scan stream entry: %w", err)
		}

		if value == StreamClosedSentinel {
			closed = true
			break
		}

		var ser string
		if serialization != nil {
			ser = *serialization
		}
		entries = append(entries, StreamEntry{
			Value:         value,
			Offset:        offset,
			Serialization: ser,
		})
	}

	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("error iterating stream entries: %w", err)
	}

	return entries, closed, nil
}

/*******************************/
/******* QUEUES ********/
/*******************************/

type SetWorkflowDelayDBInput struct {
	WorkflowID string
	DelayUntil time.Time
	Tx         Tx
}

// SetWorkflowDelay updates the delay on a DELAYED workflow.
func (s *SysDB) SetWorkflowDelay(ctx context.Context, input SetWorkflowDelayDBInput) error {
	key, err := s.keyOf(ctx, input.WorkflowID)
	if err != nil {
		return err
	}
	delayMs := RoundUpUnixMilli(input.DelayUntil)
	args := []any{delayMs, input.WorkflowID, models.WorkflowStatusDelayed}
	query := s.RenderSQL(`UPDATE %sworkflow_status
		SET delay_until_epoch_ms = $1, updated_at = %s
		WHERE workflow_uuid = $2
		  AND status = $3`+andKey(key, &args), s.dialect.SchemaPrefix(s.schema), s.dialect.NowMsSQL())

	if input.Tx != nil {
		_, err := input.Tx.Exec(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("failed to set workflow delay: %w", err)
		}
	} else {
		_, err := s.pool.Exec(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("failed to set workflow delay: %w", err)
		}
	}
	return nil
}

// TransitionDelayedWorkflows transitions DELAYED workflows whose delay has expired to ENQUEUED.
// For debounced workflows, the deduplication ID is cleared in the same atomic update: it is a
// debounce key held only while DELAYED, so a later same-key debounce starts a fresh workflow.
func (s *SysDB) TransitionDelayedWorkflows(ctx context.Context) error {
	nowMs := s.dialect.NowMsSQL()
	appNameClause := ""
	args := []any{models.WorkflowStatusEnqueued, models.WorkflowStatusDelayed}
	if s.appName != "" {
		appNameClause = " AND " + nameFilterSQL("application_name", 3)
		args = append(args, s.appName)
	}
	query := s.RenderSQL(`UPDATE %sworkflow_status
		SET status = $1, updated_at = %s,
		    deduplication_id = CASE WHEN is_debounced THEN NULL ELSE deduplication_id END
		WHERE status = $2
		  AND delay_until_epoch_ms <= %s`+appNameClause, s.dialect.SchemaPrefix(s.schema), nowMs, nowMs)

	_, err := s.pool.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("failed to transition delayed workflows: %w", err)
	}
	return nil
}

type CancelTimedOutWorkflowsDBInput struct {
	Limit int
}

// TimedOutWorkflow is a workflow CancelTimedOutWorkflows cancelled.
type TimedOutWorkflow struct {
	ID       string
	ShardKey string // empty on an unsharded system database
}

// CancelTimedOutWorkflows cancels up to Limit of this application's active workflows whose
// deadline has passed, oldest deadline first, and returns them.
func (s *SysDB) CancelTimedOutWorkflows(ctx context.Context, input CancelTimedOutWorkflowsDBInput) ([]TimedOutWorkflow, error) {
	if s.sharded {
		return s.cancelTimedOutShardedWorkflows(ctx, input)
	}
	nowMs := s.dialect.NowMsSQL()
	args := []any{models.WorkflowStatusCancelled, input.Limit}
	filterClause := ""
	if s.appName != "" {
		args = append(args, s.appName)
		filterClause += " AND " + nameFilterSQL("application_name", len(args))
	}
	// Status literals: bound parameters would stop a generic plan from proving idx_workflow_status_deadline_v2's predicate.
	query := s.RenderSQL(`UPDATE %sworkflow_status
		SET status = $1, updated_at = `+nowMs+`, completed_at = `+nowMs+`,
		    started_at_epoch_ms = NULL, deduplication_id = NULL, owner_xid = NULL, suspend_key = NULL
		WHERE workflow_uuid IN (
		    SELECT workflow_uuid FROM %sworkflow_status
		    WHERE status IN ('`+string(models.WorkflowStatusEnqueued)+`', '`+string(models.WorkflowStatusPending)+`', '`+string(models.WorkflowStatusDelayed)+`', '`+string(models.WorkflowStatusSuspended)+`')
		      AND workflow_deadline_epoch_ms IS NOT NULL
		      AND workflow_deadline_epoch_ms <= `+nowMs+filterClause+`
		    ORDER BY workflow_deadline_epoch_ms
		    LIMIT $2 `+s.dialect.LockSkipLocked()+`
		)
		RETURNING workflow_uuid`, s.dialect.SchemaPrefix(s.schema), s.dialect.SchemaPrefix(s.schema))

	if s.wakesResultWaiters() {
		tx, err := s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return nil, fmt.Errorf("failed to begin the timeout sweep: %w", err)
		}
		defer tx.Rollback(ctx)
		completed, err := s.queryCompleted(ctx, tx, query+`, result_waiter_ids`, args)
		if err != nil {
			return nil, fmt.Errorf("failed to cancel timed-out workflows: %w", err)
		}
		if err := s.wakeResultWaiters(ctx, tx, completed); err != nil {
			return nil, err
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("failed to commit the timeout sweep: %w", err)
		}
		cancelled := make([]TimedOutWorkflow, 0, len(completed))
		for _, c := range completed {
			cancelled = append(cancelled, TimedOutWorkflow{ID: c.id})
		}
		return cancelled, nil
	}

	rows, err := s.pool.Query(ctx, s.dialect.RewriteQuery(query), args...)
	if err != nil {
		return nil, fmt.Errorf("failed to cancel timed-out workflows: %w", err)
	}
	defer rows.Close()
	var cancelled []TimedOutWorkflow
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("failed to scan timed-out workflow ID: %w", err)
		}
		cancelled = append(cancelled, TimedOutWorkflow{ID: id})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read timed-out workflow IDs: %w", err)
	}
	return cancelled, nil
}

// cancelTimedOutShardedWorkflows finds timed-out workflows with a keyless read, then
// cancels them key by key.
func (s *SysDB) cancelTimedOutShardedWorkflows(ctx context.Context, input CancelTimedOutWorkflowsDBInput) ([]TimedOutWorkflow, error) {
	nowMs := time.Now().UnixMilli()
	active := `('` + string(models.WorkflowStatusEnqueued) + `', '` + string(models.WorkflowStatusPending) + `', '` + string(models.WorkflowStatusDelayed) + `', '` + string(models.WorkflowStatusSuspended) + `')`
	args := []any{nowMs, input.Limit}
	filterClause := ""
	if s.appName != "" {
		args = append(args, s.appName)
		filterClause = " AND " + nameFilterSQL("application_name", len(args))
	}
	// Status literals: bound parameters would stop a generic plan from proving idx_workflow_status_deadline_v2's predicate.
	// The deadline is selected because a router merging shards orders by it: PgDog adds an
	// ORDER BY column missing from the select list, which breaks a prepared statement.
	findQuery := s.RenderSQL(`SELECT workflow_uuid, shard_key, workflow_deadline_epoch_ms FROM %sworkflow_status
		WHERE status IN `+active+`
		  AND workflow_deadline_epoch_ms IS NOT NULL
		  AND workflow_deadline_epoch_ms <= $1`+filterClause+`
		ORDER BY workflow_deadline_epoch_ms
		LIMIT $2`, s.dialect.SchemaPrefix(s.schema))
	var deadline int64
	keys, byKey, err := s.idsByKey(ctx, findQuery, args, &deadline)
	if err != nil {
		return nil, fmt.Errorf("failed to find timed-out workflows: %w", err)
	}
	cancelQuery := s.RenderSQL(`UPDATE %sworkflow_status
		SET status = $1, updated_at = $2, completed_at = $2,
		    started_at_epoch_ms = NULL, deduplication_id = NULL, owner_xid = NULL, suspend_key = NULL
		WHERE shard_key = $3 AND workflow_uuid = ANY($4)
		  AND status IN `+active+` AND workflow_deadline_epoch_ms <= $2
		RETURNING workflow_uuid`, s.dialect.SchemaPrefix(s.schema))
	var cancelled []TimedOutWorkflow
	cancelKey := func(key string) error {
		rows, err := s.pool.Query(ctx, cancelQuery, models.WorkflowStatusCancelled, nowMs, key, byKey[key])
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return err
			}
			cancelled = append(cancelled, TimedOutWorkflow{ID: id, ShardKey: key})
		}
		return rows.Err()
	}
	for _, key := range keys {
		if err := cancelKey(key); err != nil {
			return cancelled, fmt.Errorf("failed to cancel timed-out workflows: %w", err)
		}
	}
	return cancelled, nil
}

// DebounceDelayedWorkflowDBInput identifies a debounced workflow by (name, queue,
// deduplication ID, partition key, config name, object) and carries the new delay and inputs.
type DebounceDelayedWorkflowDBInput struct {
	WorkflowName      string
	QueueName         string
	DeduplicationID   string
	DelayUntil        time.Time
	Input             *string // encoded
	Serialization     string
	QueuePartitionKey string // The queue partition of the debounce; empty for none
	ConfigName        string // The configured instance of the debounce; empty for none
	ObjectName        string // The durable object of the debounce; empty for none
	ObjectID          string
	Tx                Tx
}

// DebounceResult reports the outcome of a bounce attempt.
type DebounceResult struct {
	BouncedWorkflowID     *string `json:"bounced_workflow_id"`     // The extended workflow's ID if an existing debounced DELAYED workflow was bounced; nil if no bounce occurred
	HolderWorkflowID      *string `json:"holder_workflow_id"`      // The workflow currently holding the deduplication ID, if any, when no bounce occurred
	HolderIsDebounced     bool    `json:"holder_is_debounced"`     // Whether the holder is itself a debounced workflow
	HolderWorkflowName    string  `json:"holder_workflow_name"`    // The holder's workflow name; a mismatch with the caller's means a debounce-key collision between workflows
	HolderApplicationName *string `json:"holder_application_name"` // The holder's owning application; nil if unclaimed
	HolderIdentityMatches *bool   `json:"holder_identity_matches"` // Whether the holder has the caller's queue partition key, config name, and durable object; nil (recorded before the field) counts as true
}

// DebounceDelayedWorkflow extends an existing debounced DELAYED workflow's delay and
// updates its inputs, atomically. The new delay is capped at the workflow's
// debounce_deadline_epoch_ms, if one is set. Matching on workflow name ensures a
// debounce-key collision between different workflows (e.g. "a"+"b-c" vs "a-b"+"c")
// never overwrites another workflow's inputs, and matching on the queue partition key,
// the config name, and the durable object never moves a workflow to another of them.
// If nothing matched, returns the current holder (or that the key is unheld) so the
// caller can start fresh or surface a conflict.
// Runs on input.Tx if given, joining its transaction (e.g. a checkpointed step's);
// otherwise in its own retried transaction.
func (s *SysDB) DebounceDelayedWorkflow(ctx context.Context, input DebounceDelayedWorkflowDBInput) (*DebounceResult, error) {
	if s.sharded {
		return nil, unsupportedWhenSharded("Debouncing (it relies on deduplication, which could only be unique within one shard key)")
	}
	if input.Tx != nil {
		return s.debounceDelayedWorkflowInternal(ctx, input.Tx, input)
	}
	return RetryWithResult(ctx, func() (*DebounceResult, error) {
		tx, err := s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return nil, fmt.Errorf("failed to begin debounce transaction: %w", err)
		}
		defer tx.Rollback(ctx)
		result, err := s.debounceDelayedWorkflowInternal(ctx, tx, input)
		if err != nil {
			return nil, err
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("failed to commit debounce transaction: %w", err)
		}
		return result, nil
	}, WithRetrierLogger(s.logger), WithRetryCondition(s.dialect.IsRetryableTransaction))
}

func (s *SysDB) debounceDelayedWorkflowInternal(ctx context.Context, tx Tx, input DebounceDelayedWorkflowDBInput) (*DebounceResult, error) {
	// Never extend another application's workflow but claim an unclaimed holder.
	appNameSet, appNameClause := "", ""
	args := []any{
		RoundUpUnixMilli(input.DelayUntil),
		input.Serialization,
		input.WorkflowName,
		input.QueueName,
		input.DeduplicationID,
		models.WorkflowStatusDelayed,
		input.QueuePartitionKey,
		input.ConfigName,
		input.ObjectName,
		input.ObjectID,
	}
	if s.appName != "" {
		appNameSet = ", application_name = COALESCE(application_name, $11)"
		appNameClause = " AND " + nameFilterSQL("application_name", 11)
		args = append(args, s.appName)
	}
	// Cap the new delay at the debounce deadline, if any (CASE not LEAST, for Postgres/SQLite portability).
	updateQuery := s.RenderSQL(`UPDATE %sworkflow_status
		SET delay_until_epoch_ms = CASE
		      WHEN debounce_deadline_epoch_ms IS NOT NULL AND debounce_deadline_epoch_ms < $1
		      THEN debounce_deadline_epoch_ms
		      ELSE $1
		    END,
		    serialization = $2, updated_at = %s`+appNameSet+`
		WHERE name = $3 AND queue_name = $4 AND deduplication_id = $5
		  AND status = $6 AND is_debounced = TRUE
		  AND COALESCE(queue_partition_key, '') = $7 AND COALESCE(config_name, '') = $8
		  AND COALESCE(object_name, '') = $9 AND COALESCE(object_id, '') = $10`+appNameClause+`
		RETURNING workflow_uuid`, s.dialect.SchemaPrefix(s.schema), s.dialect.NowMsSQL())

	var bouncedWorkflowID string
	err := tx.QueryRow(ctx, updateQuery, args...).Scan(&bouncedWorkflowID)
	if err == nil {
		inputsQuery := s.RenderSQL(`INSERT INTO %sworkflow_input (workflow_uuid, inputs)
			VALUES ($1, $2)
			ON CONFLICT (workflow_uuid) DO UPDATE SET inputs = EXCLUDED.inputs`, s.dialect.SchemaPrefix(s.schema))
		if _, err := tx.Exec(ctx, inputsQuery, bouncedWorkflowID, input.Input); err != nil {
			return nil, fmt.Errorf("failed to update debounced workflow inputs: %w", err)
		}
		return &DebounceResult{BouncedWorkflowID: &bouncedWorkflowID}, nil
	}
	if !errors.Is(err, ErrNoRows) {
		return nil, fmt.Errorf("failed to bounce delayed workflow: %w", err)
	}

	// We didn't update any row. We want to distinguish which situation led to this:
	// 1. A workflow exists but is_debounced is false: the user is using the same dedup key than the debouncer on the queue. We report the conflict.
	// 2. A workflow exists, is_debounced is true: this can be a deduplication key collision, maybe due a name + key collision or some other rare situation.
	// The query is not scoped to a specific application, so a holder that blocked the update above is reportable.
	holderQuery := s.RenderSQL(`SELECT workflow_uuid, is_debounced, name, application_name,
		COALESCE(queue_partition_key, ''), COALESCE(config_name, ''), COALESCE(object_name, ''), COALESCE(object_id, '')
		FROM %sworkflow_status
		WHERE queue_name = $1 AND deduplication_id = $2`, s.dialect.SchemaPrefix(s.schema))

	var holderWorkflowID, holderWorkflowName, holderPartitionKey, holderConfigName, holderObjectName, holderObjectID string
	var holderIsDebounced bool
	var holderApplicationName *string
	err = tx.QueryRow(ctx, holderQuery, input.QueueName, input.DeduplicationID).Scan(&holderWorkflowID, &holderIsDebounced, &holderWorkflowName, &holderApplicationName,
		&holderPartitionKey, &holderConfigName, &holderObjectName, &holderObjectID)
	// No result means we should create a new debounced workflow.
	if errors.Is(err, ErrNoRows) {
		return &DebounceResult{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to query deduplication ID holder: %w", err)
	}
	return &DebounceResult{
		HolderWorkflowID:      &holderWorkflowID,
		HolderIsDebounced:     holderIsDebounced,
		HolderWorkflowName:    holderWorkflowName,
		HolderApplicationName: holderApplicationName,
		HolderIdentityMatches: new(holderPartitionKey == input.QueuePartitionKey && holderConfigName == input.ConfigName &&
			holderObjectName == input.ObjectName && holderObjectID == input.ObjectID),
	}, nil
}

type DequeueWorkflowsInput struct {
	Queue                      models.QueueConfig
	ExecutorID                 string
	ApplicationVersion         string
	QueuePartitionKey          string
	LocalRunningCount          int
	PartitionLocalRunningCount int
	OwnerXID                   string
	ShardKey                   string
	IsLatestVersion            *bool
}

// DequeueWorkflows claims enqueued workflows for this executor and returns their IDs,
// in the order the queue selected them.
func (s *SysDB) DequeueWorkflows(ctx context.Context, input DequeueWorkflowsInput) ([]string, error) {
	key := input.ShardKey
	if key == "" {
		var err error
		if key, err = s.scopeKey(ctx); err != nil {
			return nil, err
		}
	}
	if !s.sharded && key != "" {
		return nil, errShardKeyUnsharded
	}
	if key != "" && input.IsLatestVersion == nil {
		latest, err := s.isLatestApplicationVersion(ctx, input.ApplicationVersion)
		if err != nil {
			return nil, err
		}
		input.IsLatestVersion = &latest
	}
	claimed, limited, err := s.dequeueWorkflows(ctx, input, key)
	if key != "" && err == nil {
		// A limit leaves the key's work for later, so it has not drained.
		s.noteClaim(input.Queue.Name, len(claimed) > 0 || limited)
	}
	return claimed, err
}

// isLatestApplicationVersion reports whether version is this application's latest, or no
// version is registered.
func (s *SysDB) isLatestApplicationVersion(ctx context.Context, version string) (bool, error) {
	latest, err := s.GetLatestApplicationVersion(ctx, nil, "")
	switch {
	case err == nil:
		return latest.Name == version, nil
	case errors.Is(err, &models.Error{Code: models.ErrorCodeNoApplicationVersions}):
		// No versions registered yet: treat this worker as the latest.
		return true, nil
	default:
		return false, fmt.Errorf("failed to query latest application version: %w", err)
	}
}

// dequeueWorkflows claims under key ("" unsharded), reporting whether a limit left no room.
func (s *SysDB) dequeueWorkflows(ctx context.Context, input DequeueWorkflowsInput, key string) ([]string, bool, error) {
	limits := input.Queue.ResolveLimits()
	queueWide := limits.GlobalConcurrency != nil || limits.RateLimit != nil
	budget := DequeueBudgetLocal // read committed
	switch {
	case queueWide && input.QueuePartitionKey != "":
		budget = DequeueBudgetCrossPartition // Global limits on a partitioned queue: serializable
	case queueWide || limits.PartitionConcurrency != nil || limits.PartitionRateLimit != nil:
		budget = DequeueBudgetShared // Global limits on a non-partitioned queue, or partition limits on a partitioned queue: repeatable read
	}
	tx, err := s.pool.BeginTx(ctx, TxOptions{IsoLevel: s.dialect.QueueDequeueIsolation(budget)})
	if err != nil {
		return nil, false, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	schemaPrefix := s.dialect.SchemaPrefix(s.schema)

	rateLimitRemaining := func(limiter *models.RateLimiter, partitionScoped bool) (int, error) {
		query := fmt.Sprintf(`
		SELECT COUNT(*)
		FROM %sworkflow_status
		WHERE queue_name = $1
		  AND rate_limited = TRUE
		  AND status NOT IN ($2, $3)
		  AND started_at_epoch_ms > `+s.dialect.NowMsSQL()+` - $4`, schemaPrefix)

		args := []any{input.Queue.Name, models.WorkflowStatusEnqueued, models.WorkflowStatusDelayed, limiter.Period.Milliseconds()}
		query += andKey(key, &args)
		if s.appName != "" {
			args = append(args, s.appName)
			query += ` AND ` + nameFilterSQL("application_name", len(args))
		}
		if partitionScoped {
			args = append(args, input.QueuePartitionKey)
			query += fmt.Sprintf(` AND queue_partition_key = $%d`, len(args))
		}

		var recent int
		if err := tx.QueryRow(ctx, s.dialect.RewriteQuery(query), args...).Scan(&recent); err != nil {
			return 0, fmt.Errorf("failed to query rate limiter: %w", err)
		}
		return limiter.Limit - recent, nil
	}

	pendingCount := func(partitionScoped bool) (int, error) {
		query := fmt.Sprintf(`
			SELECT COUNT(*)
			FROM %sworkflow_status
			WHERE queue_name = $1 AND status = $2`, schemaPrefix)

		args := []any{input.Queue.Name, models.WorkflowStatusPending}
		query += andKey(key, &args)
		if s.appName != "" {
			args = append(args, s.appName)
			query += ` AND ` + nameFilterSQL("application_name", len(args))
		}
		if partitionScoped {
			args = append(args, input.QueuePartitionKey)
			query += fmt.Sprintf(` AND queue_partition_key = $%d`, len(args))
		}

		var pending int
		if err := tx.QueryRow(ctx, s.dialect.RewriteQuery(query), args...).Scan(&pending); err != nil {
			return 0, fmt.Errorf("failed to query pending workflows: %w", err)
		}
		return pending, nil
	}

	// maxTasks < 0 means this dequeue is unbounded.
	maxTasks := -1
	bound := func(available int) {
		available = max(available, 0)
		if maxTasks < 0 || available < maxTasks {
			maxTasks = available
		}
	}

	if limits.WorkerConcurrency != nil {
		if input.LocalRunningCount > *limits.WorkerConcurrency {
			s.logger.Warn("Local running workflows on queue exceeds worker concurrency limit", "local_running", input.LocalRunningCount, "queue_name", input.Queue.Name, "concurrency_limit", *limits.WorkerConcurrency)
		}
		bound(*limits.WorkerConcurrency - input.LocalRunningCount)
	}
	if limits.PartitionWorkerConcurrency != nil {
		bound(*limits.PartitionWorkerConcurrency - input.PartitionLocalRunningCount)
	}
	if maxTasks == 0 {
		return nil, true, nil
	}

	if limits.RateLimit != nil {
		remaining, err := rateLimitRemaining(limits.RateLimit, false)
		if err != nil {
			return nil, false, err
		}
		bound(remaining)
	}
	if limits.PartitionRateLimit != nil {
		remaining, err := rateLimitRemaining(limits.PartitionRateLimit, true)
		if err != nil {
			return nil, false, err
		}
		bound(remaining)
	}
	if maxTasks == 0 {
		return nil, true, nil
	}

	if limits.GlobalConcurrency != nil {
		pending, err := pendingCount(false)
		if err != nil {
			return nil, false, err
		}
		if pending > *limits.GlobalConcurrency {
			s.logger.Warn("Total pending workflows on queue exceeds global concurrency limit", "total_pending", pending, "queue_name", input.Queue.Name, "concurrency_limit", *limits.GlobalConcurrency)
		}
		bound(*limits.GlobalConcurrency - pending)
	}
	if limits.PartitionConcurrency != nil {
		pending, err := pendingCount(true)
		if err != nil {
			return nil, false, err
		}
		if pending > *limits.PartitionConcurrency {
			s.logger.Warn("Total pending workflows on partition exceeds partition concurrency limit", "total_pending", pending, "queue_name", input.Queue.Name, "partition_key", input.QueuePartitionKey, "concurrency_limit", *limits.PartitionConcurrency)
		}
		bound(*limits.PartitionConcurrency - pending)
	}
	if maxTasks == 0 {
		return nil, true, nil
	}

	// Build the SELECT for candidate workflow IDs. Always order by
	// (priority, created_at) so the planner can satisfy the dequeue scan from
	// idx_workflow_status_in_flight (queue_name, status, priority, created_at).
	isLatestVersion := true
	if input.IsLatestVersion != nil {
		isLatestVersion = *input.IsLatestVersion
	} else {
		switch latest, err := s.GetLatestApplicationVersion(ctx, tx, ""); {
		case err == nil:
			isLatestVersion = latest.Name == input.ApplicationVersion
		case errors.Is(err, &models.Error{Code: models.ErrorCodeNoApplicationVersions}):
			// No versions registered yet: treat this worker as the latest.
		default:
			return nil, false, fmt.Errorf("failed to query latest application version: %w", err)
		}
	}

	versionClause := `application_version = $3`
	if isLatestVersion {
		versionClause = `(application_version = $3 OR application_version IS NULL)`
	}

	queryArgs := []any{input.Queue.Name, models.WorkflowStatusEnqueued, input.ApplicationVersion}
	query := fmt.Sprintf(`
			SELECT workflow_uuid
			FROM %sworkflow_status
			WHERE queue_name = $1
			  AND status = $2
			  AND `+versionClause, schemaPrefix)

	if s.appName != "" {
		queryArgs = append(queryArgs, s.appName)
		query += ` AND ` + nameFilterSQL("application_name", len(queryArgs))
	}
	if len(input.QueuePartitionKey) > 0 {
		queryArgs = append(queryArgs, input.QueuePartitionKey)
		query += fmt.Sprintf(` AND queue_partition_key = $%d`, len(queryArgs))
	}
	if key != "" {
		query += andKey(key, &queryArgs) + s.claimGate(input.Queue.Name, key, input.QueuePartitionKey, &queryArgs)
	}

	query += ` ORDER BY priority ASC, created_at ASC`

	// Without a shared budget, use SKIP LOCKED to only select rows that can be locked.
	// With one, use NOWAIT so all processes see a consistent table.
	if budget == DequeueBudgetLocal {
		if lock := s.dialect.LockSkipLocked(); lock != "" {
			query += " " + lock
		}
	} else {
		if lock := s.dialect.LockNoWait(); lock != "" {
			query += " " + lock
		}
	}

	if maxTasks >= 0 {
		query += fmt.Sprintf(" LIMIT %d", int(maxTasks))
	}

	rows, err := tx.Query(ctx, s.dialect.RewriteQuery(query), queryArgs...)
	if err != nil {
		return nil, false, fmt.Errorf("failed to query enqueued workflows: %w", err)
	}
	defer rows.Close()

	var dequeuedIDs []string
	for rows.Next() {
		select {
		case <-ctx.Done():
			s.logger.Warn("DequeueWorkflows context cancelled while reading dequeue results", "cause", context.Cause(ctx))
			return nil, false, ctx.Err()
		default:
		}
		var workflowID string
		if err := rows.Scan(&workflowID); err != nil {
			return nil, false, fmt.Errorf("failed to scan workflow ID: %w", err)
		}
		dequeuedIDs = append(dequeuedIDs, workflowID)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("failed to read enqueued workflows: %w", err)
	}
	if len(dequeuedIDs) == 0 {
		return nil, false, nil
	}
	s.logger.Debug("attempting to dequeue task(s)", "queue_name", input.Queue.Name, "num_tasks", len(dequeuedIDs))

	// Claim the candidates in one statement: flip them to PENDING and count the
	// dispatch, claiming unclaimed rows for this application.
	encodedIDs, err := encodeArrayParam(s.dialect, dequeuedIDs)
	if err != nil {
		return nil, false, fmt.Errorf("failed to encode dequeued workflow IDs: %w", err)
	}
	claimArgs := []any{
		models.WorkflowStatusPending,
		input.ApplicationVersion,
		input.ExecutorID,
		limits.RateLimit != nil || limits.PartitionRateLimit != nil,
		encodedIDs,
		models.WorkflowStatusEnqueued,
		input.OwnerXID,
	}
	claimSet, claimClause := "", ""
	if s.appName != "" {
		claimSet = `,
		    application_name = COALESCE(application_name, $8)`
		claimClause = ` AND ` + nameFilterSQL("application_name", 8)
		claimArgs = append(claimArgs, s.appName)
	}
	claimClause += andKey(key, &claimArgs)
	nowMs := s.dialect.NowMsSQL()
	// The start time is whole milliseconds and can be up to 1 ms before the real time: the deadline adds 1 ms so it is never early.
	deadlineStart := nowMs
	if s.sharded {
		// Citus refuses a non-IMMUTABLE function inside CASE in a distributed UPDATE: bind the start time.
		claimArgs = append(claimArgs, time.Now().UnixMilli())
		deadlineStart = fmt.Sprintf("$%d::bigint", len(claimArgs))
	}
	updateQuery := s.RenderSQL(`
		UPDATE %sworkflow_status
		SET status = $1,
		    application_version = $2,
		    executor_id = $3,
		    owner_xid = $7,
		    started_at_epoch_ms = `+nowMs+`,
		    updated_at = `+nowMs+`,
		    rate_limited = $4,
		    recovery_attempts = recovery_attempts + 1,
		    workflow_deadline_epoch_ms = CASE
		        WHEN workflow_deadline_epoch_ms IS NULL AND workflow_timeout_ms >= `+maxEpochMs+` - `+deadlineStart+`
		        THEN `+maxEpochMs+`
		        WHEN workflow_timeout_ms IS NOT NULL AND workflow_deadline_epoch_ms IS NULL
		        THEN `+deadlineStart+` + 1 + workflow_timeout_ms
		        ELSE workflow_deadline_epoch_ms
		    END`+claimSet+`
		WHERE `+dialectAnyClause(s.dialect, "workflow_uuid", 5)+` AND status = $6`+claimClause+`
		RETURNING workflow_uuid`, schemaPrefix)

	claimedRows, err := tx.Query(ctx, updateQuery, claimArgs...)
	if err != nil {
		return nil, false, fmt.Errorf("failed to update workflows during dequeue: %w", err)
	}
	defer claimedRows.Close()

	claimed := make(map[string]struct{}, len(dequeuedIDs))
	for claimedRows.Next() {
		var id string
		if err := claimedRows.Scan(&id); err != nil {
			return nil, false, fmt.Errorf("failed to scan claimed workflow ID: %w", err)
		}
		claimed[id] = struct{}{}
	}
	if err := claimedRows.Err(); err != nil {
		return nil, false, fmt.Errorf("failed to read claimed workflow IDs: %w", err)
	}

	// RETURNING order is unspecified: report the workflows in the order they were selected.
	claimedIDs := make([]string, 0, len(claimed))
	for _, id := range dequeuedIDs {
		if _, ok := claimed[id]; ok {
			claimedIDs = append(claimedIDs, id)
		}
	}

	// Commit only if workflows were dequeued. Avoids WAL bloat / XID advance.
	if len(claimedIDs) > 0 {
		if err := tx.Commit(ctx); err != nil {
			return nil, false, fmt.Errorf("failed to commit transaction: %w", err)
		}
	}

	return claimedIDs, false, nil
}

// DeadLetterWorkflows dead-letters claimed workflows that exhausted their attempts, keeping their queue.
// Guarded on PENDING like every other claim-owning write, and on the attempt count the
// decision was read from, so a row someone else already moved on, or resume gave a fresh
// budget, is left alone.
func (s *SysDB) DeadLetterWorkflows(ctx context.Context, workflowIDs []string, minAttempts int) error {
	if len(workflowIDs) == 0 {
		return nil
	}
	key, err := s.singleKeyOf(ctx, workflowIDs, "DeadLetterWorkflows")
	if err != nil {
		return err
	}
	encodedIDs, err := encodeArrayParam(s.dialect, workflowIDs)
	if err != nil {
		return fmt.Errorf("failed to encode workflow IDs for dead lettering: %w", err)
	}
	nowMs := s.dialect.NowMsSQL()
	args := []any{
		models.WorkflowStatusMaxRecoveryAttemptsExceeded,
		encodedIDs,
		models.WorkflowStatusPending,
		minAttempts,
	}
	query := s.RenderSQL(`UPDATE %sworkflow_status
		SET status = $1, deduplication_id = NULL, started_at_epoch_ms = NULL, owner_xid = NULL,
		    updated_at = `+nowMs+`, completed_at = `+nowMs+`
		WHERE `+dialectAnyClause(s.dialect, "workflow_uuid", 2)+` AND status = $3 AND recovery_attempts >= $4`+andKey(key, &args), s.dialect.SchemaPrefix(s.schema))
	if s.wakesResultWaiters() {
		tx, err := s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return fmt.Errorf("failed to begin dead lettering: %w", err)
		}
		defer tx.Rollback(ctx)
		completed, err := s.queryCompleted(ctx, tx, query+` RETURNING workflow_uuid, result_waiter_ids`, args)
		if err != nil {
			return fmt.Errorf("failed to dead letter workflows: %w", err)
		}
		if err := s.wakeResultWaiters(ctx, tx, completed); err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("failed to commit dead lettering: %w", err)
		}
		return nil
	}
	if _, err := s.pool.Exec(ctx, s.dialect.RewriteQuery(query), args...); err != nil {
		return fmt.Errorf("failed to dead letter workflows: %w", err)
	}
	return nil
}

// RecoveredWorkflow is a workflow ReenqueueForRecovery handed back to a queue.
type RecoveredWorkflow struct {
	ID         string
	ShardKey   string // empty on an unsharded system database
	ExecutorID string // the executor the workflow was PENDING on
}

// ReenqueueForRecovery returns the PENDING workflows of the given executors
// to a queue so they are re-dispatched, and returns the re-enqueued workflows.
// Non-queued workflows are placed on recoveryQueueName.
func (s *SysDB) ReenqueueForRecovery(ctx context.Context, executorIDs []string, appVersion string, recoveryQueueName string) ([]RecoveredWorkflow, error) {
	if len(executorIDs) == 0 {
		return nil, nil
	}
	if s.sharded {
		return s.reenqueueShardedForRecovery(ctx, executorIDs, appVersion, recoveryQueueName)
	}
	encodedExecutorIDs, err := encodeArrayParam(s.dialect, executorIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to encode executor IDs for recovery: %w", err)
	}
	executorClause := dialectAnyClause(s.dialect, "executor_id", 4)
	args := []any{
		models.WorkflowStatusEnqueued,
		recoveryQueueName,
		models.WorkflowStatusPending,
		encodedExecutorIDs,
	}
	versionClause := ""
	if appVersion != "" { // empty: every application version
		args = append(args, appVersion)
		versionClause = fmt.Sprintf(" AND application_version = $%d", len(args))
	}
	appNameClause := ""
	if s.appName != "" {
		args = append(args, s.appName)
		appNameClause = " AND " + nameFilterSQL("application_name", len(args))
	}
	// NULLIF: legacy rows stored not-enqueued as '' rather than NULL
	query := s.RenderSQL(`UPDATE %sworkflow_status
			  SET status = $1, started_at_epoch_ms = NULL, updated_at = %s, owner_xid = NULL,
			      queue_name = COALESCE(NULLIF(queue_name, ''), $2)
			  WHERE status = $3
			    AND %s%s%s
			  RETURNING workflow_uuid, executor_id`, s.dialect.SchemaPrefix(s.schema), s.dialect.NowMsSQL(), executorClause, versionClause, appNameClause)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to re-enqueue workflows for recovery: %w", err)
	}
	defer rows.Close()

	var recovered []RecoveredWorkflow
	for rows.Next() {
		var id, executorID string
		if err := rows.Scan(&id, &executorID); err != nil {
			return nil, fmt.Errorf("failed to scan re-enqueued workflow id: %w", err)
		}
		recovered = append(recovered, RecoveredWorkflow{ID: id, ExecutorID: executorID})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read re-enqueued workflow ids: %w", err)
	}
	return recovered, nil
}

// reenqueueShardedForRecovery finds the executors' PENDING workflows with a keyless
// read, then hands them back key by key.
func (s *SysDB) reenqueueShardedForRecovery(ctx context.Context, executorIDs []string, appVersion, recoveryQueueName string) ([]RecoveredWorkflow, error) {
	args := []any{models.WorkflowStatusPending, executorIDs}
	versionClause := ""
	if appVersion != "" {
		args = append(args, appVersion)
		versionClause = fmt.Sprintf(" AND application_version = $%d", len(args))
	}
	appNameClause := ""
	if s.appName != "" {
		args = append(args, s.appName)
		appNameClause = " AND " + nameFilterSQL("application_name", len(args))
	}
	findQuery := s.RenderSQL(`SELECT workflow_uuid, shard_key, executor_id FROM %sworkflow_status
		WHERE status = $1 AND executor_id = ANY($2)`+versionClause+appNameClause, s.dialect.SchemaPrefix(s.schema))
	keys, byKey, executorOf, err := s.findShardedForRecovery(ctx, findQuery, args)
	if err != nil {
		return nil, fmt.Errorf("failed to find workflows to recover: %w", err)
	}

	// NULLIF: legacy rows stored not-enqueued as '' rather than NULL
	updateQuery := s.RenderSQL(`UPDATE %sworkflow_status
		SET status = $1, started_at_epoch_ms = NULL, updated_at = %s, owner_xid = NULL,
		    queue_name = COALESCE(NULLIF(queue_name, ''), $2)
		WHERE shard_key = $3 AND workflow_uuid = ANY($4) AND status = $5 AND executor_id = ANY($6)
		RETURNING workflow_uuid`, s.dialect.SchemaPrefix(s.schema), s.dialect.NowMsSQL())
	var recovered []RecoveredWorkflow
	var failures []error
	for _, key := range keys {
		ids, err := RetryWithResult(ctx, func() ([]string, error) {
			rows, err := s.pool.Query(ctx, updateQuery, models.WorkflowStatusEnqueued, recoveryQueueName, key, byKey[key], models.WorkflowStatusPending, executorIDs)
			if err != nil {
				return nil, err
			}
			defer rows.Close()
			var ids []string
			for rows.Next() {
				var id string
				if err := rows.Scan(&id); err != nil {
					return nil, err
				}
				ids = append(ids, id)
			}
			return ids, rows.Err()
		}, WithRetrierLogger(s.logger))
		if err != nil {
			s.logger.Warn("Failed to re-enqueue workflows for recovery under a shard key", "shard_key", key, "error", err)
			failures = append(failures, err)
			continue
		}
		for _, id := range ids {
			recovered = append(recovered, RecoveredWorkflow{ID: id, ShardKey: key, ExecutorID: executorOf[[2]string{key, id}]})
		}
	}
	if len(failures) > 0 && len(recovered) == 0 {
		return nil, fmt.Errorf("failed to re-enqueue workflows for recovery: %w", errors.Join(failures...))
	}
	return recovered, nil
}

// findShardedForRecovery runs the recovery read, grouping workflow IDs by shard key as idsByKey does, and maps each (shard key, ID) to its executor.
func (s *SysDB) findShardedForRecovery(ctx context.Context, query string, args []any) ([]string, map[string][]string, map[[2]string]string, error) {
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, nil, nil, err
	}
	defer rows.Close()
	var keys []string
	byKey := make(map[string][]string)
	executorOf := make(map[[2]string]string)
	for rows.Next() {
		var id, key, executorID string
		if err := rows.Scan(&id, &key, &executorID); err != nil {
			return nil, nil, nil, err
		}
		if _, ok := byKey[key]; !ok {
			keys = append(keys, key)
		}
		byKey[key] = append(byKey[key], id)
		executorOf[[2]string{key, id}] = executorID
	}
	return keys, byKey, executorOf, rows.Err()
}

// GetQueuePartitions returns all unique partition keys for enqueued workflows in a queue.
func (s *SysDB) GetQueuePartitions(ctx context.Context, queueName string) ([]string, error) {
	key, err := s.scopeKey(ctx)
	if err != nil {
		return nil, err
	}
	args := []any{queueName, models.WorkflowStatusEnqueued}
	filter := fmt.Sprintf(`queue_name = $1 AND status = $2 AND status IN ('%s', '%s')`, models.WorkflowStatusEnqueued, models.WorkflowStatusPending)
	filter += andKey(key, &args)
	if s.appName != "" {
		args = append(args, s.appName)
		filter += ` AND ` + nameFilterSQL("application_name", len(args))
	}
	// Recursive-CTE to perform one index seek per distinct key, so the cost scales
	// with the number of partitions rather than the backlog depth.
	// note: queue_partition_key > partitions.pk simulates "IS NOT NULL".
	table := s.dialect.SchemaPrefix(s.schema) + "workflow_status"
	query := `
		WITH RECURSIVE partitions(pk) AS (
			SELECT MIN(queue_partition_key) FROM ` + table + `
			WHERE ` + filter + ` AND queue_partition_key IS NOT NULL
			UNION ALL
			SELECT (SELECT MIN(queue_partition_key) FROM ` + table + `
			        WHERE ` + filter + ` AND queue_partition_key > partitions.pk)
			FROM partitions WHERE partitions.pk IS NOT NULL
		)
		SELECT pk FROM partitions WHERE pk IS NOT NULL`

	rows, err := s.pool.Query(ctx, s.dialect.RewriteQuery(query), args...)
	if err != nil {
		return nil, fmt.Errorf("failed to query queue partitions: %w", err)
	}
	defer rows.Close()

	var partitions []string
	for rows.Next() {
		var partitionKey string
		if err := rows.Scan(&partitionKey); err != nil {
			return nil, fmt.Errorf("failed to scan partition key: %w", err)
		}
		partitions = append(partitions, partitionKey)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read queue partitions: %w", err)
	}
	// A key with no partitions left is claimed from no further: it drained.
	if key != "" && len(partitions) == 0 {
		s.noteClaim(queueName, false)
	}

	return partitions, nil
}

/*******************************/
/******* QUEUE REGISTRY ********/
/*******************************/

const _QUEUE_SELECT_COLUMNS = "name, concurrency, worker_concurrency, rate_limit_max, rate_limit_period_sec, priority_enabled, partition_queue, polling_interval_sec, application_name, partition_concurrency, partition_worker_concurrency, partition_rate_limit_max, partition_rate_limit_period_sec"

type UpsertQueueDBInput struct {
	Queue           models.QueueConfig
	UpdateExisting  bool
	ApplicationName *string
	Tx              Tx // Run in this transaction instead of a new one
}

// scanQueueRow builds a database-backed models.QueueConfig from a row selecting
// _QUEUE_SELECT_COLUMNS, in order.
func scanQueueRow(row Row) (*models.QueueConfig, error) {
	var (
		name                                             string
		concurrency, workerConcurrency                   *int
		rateLimitMax                                     *int
		rateLimitPeriodSec                               *float64
		priorityEnabled, partitionQueue                  bool
		pollingIntervalSec                               float64
		applicationName                                  *string
		partitionConcurrency, partitionWorkerConcurrency *int
		partitionRateLimitMax                            *int
		partitionRateLimitPeriodSec                      *float64
	)
	if err := row.Scan(&name, &concurrency, &workerConcurrency, &rateLimitMax, &rateLimitPeriodSec, &priorityEnabled, &partitionQueue, &pollingIntervalSec, &applicationName,
		&partitionConcurrency, &partitionWorkerConcurrency, &partitionRateLimitMax, &partitionRateLimitPeriodSec); err != nil {
		return nil, err
	}
	q := &models.QueueConfig{
		Name:                       name,
		GlobalConcurrency:          concurrency,
		WorkerConcurrency:          workerConcurrency,
		PriorityEnabled:            priorityEnabled,
		PartitionQueue:             partitionQueue,
		PartitionConcurrency:       partitionConcurrency,
		PartitionWorkerConcurrency: partitionWorkerConcurrency,
		RateLimit:                  rateLimitFromColumns(rateLimitMax, rateLimitPeriodSec),
		PartitionRateLimit:         rateLimitFromColumns(partitionRateLimitMax, partitionRateLimitPeriodSec),
		DatabaseBacked:             true,
	}
	if applicationName != nil {
		q.ApplicationName = *applicationName
	}
	base := time.Duration(math.Round(pollingIntervalSec * float64(time.Second)))
	if base <= 0 {
		base = models.DefaultBasePollingInterval
	}
	q.BasePollingInterval = base
	return q, nil
}

// rateLimitFromColumns decodes a (max, period_sec) column pair; a NULL max means no limiter.
func rateLimitFromColumns(max *int, periodSec *float64) *models.RateLimiter {
	if max == nil {
		return nil
	}
	var period time.Duration
	if periodSec != nil {
		period = time.Duration(math.Round(*periodSec * float64(time.Second)))
	}
	return &models.RateLimiter{Limit: *max, Period: period}
}

// rateLimitToColumns encodes a limiter as its (max, period_sec) column pair; nil encodes as NULLs.
func rateLimitToColumns(rl *models.RateLimiter) (*int, *float64) {
	if rl == nil {
		return nil, nil
	}
	sec := rl.Period.Seconds()
	return &rl.Limit, &sec
}

// GetQueue returns the database-backed queue with the given name, or nil (with a
// nil error) when no such queue exists. It reads in tx when tx is not nil.
func (s *SysDB) GetQueue(ctx context.Context, tx Tx, name string) (*models.QueueConfig, error) {
	if tx != nil {
		return s.getQueueRow(ctx, tx, name)
	}
	return s.getQueueRow(ctx, s.pool, name)
}

func (s *SysDB) getQueueRow(ctx context.Context, db Querier, name string) (*models.QueueConfig, error) {
	args := []any{name}
	query := s.RenderSQL(`SELECT `+_QUEUE_SELECT_COLUMNS+` FROM %squeues WHERE name = $1`+andKey(s.globalKey(), &args), s.dialect.SchemaPrefix(s.schema))
	q, err := scanQueueRow(db.QueryRow(ctx, s.dialect.RewriteQuery(query), args...))
	if err != nil {
		if errors.Is(err, ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get queue %s: %w", name, err)
	}
	return q, nil
}

// ListQueues returns database-backed queues owned by these applications plus
// unclaimed ones. An empty or nil `applicationName` falls back to this context's application.
func (s *SysDB) ListQueues(ctx context.Context, applicationNames []string) ([]models.QueueConfig, error) {
	query := s.RenderSQL(`SELECT `+_QUEUE_SELECT_COLUMNS+` FROM %squeues WHERE TRUE`, s.dialect.SchemaPrefix(s.schema))
	var args []any
	query += andKey(s.globalKey(), &args)
	if names := s.ObservabilityNames(applicationNames); len(names) > 0 {
		encoded, err := encodeArrayParam(s.dialect, names)
		if err != nil {
			return nil, fmt.Errorf("list queues: %w", err)
		}
		args = append(args, encoded)
		query += " AND (" + dialectAnyClause(s.dialect, "application_name", len(args)) + " OR application_name IS NULL)"
	}
	rows, err := s.pool.Query(ctx, s.dialect.RewriteQuery(query), args...)
	if err != nil {
		return nil, fmt.Errorf("failed to list queues: %w", err)
	}
	defer rows.Close()

	var queues []models.QueueConfig
	for rows.Next() {
		q, err := scanQueueRow(rows)
		if err != nil {
			return nil, fmt.Errorf("failed to scan queue: %w", err)
		}
		queues = append(queues, *q)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read queues: %w", err)
	}
	return queues, nil
}

// DeleteQueue removes a database-backed queue's row, if it exists. Workflows
// still enqueued on it become unrecoverable. It deletes in tx when tx is not nil.
func (s *SysDB) DeleteQueue(ctx context.Context, tx Tx, name string) error {
	args := []any{name}
	query := s.RenderSQL(`DELETE FROM %squeues WHERE name = $1`+andKey(s.globalKey(), &args), s.dialect.SchemaPrefix(s.schema))
	var db Querier = s.pool
	if tx != nil {
		db = tx
	}
	if _, err := db.Exec(ctx, s.dialect.RewriteQuery(query), args...); err != nil {
		return fmt.Errorf("failed to delete queue %s: %w", name, err)
	}
	return nil
}

// UpsertQueue inserts a queue row or, when updateExisting is set, overwrites the
// existing configuration. It returns true iff a new row was inserted.
func (s *SysDB) UpsertQueue(ctx context.Context, input UpsertQueueDBInput) (bool, error) {
	q := input.Queue
	rateLimitMax, rateLimitPeriodSec := rateLimitToColumns(q.RateLimit)
	partitionRateLimitMax, partitionRateLimitPeriodSec := rateLimitToColumns(q.PartitionRateLimit)
	pollingSec := q.BasePollingInterval.Seconds()
	if pollingSec <= 0 {
		pollingSec = models.DefaultBasePollingInterval.Seconds()
	}
	schemaPrefix := s.dialect.SchemaPrefix(s.schema)

	tx := input.Tx
	if tx == nil {
		var err error
		tx, err = s.pool.BeginTx(ctx, TxOptions{})
		if err != nil {
			return false, fmt.Errorf("failed to begin transaction: %w", err)
		}
		defer tx.Rollback(ctx)
	}

	owner, err := s.resolveRowOwner(ctx, tx, "queues", "name", q.Name, input.ApplicationName, "Queue")
	if err != nil {
		return false, err
	}

	insertArgs := []any{uuid.New().String(), q.Name, q.GlobalConcurrency, q.WorkerConcurrency, rateLimitMax, rateLimitPeriodSec, q.PriorityEnabled, q.PartitionQueue, pollingSec, owner,
		q.PartitionConcurrency, q.PartitionWorkerConcurrency, partitionRateLimitMax, partitionRateLimitPeriodSec}
	global := s.globalKey()
	insertQuery := s.RenderSQL(`INSERT INTO %squeues
		(`+keyColumn(global)+`queue_id, name, concurrency, worker_concurrency, rate_limit_max, rate_limit_period_sec, priority_enabled, partition_queue, polling_interval_sec, created_at, updated_at, application_name,
		 partition_concurrency, partition_worker_concurrency, partition_rate_limit_max, partition_rate_limit_period_sec)
		VALUES (`+keyValue(global, &insertArgs)+`$1, $2, $3, $4, $5, $6, $7, $8, $9, %s, %s, $10, $11, $12, $13, $14)
		ON CONFLICT (`+s.keyedColumns("name")+`) DO NOTHING`, schemaPrefix, s.dialect.NowMsSQL(), s.dialect.NowMsSQL())
	res, err := tx.Exec(ctx, s.dialect.RewriteQuery(insertQuery), insertArgs...)
	if err != nil {
		return false, fmt.Errorf("failed to insert queue %s: %w", q.Name, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to read rows affected for queue %s: %w", q.Name, err)
	}
	inserted := affected > 0

	if !inserted && input.UpdateExisting {
		if err := s.updateQueueRow(ctx, tx, q); err != nil {
			return false, err
		}
		// Claim only an unclaimed row, so a registration landing between the
		// check above and this write keeps the name it just took.
		if owner != nil {
			claimArgs := []any{q.Name, owner}
			claimQuery := s.RenderSQL(`UPDATE %squeues SET application_name = COALESCE(application_name, $2) WHERE name = $1`+andKey(s.globalKey(), &claimArgs), schemaPrefix)
			if _, err := tx.Exec(ctx, s.dialect.RewriteQuery(claimQuery), claimArgs...); err != nil {
				return false, fmt.Errorf("failed to claim queue %s: %w", q.Name, err)
			}
		}
	}

	// Re-read, as a concurrent application could have claimed the queue. The
	// loser of that race would otherwise return success: the COALESCE claim
	// reports 1 row updated even when it kept the existing owner, and a lost
	// insert (ON CONFLICT DO NOTHING) is equally silent.
	// A successful insert needs no check: the unique index arbitrated it.
	if !inserted {
		if _, err := s.resolveRowOwner(ctx, tx, "queues", "name", q.Name, input.ApplicationName, "Queue"); err != nil {
			return false, err
		}
	}

	if input.Tx == nil {
		if err := tx.Commit(ctx); err != nil {
			return false, fmt.Errorf("failed to commit transaction: %w", err)
		}
	}
	return inserted, nil
}

func (s *SysDB) updateQueueQuery(schemaPrefix string) string {
	globalClause := ""
	if s.sharded {
		globalClause = " AND shard_key = $13"
	}
	return s.RenderSQL(`UPDATE %squeues SET
		concurrency = $2, worker_concurrency = $3, rate_limit_max = $4, rate_limit_period_sec = $5,
		priority_enabled = $6, partition_queue = $7, polling_interval_sec = $8, updated_at = %s,
		partition_concurrency = $9, partition_worker_concurrency = $10, partition_rate_limit_max = $11, partition_rate_limit_period_sec = $12
		WHERE name = $1`+globalClause, schemaPrefix, s.dialect.NowMsSQL())
}

// updateQueueRow overwrites the configuration columns of an existing queue row
// using the given Querier (a pool or a transaction). It returns an error if no
// row with the queue's name exists.
func (s *SysDB) updateQueueRow(ctx context.Context, db Querier, q models.QueueConfig) error {
	rateLimitMax, rateLimitPeriodSec := rateLimitToColumns(q.RateLimit)
	partitionRateLimitMax, partitionRateLimitPeriodSec := rateLimitToColumns(q.PartitionRateLimit)
	pollingSec := q.BasePollingInterval.Seconds()
	if pollingSec <= 0 {
		pollingSec = models.DefaultBasePollingInterval.Seconds()
	}
	schemaPrefix := s.dialect.SchemaPrefix(s.schema)

	args := []any{q.Name, q.GlobalConcurrency, q.WorkerConcurrency, rateLimitMax, rateLimitPeriodSec, q.PriorityEnabled, q.PartitionQueue, pollingSec,
		q.PartitionConcurrency, q.PartitionWorkerConcurrency, partitionRateLimitMax, partitionRateLimitPeriodSec}
	if s.sharded {
		args = append(args, GlobalShardKey)
	}
	res, err := db.Exec(ctx, s.dialect.RewriteQuery(s.updateQueueQuery(schemaPrefix)), args...)
	if err != nil {
		return fmt.Errorf("failed to update queue %s: %w", q.Name, err)
	}
	if affected, err := res.RowsAffected(); err == nil && affected == 0 {
		return fmt.Errorf("queue %s does not exist", q.Name)
	}
	return nil
}

// UpdateQueueConfig applies a single configuration change to a database-backed
// queue within one transaction: it reads the current row, passes it to mutate
// (which applies and validates the change against the freshly-read values),
// persists the row, and returns the updated queue. Run with snapshot isolation.
func (s *SysDB) UpdateQueueConfig(ctx context.Context, name string, mutate func(*models.QueueConfig) error) (*models.QueueConfig, error) {
	tx, err := s.pool.BeginTx(ctx, TxOptions{IsoLevel: s.dialect.SnapshotIsolation()})
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	q, err := s.getQueueRow(ctx, tx, name)
	if err != nil {
		return nil, err
	}
	if q == nil {
		return nil, fmt.Errorf("queue %s no longer exists", name)
	}
	if err := mutate(q); err != nil {
		return nil, err
	}
	if err := s.updateQueueRow(ctx, tx, *q); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}
	return q, nil
}

/*******************************/
/******* SCHEDULES ********/
/*******************************/

type UpsertScheduleDBInput struct {
	ScheduleID        string
	ScheduleName      string
	WorkflowName      string
	WorkflowClassName string
	Schedule          string
	Context           string // JSON serialized
	Status            models.ScheduleStatus
	AutomaticBackfill bool
	CronTimezone      string
	QueueName         string
	ApplicationName   *string
	ShardKey          string
	ObjectName        string // The durable object type the scheduled method runs on
	ObjectID          string
	QueuePartitionKey string
	Tx                Tx // optional: run inside an existing transaction
}

func (s *SysDB) scheduleOwner(ctx context.Context, q Querier, scheduleName string, applicationName *string) (*string, error) {
	return s.resolveRowOwner(ctx, q, "workflow_schedules", "schedule_name", scheduleName, applicationName, "Schedule")
}

// scheduleShardKey validates the shard key a schedule's workflows run under: required
// when sharded, refused when not. A sharded database refuses a schedule on a durable object.
func (s *SysDB) scheduleShardKey(scheduleName, key, objectName string) error {
	if !s.sharded {
		if key != "" {
			return models.NewInvalidOptionError("Scheduling under a shard key requires a sharded system database")
		}
		return nil
	}
	if objectName != "" {
		return unsupportedWhenSharded("A schedule on a durable object")
	}
	if key == "" {
		return models.NewInvalidOptionError(fmt.Sprintf(
			"Schedule '%s' has no shard key. On a sharded system database, every schedule names the shard key its workflows run under", scheduleName))
	}
	return nil
}

// checkSchedulePartition refuses a schedule onto a partitioned queue without a partition key.
func (s *SysDB) checkSchedulePartition(ctx context.Context, q Querier, scheduleName, queueName, key string) error {
	if key != "" || queueName == "" {
		return nil
	}
	queue, err := s.getQueueRow(ctx, q, queueName)
	if err != nil {
		return err
	}
	if queue != nil && queue.IsPartitioned() {
		return models.NewInvalidOptionError(fmt.Sprintf(
			"Schedule '%s' runs on partitioned queue '%s', so it needs a queue partition key", scheduleName, queueName))
	}
	return nil
}

// scheduleKeyColumns are the extra insert columns and values of a schedule row when
// sharded: its global key, and its workflows' key, binding both after args.
func (s *SysDB) scheduleKeyColumns(workflowKey string, args *[]any) (columns, values string) {
	if !s.sharded {
		return "", ""
	}
	*args = append(*args, GlobalShardKey, workflowKey)
	return ", shard_key, workflow_shard_key", fmt.Sprintf(", $%d, $%d", len(*args)-1, len(*args))
}

func (s *SysDB) UpsertSchedule(ctx context.Context, input UpsertScheduleDBInput) error {
	if err := s.scheduleShardKey(input.ScheduleName, input.ShardKey, input.ObjectName); err != nil {
		return err
	}
	do := func(tx Tx) error {
		owner, err := s.scheduleOwner(ctx, tx, input.ScheduleName, input.ApplicationName)
		if err != nil {
			return err
		}
		if err := s.checkSchedulePartition(ctx, tx, input.ScheduleName, input.QueueName, input.QueuePartitionKey); err != nil {
			return err
		}

		var queueNameVal any
		if input.QueueName != "" {
			queueNameVal = input.QueueName
		}

		var workflowClassNameVal any
		if input.WorkflowClassName != "" {
			workflowClassNameVal = input.WorkflowClassName
		}

		args := []any{
			input.ScheduleID,
			input.ScheduleName,
			input.WorkflowName,
			workflowClassNameVal,
			input.Schedule,
			input.Context,
			input.Status,
			input.AutomaticBackfill,
			input.CronTimezone,
			queueNameVal,
			owner,
			nonEmpty(input.ObjectName),
			nonEmpty(input.ObjectID),
			nonEmpty(input.QueuePartitionKey),
		}
		keyColumns, keyValues := s.scheduleKeyColumns(input.ShardKey, &args)
		keyUpdate := ""
		if keyColumns != "" {
			keyUpdate = `
				workflow_shard_key = EXCLUDED.workflow_shard_key,`
		}

		query := s.RenderSQL(`
			INSERT INTO %sworkflow_schedules (
				schedule_id, schedule_name, workflow_name, workflow_class_name,
				schedule, context, status, automatic_backfill, cron_timezone, queue_name, application_name,
				object_name, object_id, queue_partition_key`+keyColumns+`
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14`+keyValues+`)
			ON CONFLICT (`+s.keyedColumns("schedule_name")+`) DO UPDATE SET`+keyUpdate+`
				workflow_name = EXCLUDED.workflow_name,
				workflow_class_name = EXCLUDED.workflow_class_name,
				schedule = EXCLUDED.schedule,
				context = EXCLUDED.context,
				cron_timezone = EXCLUDED.cron_timezone,
				queue_name = EXCLUDED.queue_name,
				automatic_backfill = EXCLUDED.automatic_backfill,
				object_name = EXCLUDED.object_name,
				object_id = EXCLUDED.object_id,
				queue_partition_key = EXCLUDED.queue_partition_key,
				application_name = COALESCE(workflow_schedules.application_name, EXCLUDED.application_name)
		`, s.dialect.SchemaPrefix(s.schema))

		if _, err := tx.Exec(ctx, query, args...); err != nil {
			return fmt.Errorf("failed to upsert schedule: %w", err)
		}
		// Read back, since the claim above is silent about why it declined, if it did.
		if _, err := s.scheduleOwner(ctx, tx, input.ScheduleName, input.ApplicationName); err != nil {
			return err
		}
		return nil
	}

	if input.Tx != nil {
		return do(input.Tx)
	}
	tx, err := s.pool.BeginTx(ctx, TxOptions{})
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)
	if err := do(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type CreateScheduleDBInput struct {
	ScheduleID        string
	ScheduleName      string
	WorkflowName      string
	WorkflowClassName string
	Schedule          string
	Context           string // JSON serialized
	Status            models.ScheduleStatus
	AutomaticBackfill bool
	CronTimezone      string
	QueueName         string
	ApplicationName   *string
	ShardKey          string
	ObjectName        string // The durable object type the scheduled method runs on
	ObjectID          string
	QueuePartitionKey string
	Tx                Tx // optional: run inside an existing transaction
}

func (s *SysDB) CreateSchedule(ctx context.Context, input CreateScheduleDBInput) error {
	if err := s.scheduleShardKey(input.ScheduleName, input.ShardKey, input.ObjectName); err != nil {
		return err
	}
	do := func(q Querier) error {
		owner, err := s.scheduleOwner(ctx, q, input.ScheduleName, input.ApplicationName)
		if err != nil {
			return err
		}
		if err := s.checkSchedulePartition(ctx, q, input.ScheduleName, input.QueueName, input.QueuePartitionKey); err != nil {
			return err
		}

		var queueNameVal any
		if input.QueueName != "" {
			queueNameVal = input.QueueName
		}

		var workflowClassNameVal any
		if input.WorkflowClassName != "" {
			workflowClassNameVal = input.WorkflowClassName
		}

		args := []any{
			input.ScheduleID,
			input.ScheduleName,
			input.WorkflowName,
			workflowClassNameVal,
			input.Schedule,
			input.Context,
			input.Status,
			input.AutomaticBackfill,
			input.CronTimezone,
			queueNameVal,
			owner,
			nonEmpty(input.ObjectName),
			nonEmpty(input.ObjectID),
			nonEmpty(input.QueuePartitionKey),
		}
		keyColumns, keyValues := s.scheduleKeyColumns(input.ShardKey, &args)
		query := s.RenderSQL(`
			INSERT INTO %sworkflow_schedules (
				schedule_id, schedule_name, workflow_name, workflow_class_name,
				schedule, context, status, automatic_backfill, cron_timezone, queue_name, application_name,
				object_name, object_id, queue_partition_key`+keyColumns+`
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14`+keyValues+`)
		`, s.dialect.SchemaPrefix(s.schema))

		if _, err := q.Exec(ctx, query, args...); err != nil {
			return fmt.Errorf("failed to create schedule: %w", err)
		}
		return nil
	}

	if input.Tx != nil {
		return do(input.Tx)
	}
	return do(s.pool)
}

type ListSchedulesDBInput struct {
	Statuses             []models.ScheduleStatus
	WorkflowNames        []string
	ScheduleNames        []string
	ScheduleNamePrefixes []string
	ApplicationName      []string
	Tx                   Tx // optional: run inside an existing transaction
}

func (s *SysDB) selectSchedulesSQL() string {
	keyColumn := ", NULL"
	if s.sharded {
		keyColumn = ", workflow_shard_key"
	}
	return fmt.Sprintf(`
		SELECT schedule_id, schedule_name, workflow_name, workflow_class_name,
		       schedule, status, context, last_fired_at, automatic_backfill,
		       cron_timezone, queue_name, application_name, object_name, object_id, queue_partition_key`+keyColumn+`
		FROM %sworkflow_schedules
	`, s.dialect.SchemaPrefix(s.schema))
}

func (s *SysDB) ListSchedules(ctx context.Context, input ListSchedulesDBInput) ([]models.WorkflowSchedule, error) {
	query := s.selectSchedulesSQL()

	var args []any
	var conds []string
	if s.sharded {
		args = append(args, GlobalShardKey)
		conds = append(conds, fmt.Sprintf("shard_key = $%d", len(args)))
	}

	// Either the context's application name (which can be empty => all applications), or the provided filters
	if names := s.ObservabilityNames(input.ApplicationName); len(names) > 0 {
		encoded, err := encodeArrayParam(s.dialect, names)
		if err != nil {
			return nil, fmt.Errorf("list schedules: %w", err)
		}
		args = append(args, encoded)
		conds = append(conds, "("+dialectAnyClause(s.dialect, "application_name", len(args))+" OR application_name IS NULL)")
	}

	if len(input.Statuses) > 0 {
		statuses := make([]string, len(input.Statuses))
		for i, st := range input.Statuses {
			statuses[i] = string(st)
		}
		encoded, err := encodeArrayParam(s.dialect, statuses)
		if err != nil {
			return nil, fmt.Errorf("list schedules: %w", err)
		}
		args = append(args, encoded)
		conds = append(conds, dialectAnyClause(s.dialect, "status", len(args)))
	}
	if len(input.WorkflowNames) > 0 {
		encoded, err := encodeArrayParam(s.dialect, input.WorkflowNames)
		if err != nil {
			return nil, fmt.Errorf("list schedules: %w", err)
		}
		args = append(args, encoded)
		conds = append(conds, dialectAnyClause(s.dialect, "workflow_name", len(args)))
	}
	if len(input.ScheduleNames) > 0 {
		encoded, err := encodeArrayParam(s.dialect, input.ScheduleNames)
		if err != nil {
			return nil, fmt.Errorf("list schedules: %w", err)
		}
		args = append(args, encoded)
		conds = append(conds, dialectAnyClause(s.dialect, "schedule_name", len(args)))
	}
	if len(input.ScheduleNamePrefixes) > 0 {
		patterns := make([]string, len(input.ScheduleNamePrefixes))
		for i, p := range input.ScheduleNamePrefixes {
			patterns[i] = dialectPrefixPattern(s.dialect, p)
		}
		encoded, err := encodeArrayParam(s.dialect, patterns)
		if err != nil {
			return nil, fmt.Errorf("list schedules: %w", err)
		}
		args = append(args, encoded)
		conds = append(conds, dialectPrefixAnyClause(s.dialect, "schedule_name", len(args)))
	}
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query = s.dialect.RewriteQuery(query)

	var rows Rows
	var err error
	if input.Tx != nil {
		rows, err = input.Tx.Query(ctx, query, args...)
	} else {
		rows, err = s.pool.Query(ctx, query, args...)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to list schedules: %w", err)
	}
	defer rows.Close()
	return s.scanSchedules(rows)
}

type GetScheduleDBInput struct {
	ScheduleName string
	Tx           Tx // optional: run inside an existing transaction
}

func (s *SysDB) GetSchedule(ctx context.Context, input GetScheduleDBInput) (*models.WorkflowSchedule, error) {
	var q Querier = s.pool
	if input.Tx != nil {
		q = input.Tx
	}
	args := []any{input.ScheduleName}
	query := s.selectSchedulesSQL() + " WHERE schedule_name = $1" + andKey(s.globalKey(), &args)
	rows, err := q.Query(ctx, s.dialect.RewriteQuery(query), args...)
	if err != nil {
		return nil, fmt.Errorf("failed to get schedule: %w", err)
	}
	defer rows.Close()
	schedules, err := s.scanSchedules(rows)
	if err != nil {
		return nil, err
	}
	if len(schedules) == 0 {
		return nil, nil
	}
	return &schedules[0], nil
}

func (s *SysDB) scanSchedules(rows Rows) ([]models.WorkflowSchedule, error) {
	var schedules []models.WorkflowSchedule
	for rows.Next() {
		var schedule models.WorkflowSchedule
		var lastFiredAtStr *string
		var contextJSON string

		var queueName *string
		var workflowClassName *string
		var applicationName *string
		var objectName, objectID, queuePartitionKey *string
		var workflowShardKey *string
		err := rows.Scan(
			&schedule.ScheduleID,
			&schedule.ScheduleName,
			&schedule.WorkflowName,
			&workflowClassName,
			&schedule.Schedule,
			&schedule.Status,
			&contextJSON,
			&lastFiredAtStr,
			&schedule.AutomaticBackfill,
			&schedule.CronTimezone,
			&queueName,
			&applicationName,
			&objectName,
			&objectID,
			&queuePartitionKey,
			&workflowShardKey,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan schedule: %w", err)
		}
		schedule.ShardKey = derefStr(workflowShardKey)
		schedule.ObjectName = derefStr(objectName)
		schedule.ObjectID = derefStr(objectID)
		schedule.QueuePartitionKey = derefStr(queuePartitionKey)
		if queueName != nil {
			schedule.QueueName = *queueName
		} else {
			schedule.QueueName = models.InternalQueueName
		}
		if workflowClassName != nil {
			schedule.WorkflowClassName = *workflowClassName
		}
		if applicationName != nil {
			schedule.ApplicationName = *applicationName
		}

		if lastFiredAtStr != nil {
			t, err := time.Parse(time.RFC3339Nano, *lastFiredAtStr)
			if err != nil {
				t, err = time.Parse(time.RFC3339, *lastFiredAtStr)
			}
			if err == nil {
				schedule.LastFiredAt = &t
			} else {
				// A nil LastFiredAt disables automatic backfill for this schedule
				s.logger.Warn("failed to parse schedule last_fired_at; automatic backfill will not run for this schedule",
					"schedule_name", schedule.ScheduleName, "last_fired_at", *lastFiredAtStr, "error", err)
			}
		}
		if raw := strings.TrimSpace(contextJSON); raw != "" && raw != "null" {
			schedule.Context = json.RawMessage(contextJSON)
		}

		schedules = append(schedules, schedule)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to list schedules: %w", err)
	}

	return schedules, nil
}

type UpdateScheduleDBInput struct {
	ScheduleName string
	Status       models.ScheduleStatus
	LastFiredAt  *time.Time
	Tx           Tx // optional: run inside an existing transaction
}

func (s *SysDB) UpdateSchedule(ctx context.Context, input UpdateScheduleDBInput) error {
	var lastFiredAtVal any
	if input.LastFiredAt != nil {
		lastFiredAtVal = input.LastFiredAt.Format(time.RFC3339Nano)
	}
	args := []any{input.Status, lastFiredAtVal, input.ScheduleName}
	query := s.RenderSQL(`
		UPDATE %sworkflow_schedules
		SET status = $1, last_fired_at = $2
		WHERE schedule_name = $3`+andKey(s.globalKey(), &args), s.dialect.SchemaPrefix(s.schema))

	var err error
	if input.Tx != nil {
		_, err = input.Tx.Exec(ctx, query, args...)
	} else {
		_, err = s.pool.Exec(ctx, query, args...)
	}
	if err != nil {
		return fmt.Errorf("failed to update schedule: %w", err)
	}
	return nil
}

type DeleteScheduleDBInput struct {
	ScheduleName string
	Tx           Tx // optional: run inside an existing transaction
}

func (s *SysDB) DeleteSchedule(ctx context.Context, input DeleteScheduleDBInput) error {
	args := []any{input.ScheduleName}
	query := s.RenderSQL(`DELETE FROM %sworkflow_schedules WHERE schedule_name = $1`+andKey(s.globalKey(), &args), s.dialect.SchemaPrefix(s.schema))

	var err error
	if input.Tx != nil {
		_, err = input.Tx.Exec(ctx, query, args...)
	} else {
		_, err = s.pool.Exec(ctx, query, args...)
	}
	if err != nil {
		return fmt.Errorf("failed to delete schedule: %w", err)
	}
	return nil
}

type BackfillScheduleDBInput struct {
	ScheduleName string
	StartTime    time.Time
	EndTime      time.Time
}

// BackfillSchedule enqueues a run for every tick after StartTime and before EndTime,
// leaving last_fired_at alone. Returns every tick's workflow ID.
func (s *SysDB) BackfillSchedule(ctx context.Context, input BackfillScheduleDBInput) ([]string, error) {
	schedule, err := s.GetSchedule(ctx, GetScheduleDBInput{ScheduleName: input.ScheduleName})
	if err != nil {
		return nil, err
	}
	if schedule == nil {
		return nil, models.NewScheduleNotFoundError(input.ScheduleName)
	}

	spec := schedule.Schedule
	if schedule.CronTimezone != "" {
		spec = "CRON_TZ=" + schedule.CronTimezone + " " + spec
	}
	scheduleEntry, err := models.NewScheduleCronParser().Parse(spec)
	if err != nil {
		return nil, fmt.Errorf("failed to parse cron schedule: %w", err)
	}

	var ticks []ScheduledTick
	for next := scheduleEntry.Next(input.StartTime); !next.IsZero() && next.Before(input.EndTime); next = scheduleEntry.Next(next) {
		ticks = append(ticks, ScheduledTick{Schedule: *schedule, At: next})
	}
	var workflowIDs []string
	for start := 0; start < len(ticks); start += ScheduleFireBatchSize {
		ids, err := s.enqueueScheduledWorkflows(ctx, ctx, EnqueueScheduledWorkflowsDBInput{
			Ticks: ticks[start:min(start+ScheduleFireBatchSize, len(ticks))],
		})
		if err != nil {
			return nil, fmt.Errorf("failed to enqueue backfill workflows: %w", err)
		}
		workflowIDs = append(workflowIDs, ids...)
	}
	return workflowIDs, nil
}

// TriggerSchedule immediately enqueues the named schedule's workflow at the
// current time, using the schedule's queue (or the internal queue by default)
// and preserving its workflow_class_name and context. Returns the workflow ID and
// the shard key it runs under, the schedule's ("" unsharded).
func (s *SysDB) TriggerSchedule(ctx context.Context, scheduleName string) (string, string, error) {
	if scheduleName == "" {
		return "", "", errors.New("schedule_name is required")
	}
	if s.encodeScheduledInput == nil {
		return "", "", errors.New("scheduled input encoder is not configured")
	}

	// One ID for every attempt, so a retry after a commit whose reply was lost enqueues nothing new.
	now := time.Now()
	workflowID := fmt.Sprintf("sched-%s-trigger-%s", scheduleName, now.Format(time.RFC3339Nano))
	shardKey, err := RetryWithResult(ctx, func() (string, error) {
		return s.triggerScheduleAs(ctx, scheduleName, workflowID, now)
	}, WithRetrierLogger(s.logger))
	if err != nil {
		return "", "", err
	}
	return workflowID, shardKey, nil
}

func (s *SysDB) triggerScheduleAs(ctx context.Context, scheduleName, workflowID string, now time.Time) (string, error) {
	tx, err := s.pool.BeginTx(ctx, TxOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// A sharded database keeps the schedule under the global key, which the insert's
	// transaction, under the schedule's own key, cannot span: read it on its own.
	readTx := tx
	if s.sharded {
		readTx = nil
	}
	schedule, err := s.GetSchedule(ctx, GetScheduleDBInput{ScheduleName: scheduleName, Tx: readTx})
	if err != nil {
		return "", err
	}
	if schedule == nil {
		return "", fmt.Errorf("schedule not found: %s", scheduleName)
	}

	queueName := schedule.QueueName
	if queueName == "" {
		queueName = models.InternalQueueName
	}

	encodedInput, serName, err := s.encodeScheduledInput(ctx, schedule.WorkflowName, schedule.ObjectName, now, schedule.Context)
	if err != nil {
		return "", fmt.Errorf("failed to encode scheduled workflow input: %w", err)
	}

	// The schedule's owner routes its runs, whoever fires them; an unclaimed
	// one falls back to the firing handle.
	scheduleOwner := schedule.ApplicationName
	if scheduleOwner == "" {
		scheduleOwner = s.appName
	}

	// Triggered scheduled workflows run against the owner's latest registered
	// version. If lookup fails (e.g. no versions registered yet) leave it unset.
	var triggerAppVersion string
	triggerLatest, err := RetryWithResult(ctx, func() (*VersionInfo, error) {
		return s.GetLatestApplicationVersion(ctx, nil, scheduleOwner)
	}, WithRetrierLogger(s.logger))
	if err != nil {
		s.logger.Error("failed to fetch latest application version for schedule trigger", "schedule", scheduleName, "error", err)
	} else if triggerLatest != nil {
		triggerAppVersion = triggerLatest.Name
	}

	status := models.WorkflowStatus{
		ID:                 workflowID,
		Status:             models.WorkflowStatusEnqueued,
		Name:               schedule.WorkflowName,
		ClassName:          schedule.WorkflowClassName,
		QueueName:          queueName,
		Input:              encodedInput,
		Serialization:      serName,
		ApplicationVersion: triggerAppVersion,
		ScheduleName:       scheduleName,
		ApplicationName:    scheduleOwner,
		ShardKey:           schedule.ShardKey,
		ObjectName:         schedule.ObjectName,
		ObjectID:           schedule.ObjectID,
		QueuePartitionKey:  schedule.QueuePartitionKey,
	}

	if _, err := s.InsertWorkflowStatus(ctx, InsertWorkflowStatusDBInput{Status: status, Tx: tx}); err != nil {
		return "", fmt.Errorf("failed to enqueue triggered workflow: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("failed to commit transaction: %w", err)
	}

	return schedule.ShardKey, nil
}

/*******************************/
/******* APPLICATION VERSIONS **/
/*******************************/

// VersionInfo describes a registered application version.
type VersionInfo struct {
	ID              string `json:"version_id"`
	Name            string `json:"version_name"`
	Timestamp       int64  `json:"version_timestamp"` // epoch milliseconds
	CreatedAt       int64  `json:"created_at"`        // epoch milliseconds
	ApplicationName string `json:"application_name,omitempty"`
}

func (s *SysDB) versionOwner(ctx context.Context, q Querier, versionName string, owner *string) (*string, error) {
	return s.resolveRowOwner(ctx, q, "application_versions", "version_name", versionName, owner, "Application version")
}

func (s *SysDB) CreateApplicationVersion(ctx context.Context, versionName string, owner *string) error {
	schemaPrefix := s.dialect.SchemaPrefix(s.schema)

	tx, err := s.pool.BeginTx(ctx, TxOptions{})
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Claim a pre-upgrade row in place, so the version is not recreated or retimed.
	global := s.globalKey()
	claimArgs := []any{versionName, owner}
	claimQuery := s.RenderSQL(`UPDATE %sapplication_versions SET application_name = $2 WHERE version_name = $1 AND application_name IS NULL`+andKey(global, &claimArgs), schemaPrefix)
	res, err := tx.Exec(ctx, s.dialect.RewriteQuery(claimQuery), claimArgs...)
	if err != nil {
		return fmt.Errorf("failed to claim application version: %w", err)
	}
	claimed, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to read rows affected for application version %s: %w", versionName, err)
	}
	if claimed == 0 {
		// The version genuinely didn't exist, so let's try to create it and claim it for ``owner` application.
		// But on conflict, do nothing, as a competing application could be attempting to claim that version name.
		insertArgs := []any{uuid.New().String(), versionName, owner}
		insertQuery := s.RenderSQL(`
			INSERT INTO %sapplication_versions (`+keyColumn(global)+`version_id, version_name, version_timestamp, created_at, application_name)
			VALUES (`+keyValue(global, &insertArgs)+`$1, $2, %s, %s, $3)
			ON CONFLICT DO NOTHING
		`, schemaPrefix, s.dialect.NowMsSQL(), s.dialect.NowMsSQL())
		if _, err := tx.Exec(ctx, s.dialect.RewriteQuery(insertQuery), insertArgs...); err != nil {
			return fmt.Errorf("failed to create application version: %w", err)
		}
	}

	// Read back, since the writes above are silent about why they declined to claim, if they did.
	if _, err := s.versionOwner(ctx, tx, versionName, owner); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *SysDB) UpdateApplicationVersionTimestamp(ctx context.Context, versionName string, newTimestamp int64, owner *string) error {
	schemaPrefix := s.dialect.SchemaPrefix(s.schema)

	tx, err := s.pool.BeginTx(ctx, TxOptions{})
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	resolved, err := s.versionOwner(ctx, tx, versionName, owner)
	if err != nil {
		return err
	}

	query := s.RenderSQL(`
		UPDATE %sapplication_versions
		SET version_timestamp = $1, application_name = $3
		WHERE version_name = $2 AND `, schemaPrefix)
	args := []any{newTimestamp, versionName, resolved}
	if resolved != nil {
		query += "(application_name = $4 OR application_name IS NULL)"
		args = append(args, *resolved)
	} else { // This happens when the calling context has no application name (e.g., client context). Leave the row unclaimed.
		query += "application_name IS NULL"
	}
	query += andKey(s.globalKey(), &args)
	if _, err := tx.Exec(ctx, s.dialect.RewriteQuery(query), args...); err != nil {
		return fmt.Errorf("failed to update application version timestamp: %w", err)
	}
	return tx.Commit(ctx)
}

// ListApplicationVersions returns versions registered by this context's
// application plus unclaimed ones; an application-less context lists every one.
func (s *SysDB) ListApplicationVersions(ctx context.Context) ([]VersionInfo, error) {
	query := s.RenderSQL(`
		SELECT version_id, version_name, version_timestamp, created_at, application_name
		FROM %sapplication_versions WHERE TRUE
	`, s.dialect.SchemaPrefix(s.schema))
	var args []any
	query += andKey(s.globalKey(), &args)
	if s.appName != "" {
		args = append(args, s.appName)
		query += " AND " + nameFilterSQL("application_name", len(args))
	}
	query += " ORDER BY version_timestamp DESC"
	rows, err := s.pool.Query(ctx, s.dialect.RewriteQuery(query), args...)
	if err != nil {
		return nil, fmt.Errorf("failed to list application versions: %w", err)
	}
	defer rows.Close()

	var versions []VersionInfo
	for rows.Next() {
		var v VersionInfo
		var applicationName *string
		if err := rows.Scan(&v.ID, &v.Name, &v.Timestamp, &v.CreatedAt, &applicationName); err != nil {
			return nil, fmt.Errorf("failed to scan application version: %w", err)
		}
		if applicationName != nil {
			v.ApplicationName = *applicationName
		}
		versions = append(versions, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read application versions: %w", err)
	}
	return versions, nil
}

// latestApplicationVersionQuery selects the newest version owner can see: its
// own plus unclaimed ones, or every application's when owner is empty.
func (s *SysDB) latestApplicationVersionQuery(owner string) (string, []any) {
	const columns = "version_id, version_name, version_timestamp, created_at, application_name"
	table := s.dialect.SchemaPrefix(s.schema) + "application_versions"
	if owner == "" {
		if s.sharded {
			return s.RenderSQL("SELECT %s FROM %s WHERE shard_key = $1 ORDER BY version_timestamp DESC LIMIT 1", columns, table), []any{GlobalShardKey}
		}
		return s.RenderSQL("SELECT %s FROM %s ORDER BY version_timestamp DESC LIMIT 1", columns, table), nil
	}
	args := []any{owner}
	globalClause := andKey(s.globalKey(), &args)
	// Probe stamped/unclaimed rows in two select statements and unionize them.
	// That way both select can use the compositive index on application name and version timestamp.
	// The order by must also start with the application name so that is IS NULL filter takes the index too.
	probe := func(alias, filter string) string {
		return fmt.Sprintf("SELECT %s FROM (SELECT %s FROM %s WHERE %s%s ORDER BY application_name, version_timestamp DESC LIMIT 1) AS %s",
			columns, columns, table, filter, globalClause, alias)
	}
	query := probe("owned", "application_name = $1") + " UNION ALL " + probe("unclaimed", "application_name IS NULL") +
		" ORDER BY version_timestamp DESC LIMIT 1"
	return s.dialect.RewriteQuery(query), args
}

// GetLatestApplicationVersion returns the latest version registered by an
// application, plus unclaimed ones. applicationName defaults to this context's.
// An application-less context with no explicit name matches every application.
func (s *SysDB) GetLatestApplicationVersion(ctx context.Context, tx Tx, applicationName string) (*VersionInfo, error) {
	owner := applicationName
	if owner == "" {
		owner = s.appName
	}
	query, args := s.latestApplicationVersionQuery(owner)
	var q Querier = s.pool
	if tx != nil {
		q = tx
	}
	var v VersionInfo
	var rowOwner *string
	err := q.QueryRow(ctx, query, args...).Scan(&v.ID, &v.Name, &v.Timestamp, &v.CreatedAt, &rowOwner)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, models.NewNoApplicationVersionsError()
		}
		return nil, fmt.Errorf("failed to get latest application version: %w", err)
	}
	if rowOwner != nil {
		v.ApplicationName = *rowOwner
	}
	return &v, nil
}

/*******************************/
/**** APPLICATION RENAME *******/
/*******************************/

// Workflows and steps re-owned per transaction by a rename.
const DefaultRenameBatchSize = 10_000

// ApplicationRowCounts reports the rows a rename moved, by table.
type ApplicationRowCounts struct {
	Queues      int64 `json:"queues"`
	Schedules   int64 `json:"schedules"`
	Versions    int64 `json:"versions"`
	Workflows   int64 `json:"workflows"`
	Steps       int64 `json:"steps"`
	ObjectState int64 `json:"object_state"`
}

type RenameApplicationDBInput struct {
	OldName            string // Previous owner; empty moves only the unclaimed rows.
	NewName            string
	BatchSize          int // Terminal workflows and steps re-owned per transaction.
	AdoptUnclaimedRows bool
}

// renameSourceSQL matches the rows a rename moves: an application's own, unclaimed
// ones, or both. Unclaimed rows are not implied and move only when asked.
// Callers validate that at least one source is named.
func renameSourceSQL(oldName string, adoptUnclaimedRows bool, args *[]any) string {
	var clauses []string
	if oldName != "" {
		*args = append(*args, oldName)
		clauses = append(clauses, fmt.Sprintf("application_name = $%d", len(*args)))
	}
	if adoptUnclaimedRows {
		clauses = append(clauses, "application_name IS NULL")
	}
	return "(" + strings.Join(clauses, " OR ") + ")"
}

// renameRowsInBatches re-owns a table's rows in half-open key ranges, so a long
// history neither moves in one transaction nor rescans what it already moved; a
// re-run resumes.
func (s *SysDB) renameRowsInBatches(ctx context.Context, table, keyColumn string, input RenameApplicationDBInput) (int64, error) {
	schemaPrefix := s.dialect.SchemaPrefix(s.schema)
	var total int64
	// Ranges, not LIMIT: a LIMIT repages every row already moved, and an IN list
	// of keys plans as a whole-table hash join.
	var watermark *string
	for {
		moved, upper, err := func() (int64, *string, error) {
			tx, err := s.pool.BeginTx(ctx, TxOptions{})
			if err != nil {
				return 0, nil, fmt.Errorf("failed to begin transaction: %w", err)
			}
			defer tx.Rollback(ctx)

			args := []any{}
			predicate := renameSourceSQL(input.OldName, input.AdoptUnclaimedRows, &args)
			scope := predicate
			if watermark != nil {
				args = append(args, *watermark)
				scope = fmt.Sprintf("%s AND %s > $%d", predicate, keyColumn, len(args))
			}
			// The batch-size-th matching key bounds this range; distinct, so a
			// key's rows are never split across batches.
			args = append(args, input.BatchSize-1)
			query := s.RenderSQL(`SELECT DISTINCT `+keyColumn+` FROM %s`+table+
				` WHERE `+scope+` ORDER BY `+keyColumn+fmt.Sprintf(` LIMIT 1 OFFSET $%d`, len(args)), schemaPrefix)
			var upper *string
			if err := tx.QueryRow(ctx, s.dialect.RewriteQuery(query), args...).Scan(&upper); err != nil && !errors.Is(err, ErrNoRows) {
				return 0, nil, fmt.Errorf("failed to bound a %s rename batch: %w", table, err)
			}

			updateArgs := []any{input.NewName}
			// The final batch drops the watermark, so rows that appeared below it still move.
			batch := renameSourceSQL(input.OldName, input.AdoptUnclaimedRows, &updateArgs)
			if upper != nil {
				if watermark != nil {
					updateArgs = append(updateArgs, *watermark)
					batch = fmt.Sprintf("%s AND %s > $%d", batch, keyColumn, len(updateArgs))
				}
				updateArgs = append(updateArgs, *upper)
				batch = fmt.Sprintf("%s AND %s <= $%d", batch, keyColumn, len(updateArgs))
			}
			updateQuery := s.RenderSQL(`UPDATE %s`+table+` SET application_name = $1 WHERE `+batch, schemaPrefix)
			tag, err := tx.Exec(ctx, s.dialect.RewriteQuery(updateQuery), updateArgs...)
			if err != nil {
				return 0, nil, fmt.Errorf("failed to re-own %s rows: %w", table, err)
			}
			moved, err := tag.RowsAffected()
			if err != nil {
				return 0, nil, fmt.Errorf("failed to count re-owned %s rows: %w", table, err)
			}
			if err := tx.Commit(ctx); err != nil {
				return 0, nil, fmt.Errorf("failed to commit a %s rename batch: %w", table, err)
			}
			return moved, upper, nil
		}()
		if err != nil {
			return total, err
		}
		total += moved
		// Fewer than a full batch remained, so that update took the rest.
		if upper == nil {
			return total, nil
		}
		watermark = upper
	}
}

// RenameApplication gives NewName ownership of the rows OldName holds, of the
// unclaimed rows, or of both. The renamed application must be stopped, or its
// dequeues race this. Callers validate the input.
func (s *SysDB) RenameApplication(ctx context.Context, input RenameApplicationDBInput) (ApplicationRowCounts, error) {
	if s.sharded {
		return ApplicationRowCounts{}, unsupportedWhenSharded("Renaming an application")
	}
	var counts ApplicationRowCounts
	schemaPrefix := s.dialect.SchemaPrefix(s.schema)

	tx, err := s.pool.BeginTx(ctx, TxOptions{})
	if err != nil {
		return counts, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	move := func(table string) (int64, error) {
		args := []any{input.NewName}
		predicate := renameSourceSQL(input.OldName, input.AdoptUnclaimedRows, &args)
		query := s.RenderSQL(`UPDATE %s`+table+` SET application_name = $1 WHERE `+predicate, schemaPrefix)
		tag, err := tx.Exec(ctx, s.dialect.RewriteQuery(query), args...)
		if err != nil {
			return 0, fmt.Errorf("failed to re-own %s rows: %w", table, err)
		}
		moved, err := tag.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("failed to count re-owned %s rows: %w", table, err)
		}
		return moved, nil
	}

	if counts.Queues, err = move("queues"); err != nil {
		return counts, err
	}
	if counts.Schedules, err = move("workflow_schedules"); err != nil {
		return counts, err
	}
	if counts.Versions, err = move("application_versions"); err != nil {
		return counts, err
	}

	// Rows a rename must move atomically with the versions above: a half-owned
	// application dequeues work whose version row it can no longer see.
	args := []any{input.NewName}
	predicate := renameSourceSQL(input.OldName, input.AdoptUnclaimedRows, &args)
	statusClause := fmt.Sprintf(" AND status IN ($%d, $%d, $%d, $%d)", len(args)+1, len(args)+2, len(args)+3, len(args)+4)
	args = append(args, models.WorkflowStatusPending, models.WorkflowStatusEnqueued, models.WorkflowStatusDelayed, models.WorkflowStatusSuspended)
	query := s.RenderSQL(`UPDATE %sworkflow_status SET application_name = $1 WHERE `+predicate+statusClause, schemaPrefix)
	tag, err := tx.Exec(ctx, s.dialect.RewriteQuery(query), args...)
	if err != nil {
		return counts, fmt.Errorf("failed to re-own in-flight workflow rows: %w", err)
	}
	inFlight, err := tag.RowsAffected()
	if err != nil {
		return counts, fmt.Errorf("failed to count re-owned in-flight workflow rows: %w", err)
	}

	// Object state is never unclaimed: every application that writes it has a name.
	if input.OldName != "" {
		query := s.RenderSQL(`UPDATE %sdurable_object_state SET application_name = $1 WHERE application_name = $2`, schemaPrefix)
		tag, err := tx.Exec(ctx, query, input.NewName, input.OldName)
		if err != nil {
			return counts, fmt.Errorf("failed to re-own object state rows: %w", err)
		}
		if counts.ObjectState, err = tag.RowsAffected(); err != nil {
			return counts, fmt.Errorf("failed to count re-owned object state rows: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return counts, fmt.Errorf("failed to commit the rename transaction: %w", err)
	}

	terminal, err := s.renameRowsInBatches(ctx, "workflow_status", "workflow_uuid", input)
	if err != nil {
		return counts, err
	}
	counts.Workflows = inFlight + terminal
	if counts.Steps, err = s.renameRowsInBatches(ctx, "operation_outputs", "workflow_uuid", input); err != nil {
		return counts, err
	}
	return counts, nil
}

/*******************************/
/******* UTILS ********/
/*******************************/

func IsCockroachDB(conn *pgx.Conn) bool {
	return conn.PgConn().ParameterStatus("crdb_version") != ""
}

// DropDatabaseIfExists drops a database in a way that works with both PostgreSQL and CockroachDB.
// For CockroachDB, it terminates active connections first, then drops the database.
// For PostgreSQL, it uses the WITH (FORCE) syntax.
func DropDatabaseIfExists(ctx context.Context, conn *pgx.Conn, dbName string) error {
	crdb := IsCockroachDB(conn)

	sanitizedDBName := pgx.Identifier{dbName}.Sanitize()

	var err error
	if crdb {
		// In CockroachDB, we can't force drop, so we terminate connections manually
		// Try to terminate connections to the target database
		terminateQuery := `
			SELECT pg_terminate_backend(pid)
			FROM pg_stat_activity
			WHERE datname = $1 AND pid != pg_backend_pid()`
		_, _ = conn.Exec(ctx, terminateQuery, dbName) // Ignore errors, proceed anyway

		dropSQL := fmt.Sprintf("DROP DATABASE IF EXISTS %s", sanitizedDBName)
		_, err = conn.Exec(ctx, dropSQL)
		if err != nil {
			return fmt.Errorf("failed to drop database %s: %w", dbName, err)
		}
	} else {
		// For PostgreSQL, use WITH (FORCE) to drop even with active connections
		dropSQL := fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", sanitizedDBName)
		_, err = conn.Exec(ctx, dropSQL)
		if err != nil {
			return fmt.Errorf("failed to drop database %s: %w", dbName, err)
		}
	}

	return nil
}

func (s *SysDB) ResetSystemDB(ctx context.Context) error {
	if s.sharded {
		return errors.New("resetting a sharded system database is not supported: drop or empty its schema through the router instead")
	}
	// Get the current database configuration from the pool
	config := PgxPool(s.pool).Config()
	if config == nil || config.ConnConfig == nil {
		return fmt.Errorf("failed to get pool configuration")
	}

	// Extract the database name before closing the pool
	dbName := config.ConnConfig.Database
	if dbName == "" {
		return fmt.Errorf("database name not found in pool configuration")
	}

	// Close the current pool before dropping the database
	s.pool.Close()

	// Create a new connection configuration pointing to the postgres database
	postgresConfig := config.ConnConfig.Copy()
	postgresConfig.Database = "postgres"

	// Connect to the postgres database
	conn, err := pgx.ConnectConfig(ctx, postgresConfig)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	// Drop the database using the helper function
	err = DropDatabaseIfExists(ctx, conn, dbName)
	if err != nil {
		return err
	}

	return nil
}

type queryBuilder struct {
	setClauses   []string
	whereClauses []string
	args         []any
	argCounter   int
	dialect      Dialect
}

func newQueryBuilder(dialect Dialect) *queryBuilder {
	return &queryBuilder{
		setClauses:   make([]string, 0),
		whereClauses: make([]string, 0),
		args:         make([]any, 0),
		argCounter:   0,
		dialect:      dialect,
	}
}

func (qb *queryBuilder) addSet(column string, value any) {
	qb.argCounter++
	qb.setClauses = append(qb.setClauses, fmt.Sprintf("%s=$%d", column, qb.argCounter))
	qb.args = append(qb.args, value)
}

func (qb *queryBuilder) addSetRaw(clause string) {
	qb.setClauses = append(qb.setClauses, clause)
}

func (qb *queryBuilder) addWhere(column string, value any) {
	qb.argCounter++
	qb.whereClauses = append(qb.whereClauses, fmt.Sprintf("%s=$%d", column, qb.argCounter))
	qb.args = append(qb.args, value)
}

func (qb *queryBuilder) addWhereIsNotNull(column string) {
	qb.whereClauses = append(qb.whereClauses, fmt.Sprintf("%s IS NOT NULL", column))
}

func (qb *queryBuilder) addWhereIsNull(column string) {
	qb.whereClauses = append(qb.whereClauses, fmt.Sprintf("%s IS NULL", column))
}

func (qb *queryBuilder) addWhereLike(column string, value any) {
	qb.argCounter++
	qb.whereClauses = append(qb.whereClauses, fmt.Sprintf("%s LIKE $%d", column, qb.argCounter))
	qb.args = append(qb.args, value)
}

// Manually expand array parameters for databases that don't support them
func (qb *queryBuilder) addWhereAny(column string, values any) {
	if qb.dialect != nil && !qb.dialect.SupportsArrayParameters() {
		v := reflect.ValueOf(values)
		if v.Kind() == reflect.Slice {
			placeholders := make([]string, v.Len())
			for i := 0; i < v.Len(); i++ {
				qb.argCounter++
				placeholders[i] = fmt.Sprintf("$%d", qb.argCounter)
				// Unwrap named primitive types to their underlying kind so
				// database/sql's positional binding accepts them.
				item := v.Index(i)
				var bound any
				switch item.Kind() {
				case reflect.String:
					bound = item.String()
				case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
					bound = item.Int()
				case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
					bound = item.Uint()
				case reflect.Float32, reflect.Float64:
					bound = item.Float()
				case reflect.Bool:
					bound = item.Bool()
				default:
					bound = item.Interface()
				}
				qb.args = append(qb.args, bound)
			}
			qb.whereClauses = append(qb.whereClauses, fmt.Sprintf("%s IN (%s)", column, strings.Join(placeholders, ", ")))
			return
		}
	}
	qb.argCounter++
	qb.whereClauses = append(qb.whereClauses, fmt.Sprintf("%s = ANY($%d)", column, qb.argCounter))
	qb.args = append(qb.args, values)
}

// toStrings converts a slice of a named string type to []string, which pgx
// can encode without knowing the parameter type (QueryExecModeExec).
func toStrings[T ~string](in []T) []string {
	out := make([]string, len(in))
	for i, v := range in {
		out[i] = string(v)
	}
	return out
}

// addWhereKeyedIDs matches workflows by ID under the shard key each ID is addressed
// by; IDs under "" match under every key. One key yields a statement a router can route.
func (qb *queryBuilder) addWhereKeyedIDs(groups map[string][]string) {
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	ors := make([]string, 0, len(keys))
	for _, key := range keys {
		qb.argCounter++
		idClause := fmt.Sprintf("workflow_uuid = ANY($%d)", qb.argCounter)
		qb.args = append(qb.args, groups[key])
		if key == "" {
			ors = append(ors, idClause)
			continue
		}
		qb.argCounter++
		ors = append(ors, fmt.Sprintf("shard_key = $%d AND %s", qb.argCounter, idClause))
		qb.args = append(qb.args, key)
	}
	if len(ors) == 1 {
		qb.whereClauses = append(qb.whereClauses, ors[0])
		return
	}
	for i := range ors {
		ors[i] = "(" + ors[i] + ")"
	}
	qb.whereClauses = append(qb.whereClauses, "("+strings.Join(ors, " OR ")+")")
}

// addWhereClaimedBy matches rows owned by names plus unclaimed ones; empty
// names adds no clause.
func (qb *queryBuilder) addWhereClaimedBy(column string, names []string) {
	if len(names) == 0 {
		return
	}
	if qb.dialect != nil && !qb.dialect.SupportsArrayParameters() {
		placeholders := make([]string, len(names))
		for i, name := range names {
			qb.argCounter++
			placeholders[i] = fmt.Sprintf("$%d", qb.argCounter)
			qb.args = append(qb.args, name)
		}
		qb.whereClauses = append(qb.whereClauses, fmt.Sprintf("(%s IN (%s) OR %s IS NULL)", column, strings.Join(placeholders, ", "), column))
		return
	}
	qb.argCounter++
	qb.whereClauses = append(qb.whereClauses, fmt.Sprintf("(%s = ANY($%d) OR %s IS NULL)", column, qb.argCounter, column))
	qb.args = append(qb.args, names)
}

// addWherePrefixAny adds a disjunction of literal prefix matches.
func (qb *queryBuilder) addWherePrefixAny(column string, prefixes []string) {
	if len(prefixes) == 0 {
		return
	}
	ors := make([]string, len(prefixes))
	for i, p := range prefixes {
		qb.argCounter++
		ors[i] = dialectPrefixClause(qb.dialect, column, fmt.Sprintf("$%d", qb.argCounter))
		qb.args = append(qb.args, dialectPrefixPattern(qb.dialect, p))
	}
	qb.whereClauses = append(qb.whereClauses, "("+strings.Join(ors, " OR ")+")")
}

func (qb *queryBuilder) addWhereGreaterEqual(column string, value any) {
	qb.argCounter++
	qb.whereClauses = append(qb.whereClauses, fmt.Sprintf("%s >= $%d", column, qb.argCounter))
	qb.args = append(qb.args, value)
}

func (qb *queryBuilder) addWhereLessEqual(column string, value any) {
	qb.argCounter++
	qb.whereClauses = append(qb.whereClauses, fmt.Sprintf("%s <= $%d", column, qb.argCounter))
	qb.args = append(qb.args, value)
}

// MaskPassword replaces the password in a database URL with asterisks
func MaskPassword(dbURL string) (string, error) {
	parsedURL, err := url.Parse(dbURL)
	if err == nil && parsedURL.Scheme != "" {
		parsedURL.RawQuery = maskPasswordInQuery(parsedURL.RawQuery)

		// Check if there is user info with a password
		if parsedURL.User != nil {
			username := parsedURL.User.Username()
			_, hasPassword := parsedURL.User.Password()
			if hasPassword {
				// Manually construct the URL with masked password to avoid encoding
				maskedURL := parsedURL.Scheme + "://" + username + ":***@" + parsedURL.Host + parsedURL.Path
				if parsedURL.RawQuery != "" {
					maskedURL += "?" + parsedURL.RawQuery
				}
				if parsedURL.Fragment != "" {
					maskedURL += "#" + parsedURL.Fragment
				}
				return maskedURL, nil
			}
		}

		return parsedURL.String(), nil
	}

	// If URL parsing failed or no scheme, try key-value format (libpq connection string)
	return maskPasswordInKeyValueFormat(dbURL), nil
}

// maskPasswordInQuery masks the password and sslpassword URL query parameters,
// leaving the other parameters and their order untouched
func maskPasswordInQuery(rawQuery string) string {
	params := strings.Split(rawQuery, "&")
	for i, param := range params {
		key, _, hasValue := strings.Cut(param, "=")
		name, err := url.QueryUnescape(key)
		if hasValue && err == nil && (strings.EqualFold(name, "password") || strings.EqualFold(name, "sslpassword")) {
			params[i] = key + "=***"
		}
	}
	return strings.Join(params, "&")
}

// maskPasswordInKeyValueFormat masks password in libpq-style key-value connection strings
// Format: "user=foo password=bar database=db host=localhost"
// Supports all spacing variations: password=value, password =value, password= value, password = value
func maskPasswordInKeyValueFormat(connStr string) string {
	// Match password=value (case insensitive, handles spaces around =)
	// Pattern matches: password (case insensitive), optional spaces, =, optional spaces, then the value:
	// either single-quoted (may contain spaces) or unquoted up to the next space.
	// A backslash escapes the following character in both forms, a newline included.
	re := regexp.MustCompile(`(?is)password\s*=\s*(?:'(?:[^'\\]|\\.)*'?|(?:[^\s\\]|\\.?)+)`)
	return re.ReplaceAllString(connStr, "password=***")
}

/*******************************/
/******* RETRIER ********/
/*******************************/

// retryConfig holds the configuration for a retry operation
type retryConfig struct {
	maxRetries          int // -1 for infinite retries
	baseDelay           time.Duration
	maxDelay            time.Duration
	backoffFactor       float64
	jitterMin           float64
	jitterMax           float64
	retryConditionChain []func(error, *slog.Logger) bool
	logger              *slog.Logger
}

// RetryOption is a functional option for configuring retry behavior
type RetryOption func(*retryConfig)

// WithRetrierLogger sets the logger for the retrier
func WithRetrierLogger(logger *slog.Logger) RetryOption {
	return func(c *retryConfig) {
		c.logger = logger
	}
}

// WithRetryCondition appends the given condition functions to the retry condition chain.
// An error is retryable if any function in the chain returns true.
func WithRetryCondition(fns ...func(error, *slog.Logger) bool) RetryOption {
	return func(c *retryConfig) {
		c.retryConditionChain = append(c.retryConditionChain, fns...)
	}
}

type retryDialectKey struct{}

// WithRetryDialect scopes transient error classification to one database.
// A nil dialect restores the default classifiers.
func WithRetryDialect(ctx context.Context, d Dialect) context.Context {
	return context.WithValue(ctx, retryDialectKey{}, d)
}

// Retry retries transient errors and any conditions supplied by the caller.
func Retry(ctx context.Context, fn func() error, options ...RetryOption) error {
	config := &retryConfig{
		maxRetries:    -1,
		baseDelay:     100 * time.Millisecond,
		maxDelay:      30 * time.Second,
		backoffFactor: 2.0,
		jitterMin:     0.95,
		jitterMax:     1.05,
		retryConditionChain: []func(error, *slog.Logger) bool{
			PostgresDialect{}.IsRetryable,
			SqliteDialect{}.IsRetryable,
		},
	}

	if d, ok := ctx.Value(retryDialectKey{}).(Dialect); ok {
		config.retryConditionChain = []func(error, *slog.Logger) bool{d.IsRetryable}
	}

	// Apply options
	for _, opt := range options {
		opt(config)
	}

	sched := BackoffSchedule{
		Base:      config.baseDelay,
		Max:       config.maxDelay,
		Factor:    config.backoffFactor,
		JitterMin: config.jitterMin,
		JitterMax: config.jitterMax,
	}

	// decide: retryable if any chain condition matches, until the (optional)
	// maxRetries budget is spent. runs is the number of completed runs, so
	// runs > maxRetries means the last allowed run has just failed.
	decide := func(err error, runs int) (bool, error) {
		retryable := false
		for _, cond := range config.retryConditionChain {
			if cond(err, config.logger) {
				retryable = true
				break
			}
		}
		if !retryable {
			if config.logger != nil {
				config.logger.Debug("Non-retryable error encountered", "error", err)
			}
			return false, err
		}
		if config.maxRetries >= 0 && runs > config.maxRetries {
			return false, err
		}
		return true, nil
	}

	onRetry := func(err error, runs int, delay time.Duration) {
		if config.logger != nil {
			config.logger.Debug("Retrying operation",
				"attempt", runs,
				"max_retries", config.maxRetries,
				"delay", delay,
				"error", err)
		}
	}

	onCancel := func() error {
		if config.logger != nil {
			config.logger.Debug("Retry operation cancelled", "error", ctx.Err(), "cause", context.Cause(ctx))
		}
		// Coded error rather than a bare ctx.Err(), so we can store the cause and restore it after a DB roundtrip
		return ContextInterruptionError(ctx, "", "retried operation interrupted")
	}

	return RetryLoop(ctx, sched, fn, decide, onRetry, onCancel)
}

// RetryWithResult executes a function that returns a value with retry logic
// It uses the non-generic retry function under the hood
func RetryWithResult[T any](ctx context.Context, fn func() (T, error), options ...RetryOption) (T, error) {
	var result T

	wrappedFn := func() error {
		var err error
		result, err = fn()
		return err
	}

	// Return retry's error directly: it is the final fn() error, or ctx.Err()
	// when the context is cancelled during a backoff wait.
	return result, Retry(ctx, wrappedFn, options...)
}
