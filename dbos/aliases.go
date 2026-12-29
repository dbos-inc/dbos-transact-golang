package dbos

import (
	"database/sql"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
)

// This file re-exports types defined in internal packages as part of the
// public dbos API. Aliases are identical types to the compiler; no conversion
// is ever needed.

type (
	// WorkflowStatus is a snapshot of a workflow execution: identity, current
	// state, timing, input/output, and queue placement. Returned by
	// ListWorkflows and by WorkflowHandle.GetStatus.
	WorkflowStatus = models.WorkflowStatus

	// WorkflowStatusType represents the current execution state of a workflow.
	WorkflowStatusType = models.WorkflowStatusType

	// WorkflowSchedule describes a database-backed schedule: its cron
	// expression, target workflow, activation status, and the user-defined
	// context attached to it. Returned by GetSchedule and ListSchedules.
	WorkflowSchedule = models.WorkflowSchedule

	// ScheduleStatus is the activation state of a schedule.
	ScheduleStatus = models.ScheduleStatus

	// ScheduledWorkflowInput is the input type that DB-backed scheduled
	// workflow functions must accept. ScheduledTime is the cron tick time;
	// Context carries the user-defined value attached to the schedule as raw
	// JSON (nil if none) — decode it with DecodeScheduleContext.
	ScheduledWorkflowInput = models.ScheduledWorkflowInput

	// StepInfo describes one recorded step of a workflow execution, as
	// returned by GetWorkflowSteps.
	StepInfo = models.StepInfo

	// RateLimiter configures rate limiting for workflow queue execution: at
	// most Limit workflows start within each Period.
	RateLimiter = models.RateLimiter

	// QueueConfig is a queue's persisted configuration: the columns of the queues table.
	QueueConfig = models.QueueConfig
)

const (
	WorkflowStatusPending                     = models.WorkflowStatusPending                     // Workflow is running or ready to run
	WorkflowStatusEnqueued                    = models.WorkflowStatusEnqueued                    // Workflow is queued and waiting for execution
	WorkflowStatusDelayed                     = models.WorkflowStatusDelayed                     // Workflow is delayed and will transition to ENQUEUED after the delay expires
	WorkflowStatusSuspended                   = models.WorkflowStatusSuspended                   // Workflow is parked in the database by a suspended Recv or Sleep, until a Send or its timer re-enqueues it
	WorkflowStatusSuccess                     = models.WorkflowStatusSuccess                     // Workflow completed successfully
	WorkflowStatusError                       = models.WorkflowStatusError                       // Workflow completed with an error
	WorkflowStatusCancelled                   = models.WorkflowStatusCancelled                   // Workflow was cancelled (manually or due to timeout)
	WorkflowStatusMaxRecoveryAttemptsExceeded = models.WorkflowStatusMaxRecoveryAttemptsExceeded // Workflow exceeded maximum recovery attempts

	ScheduleStatusActive = models.ScheduleStatusActive // Schedule is active and fires on its cron expression
	ScheduleStatusPaused = models.ScheduleStatusPaused // Schedule is paused and does not fire
)

type (
	// DeduplicationPolicy controls how a colliding deduplication ID on the same queue is handled.
	DeduplicationPolicy = models.DeduplicationPolicy

	// WorkflowIDReusePolicy controls how starting a workflow with an ID that already exists is handled.
	WorkflowIDReusePolicy = models.WorkflowIDReusePolicy
)

const (
	// DeduplicationPolicyReject (default) rejects the enqueue with an error matching
	// ErrQueueDeduplicated (via errors.Is) if another workflow already holds the
	// deduplication ID on the queue.
	DeduplicationPolicyReject = models.DeduplicationPolicyReject
	// DeduplicationPolicyReturnExisting returns a handle to the existing workflow instead of an
	// error.
	DeduplicationPolicyReturnExisting = models.DeduplicationPolicyReturnExisting

	// WorkflowIDReusePolicyReturnExisting (default) returns a handle to the existing workflow.
	WorkflowIDReusePolicyReturnExisting = models.WorkflowIDReusePolicyReturnExisting
	// WorkflowIDReusePolicyReject rejects the start.
	WorkflowIDReusePolicyReject = models.WorkflowIDReusePolicyReject
)

type (
	// Error is the unified error type for all DBOS operations. It provides
	// structured error information with context-specific fields and error
	// codes for programmatic handling.
	Error = models.Error

	// ErrorCode classifies a DBOS Error for programmatic handling.
	ErrorCode = models.ErrorCode
)

const (
	ErrorCodeConflictingID              = models.ErrorCodeConflictingID              // Workflow ID conflicts or duplicate operations
	ErrorCodeInitialization             = models.ErrorCodeInitialization             // DBOS context initialization failures
	ErrorCodeNonExistentWorkflow        = models.ErrorCodeNonExistentWorkflow        // Referenced workflow does not exist
	ErrorCodeUnexpectedWorkflow         = models.ErrorCodeUnexpectedWorkflow         // Workflow ID previously used by a different workflow function, class name, config name, or durable object (non-deterministic reuse)
	ErrorCodeWorkflowCancelled          = models.ErrorCodeWorkflowCancelled          // Workflow was cancelled during execution
	ErrorCodeUnexpectedStep             = models.ErrorCodeUnexpectedStep             // Step function mismatch during recovery (non-deterministic workflow)
	ErrorCodeAwaitedWorkflowCancelled   = models.ErrorCodeAwaitedWorkflowCancelled   // A workflow being awaited was cancelled
	ErrorCodeConflictingRegistration    = models.ErrorCodeConflictingRegistration    // Attempting to register a workflow/queue that already exists
	ErrorCodeWorkflowUnexpectedType     = models.ErrorCodeWorkflowUnexpectedType     // Type mismatch in workflow input/output
	ErrorCodeWorkflowExecution          = models.ErrorCodeWorkflowExecution          // General workflow execution error
	ErrorCodeStepExecution              = models.ErrorCodeStepExecution              // General step execution error
	ErrorCodeDeadLetterQueue            = models.ErrorCodeDeadLetterQueue            // Workflow moved to dead letter queue after max retries
	ErrorCodeMaxStepRetriesExceeded     = models.ErrorCodeMaxStepRetriesExceeded     // Step exceeded maximum retry attempts
	ErrorCodeQueueDeduplicated          = models.ErrorCodeQueueDeduplicated          // Workflow was deduplicated in the queue
	ErrorCodePatchingNotEnabled         = models.ErrorCodePatchingNotEnabled         // Patching system is not enabled in the DBOS context configuration
	ErrorCodeTimeout                    = models.ErrorCodeTimeout                    // Operation timed out (e.g., recv timeout)
	ErrorCodeNoApplicationVersions      = models.ErrorCodeNoApplicationVersions      // No application versions are registered in the system database
	ErrorCodeQueueNotFound              = models.ErrorCodeQueueNotFound              // Referenced queue does not exist
	ErrorCodeScheduleNotFound           = models.ErrorCodeScheduleNotFound           // Referenced schedule does not exist
	ErrorCodeInvalidOption              = models.ErrorCodeInvalidOption              // Invalid or inconsistent options passed to a DBOS API
	ErrorCodeWorkflowPanic              = models.ErrorCodeWorkflowPanic              // Workflow function panicked; the panic was recovered and recorded as the workflow's error
	ErrorCodeStepNondeterminism         = models.ErrorCodeStepNondeterminism         // The execution recorded a step ID it had already recorded differently, or replayed a WaitFirst without its recorded winner (non-deterministic workflow)
	ErrorCodeWorkflowIDInUse            = models.ErrorCodeWorkflowIDInUse            // Workflow ID already exists and the reuse policy rejects it
	ErrorCodeWorkflowSuspended          = models.ErrorCodeWorkflowSuspended          // A suspending Recv, Sleep, GetResult or WaitFirst parked the workflow in the database; the workflow function must return this error
	ErrorCodeExternalStoreNotConfigured = models.ErrorCodeExternalStoreNotConfigured // No external store is configured, or a ref or option names a store that is not
	ErrorCodeExternalObjectMissing      = models.ErrorCodeExternalObjectMissing      // An external object's ref is valid but its object no longer exists
	ErrorCodeExternalObjectIntegrity    = models.ErrorCodeExternalObjectIntegrity    // An external object's stored bytes do not match its ref
	ErrorCodeExternalStoreFailed        = models.ErrorCodeExternalStoreFailed        // An external store call failed after the store's own retries
)

// The portable SQL surface DBOS writes through, one implementation per backend
// (pgx for Postgres/CockroachDB, database/sql for SQLite). Tx is the type a
// RunAsTransaction callback receives; the rest are what its queries return.
type (
	// Querier is the subset of SQL operations available on both a pool and a
	// transaction.
	Querier = sysdb.Querier

	// Tx is a transaction that can also execute queries. A RunAsTransaction
	// callback receives one, and PgxTx and SQLTx unwrap it. DBOS owns that
	// transaction: do not call Commit or Rollback on it.
	//
	// WithEnqueueTransaction and WithSendTransaction also accept a pgx.Tx or
	// *sql.Tx the caller began.
	Tx = sysdb.Tx

	// Pool is a connection pool that can begin transactions.
	Pool = sysdb.Pool

	// OwnedSQLTx is what SQLTx returns: the method set of *sql.Tx, with Commit
	// and Rollback returning an error.
	OwnedSQLTx = sysdb.OwnedSQLTx

	// TxOptions configures a new transaction.
	TxOptions = sysdb.TxOptions

	// IsoLevel is a portable isolation level. Dialects map it to their native
	// enum.
	IsoLevel = sysdb.IsoLevel

	// Result describes the effects of a write, mirroring database/sql.Result.
	Result = sysdb.Result

	// Rows is a cursor over a multi-row result set.
	Rows = sysdb.Rows

	// Row is a single-row result that has not yet been scanned. Scan returns
	// ErrNoRows if no row matched.
	Row = sysdb.Row

	// Dialect encapsulates per-backend SQL fragments and behaviours.
	Dialect = sysdb.Dialect

	// SystemDatabaseBackend supplies the SQL pool, dialect, and migrations for a
	// system database. Pass it to Config or ClientConfig. DBOS uses polling
	// and leaves the pool open after shutdown. Clients and contexts with
	// SkipMigrations set call VerifyMigrations instead of Migrate.
	SystemDatabaseBackend = sysdb.SystemDatabaseBackend

	// SQLiteDialect implements Dialect for SQLite. Import dbos/driver/sqlite for error classification.
	SQLiteDialect = sysdb.SqliteDialect

	// DequeueBudget describes which queue consumers share a concurrency or rate limit.
	DequeueBudget = sysdb.DequeueBudget

	// DialectName identifies the database backend. Stable string suitable for
	// logging.
	DialectName = sysdb.DialectName
)

const (
	IsoLevelDefault        = sysdb.IsoLevelDefault
	IsoLevelReadCommitted  = sysdb.IsoLevelReadCommitted
	IsoLevelRepeatableRead = sysdb.IsoLevelRepeatableRead
	IsoLevelSerializable   = sysdb.IsoLevelSerializable

	DequeueBudgetLocal          = sysdb.DequeueBudgetLocal          // No limit shared across workers
	DequeueBudgetShared         = sysdb.DequeueBudgetShared         // A shared limit within one queue or partition
	DequeueBudgetCrossPartition = sysdb.DequeueBudgetCrossPartition // A queue-wide limit across partitions

	DialectPostgres  = sysdb.DialectPostgres
	DialectCockroach = sysdb.DialectCockroach
	DialectSQLite    = sysdb.DialectSQLite
)

// PgxPool unwraps a Pool backed by pgx, returning nil for other backends.
func PgxPool(p Pool) *pgxpool.Pool { return sysdb.PgxPool(p) }

// NewSQLPool wraps db as a Pool. Closing the Pool closes db.
func NewSQLPool(db *sql.DB) Pool {
	if db == nil {
		return nil
	}
	return sysdb.NewSQLPool(db)
}

// SQLDB unwraps a Pool backed by database/sql, returning nil for other backends.
func SQLDB(p Pool) *sql.DB { return sysdb.SQLDB(p) }

// PgxTx unwraps a Tx backed by pgx, returning nil for other backends. In a
// RunAsTransaction callback it gives the pgx.Tx behind the Tx, for sqlc code,
// SendBatch and CopyFrom.
//
// DBOS owns the transaction: Commit and Rollback on it return an error. Do not
// use it after the callback returns, and close rows and batch results before
// returning.
func PgxTx(tx Tx) pgx.Tx { return sysdb.PgxTx(tx) }

// SQLTx unwraps a Tx backed by database/sql, returning nil for other backends.
// The rules of PgxTx apply.
func SQLTx(tx Tx) OwnedSQLTx { return sysdb.SQLTx(tx) }

type (
	// VersionInfo describes a registered application version.
	VersionInfo = sysdb.VersionInfo

	// WorkflowAggregateRow is a single row of GetWorkflowAggregates output.
	// Group maps each grouping column name (e.g. "status", "name",
	// "time_bucket") to its stringified value, with nil entries for grouping
	// columns that were NULL for that row. Unselected aggregates are nil
	// (serialized as null). MinCreatedAt is an epoch-ms timestamp; the latency
	// fields are in milliseconds.
	WorkflowAggregateRow = sysdb.WorkflowAggregateRow

	// StepAggregateRow is a single row of GetStepAggregates output. Group maps
	// each grouping column name (e.g. "function_name", "status",
	// "time_bucket") to its stringified value, with nil entries for grouping
	// columns that were NULL for that row. Unselected aggregates are nil
	// (serialized as null).
	StepAggregateRow = sysdb.StepAggregateRow
)

// ErrNoRows is returned by Row.Scan when no row matched.
var ErrNoRows = sysdb.ErrNoRows

type (
	// EnqueueOption is a functional option for configuring workflow enqueue parameters.
	EnqueueOption = models.EnqueueOption

	// ListWorkflowsOption is a functional option for ListWorkflows.
	ListWorkflowsOption = models.ListWorkflowsOption

	// ListSchedulesOption is a functional option for ListSchedules.
	ListSchedulesOption = models.ListSchedulesOption

	// GetWorkflowStepsOption is a functional option for GetWorkflowSteps.
	GetWorkflowStepsOption = models.GetWorkflowStepsOption

	// ResumeWorkflowOption is a functional option for ResumeWorkflow.
	ResumeWorkflowOption = models.ResumeWorkflowOption

	// CancelWorkflowOption is a functional option for CancelWorkflow.
	CancelWorkflowOption = models.CancelWorkflowOption

	// RewindWorkflowOption is a functional option for RewindWorkflow.
	RewindWorkflowOption = models.RewindWorkflowOption

	// ForkWorkflowInput is the input to ForkWorkflow. OriginalWorkflowID is
	// required; other fields are optional.
	ForkWorkflowInput = models.ForkWorkflowInput

	// SetWorkflowAttributesOption configures SetWorkflowAttributes.
	// WithMergeAttributes shallow-merges top-level keys instead of replacing the map.
	SetWorkflowAttributesOption = models.SetWorkflowAttributesOption

	// GetWorkflowAggregatesInput is the input to GetWorkflowAggregates. At
	// least one GroupBy* flag must be true or TimeBucketSize must be > 0, and
	// at least one Select* flag must be true.
	GetWorkflowAggregatesInput = models.GetWorkflowAggregatesInput

	// GetStepAggregatesInput is the input to GetStepAggregates. At least one
	// GroupBy* flag must be true or TimeBucketSize must be > 0, and at least
	// one Select* flag must be true.
	GetStepAggregatesInput = models.GetStepAggregatesInput
)
