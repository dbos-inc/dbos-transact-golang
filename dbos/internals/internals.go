// Package internals is the contract between DBOS Transact and
// the commercial module. It exposes OSS internals to that module.
package internals

import (
	"context"
	"log/slog"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
)

// Runtime is what the Context passed to the commercial module's factories also implements,
// beyond dbos.Context. OSS root context satisfies it.
type Runtime interface {
	dbos.Context

	SystemDB() SystemDatabase             // The system database, for queries beyond the public API
	Logger() *slog.Logger                 // The context's logger
	AlertHandler() dbos.AlertHandler      // The handler registered with SetAlertHandler, or nil
	DBOSVersion() string                  // The dbos module version recorded in the binary's build info
	AutoUpgradableWorkflows() []string    // The recorded names of the registered workflows enrolled in auto-upgrade, sorted
	HoldsBackgroundJobsLock() bool        // Whether this process holds its application version's background-jobs lock, as the root Context reports it
	ExternalStores() []dbos.ExternalStore // The stores of Config.ExternalStores, for the retention round

	RecoverPendingWorkflows(executorIDs []string) ([]dbos.WorkflowHandle[any], error)
	// RewindWorkflows rewinds each workflow from its own start step, all or nothing.
	RewindWorkflows(input RewindWorkflowsInput) error
	DecodeStoredValue(value, serialization string) (any, error)
	// EncodeWorkflowInput encodes a workflow input in the named serialization, as an enqueue in that serialization does.
	EncodeWorkflowInput(input any, serialization string) (*string, error)
	// ResolveWorkflowName returns the name workflow_status records for a registered workflow function.
	ResolveWorkflowName(workflowFn any) (string, error)
	// ResolveWorkflowSerialization returns the serialization a registered workflow function's input is stored with.
	ResolveWorkflowSerialization(workflowFn any) (string, error)
	// RegisterInternalQueue adds an in-process queue, dequeued whatever ListenQueues says; a name already registered returns that queue.
	RegisterInternalQueue(name string, options ...dbos.QueueOption) (dbos.Queue, error)
	// RegisterKafkaConsumer adds a consumer handed to the Kafka integration factory at launch; refused after launch.
	RegisterKafkaConsumer(consumer any) error
	// ConfigureKafka sets the configuration handed to the Kafka integration factory at launch; refused after launch.
	ConfigureKafka(config any) error
	// EnqueueSerialized enqueues as Enqueue does, the input already serialized, and returns the enqueued ID.
	EnqueueSerialized(queueName, workflowName string, input EnqueueSerializedInput, opts ...dbos.EnqueueOption) (string, error)
	// CheckSerialization errors unless this application can read values stored in serialization.
	CheckSerialization(serialization string) error
}

// RuntimeOf returns the Runtime "view" of a Context created by dbos.NewContext.
func RuntimeOf(ctx dbos.Context) (Runtime, error) {
	rt, ok := ctx.(Runtime)
	if !ok {
		return nil, &dbos.Error{
			Code:    dbos.ErrorCodeInitialization,
			Message: "the Context does not expose the DBOS runtime; it must come from dbos.NewContext",
		}
	}
	return rt, nil
}

// The system database.
type (
	SystemDatabase = sysdb.SystemDatabase // The interface

	// These are internal types, not importable from outside the OSS package
	// We alias them publicly for the commercial package to use
	ListWorkflowsInput         = sysdb.ListWorkflowsDBInput
	CancelWorkflowsInput       = sysdb.CancelWorkflowsDBInput
	DeleteWorkflowsInput       = sysdb.DeleteWorkflowsDBInput
	ResumeWorkflowsInput       = sysdb.ResumeWorkflowsDBInput
	BackfillScheduleInput      = sysdb.BackfillScheduleDBInput
	GetWorkflowChildrenInput   = sysdb.GetWorkflowChildrenDBInput
	RewindWorkflowsInput       = sysdb.RewindWorkflowsDBInput
	RewindWorkflowInput        = models.RewindWorkflowInput // One workflow's rewind, as RewindWorkflow's options set it
	EnqueueWorkflowsInput      = sysdb.EnqueueWorkflowsDBInput
	SetWorkflowAttributesInput = sysdb.SetWorkflowAttributesDBInput
	GetWorkflowStepsInput      = sysdb.GetWorkflowStepsInput
	StepRow                    = sysdb.StepRow
	WorkflowSendInput          = sysdb.WorkflowSendInput
	WorkflowSendRow            = sysdb.WorkflowSendRow
	EnqueueSerializedInput     = models.EnqueueSerializedInput
	EnqueueOptions             = models.EnqueueOptions

	EnqueueScheduledWorkflowsInput = sysdb.EnqueueScheduledWorkflowsDBInput
	ScheduledTick                  = sysdb.ScheduledTick // One run of a schedule to enqueue

	Tx        = sysdb.Tx        // A transaction on the system database pool
	TxOptions = sysdb.TxOptions // Options for Pool().BeginTx
	Querier   = sysdb.Querier   // What a pool and a transaction both run queries on

	// A sharded system database's commercial backend; see dbos.RegisterShardingBackend.
	ShardingBackend        = sysdb.ShardingBackend
	ShardingBackendInput   = sysdb.ShardingBackendInput
	ShardingBackendFactory = sysdb.ShardingBackendFactory
	HeldLock               = sysdb.HeldLock // A lock its holder renews in place and releases
)

// The external storage errors, each with its code and fields; see dbos.ErrExternalStoreNotConfigured and its peers.
func NewExternalStoreNotConfiguredError(storeID string, configuredStoreIDs []string) *dbos.Error {
	return models.NewExternalStoreNotConfiguredError(storeID, configuredStoreIDs)
}

func NewExternalObjectMissingError(storeID, key string) *dbos.Error {
	return models.NewExternalObjectMissingError(storeID, key)
}

func NewExternalObjectIntegrityError(storeID, key, detail string) *dbos.Error {
	return models.NewExternalObjectIntegrityError(storeID, key, detail)
}

// NewExternalStoreError is a store call that failed, wrapping the store's own error.
func NewExternalStoreError(storeID, key, operation string, cause error) *dbos.Error {
	return models.NewExternalStoreError(storeID, key, operation, cause)
}

// NewInvalidOptionError is an error of the code dbos.ErrInvalidOption matches.
func NewInvalidOptionError(message string) *dbos.Error { return models.NewInvalidOptionError(message) }

// WithSkipSerialization lists each workflow's input, output and error as stored, not decoded.
func WithSkipSerialization() dbos.ListWorkflowsOption {
	return func(input *models.ListWorkflowsInput) { input.SkipSerialization = true }
}

// GlobalShardKey is the shard key of every row in a global table: queues, schedules,
// application versions, and the migration version row.
const GlobalShardKey = sysdb.GlobalShardKey

// InternalQueueName is the queue DBOS runs its own work on: recovery, schedules, and
// the workflows suspend mode re-enqueues when they ran on no queue.
const InternalQueueName = models.InternalQueueName

// ResultSuspendKey is the suspend_key of a workflow SUSPENDED awaiting workflowID's result.
func ResultSuspendKey(workflowID string) string { return sysdb.ResultSuspendKey(workflowID) }

// WaitFirstSuspendKey is the suspend_key of a workflow SUSPENDED awaiting the first of several workflows.
const WaitFirstSuspendKey = sysdb.WaitFirstSuspendKey

// ResultWaiterIDs scans result_waiter_ids: pass Dest() to Scan, then read IDs().
type ResultWaiterIDs = sysdb.ResultWaiterIDs

func NewResultWaiterIDs(d sysdb.Dialect) *ResultWaiterIDs { return sysdb.NewResultWaiterIDs(d) }

// EncodeResultWaiterIDs binds result_waiter_ids for the dialect; nil binds NULL.
func EncodeResultWaiterIDs(d sysdb.Dialect, ids []string) (any, error) {
	return sysdb.EncodeResultWaiterIDs(d, ids)
}

// KeyedID prefixes id with key as every DBOS SDK does: "<len(key)>:<key>:<id>", the
// length counted in code points. An empty key leaves id unchanged.
func KeyedID(key, id string) string { return sysdb.KeyedID(key, id) }

// KeyClause is the predicate confining a statement to the rows under key: " AND
// shard_key = $n", binding key as the next argument of args, or "" for no key. It
// follows a predicate on the workflow ID, so a router sends the statement to one shard.
func KeyClause(key string, args *[]any) string { return sysdb.KeyClause(key, args) }

// Retry are not part of the SystemDatabase interface today
type RetryOption = sysdb.RetryOption

func Retry(ctx context.Context, fn func() error, options ...RetryOption) error {
	return sysdb.Retry(ctx, fn, options...)
}

func RetryWithResult[T any](ctx context.Context, fn func() (T, error), options ...RetryOption) (T, error) {
	return sysdb.RetryWithResult(ctx, fn, options...)
}

func WithRetrierLogger(logger *slog.Logger) RetryOption {
	return sysdb.WithRetrierLogger(logger)
}

// WithRetryCondition adds error predicates under which a retried operation is replayed.
func WithRetryCondition(fns ...func(error, *slog.Logger) bool) RetryOption {
	return sysdb.WithRetryCondition(fns...)
}
