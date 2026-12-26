package dbos

// The contract between DBOS Transact and go.dbos.dev/dbos-enterprise-go, the
// commercial extension that connects an application to DBOS Conductor.
//
// Applications opt in with a blank import:
//
//	import _ "go.dbos.dev/dbos-enterprise-go"
//
// The commercial module's init() function registers a Conductor constructor, an
// auto-upgrade pass constructor, a sharded system database backend, a suspend
// mode backend, an external storage constructor, and a Kafka integration constructor.
//
// The other direction, what the enterprise module may use from OSS beyond the
// public API, is declared in package dbos/internals.

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
)

const EnterpriseModule = "go.dbos.dev/dbos-enterprise-go"

type ConductorOptions struct {
	AppName          string         // Application name Conductor addresses this executor by
	URL              string         // Conductor WebSocket URL, e.g. wss://cloud.dbos.dev/conductor/v1alpha1
	APIKey           string         // Conductor API key
	ExecutorMetadata map[string]any // Config.ConductorExecutorMetadata
	MetadataOnlyMode bool           // Config.ConductorMetadataOnlyMode
}

// ConductorConnection is the Conductor client, run for the life of a launched Context.
type ConductorConnection interface {
	Launch()                              // Start connecting; called by Context.Launch after the runtime is up
	Shutdown(timeout time.Duration) error // Disconnect; returns an error if the client did not stop within timeout
}

// ConductorFactory builds the Conductor client for a Context. ctx is the root
// Context returned by NewContext, before Launch. ctx must implement the
// dbos/internals.Runtime interface.
type ConductorFactory func(ctx Context, opts ConductorOptions) (ConductorConnection, error)

var (
	conductorFactoryMu sync.RWMutex
	conductorFactory   ConductorFactory
)

// RegisterConductorFactory makes Conductor available to every Context created
// afterwards. The commercial module calls it from its init function.
func RegisterConductorFactory(f ConductorFactory) {
	conductorFactoryMu.Lock()
	defer conductorFactoryMu.Unlock()
	conductorFactory = f
}

func registeredConductorFactory() ConductorFactory {
	conductorFactoryMu.RLock()
	defer conductorFactoryMu.RUnlock()
	return conductorFactory
}

// ConductorClientOptions configures the Conductor connection of a Client created with a Conductor API key.
type ConductorClientOptions struct {
	AppName string
	URL     string
	APIKey  string
	Logger  *slog.Logger
}

// ConductorClient carries a Client's operations to its application through Conductor: each method sends one request and returns its reply.
type ConductorClient interface {
	CheckConnection(ctx context.Context) error
	Shutdown(timeout time.Duration) error
	ListWorkflows(ctx context.Context, input sysdb.ListWorkflowsDBInput) ([]WorkflowStatus, error) // Input, output and error as stored
	ListSteps(ctx context.Context, input sysdb.GetWorkflowStepsInput, shardKey string) ([]sysdb.StepRow, error)
	CancelWorkflows(ctx context.Context, input sysdb.CancelWorkflowsDBInput, shardKey string) error // shardKey: of every ID, "" for none
	DeleteWorkflows(ctx context.Context, input sysdb.DeleteWorkflowsDBInput, shardKey string) error
	ResumeWorkflows(ctx context.Context, input sysdb.ResumeWorkflowsDBInput, shardKey string) error
	ForkWorkflow(ctx context.Context, input ForkWorkflowInput, shardKey string) (string, error)
	RewindWorkflow(ctx context.Context, input models.RewindWorkflowInput, shardKey string) error
	Enqueue(ctx context.Context, queueName string, options models.EnqueueOptions) (string, error) // Input encoded, workflow ID chosen
	Send(ctx context.Context, input sysdb.WorkflowSendInput) error
	GetEvent(ctx context.Context, workflowID, key, shardKey string) (value *string, serialization string, err error) // Reads once; nil while unset
	SetWorkflowAttributes(ctx context.Context, input sysdb.SetWorkflowAttributesDBInput, shardKey string) error
	SetWorkflowDelay(ctx context.Context, workflowID string, delay time.Duration, delayUntil time.Time, shardKey string) error // A delay runs from the executor's clock
}

type ConductorClientFactory func(opts ConductorClientOptions) (ConductorClient, error)

var (
	conductorClientFactoryMu sync.RWMutex
	conductorClientFactory   ConductorClientFactory
)

// RegisterConductorClientFactory makes NewClient with a Conductor API key available. The commercial module calls it from its init function.
func RegisterConductorClientFactory(f ConductorClientFactory) {
	conductorClientFactoryMu.Lock()
	defer conductorClientFactoryMu.Unlock()
	conductorClientFactory = f
}

func registeredConductorClientFactory() ConductorClientFactory {
	conductorClientFactoryMu.RLock()
	defer conductorClientFactoryMu.RUnlock()
	return conductorClientFactory
}

// AutoUpgradeOptions configures the auto-upgrade pass the commercial module builds.
type AutoUpgradeOptions struct {
	GracePeriod time.Duration // Config.AutoUpgradeGracePeriod
}

// AutoUpgradePass is one tick of auto-upgrade: it hands the work left on older
// application versions to the latest one. The commercial module builds it, and core
// runs it on a timer from Launch until Shutdown.
type AutoUpgradePass interface {
	// Run moves the workflows left on older application versions and returns how many
	// it moved. A cancelled ctx stops it at its next chunk.
	Run(ctx context.Context) (int, error)
	// Close releases what the pass holds, once it is no longer run.
	Close() error
}

// AutoUpgradeFactory builds the auto-upgrade pass for a Context. ctx is the root
// Context returned by NewContext, being launched. ctx must implement the
// dbos/internals.Runtime interface.
type AutoUpgradeFactory func(ctx Context, opts AutoUpgradeOptions) (AutoUpgradePass, error)

var (
	autoUpgradeFactoryMu sync.RWMutex
	autoUpgradeFactory   AutoUpgradeFactory
)

// RegisterAutoUpgradeFactory makes auto-upgrade available to every Context created
// afterwards. The commercial module calls it from its init function.
func RegisterAutoUpgradeFactory(f AutoUpgradeFactory) {
	autoUpgradeFactoryMu.Lock()
	defer autoUpgradeFactoryMu.Unlock()
	autoUpgradeFactory = f
}

func registeredAutoUpgradeFactory() AutoUpgradeFactory {
	autoUpgradeFactoryMu.RLock()
	defer autoUpgradeFactoryMu.RUnlock()
	return autoUpgradeFactory
}

// KafkaIntegration runs the Kafka consumers registered on a Context.
type KafkaIntegration interface {
	Start() error               // Starts the consumers; called by Launch before recovery and the queue runner
	Stop(timeout time.Duration) // Stops the consumers; called first by Shutdown whenever Start was called
}

// KafkaIntegrationFactory builds the Kafka integration of a Context being launched, from
// the consumers and the configuration registered through dbos/internals.Runtime. Launch
// calls it once, only when a consumer is registered. ctx is the root Context, which
// implements dbos/internals.Runtime; the integration keeps it for Start.
type KafkaIntegrationFactory func(ctx Context, consumers []any, config any) KafkaIntegration

var (
	kafkaIntegrationFactoryMu sync.RWMutex
	kafkaIntegrationFactory   KafkaIntegrationFactory
)

// RegisterKafkaIntegrationFactory makes Kafka consumers available to every Context
// launched afterwards. The commercial module calls it from its init function.
func RegisterKafkaIntegrationFactory(f KafkaIntegrationFactory) {
	kafkaIntegrationFactoryMu.Lock()
	defer kafkaIntegrationFactoryMu.Unlock()
	kafkaIntegrationFactory = f
}

func registeredKafkaIntegrationFactory() KafkaIntegrationFactory {
	kafkaIntegrationFactoryMu.RLock()
	defer kafkaIntegrationFactoryMu.RUnlock()
	return kafkaIntegrationFactory
}

// ShardingBackendFactory builds the commercial half of a sharded system database:
// its schema and migrations, and its router- and coordinator-specific behaviour.
// Its input and result types are declared in dbos/internals.
type ShardingBackendFactory = sysdb.ShardingBackendFactory

var (
	shardingBackendFactoryMu sync.RWMutex
	shardingBackendFactory   ShardingBackendFactory
)

// RegisterShardingBackend makes sharded system databases available to every Context
// created afterwards. The commercial module calls it from its init function.
func RegisterShardingBackend(f ShardingBackendFactory) {
	shardingBackendFactoryMu.Lock()
	defer shardingBackendFactoryMu.Unlock()
	shardingBackendFactory = f
}

func registeredShardingBackendFactory() ShardingBackendFactory {
	shardingBackendFactoryMu.RLock()
	defer shardingBackendFactoryMu.RUnlock()
	return shardingBackendFactory
}

type SuspendRecvInput struct {
	WorkflowID string
	OwnerXID   string    // The execution's ownership token: only the execution owning the workflow parks it
	Topic      string    // The topic the workflow waits on, as stored in the notifications table
	WakeAt     time.Time // The Recv deadline, when the workflow is re-enqueued if no message came
}

type SuspendSleepInput struct {
	WorkflowID  string
	OwnerXID    string        // The execution's ownership token: only the execution owning the workflow parks it
	WakeAt      time.Time     // The end of the sleep, when the workflow is re-enqueued
	MinDuration time.Duration // A sleep with this long or less left is not parked
}

type SuspendResultInput struct {
	WorkflowID  string
	OwnerXID    string        // The execution's ownership token: only the execution owning the workflow parks it
	AwaitedIDs  []string      // The workflows awaited: the completion of any one re-enqueues the workflow
	WakeAt      time.Time     // The GetResult deadline, when the workflow is re-enqueued if none completed; zero for none
	MinDuration time.Duration // A deadline this close or past is not parked
}

type SuspendBackend interface {
	ParkRecv(ctx context.Context, input SuspendRecvInput) (parked, timedOut bool, err error)
	ParkSleep(ctx context.Context, input SuspendSleepInput) (parked bool, remaining time.Duration, err error)
	// ParkResult parks unless the workflow need not wait; remaining is the time left to WakeAt by the database clock.
	ParkResult(ctx context.Context, input SuspendResultInput) (parked bool, remaining time.Duration, err error)
	TransitionSuspendedWorkflows(ctx context.Context) error
}

type SuspendBackendFactory func(ctx Context) (SuspendBackend, error)

var (
	suspendBackendFactoryMu sync.RWMutex
	suspendBackendFactory   SuspendBackendFactory
)

func RegisterSuspendBackend(f SuspendBackendFactory) {
	suspendBackendFactoryMu.Lock()
	defer suspendBackendFactoryMu.Unlock()
	suspendBackendFactory = f
}

func registeredSuspendBackendFactory() SuspendBackendFactory {
	suspendBackendFactoryMu.RLock()
	defer suspendBackendFactoryMu.RUnlock()
	return suspendBackendFactory
}

// ExternalStorageOptions configures the external storage the commercial module builds.
type ExternalStorageOptions struct {
	Stores           []ExternalStore              // Config.ExternalStores or ClientConfig.ExternalStores, each with its own ID
	IsActiveWorkflow func(workflowID string) bool // Whether a workflow has an execution in this process; nil for a client, which caches nothing
}

// ExternalObjectStoreInput is one object to store: its bytes, encoded by core.
type ExternalObjectStoreInput struct {
	Data             []byte
	Serialization    string
	Encoding         string
	OwnerWorkflowID  string
	Key              string // The caller's key, when HasKey
	HasKey           bool   // Whether the caller gave a key; false for a random one
	StoreID          string // "" when the caller named no store
	Cache            bool
	CallerWorkflowID string // The workflow the call runs in, which caches the bytes; "" outside one and for a client
	CallerOwnerXID   string // The calling execution's ownership token: only its owner stores; "" checks none
}

// ExternalObjectLoadInput is one object to load.
type ExternalObjectLoadInput struct {
	Ref              ExternalObjectRef
	Cache            bool
	CallerWorkflowID string                  // The workflow the call runs in, which caches the bytes; "" outside one and for a client
	Decode           func(data []byte) error // Called on the verified bytes, cached or downloaded, before they are cached or returned
}

// ExternalStorage stores and loads external objects' bytes; ctx binds the owner's shard key.
type ExternalStorage interface {
	Store(ctx context.Context, input ExternalObjectStoreInput) (ExternalObjectRef, error)
	Load(ctx context.Context, input ExternalObjectLoadInput) ([]byte, error) // The verified bytes; read-only unless the object was stored as []byte
	ReleaseWorkflow(workflowID string)                                       // Called once a workflow's last execution in this process ends
}

// ExternalStorageFactory builds the external storage of a root Context or Client, which implements dbos/internals.Runtime.
type ExternalStorageFactory func(ctx Context, opts ExternalStorageOptions) (ExternalStorage, error)

var (
	externalStorageFactoryMu sync.RWMutex
	externalStorageFactory   ExternalStorageFactory
)

// RegisterExternalStorage makes external stores available to every Context and Client created afterwards.
func RegisterExternalStorage(f ExternalStorageFactory) {
	externalStorageFactoryMu.Lock()
	defer externalStorageFactoryMu.Unlock()
	externalStorageFactory = f
}

func registeredExternalStorageFactory() ExternalStorageFactory {
	externalStorageFactoryMu.RLock()
	defer externalStorageFactoryMu.RUnlock()
	return externalStorageFactory
}

// enterpriseUnavailableError says what needed the commercial module, and how to add it.
func enterpriseUnavailableError(feature string) error {
	return models.NewInitializationError(fmt.Sprintf(
		"%s requires %s at the same minor version as github.com/dbos-inc/dbos-transact-golang (%s). "+
			"Add `import _ %q` to your program and run `go get %s`",
		feature, EnterpriseModule, getDBOSVersion(), EnterpriseModule, EnterpriseModule))
}

// Add methods to dbosContext to implement dbos/internals.Runtime.

func (c *dbosContext) SystemDB() sysdb.SystemDatabase { return c.systemDB }
func (c *dbosContext) Logger() *slog.Logger           { return c.logger }
func (c *dbosContext) AlertHandler() AlertHandler     { return c.alertHandler }
func (c *dbosContext) DBOSVersion() string            { return getDBOSVersion() }
func (c *dbosContext) AutoUpgradableWorkflows() []string {
	return c.autoUpgradableWorkflows()
}
func (c *dbosContext) HoldsBackgroundJobsLock() bool { return c.backgroundLease.held() }
func (c *dbosContext) ExternalStores() []ExternalStore {
	if c.config == nil {
		return nil
	}
	return slices.Clone(c.config.ExternalStores)
}
func (c *dbosContext) RecoverPendingWorkflows(executorIDs []string) ([]WorkflowHandle[any], error) {
	return recoverAnyVersion(c, executorIDs)
}
func (c *dbosContext) RewindWorkflows(input sysdb.RewindWorkflowsDBInput) error {
	uncancellableCtx := WithoutCancel(c)
	return sysdb.Retry(c, func() error {
		return c.rewindWorkflows(uncancellableCtx, input, c.registeredDataSources())
	}, sysdb.WithRetrierLogger(c.logger), sysdb.WithRetryCondition(c.systemDB.Dialect().IsRetryableTransaction))
}

// EncodeWorkflowInput encodes a workflow input in the named serialization, as an
// enqueue in that serialization does.
func (c *dbosContext) EncodeWorkflowInput(input any, serialization string) (*string, error) {
	if serialization == PortableSerializerName {
		encoded, _, err := encodeWorkflowInput(c, input, true)
		return encoded, err
	}
	ser, err := resolveDecoder[any](serialization, getCustomSerializerFromCtx(c))
	if err != nil {
		return nil, err
	}
	encoded, err := ser.Encode(input)
	if err != nil {
		return nil, fmt.Errorf("failed to serialize workflow input: %w", err)
	}
	return encoded, nil
}

// ResolveWorkflowSerialization returns the serialization a registered workflow
// function's input is stored with.
func (c *dbosContext) ResolveWorkflowSerialization(workflowFn any) (string, error) {
	entry, err := c.lookupWorkflowEntry(workflowFn)
	if err != nil {
		return "", models.NewInvalidOptionError(err.Error())
	}
	if entry.startsPortable() {
		return PortableSerializerName, nil
	}
	return nativeEncoder(c).Name(), nil
}

// ResolveWorkflowName returns the name workflow_status records for a registered
// workflow function.
func (c *dbosContext) ResolveWorkflowName(workflowFn any) (string, error) {
	name, err := c.lookupWorkflowName(workflowFn)
	if err != nil {
		return "", models.NewInvalidOptionError(err.Error())
	}
	return name, nil
}

// EnqueueSerialized enqueues as Enqueue does, the input already serialized, and returns the enqueued ID.
func (c *dbosContext) EnqueueSerialized(queueName, workflowName string, input models.EnqueueSerializedInput, opts ...EnqueueOption) (string, error) {
	opts = append(slices.Clone(opts), func(o *models.EnqueueOptions) { o.Serialized = &input })
	handle, err := c.Enqueue(c, queueName, workflowName, nil, opts...)
	if err != nil {
		return "", err
	}
	return handle.GetWorkflowID(), nil
}

// CheckSerialization errors unless this application can read values stored in serialization.
func (c *dbosContext) CheckSerialization(serialization string) error {
	_, err := resolveDecoder[any](serialization, getCustomSerializerFromCtx(c))
	return err
}

func (c *dbosContext) DecodeStoredValue(value, serialization string) (any, error) {
	decoder, err := resolveDecoder[any](serialization, getCustomSerializerFromCtx(c))
	if err != nil {
		return nil, err
	}
	return decoder.Decode(&value)
}
