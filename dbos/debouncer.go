package dbos

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
	"github.com/google/uuid"
)

// Debouncer coalesces repeated invocations of a workflow. Each Debounce call
// with a given key pushes the workflow's start back by the given delay and
// replaces the input it will run with; when the delay elapses without another
// call, the workflow runs once with the latest input. If a timeout is
// configured, the start is never pushed past timeout from the first call
// (zero means no limit). The timeout is captured when the first call enqueues
// the workflow: changing it afterwards only affects the next debounce
// generation, once the pending workflow has started. Different keys debounce
// independently, and so does one key on different queue partitions, configured
// instances, or durable objects.
//
// A debounced workflow is enqueued in the DELAYED status holding the debounce
// key as its deduplication ID; each subsequent Debounce call atomically extends
// its delay and replaces its inputs. The deduplication ID is released when the
// delay expires, so the next Debounce call after that starts a new execution.
//
// Create with NewDebouncer; use DebouncerClient to debounce from outside the
// application.
type Debouncer[R any, P any] struct {
	WorkflowFQN string        // Fully qualified name of the target workflow (registry key)
	Timeout     time.Duration // Maximum time before starting the workflow (0 = no timeout)

	params debouncerParams
}

// debouncerParams identifies the debounced workflow by name. Debounce operates
// purely on names, so Debouncer and DebouncerClient share one implementation.
type debouncerParams struct {
	workflowName string        // Recorded workflow name, matched by the bounce and used for the enqueue
	className    string        // Receiver type name for configured instance workflows
	configName   string        // Config name for configured instance workflows
	queueName    string        // Queue the debounced workflow runs on ("" = the internal queue)
	timeout      time.Duration // Maximum time before starting the workflow (0 = no timeout)

	registered bool               // Resolved in this process's registry (NewDebouncer)
	objectType *durableObjectType // The durable object type of a method; each Debounce names the object
	portable   bool               // Portable by the method's registration or its type's (NewDebouncer)
}

// DebouncerOption is a functional option for configuring debouncer creation parameters.
type DebouncerOption func(*debouncerOptions)

type debouncerOptions struct {
	timeout    time.Duration
	instance   ConfiguredInstance
	configName string
	className  string
	queueName  string
}

// WithDebouncerTimeout sets the maximum time before starting the workflow.
// If timeout is zero (the default), there is no maximum time limit.
// The deadline is fixed when the first Debounce call for a key enqueues the
// workflow; subsequent calls extend the delay up to that deadline but never
// move it, even if the debouncer's timeout has changed in the meantime.
func WithDebouncerTimeout(timeout time.Duration) DebouncerOption {
	return func(o *debouncerOptions) {
		o.timeout = timeout
	}
}

// WithDebouncerQueue runs the debounced workflow on the named queue instead of
// the DBOS internal queue. Debounce keys are scoped to the queue. The queue is
// fixed per debouncer; Debounce calls cannot override it. NewDebouncer requires
// the queue to be registered (see RegisterQueue).
func WithDebouncerQueue(queueName string) DebouncerOption {
	return func(o *debouncerOptions) {
		o.queueName = queueName
	}
}

// WithDebouncerInstance targets the workflow registration bound to the given configured
// instance (see WithInstance). Required when the debounced workflow is a method of a
// configured instance:
//
//	debouncer, err := dbos.NewDebouncer(ctx, slack.Send, dbos.WithDebouncerInstance(slack))
func WithDebouncerInstance(instance ConfiguredInstance) DebouncerOption {
	return func(o *debouncerOptions) {
		o.instance = instance
	}
}

// WithDebouncerConfigName targets the workflow registration bound to the configured
// instance with the given config name. Use with NewDebouncerClient, where the instance
// object itself is not available.
func WithDebouncerConfigName(configName string) DebouncerOption {
	return func(o *debouncerOptions) {
		o.configName = configName
	}
}

// WithDebouncerClassName sets the class name recorded on the debounced
// workflow. Use with NewDebouncerClient when the target workflow is registered
// under a class name, for example by another language's runtime, which may
// resolve dequeued workflows by class name. NewDebouncer derives the class
// name from the workflow registry and ignores this option.
func WithDebouncerClassName(className string) DebouncerOption {
	return func(o *debouncerOptions) {
		o.className = className
	}
}

// resolveConfigName returns the config name from the instance, if set, else the raw config name.
func (o *debouncerOptions) resolveConfigName() string {
	if o.instance != nil {
		return o.instance.ConfigName()
	}
	return o.configName
}

// A debounce owns the workflow's deduplication ID (the debounce key) and its delay
// (the debounce period), so a caller must not also set them. The queue is fixed on
// the debouncer because the debounce key is scoped to it. Priority is rejected
// because it cannot apply to a debounced enqueue, and a deduplication policy
// because a debounce owns the deduplication behavior.
func rejectConflictingDebounceOptions(options *workflowOptions) error {
	if options.queue != nil {
		return models.NewInvalidOptionError("cannot debounce a workflow with a queue set: the queue is configured on the debouncer (WithDebouncerQueue)")
	}
	if options.DeduplicationID != "" {
		return models.NewInvalidOptionError("cannot debounce a workflow with a deduplication ID set: the debounce key is used as the workflow's deduplication ID")
	}
	if options.DelayDuration != 0 {
		return models.NewInvalidOptionError("cannot debounce a workflow with a delay set: the debounce period controls the workflow's delay")
	}
	if options.Priority != 0 {
		return models.NewInvalidOptionError("cannot debounce a workflow with a priority set: priority is not supported for debounced workflows")
	}
	if options.DeduplicationPolicy != DeduplicationPolicyReject {
		return models.NewInvalidOptionError("cannot debounce a workflow with a deduplication policy set: a debounce owns the deduplication behavior")
	}
	if options.WorkflowIDReuse == WorkflowIDReusePolicyReject {
		return models.NewInvalidOptionError("cannot debounce a workflow with the reject workflow ID reuse policy: a debounce owns how its workflow is started")
	}
	return nil
}

// debounceObject returns the durable object a debounce names: WithRunObject on a Debouncer, WithDebounceObject on a DebouncerClient.
func (p debouncerParams) debounceObject(c *dbosContext, options *workflowOptions) (*models.EnqueueObject, error) {
	if p.registered {
		if options.debounceObject != nil {
			return nil, models.NewInvalidOptionError("WithDebounceObject names the object on a DebouncerClient: name it on a Debouncer with WithRunObject")
		}
		return checkRunObject(p.objectType, p.workflowName, options.runObject)
	}
	if options.runObject != nil {
		return nil, models.NewInvalidOptionError("WithRunObject names the object on a Debouncer: name it on a DebouncerClient with WithDebounceObject")
	}
	object := options.debounceObject
	if err := validateEnqueueObject("WithDebounceObject", object, p.className != "" || p.configName != ""); err != nil {
		return nil, err
	}
	if err := c.checkObjectMethod("WithDebounceObject", p.workflowName, p.configName, object); err != nil {
		return nil, err
	}
	return object, nil
}

// How long to wait before retrying a bounce that hit a transient race.
const _DEBOUNCE_RETRY_INTERVAL = 100 * time.Millisecond

// The action a debounce caller should take after a bounce attempt.
type bounceAction int

const (
	bounceReturn  bounceAction = iota // an existing debounced workflow was extended; return a handle to it
	bounceEnqueue                     // the key is unheld; enqueue a fresh debounced workflow
	bounceRaise                       // the key is held by a non-debounced workflow, or by a different workflow, partition, configured instance, or durable object whose debounce key collides; surface the conflict
	bounceRetry                       // a same-name debounced holder flipped out of DELAYED mid-bounce (a rare race); retry the bounce
)

func classifyBounce(result *sysdb.DebounceResult, workflowName string, appName string) bounceAction {
	switch {
	case result.BouncedWorkflowID != nil:
		return bounceReturn
	case result.HolderWorkflowID == nil:
		return bounceEnqueue
	case !result.HolderIsDebounced:
		return bounceRaise
	case result.HolderWorkflowName != workflowName:
		return bounceRaise
	case result.HolderIdentityMatches != nil && !*result.HolderIdentityMatches:
		return bounceRaise
	case result.HolderApplicationName != nil && *result.HolderApplicationName != appName:
		return bounceRaise
	default:
		return bounceRetry
	}
}

// debounce implements Debouncer.Debounce and DebouncerClient.Debounce.
func debounce[R any, P any](c *dbosContext, params debouncerParams, key string, delay time.Duration, input P, opts ...WorkflowOption) (WorkflowHandle[R], error) {
	if host, client := c.boundWorkflow(); host != nil {
		// A bound copy debounces unrecorded and untimed by the host, as the other SDKs do; its handle's reads are steps
		deadline, ok := c.clientDeadline(host)
		client = client.clone(deadlineCtx{Context: client.ctx, deadline: deadline, ok: ok})
		handle, err := debounce[R](client, params, key, delay, input, opts...)
		if err != nil {
			return nil, err
		}
		return newWorkflowPollingHandle[R](c, handle.GetWorkflowID(), handleShardKey(handle)), nil
	}
	if c.conductorClient != nil {
		return nil, conductorRefusal("Debounce")
	}
	if delay < 0 {
		return nil, models.NewInvalidOptionError("debounce delay cannot be negative")
	}

	options := workflowOptions{}
	for _, opt := range opts {
		opt(&options)
	}
	if options.err != nil {
		return nil, options.err
	}
	if err := rejectConflictingDebounceOptions(&options); err != nil {
		return nil, err
	}

	// A deadline on the caller's context becomes the workflow's execution timeout,
	// recorded in the DB but never as an absolute deadline: the clock starts at
	// dequeue, so the debounce delay does not count against it.
	var workflowTimeout time.Duration
	if ctxDeadline, ok := c.Deadline(); ok {
		workflowTimeout = time.Until(ctxDeadline)
		if workflowTimeout <= 0 {
			return nil, models.NewInvalidOptionError("cannot debounce a workflow with an already-expired context deadline")
		}
	}

	object, err := params.debounceObject(c, &options)
	if err != nil {
		return nil, err
	}

	// Run on the debouncer's configured queue, else the internal queue.
	// Debounce keys are scoped to the queue, and within it to the partition, the
	// configured instance, and the durable object.
	queueName := params.queueName
	if queueName == "" {
		queueName = models.InternalQueueName
	}
	deduplicationID := debounceDeduplicationID(params.workflowName, key, options.QueuePartitionKey, params.configName, object)

	wfState, ok := c.Value(workflowStateKey).(*workflowState)
	isWithinWorkflow := ok && wfState != nil

	if isWithinWorkflow && wfState.isWithinStep {
		return nil, models.NewStepExecutionError(wfState.workflowID, "DBOS.debounce", fmt.Errorf("cannot call Debounce within a step"))
	}

	// Serialize new inputs with the same encoder Enqueue uses, so a bounce stays
	// consistent with the initial enqueue. The workflow is portable when the caller
	// asks for it, passes the envelope, or registered it with WithWorkflowPortable; a
	// Debouncer's, also by its object type.
	_, isPortableArgs := any(input).(PortableWorkflowArgs)
	var objectName string
	if object != nil {
		objectName = object.Name
	}
	isPortable := options.isPortableWorkflow || isPortableArgs || params.portable || c.isRegisteredPortable(params.workflowName, params.configName, objectName)
	encodedInput, serialization, err := encodeWorkflowInput(c, input, isPortable)
	if err != nil {
		return nil, err
	}

	// In a workflow, checkpoint the fresh-enqueue workflow ID so a recovery replay
	// re-enqueues idempotently instead of minting a duplicate workflow.
	workflowID := options.WorkflowID
	if workflowID == "" && isWithinWorkflow {
		workflowID, err = RunAsStep(c, func(ctx context.Context) (string, error) {
			return uuid.New().String(), nil
		}, WithStepName("DBOS.debounce.assignWorkflowID"))
		if err != nil {
			return nil, err
		}
	}

	for {
		// Try to extend an existing debounced workflow for this key first (the sole
		// coalescing mechanism). In a workflow, the bounce runs as a transactional step
		// so it commits atomically with its checkpoint: a crash can never commit one
		// without the other, which on recovery would re-bounce work that already ran.
		bounceInput := sysdb.DebounceDelayedWorkflowDBInput{
			WorkflowName:      params.workflowName,
			QueueName:         queueName,
			DeduplicationID:   deduplicationID,
			DelayUntil:        time.Now().Add(delay),
			Input:             encodedInput,
			Serialization:     serialization,
			QueuePartitionKey: options.QueuePartitionKey,
			ConfigName:        params.configName,
		}
		if object != nil {
			bounceInput.ObjectName, bounceInput.ObjectID = object.Name, object.ID
		}
		var result *sysdb.DebounceResult
		if isWithinWorkflow {
			result, err = runAsTxn(c, func(ctx context.Context, tx Tx) (*sysdb.DebounceResult, error) {
				bounceInput.Tx = tx
				return ctx.(*dbosContext).systemDB.DebounceDelayedWorkflow(ctx, bounceInput)
			}, WithStepName("DBOS.debounceDelayedWorkflow"))
		} else {
			result, err = c.systemDB.DebounceDelayedWorkflow(WithoutCancel(c), bounceInput)
		}
		if err != nil {
			return nil, err
		}

		switch classifyBounce(result, params.workflowName, c.ownerAppName()) {
		case bounceReturn:
			return newWorkflowPollingHandle[R](c, *result.BouncedWorkflowID, ""), nil
		case bounceRaise:
			return nil, models.NewQueueDeduplicatedError(*result.HolderWorkflowID, queueName, deduplicationID)
		case bounceRetry:
			// The holder is mid-transition; pause briefly so the loop doesn't spin hot
			// (in a workflow, each attempt also checkpoints a step).
			time.Sleep(_DEBOUNCE_RETRY_INTERVAL)
			continue
		}

		// The key is free: enqueue a fresh debounced workflow, delayed by the debounce
		// period and capped at the debounce timeout.
		delayDuration := delay
		var deadline time.Time
		if params.timeout > 0 {
			deadline = time.Now().Add(params.timeout)
			if delayDuration > params.timeout {
				delayDuration = params.timeout
			}
		}
		enqueueOpts := []EnqueueOption{
			WithEnqueueDeduplicationID(deduplicationID),
			WithEnqueueDelay(delayDuration),
			withEnqueueDebounce(deadline),
		}
		if workflowID != "" {
			enqueueOpts = append(enqueueOpts, WithEnqueueWorkflowID(workflowID))
		}
		if isPortable {
			enqueueOpts = append(enqueueOpts, WithEnqueuePortableWorkflow())
		}
		if options.ApplicationVersion != "" {
			enqueueOpts = append(enqueueOpts, WithEnqueueApplicationVersion(options.ApplicationVersion))
		}
		if options.AuthenticatedUser != "" {
			enqueueOpts = append(enqueueOpts, WithEnqueueAuthenticatedUser(options.AuthenticatedUser))
		}
		if options.AssumedRole != "" {
			enqueueOpts = append(enqueueOpts, WithEnqueueAssumedRole(options.AssumedRole))
		}
		if len(options.AuthenticatedRoles) > 0 {
			enqueueOpts = append(enqueueOpts, WithEnqueueAuthenticatedRoles(options.AuthenticatedRoles...))
		}
		if len(options.WorkflowAttributes) > 0 {
			enqueueOpts = append(enqueueOpts, WithEnqueueAttributes(options.WorkflowAttributes))
		}
		if params.className != "" {
			enqueueOpts = append(enqueueOpts, WithEnqueueClassName(params.className))
		}
		if params.configName != "" {
			enqueueOpts = append(enqueueOpts, WithEnqueueConfigName(params.configName))
		}
		if options.QueuePartitionKey != "" {
			enqueueOpts = append(enqueueOpts, WithEnqueueQueuePartitionKey(options.QueuePartitionKey))
		}
		if object != nil {
			enqueueOpts = append(enqueueOpts, WithEnqueueObject(object.Name, object.ID))
		}
		if workflowTimeout > 0 {
			enqueueOpts = append(enqueueOpts, WithEnqueueTimeout(workflowTimeout))
		}

		handle, err := Enqueue[R](c, queueName, params.workflowName, input, enqueueOpts...)
		if err != nil {
			// A concurrent debounce grabbed the key between bounce and enqueue; loop to
			// bounce that workflow instead.
			if errors.Is(err, ErrQueueDeduplicated) {
				continue
			}
			return nil, err
		}
		return handle, nil
	}
}

// NewDebouncer creates a new debouncer for the specified workflow.
//
// Parameters:
//   - ctx: DBOS context for the debouncer
//   - workflow: The workflow function to debounce (must be registered)
//   - opts: Optional functional options for configuring the debouncer:
//   - WithDebouncerTimeout: Maximum time before starting the workflow (0 = no timeout) [optional]
//   - WithDebouncerQueue: Queue the debounced workflow runs on (default: the DBOS internal queue) [optional]
//   - WithDebouncerInstance: The configured instance the workflow method is bound to [required for instance methods]
//
// Returns a Debouncer that can be used to call Debounce. It returns an error if
// the workflow is not registered or the configured queue does not exist.
//
// Example:
//
//	// Create a debouncer with maximum timeout of 10 seconds
//	debouncer, err := dbos.NewDebouncer(ctx, MyWorkflowFunction, WithDebouncerTimeout(10*time.Second))
//	if err != nil {
//		return err
//	}
//
//	// Later, use the debouncer with different keys and delays
//	handle1, err := debouncer.Debounce(ctx, "user-123", 2*time.Second, inputData1)
//	handle2, err := debouncer.Debounce(ctx, "user-456", 3*time.Second, inputData2)
func NewDebouncer[R any, P any](
	ctx Context,
	workflow Workflow[P, R],
	opts ...DebouncerOption,
) (*Debouncer[R, P], error) {
	options := debouncerOptions{}
	for _, opt := range opts {
		opt(&options)
	}

	dbosCtx, ok := ctx.(*dbosContext)
	if !ok {
		return nil, errors.New("ctx must be a DBOS context")
	}

	// Configured instance workflows are registered under a name qualified with their config name.
	fqn := resolveWorkflowFunctionName(workflow)
	configName := options.resolveConfigName()
	if configName != "" {
		fqn = instanceQualifiedName(fqn, configName)
	}

	dbosCtx.logger.Debug("Creating new debouncer", "workflow_fqn", fqn)

	// Validate that the workflow is registered in the registry
	entry, exists := dbosCtx.loadWorkflowEntry(fqn)
	if !exists {
		return nil, models.NewNonExistentWorkflowError(fqn)
	}

	// The debounced workflow is enqueued on a database-backed queue, so require it to
	// exist: a debounce onto an unknown queue would strand workflows nothing dequeues.
	if options.queueName != "" {
		if _, err := dbosCtx.RetrieveQueue(dbosCtx, options.queueName); err != nil {
			return nil, err
		}
	}

	// The recorded workflow name (custom name if one was registered; unqualified for
	// configured instances) guards the bounce and names the enqueue.
	workflowName := entry.Name
	if workflowName == "" {
		workflowName = entry.FQN
	}

	return &Debouncer[R, P]{
		WorkflowFQN: entry.FQN,
		Timeout:     options.timeout,
		params: debouncerParams{
			workflowName: workflowName,
			className:    entry.ClassName,
			configName:   configName,
			queueName:    options.queueName,
			registered:   true,
			objectType:   entry.object,
			portable:     entry.startsPortable(),
		},
	}, nil
}

// Debounce schedules the debounced workflow to start after delay, or, if an
// execution is already pending for key, pushes its start back by delay and
// replaces the input it will run with. Returns a handle to the pending
// workflow execution.
//
// A deadline on ctx becomes the debounced workflow's execution timeout: the
// clock starts when the workflow is dequeued, so the debounce delay does not
// count against it. The timeout is captured by the call that enqueues the
// workflow; later calls coalescing on the same pending workflow do not change it.
//
// A durable object's method is debounced per object: name the object with
// WithRunObject, required for a method and refused for a plain workflow.
// WithDebounceObject is refused.
//
// WithQueuePartitionKey enqueues the debounced workflow on that partition of the
// debouncer's queue, and debounces the key per partition: calls on another
// partition do not extend the pending workflow. A debounce on a configured
// instance's method is likewise per instance.
func (d *Debouncer[R, P]) Debounce(ctx Context, key string, delay time.Duration, input P, opts ...WorkflowOption) (WorkflowHandle[R], error) {
	c, ok := ctx.(*dbosContext)
	if !ok {
		return nil, errors.New("ctx must be a DBOS context")
	}
	params := d.params
	params.timeout = d.Timeout
	return debounce[R](c, params, key, delay, input, opts...)
}

// DebouncerClient provides workflow debouncing functionality using a Client.
// It is similar to Debouncer but uses a Client interface instead of a Context
// and takes a workflow name string instead of a workflow function.
type DebouncerClient[R any, P any] struct {
	WorkflowName string        // Name of the target workflow
	Client       Client        // DBOS client for operations
	Timeout      time.Duration // Maximum time before starting the workflow (0 = no timeout)

	params debouncerParams
}

// NewDebouncerClient creates a new debouncer client for the specified workflow.
//
// Parameters:
//   - workflowName: The name of the workflow to debounce
//   - client: The DBOS client to use for operations
//   - opts: Optional functional options for configuring the debouncer:
//   - WithDebouncerTimeout: Maximum time before starting the workflow (0 = no timeout) [optional]
//   - WithDebouncerQueue: Queue the debounced workflow runs on (default: the DBOS internal queue) [optional]
//   - WithDebouncerConfigName: Config name of the configured instance the workflow is bound to [required for instance methods]
//   - WithDebouncerClassName: Class name recorded on the debounced workflow [required for workflows other runtimes resolve by class name]
//
// Returns a pointer to a DebouncerClient instance that can be used to call Debounce.
func NewDebouncerClient[R any, P any](
	workflowName string,
	client Client,
	opts ...DebouncerOption,
) *DebouncerClient[R, P] {
	options := debouncerOptions{}
	for _, opt := range opts {
		opt(&options)
	}

	return &DebouncerClient[R, P]{
		WorkflowName: workflowName,
		Client:       client,
		Timeout:      options.timeout,
		params: debouncerParams{
			workflowName: workflowName,
			className:    options.className,
			configName:   options.resolveConfigName(),
			queueName:    options.queueName,
		},
	}
}

// Debounce delays workflow execution by a configurable delay amount, with each
// subsequent call pushing back the start time by the delay (up to an optional maximum timeout).
//
// Parameters:
//   - key: A unique key to group debounce calls (calls with the same key are debounced together)
//   - delay: Time by which to delay workflow execution
//   - input: Input parameters to pass to the workflow
//   - opts: Optional workflow options (e.g., WithWorkflowID, WithWorkflowAttributes, WithQueuePartitionKey, etc.)
//
// WithQueuePartitionKey enqueues the debounced workflow on that partition of the
// debouncer's queue, and debounces the key per partition: calls on another
// partition do not extend the pending workflow. A debounce with a config name
// (WithDebouncerConfigName) is likewise per configured instance.
//
// A durable object's method is debounced per object: name the object with
// WithDebounceObject; WithRunObject is refused. On an application's own Context, a
// debounce refuses a name registered there only as a durable object's method without
// WithDebounceObject, and an object whose type is registered there without a method
// of that name.
//
// Returns a WorkflowHandle that can be used to check status and retrieve results.
func (dc *DebouncerClient[R, P]) Debounce(key string, delay time.Duration, input P, opts ...WorkflowOption) (WorkflowHandle[R], error) {
	c, ok := dc.Client.(*dbosContext)
	if !ok || c == nil {
		return nil, errors.New("client is nil or an unsupported implementation")
	}
	params := dc.params
	params.timeout = dc.Timeout
	return debounce[R](c, params, key, delay, input, opts...)
}

// debounceDeduplicationID is the shared form: the workflow name, a dash, and the key when the partition key, the config
// name, and the object are unset; else the workflow name, a dash, and [queue_partition_key, config_name, object_name,
// object_id, key] in compact JSON, unset fields null.
func debounceDeduplicationID(workflowName, key, partitionKey, configName string, object *models.EnqueueObject) string {
	if partitionKey == "" && configName == "" && object == nil {
		return workflowName + "-" + key
	}
	field := func(s string) string {
		if s == "" {
			return "null"
		}
		return jsonString(s)
	}
	var objectName, objectID string
	if object != nil {
		objectName, objectID = object.Name, object.ID
	}
	return workflowName + "-[" + field(partitionKey) + "," + field(configName) + "," + field(objectName) + "," + field(objectID) + "," + jsonString(key) + "]"
}
