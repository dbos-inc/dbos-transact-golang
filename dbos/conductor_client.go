package dbos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"
)

const conductorClientFeature = "A Client with a ConductorAPIKey"

// How often a Client through Conductor asks again for an event that is not set yet.
const conductorEventPollInterval = time.Second

// ConductorRequestError is a request that Conductor refused or could not relay, or that an executor failed; the Client never sends it again itself.
type ConductorRequestError struct {
	Message   string
	Code      int  // Conductor's error code; 0 for an executor's own error
	Retriable bool // Whether the same request may succeed later
}

func (e *ConductorRequestError) Error() string { return e.Message }

// newConductorClient is NewClient for a Client that reaches its application through Conductor.
func newConductorClient(ctx context.Context, config ClientConfig) (Client, error) {
	switch {
	case config.DatabaseURL != "" || config.SystemDBPool != nil || config.SQLiteSystemDB != nil:
		return nil, models.NewInitializationError("a Client takes either a ConductorAPIKey or a system database, not both")
	case config.ConductorAPIKey == "":
		return nil, models.NewInitializationError("a ConductorURL requires a ConductorAPIKey")
	case config.AppName == "":
		return nil, models.NewInitializationError("a Client with a ConductorAPIKey requires the AppName of the application it reaches")
	case config.Sharding:
		return nil, models.NewInitializationError("Sharding is not supported with a ConductorAPIKey")
	}
	factory := registeredConductorClientFactory()
	if factory == nil {
		return nil, enterpriseUnavailableError(conductorClientFeature)
	}
	conductorURL := config.ConductorURL
	if conductorURL == "" {
		conductorURL = defaultConductorURL()
	}
	logger := config.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	}
	if ctx == nil {
		ctx = context.Background()
	}
	transport, err := factory(ConductorClientOptions{
		AppName: config.AppName,
		URL:     conductorURL,
		APIKey:  config.ConductorAPIKey,
		Logger:  logger,
	})
	if err != nil {
		return nil, models.NewInitializationError(fmt.Sprintf("failed to initialize the Conductor connection: %v", err))
	}
	base, cancel := context.WithCancelCause(ctx)
	c := &dbosContext{
		ctx:                         base,
		rootCtx:                     base,
		ctxCancelFunc:               cancel,
		root:                        true,
		launched:                    &atomic.Bool{},
		launchStarted:               &atomic.Bool{},
		kafkaRegistration:           &kafkaRegistration{},
		workflowsWg:                 &sync.WaitGroup{},
		workflowRegistry:            &sync.Map{},
		workflowCustomNametoFQN:     &sync.Map{},
		activeExecutions:            &sync.Map{},
		dataSources:                 &dataSourceRegistry{},
		workflowScheduler:           cron.New(cron.WithSeconds()),
		scheduleEntryIDs:            make(map[string]cron.EntryID),
		scheduleInstalledSignatures: make(map[string]scheduleSignature),
		config: &Config{
			AppName:      config.AppName,
			Logger:       logger,
			Serializer:   config.Serializer,
			ConductorURL: conductorURL,
			ExecutorID:   "local",
			isClient:     true,
		},
		logger:          logger,
		serializer:      config.Serializer,
		executorID:      "local",
		conductorClient: transport,
	}
	if err := c.CheckConnection(c); err != nil {
		if shutdownErr := transport.Shutdown(5 * time.Second); shutdownErr != nil {
			logger.Warn("Failed to stop the Conductor connection", "error", shutdownErr)
		}
		cancel(err)
		return nil, err
	}
	return c, nil
}

// conductorRefusal is the error of an operation a Client cannot carry through Conductor.
func conductorRefusal(operation string) error {
	return models.NewInvalidOptionError(fmt.Sprintf("%s is not supported on a Client that reaches its application through Conductor", operation))
}

// conductorShardKeys is the shard key bound on c for each workflow ID, "" where none is.
func (c *dbosContext) conductorShardKeys(workflowIDs []string) []string {
	keys := make([]string, len(workflowIDs))
	for i, id := range workflowIDs {
		keys[i] = sysdb.BoundShardKey(c, id)
	}
	return keys
}

// listThroughConductor lists workflows as stored; IDs all bound to shard keys narrow the listing to those keys.
func (c *dbosContext) listThroughConductor(ctx context.Context, input sysdb.ListWorkflowsDBInput) ([]WorkflowStatus, error) {
	if len(input.WorkflowIDs) > 0 && input.ShardKeys == nil {
		keys := c.conductorShardKeys(input.WorkflowIDs)
		if !slices.Contains(keys, "") {
			slices.Sort(keys)
			input.ShardKeys = slices.Compact(keys)
		}
	}
	return c.conductorClient.ListWorkflows(ctx, ConductorListInput{
		WorkflowIDs:        input.WorkflowIDs,
		WorkflowName:       input.WorkflowName,
		QueueName:          input.QueueName,
		QueuesOnly:         input.QueuesOnly,
		WorkflowIDPrefix:   input.WorkflowIDPrefix,
		AuthenticatedUser:  input.AuthenticatedUser,
		StartTime:          input.StartTime,
		EndTime:            input.EndTime,
		Status:             input.Status,
		ApplicationVersion: input.ApplicationVersion,
		ExecutorIDs:        input.ExecutorIDs,
		ForkedFrom:         input.ForkedFrom,
		ParentWorkflowID:   input.ParentWorkflowID,
		CompletedAfter:     input.CompletedAfter,
		CompletedBefore:    input.CompletedBefore,
		DequeuedAfter:      input.DequeuedAfter,
		DequeuedBefore:     input.DequeuedBefore,
		WasForkedFrom:      input.WasForkedFrom,
		IsFork:             input.IsFork,
		HasParent:          input.HasParent,
		Attributes:         input.Attributes,
		ScheduleName:       input.ScheduleName,
		ApplicationName:    input.ApplicationName,
		ShardKeys:          input.ShardKeys,
		ParentShardKeys:    input.ParentShardKeys,
		Limit:              input.Limit,
		Offset:             input.Offset,
		SortDesc:           input.SortDesc,
		LoadInput:          input.LoadInput,
		LoadOutput:         input.LoadOutput,
	})
}

// enqueueThroughConductor sends an enqueue, its input encoded as an enqueue into the system database encodes it.
func (c *dbosContext) enqueueThroughConductor(queueName, workflowName string, input any, params *models.EnqueueOptions) (WorkflowHandle[any], error) {
	switch {
	case params.TxSet:
		return nil, conductorRefusal("WithEnqueueTransaction")
	case params.IsDebounced:
		return nil, conductorRefusal("Debouncing")
	case params.AssumedRole != "":
		return nil, conductorRefusal("WithEnqueueAssumedRole")
	case len(queueName) == 0:
		return nil, models.NewInvalidOptionError("queue name is required")
	case len(workflowName) == 0:
		return nil, models.NewInvalidOptionError("workflow name is required")
	case len(params.QueuePartitionKey) > 0 && len(params.DeduplicationID) > 0:
		return nil, models.NewInvalidOptionError("partition key and deduplication ID cannot be used together")
	case params.DeduplicationPolicy != DeduplicationPolicyReject && len(params.DeduplicationID) == 0:
		return nil, models.NewInvalidOptionError("a deduplication policy requires a deduplication ID")
	case params.Priority > uint(math.MaxInt):
		return nil, models.NewInvalidOptionError(fmt.Sprintf("priority %d exceeds maximum allowed value %d", params.Priority, math.MaxInt))
	}
	var shardKey string
	if params.ShardKey != nil {
		if *params.ShardKey == "" {
			return nil, models.NewInvalidOptionError("invalid shard key: a shard key must be a non-empty string")
		}
		shardKey = *params.ShardKey
	}
	var encodedInput *string
	var serialization string
	if params.Serialized != nil {
		encodedInput, serialization = params.Serialized.Input, params.Serialized.Serialization
	} else {
		_, isPortableArgs := input.(PortableWorkflowArgs)
		var configName string
		if params.ConfigName != nil {
			configName = *params.ConfigName
		}
		portable := params.IsPortableWorkflow || isPortableArgs || c.isRegisteredPortable(workflowName, configName)
		var err error
		if encodedInput, serialization, err = encodeWorkflowInput(c, input, portable); err != nil {
			return nil, err
		}
	}
	// Chosen here, so an enqueue Conductor relays twice enqueues once.
	workflowID := params.WorkflowID
	if workflowID == "" {
		workflowID = uuid.New().String()
	}
	request := ConductorEnqueueInput{
		WorkflowName:          workflowName,
		QueueName:             queueName,
		WorkflowID:            workflowID,
		WorkflowIDReusePolicy: params.WorkflowIDReuse,
		ApplicationVersion:    params.ApplicationVersion,
		Timeout:               params.WorkflowTimeout,
		Delay:                 params.DelayDuration,
		DeduplicationID:       params.DeduplicationID,
		DeduplicationPolicy:   params.DeduplicationPolicy,
		Priority:              params.Priority,
		QueuePartitionKey:     params.QueuePartitionKey,
		AuthenticatedUser:     params.AuthenticatedUser,
		AuthenticatedRoles:    params.AuthenticatedRoles,
		ClassName:             params.ClassName,
		ConfigName:            params.ConfigName,
		Attributes:            params.Attributes,
		ApplicationName:       params.ApplicationName,
		ShardKey:              shardKey,
		Input:                 encodedInput,
		Serialization:         serialization,
		CreatorXID:            uuid.New().String(),
	}
	if params.Parent != nil {
		request.ParentWorkflowID = params.Parent.WorkflowID
		request.ParentShardKey = params.Parent.ShardKey
		request.CreatorXID = params.Parent.CreatorXID
	}
	enqueuedID, err := c.conductorClient.Enqueue(c, request)
	if err != nil {
		return nil, err
	}
	return newWorkflowPollingHandle[any](c, enqueuedID, shardKey), nil
}

// sendThroughConductor sends messages encoded as a send into the system database encodes them.
func (c *dbosContext) sendThroughConductor(messages []SendMessage, options *sendOptions) error {
	if options.txSet {
		return conductorRefusal("WithSendTransaction")
	}
	sendSer := resolveEncoder(c)
	if options.usePortableSerializer {
		sendSer = newPortableSerializer[any]()
	}
	rows := make([]sysdb.WorkflowSendRow, len(messages))
	for i, m := range messages {
		encoded, err := sendSer.Encode(m.Message)
		if err != nil {
			return fmt.Errorf("failed to serialize message[%d]: %w", i, err)
		}
		shardKey := m.ShardKey
		if shardKey == "" {
			shardKey = sysdb.BoundShardKey(c, m.DestinationID)
		}
		// Chosen here, so a send Conductor relays twice delivers once.
		idempotencyKey := m.IdempotencyKey
		if idempotencyKey == "" {
			idempotencyKey = uuid.New().String()
		}
		rows[i] = sysdb.WorkflowSendRow{
			DestinationID:  m.DestinationID,
			Message:        encoded,
			Topic:          m.Topic,
			Serialization:  sendSer.Name(),
			IdempotencyKey: idempotencyKey,
			ShardKey:       shardKey,
		}
	}
	return c.conductorClient.Send(c, sysdb.WorkflowSendInput{Messages: rows, SendToForks: options.sendToForks})
}

// getEventThroughConductor reads the event every second until it is set or timeout passes.
func (c *dbosContext) getEventThroughConductor(targetWorkflowID, key string, timeout time.Duration) (any, error) {
	deadline := time.Now().Add(timeout)
	shardKey := sysdb.BoundShardKey(c, targetWorkflowID)
	for {
		value, serialization, err := c.conductorClient.GetEvent(c, targetWorkflowID, key, shardKey)
		if err != nil {
			return nil, err
		}
		if value != nil {
			if serialization == "" {
				serialization = resolveEncoder(c).Name()
			}
			return &getEventResult{Value: value, Serialization: serialization}, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, models.NewTimeoutError("", "DBOS.getEvent", fmt.Sprintf("no event found for key '%s' within %v", key, timeout), context.DeadlineExceeded)
		}
		select {
		case <-time.After(min(conductorEventPollInterval, remaining)):
		case <-c.Done():
			return nil, context.Cause(c)
		}
	}
}

// awaitResultThroughConductor lists the workflow, without its input, every pollInterval until it is no longer active.
func (c *dbosContext) awaitResultThroughConductor(ctx context.Context, workflowID, shardKey string, pollInterval time.Duration) (*sysdb.AwaitWorkflowResultOutput, error) {
	input := sysdb.ListWorkflowsDBInput{WorkflowIDs: []string{workflowID}, LoadOutput: true}
	if shardKey != "" {
		input.ShardKeys = []string{shardKey}
	}
	if pollInterval <= 0 {
		pollInterval = sysdb.DBRetryInterval
	}
	for {
		listed, err := c.listThroughConductor(ctx, input)
		if err != nil {
			if ctx.Err() != nil {
				return nil, models.NewTimeoutError(workflowID, "", "timed out awaiting workflow result", ctx.Err())
			}
			return nil, err
		}
		if len(listed) > 0 {
			workflow := listed[0]
			result := &sysdb.AwaitWorkflowResultOutput{Serialization: workflow.Serialization}
			switch workflow.Status {
			case WorkflowStatusSuccess:
				output, _ := workflow.Output.(*string)
				if output == nil {
					return nil, withheldByExecutor("output")
				}
				result.Output = output
				return result, nil
			case WorkflowStatusError:
				if workflow.Error == nil {
					return nil, withheldByExecutor("error")
				}
				stored := workflow.Error.Error()
				result.ErrStr = &stored
				return result, nil
			case WorkflowStatusCancelled:
				return nil, models.NewAwaitedWorkflowCancelledError(workflowID)
			case WorkflowStatusMaxRecoveryAttemptsExceeded:
				return nil, &Error{
					Message:    fmt.Sprintf("Workflow %s has been moved to the dead-letter queue after exceeding its maximum recovery attempts", workflowID),
					Code:       ErrorCodeDeadLetterQueue,
					WorkflowID: workflowID,
				}
			}
		}
		select {
		case <-time.After(pollInterval):
		case <-ctx.Done():
			return nil, models.NewTimeoutError(workflowID, "", "timed out awaiting workflow result", ctx.Err())
		}
	}
}

// withheldByExecutor is the error of a completed workflow listed without the value a result needs.
func withheldByExecutor(what string) error {
	return fmt.Errorf("the application's executor did not return the workflow's %s: it runs in Conductor metadata-only mode", what)
}

// checkAttributes refuses attributes that cannot be sent as JSON.
func checkAttributes(attributes map[string]any) error {
	if _, err := json.Marshal(attributes); err != nil {
		return models.NewInvalidOptionError(fmt.Sprintf("workflow attributes must be JSON-serializable: %v", err))
	}
	return nil
}

func (c *dbosContext) CheckConnection(_ Client) error {
	if host, _ := c.boundWorkflow(); host != nil {
		return refusedInWorkflowBody("checkConnection")
	}
	if c.conductorClient != nil {
		return c.conductorClient.CheckConnection(c)
	}
	return c.systemDB.Pool().Ping(c)
}

// CheckConnection fails unless ctx reaches its system database, or for a Client created with a
// ConductorAPIKey, Conductor. Call it outside a workflow body, or from a step.
func CheckConnection(ctx Client) error {
	if ctx == nil {
		return fmt.Errorf("ctx cannot be nil")
	}
	return ctx.CheckConnection(ctx)
}

// retrieveRecord finds the workflow and its shard key; a failed listing's error is returned as is.
func (c *dbosContext) retrieveRecord(workflowID string) (clientHandleRecord, error) {
	var shardKey string
	var listed []WorkflowStatus
	var err error
	if c.conductorClient != nil {
		listed, err = c.listThroughConductor(c, sysdb.ListWorkflowsDBInput{WorkflowIDs: []string{workflowID}})
		if len(listed) > 0 {
			shardKey = listed[0].ShardKey
		}
	} else {
		if shardKey, err = c.systemDB.KeyHint(c, workflowID); err != nil {
			return clientHandleRecord{}, err
		}
		listed, err = c.listStoredWorkflows(c, sysdb.ListWorkflowsDBInput{WorkflowIDs: []string{workflowID}})
	}
	if err != nil {
		return clientHandleRecord{}, err
	}
	if len(listed) == 0 {
		return clientHandleRecord{}, models.NewNonExistentWorkflowError(workflowID)
	}
	return clientHandleRecord{WorkflowID: workflowID, ShardKey: shardKey}, nil
}

// retrieveError is err of a failed retrieve, prefixed with what failed unless the workflow does not exist.
func retrieveError(what string, err error) error {
	if errors.Is(err, &Error{Code: ErrorCodeNonExistentWorkflow}) {
		return err
	}
	return fmt.Errorf("%s: %w", what, err)
}

// workflowsThroughConductor is the request of a cancel, delete or resume; an empty ID list sends nothing.
func (c *dbosContext) workflowsThroughConductor(workflowIDs []string, input ConductorWorkflowsInput, send func(context.Context, ConductorWorkflowsInput) error) error {
	if len(workflowIDs) == 0 {
		return nil
	}
	input.WorkflowIDs = workflowIDs
	input.ShardKeys = c.conductorShardKeys(workflowIDs)
	return send(c, input)
}

func (c *dbosContext) resumeThroughConductor(workflowIDs []string, queueName, queuePartitionKey string) ([]WorkflowHandle[any], error) {
	err := c.workflowsThroughConductor(workflowIDs, ConductorWorkflowsInput{QueueName: queueName, QueuePartitionKey: queuePartitionKey}, c.conductorClient.ResumeWorkflows)
	if err != nil {
		return nil, err
	}
	keys := c.conductorShardKeys(workflowIDs)
	handles := make([]WorkflowHandle[any], len(workflowIDs))
	for i, id := range workflowIDs {
		handles[i] = newWorkflowPollingHandle[any](c, id, keys[i])
	}
	return handles, nil
}

func (c *dbosContext) setDelayThroughConductor(workflowID string, opts []SetWorkflowDelayOption) error {
	params, err := delayOptions(opts)
	if err != nil {
		return err
	}
	return c.conductorClient.SetWorkflowDelay(c, ConductorDelayInput{
		WorkflowID: workflowID,
		Delay:      params.delay,
		DelayUntil: params.delayUntil,
		ShardKey:   sysdb.BoundShardKey(c, workflowID),
	})
}

func (c *dbosContext) rewindThroughConductor(params *models.RewindWorkflowInput) (WorkflowHandle[any], error) {
	if len(params.DataSources) > 0 {
		return nil, conductorRefusal("WithRewindDataSources")
	}
	if params.StartStep > uint(math.MaxInt) {
		return nil, models.NewInvalidOptionError(fmt.Sprintf("startStep %d exceeds maximum allowed value %d", params.StartStep, math.MaxInt))
	}
	shardKey := sysdb.BoundShardKey(c, params.WorkflowID)
	err := c.conductorClient.RewindWorkflow(c, ConductorRewindInput{
		WorkflowID:         params.WorkflowID,
		StartStep:          int(params.StartStep),
		ApplicationVersion: params.ApplicationVersion,
		QueueName:          params.QueueName,
		QueuePartitionKey:  params.QueuePartitionKey,
		ShardKey:           shardKey,
	})
	if err != nil {
		return nil, err
	}
	return newWorkflowPollingHandle[any](c, params.WorkflowID, shardKey), nil
}

func (c *dbosContext) forkThroughConductor(input ForkWorkflowInput) (WorkflowHandle[any], error) {
	switch {
	case len(input.ReplacementChildren) > 0:
		return nil, conductorRefusal("ForkWorkflowInput.ReplacementChildren")
	case input.Timeout != 0:
		return nil, conductorRefusal("ForkWorkflowInput.Timeout")
	case input.OriginalWorkflowID == "":
		return nil, models.NewInvalidOptionError("original workflow ID cannot be empty")
	case input.QueuePartitionKey != "" && input.QueueName == "":
		return nil, models.NewInvalidOptionError("queue partition key requires a queue name")
	case input.StartStep > uint(math.MaxInt):
		return nil, models.NewInvalidOptionError(fmt.Sprintf("start step too large: %d", input.StartStep))
	}
	// Chosen here, so a fork Conductor relays twice forks once.
	newID := input.ForkedWorkflowID
	if newID == "" {
		newID = uuid.New().String()
	}
	// Forks live under their originals' shard key.
	shardKey := sysdb.BoundShardKey(c, input.OriginalWorkflowID)
	forkedID, err := c.conductorClient.ForkWorkflow(c, ConductorForkInput{
		WorkflowID:         input.OriginalWorkflowID,
		StartStep:          int(input.StartStep),
		ApplicationVersion: input.ApplicationVersion,
		NewWorkflowID:      newID,
		QueueName:          input.QueueName,
		QueuePartitionKey:  input.QueuePartitionKey,
		ShardKey:           shardKey,
	})
	if err != nil {
		return nil, err
	}
	return newWorkflowPollingHandle[any](c, forkedID, shardKey), nil
}
