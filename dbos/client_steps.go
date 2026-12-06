package dbos

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
)

// BindWorkflowContext returns a copy of client whose operations, called from the body of
// the workflow execution workflow runs, are durable steps of it named DBOSClient.<operation>,
// as are GetResult and GetStatus on the handles it returns. The copy belongs to that body
// and execution: do not use it in a step or after the body returns. It returns client
// unchanged outside a workflow body or when client was not created with NewClient.
// A copy or a client rebuilt with dbos.From on a context is bound to the workflow that context belongs to, and plain on an unrelated context.
// ReadStreamAsync is not recorded; BackfillSchedule, TriggerSchedule, WithEnqueueTransaction,
// WithSendTransaction, and WithHandleSuspend are refused.
//
//	remote := dbos.BindWorkflowContext(client, ctx)
//	handle, err := dbos.Enqueue[string](remote, "queue", "RemoteWorkflow", input)
func BindWorkflowContext(client Client, workflow Context) Client {
	host, ok := workflow.(*dbosContext)
	if !ok || workflowBodyOf(host) == nil {
		return client
	}
	if c, ok := client.(*dbosContext); ok && c.config != nil && c.config.isClient {
		values := context.Context(c.ctx)
		if bound, isBound := bindingOf(c.ctx); isBound {
			values = bound.values // Rebinding a bound copy binds the client underneath it
		}
		return c.clone(boundClientCtx{Context: host, values: values})
	}
	return client
}

// workflowBodyOf returns ctx if it is running a workflow's body, and nil otherwise.
func workflowBodyOf(ctx *dbosContext) *dbosContext {
	if bodyStateOf(ctx) == nil {
		return nil
	}
	return ctx
}

// bodyStateOf returns the workflow state of ctx if it is running a workflow's body, and nil otherwise.
func bodyStateOf(ctx *dbosContext) *workflowState {
	if ctx == nil {
		return nil
	}
	st, ok := ctx.Value(workflowStateKey).(*workflowState)
	if !ok || st == nil || st.isWithinStep {
		return nil
	}
	return st
}

// boundClientCtx is cancelled with the workflow and carries the client's values.
type boundClientCtx struct {
	context.Context
	values context.Context
}

type boundClientKey struct{}

type hostKey struct{}

func (c boundClientCtx) Value(key any) any {
	if _, ok := key.(boundClientKey); ok {
		return c
	}
	return c.values.Value(key)
}

// bindingOf returns the binding BindWorkflowContext put on ctx, if any.
func bindingOf(ctx context.Context) (boundClientCtx, bool) {
	bound, ok := ctx.Value(boundClientKey{}).(boundClientCtx)
	return bound, ok
}

// hostOf returns the nearest workflow (not client) context in ctx's chain, or nil.
func hostOf(ctx context.Context) *dbosContext {
	if host, ok := ctx.Value(hostKey{}).(*dbosContext); ok {
		return host
	}
	return nil
}

// detachedCtx reports neither a binding, a host, nor a workflow state.
type detachedCtx struct{ context.Context }

func (c detachedCtx) Value(key any) any {
	switch key.(type) {
	case boundClientKey, hostKey:
		return nil
	}
	if key == workflowStateKey {
		return nil
	}
	return c.Context.Value(key)
}

// clientDeadline is the deadline the plain client would give c's operations: the client's own or one set on c, never the host's.
func (c *dbosContext) clientDeadline(host *dbosContext) (deadline time.Time, ok bool) {
	if d, set := c.Deadline(); set {
		if hostDeadline, hostSet := host.Deadline(); !hostSet || d.Before(hostDeadline) {
			deadline, ok = d, true
		}
	}
	if bound, isBound := bindingOf(c.ctx); isBound {
		if d, set := bound.values.Deadline(); set && (!ok || d.Before(deadline)) {
			deadline, ok = d, true
		}
	}
	return deadline, ok
}

// deadlineCtx is cancelled with its Context but reports deadline as its own.
type deadlineCtx struct {
	context.Context
	deadline time.Time
	ok       bool
}

func (c deadlineCtx) Deadline() (time.Time, bool) { return c.deadline, c.ok }

// unbound returns c with a context that reports neither a binding nor a workflow state.
func (c *dbosContext) unbound() *dbosContext {
	return c.clone(detachedCtx{c.ctx})
}

// boundWorkflow returns the workflow body c records its operations in and c unbound, or nil.
func (c *dbosContext) boundWorkflow() (host, client *dbosContext) {
	if c.config == nil || !c.config.isClient {
		return nil, nil
	}
	st, ok := c.ctx.Value(workflowStateKey).(*workflowState)
	inWorkflow := ok && st != nil
	if inWorkflow && st.isWithinStep {
		return nil, nil // A copy rebuilt on a step's context (From) follows the rules of a Context in that step
	}
	if bound, isBound := bindingOf(c.ctx); isBound {
		host = workflowBodyOf(hostOf(bound.Context))
	} else if inWorkflow {
		// A client rebuilt (From) on a context derived from a workflow body's is bound to that workflow
		if h := hostOf(c.ctx); bodyStateOf(h) == st {
			host = h
		}
	}
	if host == nil {
		return nil, nil
	}
	return host, c.unbound()
}

// clientStep runs fn as the step DBOSClient.<name> of host.
func clientStep[R any](host *dbosContext, name string, fn func() (R, error)) (R, error) {
	return RunAsStep(host, func(context.Context) (R, error) { return fn() }, WithStepName("DBOSClient."+name))
}

// clientStepErr is clientStep for an operation that returns only an error.
func clientStepErr(host *dbosContext, name string, fn func() error) error {
	_, err := clientStep(host, name, func() (any, error) { return nil, fn() })
	return err
}

// clientHandleRecord is what a client step records of a workflow handle.
type clientHandleRecord struct {
	WorkflowID string `json:"workflow_id"`
	ShardKey   string `json:"shard_key,omitempty"`
}

// clientHandleStep records the handle fn returns and rebuilds it on the bound client c.
func (c *dbosContext) clientHandleStep(host *dbosContext, name string, fn func() (WorkflowHandle[any], error)) (WorkflowHandle[any], error) {
	record, err := clientStep(host, name, func() (clientHandleRecord, error) {
		handle, err := fn()
		if err != nil {
			return clientHandleRecord{}, err
		}
		return clientHandleRecord{WorkflowID: handle.GetWorkflowID(), ShardKey: handleShardKey(handle)}, nil
	})
	if err != nil {
		return nil, err
	}
	return newWorkflowPollingHandle[any](c, record.WorkflowID, record.ShardKey), nil
}

// clientHandlesStep is clientHandleStep for an operation returning several handles.
func (c *dbosContext) clientHandlesStep(host *dbosContext, name string, fn func() ([]WorkflowHandle[any], error)) ([]WorkflowHandle[any], error) {
	records, err := clientStep(host, name, func() ([]clientHandleRecord, error) {
		handles, err := fn()
		if err != nil {
			return nil, err
		}
		records := make([]clientHandleRecord, len(handles))
		for i, handle := range handles {
			records[i] = clientHandleRecord{WorkflowID: handle.GetWorkflowID(), ShardKey: handleShardKey(handle)}
		}
		return records, nil
	})
	if err != nil {
		return nil, err
	}
	handles := make([]WorkflowHandle[any], len(records))
	for i, record := range records {
		handles[i] = newWorkflowPollingHandle[any](c, record.WorkflowID, record.ShardKey)
	}
	return handles, nil
}

// clientQueueRecord records a queue's configuration, with the fields QueueConfig keeps out of its JSON.
type clientQueueRecord struct {
	Config              QueueConfig   `json:"config"`
	BasePollingInterval time.Duration `json:"base_polling_interval"`
	MaxPollingInterval  time.Duration `json:"max_polling_interval"`
	DatabaseBacked      bool          `json:"database_backed"`
}

func queueRecord(q Queue) clientQueueRecord {
	cfg := q.Config()
	return clientQueueRecord{
		Config:              cfg,
		BasePollingInterval: cfg.BasePollingInterval,
		MaxPollingInterval:  cfg.MaxPollingInterval,
		DatabaseBacked:      cfg.DatabaseBacked,
	}
}

func (r clientQueueRecord) queue() Queue {
	cfg := r.Config
	cfg.BasePollingInterval = r.BasePollingInterval
	cfg.MaxPollingInterval = r.MaxPollingInterval
	cfg.DatabaseBacked = r.DatabaseBacked
	q := queueFromConfig(cfg)
	return &q
}

// clientQueueStep runs fn as a step of host that records the queue's configuration.
func clientQueueStep(host *dbosContext, name string, fn func() (Queue, error)) (Queue, error) {
	record, err := clientStep(host, name, func() (clientQueueRecord, error) {
		q, err := fn()
		if err != nil {
			return clientQueueRecord{}, err
		}
		return queueRecord(q), nil
	})
	if err != nil {
		return nil, err
	}
	return record.queue(), nil
}

// clientQueuesStep is clientQueueStep for an operation returning several queues.
func clientQueuesStep(host *dbosContext, name string, fn func() ([]Queue, error)) ([]Queue, error) {
	records, err := clientStep(host, name, func() ([]clientQueueRecord, error) {
		queues, err := fn()
		if err != nil {
			return nil, err
		}
		records := make([]clientQueueRecord, len(queues))
		for i, q := range queues {
			records[i] = queueRecord(q)
		}
		return records, nil
	})
	if err != nil {
		return nil, err
	}
	queues := make([]Queue, len(records))
	for i, record := range records {
		queues[i] = record.queue()
	}
	return queues, nil
}

// refusedInWorkflowBody is the error of a client operation that belongs in a step.
func refusedInWorkflowBody(operation string) error {
	return models.NewInvalidOptionError(fmt.Sprintf("DBOSClient.%s cannot be called from a workflow; call it from a step", operation))
}

// getEventAsStep records the event value as the client's database encoded it, for GetEvent to decode.
func getEventAsStep(host *dbosContext, client Client, targetWorkflowID, key string, timeout time.Duration) (any, error) {
	out, err := host.RunAsStep(host, func(context.Context) (any, error) {
		value, err := client.GetEvent(client, targetWorkflowID, key, timeout)
		result, ok := value.(*getEventResult)
		if !ok || result == nil {
			return nil, err
		}
		return rawStepOutput{value: result.value, serialization: result.serialization}, err
	}, WithStepName("DBOSClient.getEvent"))
	if err != nil {
		return nil, err
	}
	switch v := out.(type) {
	case rawStepOutput: // executed now
		return &getEventResult{value: v.value, serialization: v.serialization}, nil
	case stepCheckpointedOutcome: // replayed
		value, ok := v.value.(*string)
		if !ok {
			return nil, errors.New("getEvent checkpoint value is not *string")
		}
		return &getEventResult{value: value, serialization: v.serialization}, nil
	default:
		return nil, nil
	}
}

// clientStepInfoRecord records a StepInfo's error in its stored encoding: JSON cannot decode an error interface.
type clientStepInfoRecord struct {
	StepInfo
	Error string `json:"error,omitempty"`
}

// getWorkflowStepsAsStep lists a workflow's steps through client as a step of host.
func getWorkflowStepsAsStep(host *dbosContext, client Client, workflowID string, opts []GetWorkflowStepsOption) ([]StepInfo, error) {
	records, err := clientStep(host, "listWorkflowSteps", func() ([]clientStepInfoRecord, error) {
		steps, err := client.GetWorkflowSteps(client, workflowID, opts...)
		if err != nil || steps == nil {
			return nil, err
		}
		records := make([]clientStepInfoRecord, len(steps))
		for i, step := range steps {
			records[i] = clientStepInfoRecord{StepInfo: step, Error: serializeWorkflowError(nil, step.Error, "")}
			records[i].StepInfo.Error = nil
		}
		return records, nil
	})
	if err != nil || records == nil {
		return nil, err
	}
	steps := make([]StepInfo, len(records))
	for i, record := range records {
		steps[i] = record.StepInfo
		steps[i].Error = deserializeWorkflowError(&record.Error)
	}
	return steps, nil
}

// clientStreamRecord is what a client step records of a stream read.
type clientStreamRecord struct {
	Values []clientStreamEntry `json:"values"`
	Closed bool                `json:"closed"`
}

type clientStreamEntry struct {
	Value         string `json:"value"`
	Serialization string `json:"serialization"`
}

// readStreamAsStep records each value as the client's database encoded it, for ReadStream to decode.
func readStreamAsStep(host *dbosContext, client Client, workflowID, key string, opts []ReadStreamOption) ([]any, bool, error) {
	record, err := clientStep(host, "readStream", func() (clientStreamRecord, error) {
		values, closed, err := client.ReadStream(client, workflowID, key, opts...)
		if err != nil {
			return clientStreamRecord{}, err
		}
		record := clientStreamRecord{Values: make([]clientStreamEntry, len(values)), Closed: closed}
		for i, value := range values {
			entry, ok := value.(streamEntryWithSerialization)
			if !ok {
				return clientStreamRecord{}, fmt.Errorf("stream value is not streamEntryWithSerialization, got %T", value)
			}
			record.Values[i] = clientStreamEntry{Value: entry.value, Serialization: entry.serialization}
		}
		return record, nil
	})
	if err != nil {
		return nil, false, err
	}
	values := make([]any, len(record.Values))
	for i, entry := range record.Values {
		values[i] = streamEntryWithSerialization{value: entry.Value, serialization: entry.Serialization}
	}
	return values, record.Closed, nil
}
