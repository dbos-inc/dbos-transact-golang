package dbos

import (
	"context"
	"fmt"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
)

// BindWorkflowContext returns a copy of client whose operations, called from the body of
// the workflow execution workflow runs, are durable steps of it named DBOSClient.<operation>,
// as are GetResult and GetStatus on the handles it returns. The copy belongs to that body
// and execution: do not use it in a step or after the body returns. It returns client
// unchanged outside a workflow body or when client was not created with NewClient.
// A client rebuilt with dbos.From is a plain client again.
// ReadStreamAsync is not recorded; BackfillSchedule, TriggerSchedule, WithEnqueueTransaction,
// WithSendTransaction, WithHandleSuspend, and WithWaitSuspend are refused.
//
//	remote := dbos.BindWorkflowContext(client, ctx)
//	handle, err := dbos.Enqueue[string](remote, "queue", "RemoteWorkflow", input)
func BindWorkflowContext(client Client, workflow Context) Client {
	host, ok := workflow.(*dbosContext)
	c, isClient := client.(*dbosContext)
	if !ok || !isClient || c.config == nil || !c.config.isClient || bodyStateOf(host) == nil {
		return client
	}
	return c.clone(boundClientCtx{Context: host, values: c.ctx})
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

// boundClientCtx is the workflow's context (cancellation, deadline, workflow state) with the client's values.
type boundClientCtx struct {
	context.Context
	values context.Context
}

func (c boundClientCtx) Value(key any) any {
	if key == workflowStateKey {
		return c.Context.Value(key)
	}
	return c.values.Value(key)
}

// clientDeadline is the deadline set on c itself; the host's is not the client's.
func (c *dbosContext) clientDeadline(host *dbosContext) (time.Time, bool) {
	deadline, ok := c.Deadline()
	if hostDeadline, hostSet := host.Deadline(); ok && hostSet && !deadline.Before(hostDeadline) {
		return time.Time{}, false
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

// boundWorkflow returns the workflow whose body the client c is bound to and c as a plain client, or nil.
func (c *dbosContext) boundWorkflow() (host, client *dbosContext) {
	if c.config == nil || !c.config.isClient {
		return nil, nil
	}
	st := bodyStateOf(c)
	if st == nil {
		return nil, nil
	}
	if host, _ = st.workflowCtx.(*dbosContext); host == nil {
		return nil, nil
	}
	return host, c.clone(context.WithValue(c.ctx, workflowStateKey, nil))
}

// clientStep runs fn as the step DBOSClient.<name> of host.
func clientStep[R any](host *dbosContext, name string, fn func() (R, error), opts ...StepOption) (R, error) {
	return RunAsStep(host, func(context.Context) (R, error) { return fn() }, append(opts, WithStepName("DBOSClient."+name))...)
}

// clientStepErr is clientStep for an operation that returns only an error.
func clientStepErr(host *dbosContext, name string, fn func() error, opts ...StepOption) error {
	_, err := clientStep(host, name, func() (any, error) { return nil, fn() }, opts...)
	return err
}

// clientMessageKey is the idempotency key of the i-th message a client sends in step stepID of host's workflow.
func (c *dbosContext) clientMessageKey(parent *workflowState, stepID, i int) string {
	key := sysdb.MessageIdempotencyKey(parent.shardKey, parent.workflowID, stepID, i)
	if app := c.ownerAppName(); app != "" {
		return app + ":" + key
	}
	return key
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

// clientQueueStep runs fn as a step of host that records the queue's configuration.
func clientQueueStep(host *dbosContext, name string, fn func() (Queue, error)) (Queue, error) {
	record, err := clientStep(host, name, func() (queueCheckpoint, error) {
		q, err := fn()
		if err != nil {
			return queueCheckpoint{}, err
		}
		return checkpointOf(q), nil
	})
	if err != nil {
		return nil, err
	}
	return record.queue(), nil
}

// clientQueuesStep is clientQueueStep for an operation returning several queues.
func clientQueuesStep(host *dbosContext, name string, fn func() ([]Queue, error)) ([]Queue, error) {
	records, err := clientStep(host, name, func() ([]queueCheckpoint, error) {
		queues, err := fn()
		if err != nil {
			return nil, err
		}
		records := make([]queueCheckpoint, len(queues))
		for i, q := range queues {
			records[i] = checkpointOf(q)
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

// clientStreamRecord is what a client step records of a stream read.
type clientStreamRecord struct {
	Values []streamEntryWithSerialization `json:"values"`
	Closed bool                           `json:"closed"`
}
