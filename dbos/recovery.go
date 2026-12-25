package dbos

import (
	"errors"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
)

// recoverPendingWorkflows re-enqueues pending workflows owned by the specified executors on this application version and returns handles to them.
func recoverPendingWorkflows(ctx *dbosContext, executorIDs []string) ([]WorkflowHandle[any], error) {
	recovered, err := recoverExecutorWorkflows(ctx, executorIDs, ctx.GetApplicationVersion())
	if err != nil {
		return nil, err
	}
	return recoveredHandles(ctx, recovered), nil
}

// recoverExecutorWorkflows re-enqueues the executors' PENDING workflows of appVersion, or of every version if appVersion is empty, and returns those re-enqueued.
func recoverExecutorWorkflows(ctx *dbosContext, executorIDs []string, appVersion string) ([]sysdb.RecoveredWorkflow, error) {
	return sysdb.RetryWithResult(ctx, func() ([]sysdb.RecoveredWorkflow, error) {
		return ctx.systemDB.ReenqueueForRecovery(ctx, executorIDs, appVersion, models.InternalQueueName)
	}, sysdb.WithRetrierLogger(ctx.logger))
}

func recoveredHandles(ctx *dbosContext, recovered []sysdb.RecoveredWorkflow) []WorkflowHandle[any] {
	workflowHandles := make([]WorkflowHandle[any], 0, len(recovered))
	for _, workflow := range recovered {
		workflowHandles = append(workflowHandles, newWorkflowPollingHandle[any](ctx, workflow.ID, workflow.ShardKey))
	}
	return workflowHandles
}

func (c *dbosContext) RecoverWorkflows(_ Context, executorIDs []string) ([]WorkflowHandle[any], error) {
	if !c.launched.Load() {
		return nil, models.NewInitializationError("DBOS must be launched before recovering workflows; call Launch first")
	}
	// Recovery can re-enqueue the calling workflow, fencing it out of its own execution.
	if state, ok := c.Value(workflowStateKey).(*workflowState); ok && state != nil {
		return nil, errors.New("DBOS.RecoverWorkflows cannot be called from within a workflow or step")
	}
	return recoverAnyVersion(c, executorIDs)
}

// recoverAnyVersion re-enqueues the executors' PENDING workflows of every application version and logs how many it moved per executor.
func recoverAnyVersion(c *dbosContext, executorIDs []string) ([]WorkflowHandle[any], error) {
	recovered, err := recoverExecutorWorkflows(c, executorIDs, "")
	if err != nil {
		return nil, err
	}
	counts := make(map[string]int, len(executorIDs))
	for _, workflow := range recovered {
		counts[workflow.ExecutorID]++
	}
	logged := make(map[string]bool, len(executorIDs))
	for _, executorID := range executorIDs {
		if !logged[executorID] {
			logged[executorID] = true
			c.logger.Info("Recovering workflows", "count", counts[executorID], "executor_id", executorID)
		}
	}
	return recoveredHandles(c, recovered), nil
}

// RecoverWorkflows re-enqueues the given executors' PENDING workflows, on every application version, and returns handles to them.
func RecoverWorkflows[R any](ctx Context, executorIDs []string) ([]WorkflowHandle[R], error) {
	if ctx == nil {
		return nil, errors.New("ctx cannot be nil")
	}
	anyHandles, err := ctx.RecoverWorkflows(ctx, executorIDs)
	if err != nil {
		return nil, err
	}
	handles := make([]WorkflowHandle[R], 0, len(anyHandles))
	for _, h := range anyHandles {
		handles = append(handles, typedHandle[R](ctx, h))
	}
	return handles, nil
}
