package dbos

import (
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
)

// recoverPendingWorkflows re-enqueues pending workflows owned by the specified executors on this application version and returns handles to them.
func recoverPendingWorkflows(ctx *dbosContext, executorIDs []string) ([]WorkflowHandle[any], error) {
	recovered, err := recoverExecutorWorkflows(ctx, executorIDs, ctx.applicationVersion)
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
