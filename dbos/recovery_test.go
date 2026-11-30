package dbos

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func handleIDs[R any](handles []WorkflowHandle[R]) []string {
	ids := make([]string, 0, len(handles))
	for _, h := range handles {
		ids = append(ids, h.GetWorkflowID())
	}
	return ids
}

func markWorkflowPending(t *testing.T, ctx Context, workflowID, executorID string) {
	t.Helper()
	setWorkflowStatusPending(t, ctx, workflowID)
	setWorkflowExecutorID(t, ctx, workflowID, executorID)
}

func TestRecoverWorkflows(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	var count atomic.Int64
	target := func(ctx Context, x int) (int, error) {
		count.Add(1)
		return x, nil
	}
	recovering := func(ctx Context, executorIDs []string) ([]string, error) {
		handles, err := RecoverWorkflows[any](ctx, executorIDs)
		return handleIDs(handles), err
	}
	withRecoveringStep := func(ctx Context, executorIDs []string) ([]string, error) {
		return RunAsStep(ctx, func(stepCtx context.Context) ([]string, error) {
			handles, err := RecoverWorkflows[any](stepCtx.(Context), executorIDs)
			return handleIDs(handles), err
		}, WithStepName("recovering-step"))
	}
	RegisterWorkflow(dbosCtx, target, WithWorkflowName("recover-workflows-target"))
	RegisterWorkflow(dbosCtx, recovering, WithWorkflowName("recover-workflows-recovering"))
	RegisterWorkflow(dbosCtx, withRecoveringStep, WithWorkflowName("recover-workflows-recovering-step"))

	_, err := RecoverWorkflows[int](dbosCtx, []string{"dead-executor"})
	require.Error(t, err, "recovery must be refused before Launch")
	dbosErr, ok := err.(*Error)
	require.True(t, ok, "expected Error, got %T", err)
	assert.Equal(t, ErrorCodeInitialization, dbosErr.Code)

	require.NoError(t, Launch(dbosCtx))

	wfID := uuid.NewString()
	handle, err := RunWorkflow(dbosCtx, target, 5, WithWorkflowID(wfID))
	require.NoError(t, err)
	result, err := handle.GetResult()
	require.NoError(t, err)
	require.Equal(t, 5, result)
	markWorkflowPending(t, dbosCtx, wfID, "dead-executor")

	// Only the named executors' workflows are recovered
	handles, err := RecoverWorkflows[int](dbosCtx, nil)
	require.NoError(t, err)
	assert.Empty(t, handles)
	handles, err = RecoverWorkflows[int](dbosCtx, []string{"other-executor"})
	require.NoError(t, err)
	assert.Empty(t, handles)
	handles, err = RecoverWorkflows[int](dbosCtx, []string{"dead-executor"})
	require.NoError(t, err)
	require.Equal(t, []string{wfID}, handleIDs(handles))
	result, err = handles[0].GetResult()
	require.NoError(t, err)
	assert.Equal(t, 5, result)
	assert.Equal(t, int64(2), count.Load())
	status, err := handles[0].GetStatus()
	require.NoError(t, err)
	assert.Equal(t, dbosCtx.GetExecutorID(), status.ExecutorID)
	assert.Equal(t, 2, status.Attempts)

	// A workflow owned by a live executor is not recovered for the dead one
	markWorkflowPending(t, dbosCtx, wfID, dbosCtx.GetExecutorID())
	handles, err = RecoverWorkflows[int](dbosCtx, []string{"dead-executor"})
	require.NoError(t, err)
	assert.Empty(t, handles)

	// Recovery is refused within a workflow or step and re-enqueues nothing
	markWorkflowPending(t, dbosCtx, wfID, "dead-executor")
	for _, wf := range []Workflow[[]string, []string]{recovering, withRecoveringStep} {
		h, err := RunWorkflow(dbosCtx, wf, []string{"dead-executor"})
		require.NoError(t, err)
		_, err = h.GetResult()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "within a workflow or step")
	}
	untouched, err := RetrieveWorkflow[int](dbosCtx, wfID)
	require.NoError(t, err)
	status, err = untouched.GetStatus()
	require.NoError(t, err)
	assert.Equal(t, WorkflowStatusPending, status.Status)
	assert.Equal(t, "dead-executor", status.ExecutorID)
	assert.Equal(t, int64(2), count.Load())
}

func TestRecoverWorkflowsAnyVersion(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t, testLeakIgnores...) })
	const queueName = "recover-any-version"
	databaseURL := backendDatabaseURL(t)
	resetTestDatabase(t, databaseURL)

	target := func(ctx Context, x string) (string, error) { return x, nil }
	launch := func(version string) (Context, Queue) {
		ctx, err := NewContext(context.Background(), Config{
			DatabaseURL:        databaseURL,
			AppName:            "test-app",
			ApplicationVersion: version,
		})
		require.NoError(t, err)
		RegisterWorkflow(ctx, target, WithWorkflowName("recover-any-version-target"))
		queue, err := RegisterQueue(ctx, queueName, WithGlobalConcurrency(1), WithQueueOnConflict(QueueConflictAlwaysUpdate))
		require.NoError(t, err)
		require.NoError(t, Launch(ctx))
		t.Cleanup(func() { Shutdown(ctx, 30*time.Second) })
		return ctx, queue
	}
	pendingOnQueue := func(ctx Context) int {
		sysDB := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)
		query := sysDB.Dialect().RewriteQuery(fmt.Sprintf(
			`SELECT COUNT(*) FROM %sworkflow_status WHERE queue_name = $1 AND status = $2`,
			sysDB.Dialect().SchemaPrefix(sysDB.Schema())))
		var n int
		require.NoError(t, sysDB.Pool().QueryRow(context.Background(), query, queueName, WorkflowStatusPending).Scan(&n))
		return n
	}

	v1, queue := launch("v1")
	wfID := uuid.NewString()
	handle, err := RunWorkflow(v1, target, "v1", WithWorkflowID(wfID), WithQueue(queue))
	require.NoError(t, err)
	result, err := handle.GetResult()
	require.NoError(t, err)
	require.Equal(t, "v1", result)
	markWorkflowPending(t, v1, wfID, "dead-executor")
	Shutdown(v1, 30*time.Second)

	// A v2 process recovers the dead executor's v1 workflow, freeing the queue's only slot
	v2, queue := launch("v2")
	require.Equal(t, 1, pendingOnQueue(v2))
	handles, err := RecoverWorkflows[string](v2, []string{"dead-executor"})
	require.NoError(t, err)
	require.Equal(t, []string{wfID}, handleIDs(handles))
	require.Equal(t, 0, pendingOnQueue(v2))

	// v2 runs its own work but skips the older v1 workflow ahead of it
	v2Handle, err := RunWorkflow(v2, target, "v2", WithQueue(queue))
	require.NoError(t, err)
	result, err = v2Handle.GetResult()
	require.NoError(t, err)
	assert.Equal(t, "v2", result)
	status, err := handles[0].GetStatus()
	require.NoError(t, err)
	assert.Equal(t, WorkflowStatusEnqueued, status.Status)
	assert.Equal(t, "v1", status.ApplicationVersion)
	Shutdown(v2, 30*time.Second)

	// A v1 process runs it
	v1, _ = launch("v1")
	retrieved, err := RetrieveWorkflow[string](v1, wfID)
	require.NoError(t, err)
	result, err = retrieved.GetResult()
	require.NoError(t, err)
	assert.Equal(t, "v1", result)
}
