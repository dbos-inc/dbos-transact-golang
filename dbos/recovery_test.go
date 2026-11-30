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

func TestRecoverPendingWorkflowsAnyVersion(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t, testLeakIgnores...) })
	const executorID = "test-app-version-recovery"
	databaseURL := backendDatabaseURL(t)
	resetTestDatabase(t, databaseURL)

	target := func(ctx Context, x string) (string, error) { return x, nil }
	launch := func(version string) *dbosContext {
		ctx, err := NewContext(context.Background(), Config{
			DatabaseURL:        databaseURL,
			AppName:            "test-app",
			ApplicationVersion: version,
			ExecutorID:         executorID,
		})
		require.NoError(t, err)
		RegisterWorkflow(ctx, target, WithWorkflowName("recover-pending-any-version-target"))
		require.NoError(t, Launch(ctx))
		t.Cleanup(func() { Shutdown(ctx, 30*time.Second) })
		return ctx.(*dbosContext)
	}

	v1 := launch("v1")
	wfID := uuid.NewString()
	handle, err := RunWorkflow(v1, target, "v1", WithWorkflowID(wfID))
	require.NoError(t, err)
	_, err = handle.GetResult()
	require.NoError(t, err)
	setWorkflowStatusPending(t, v1, wfID)
	Shutdown(v1, 30*time.Second)

	// Recovery at launch covers only its own version, so the v1 workflow is still pending
	v2 := launch("v2")
	pending, err := RetrieveWorkflow[string](v2, wfID)
	require.NoError(t, err)
	status, err := pending.GetStatus()
	require.NoError(t, err)
	require.Equal(t, WorkflowStatusPending, status.Status)
	require.Equal(t, executorID, status.ExecutorID)

	// Conductor's recovery re-enqueues it on its own version, which this process does not run
	handles, err := v2.RecoverPendingWorkflows([]string{executorID})
	require.NoError(t, err)
	require.Equal(t, []string{wfID}, handleIDs(handles))
	status, err = handles[0].GetStatus()
	require.NoError(t, err)
	assert.Equal(t, WorkflowStatusEnqueued, status.Status)
	assert.Equal(t, "v1", status.ApplicationVersion)
}

// failRecoveryReenqueue makes the database reject the recovery statement's update of workflowID, until the returned function is called.
func failRecoveryReenqueue(t *testing.T, ctx Context, workflowID string) func() {
	t.Helper()
	sysDB := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)
	prefix := sysDB.Dialect().SchemaPrefix(sysDB.Schema())
	var create, drop []string
	if useSqliteBackend() {
		create = []string{fmt.Sprintf(`CREATE TRIGGER recover_fail BEFORE UPDATE ON %sworkflow_status FOR EACH ROW
			WHEN OLD.workflow_uuid = '%s' AND NEW.status = 'ENQUEUED'
			BEGIN SELECT RAISE(ABORT, 'recovery re-enqueue refused'); END`, prefix, workflowID)}
		drop = []string{`DROP TRIGGER IF EXISTS recover_fail`}
	} else {
		create = []string{
			fmt.Sprintf(`CREATE FUNCTION %srecover_fail() RETURNS TRIGGER LANGUAGE plpgsql AS $$
			BEGIN
				IF OLD.workflow_uuid = '%s' AND NEW.status = 'ENQUEUED' THEN
					RAISE EXCEPTION 'recovery re-enqueue refused';
				END IF;
				RETURN NEW;
			END $$`, prefix, workflowID),
			fmt.Sprintf(`CREATE TRIGGER recover_fail BEFORE UPDATE ON %sworkflow_status FOR EACH ROW EXECUTE FUNCTION %srecover_fail()`, prefix, prefix),
		}
		drop = []string{
			fmt.Sprintf(`DROP TRIGGER IF EXISTS recover_fail ON %sworkflow_status`, prefix),
			fmt.Sprintf(`DROP FUNCTION IF EXISTS %srecover_fail()`, prefix),
		}
	}
	restore := func() {
		for _, q := range drop {
			_, err := sysDB.Pool().Exec(context.Background(), q)
			require.NoError(t, err)
		}
	}
	t.Cleanup(restore)
	for _, q := range create {
		_, err := sysDB.Pool().Exec(context.Background(), q)
		require.NoError(t, err)
	}
	return restore
}

func TestRecoverWorkflowsReturnsStatementError(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	target := func(ctx Context, x int) (int, error) { return x, nil }
	RegisterWorkflow(dbosCtx, target, WithWorkflowName("recover-workflows-error-target"))
	require.NoError(t, Launch(dbosCtx))

	wfID := uuid.NewString()
	handle, err := RunWorkflow(dbosCtx, target, 1, WithWorkflowID(wfID))
	require.NoError(t, err)
	_, err = handle.GetResult()
	require.NoError(t, err)
	markWorkflowPending(t, dbosCtx, wfID, "dead-executor")

	// A re-enqueue the database rejects fails the call, and nothing moves
	restore := failRecoveryReenqueue(t, dbosCtx, wfID)
	handles, err := RecoverWorkflows[int](dbosCtx, []string{"dead-executor"})
	restore()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "recovery re-enqueue refused")
	assert.Nil(t, handles)
	status, err := handle.GetStatus()
	require.NoError(t, err)
	assert.Equal(t, WorkflowStatusPending, status.Status)
	assert.Equal(t, "dead-executor", status.ExecutorID)
}

func TestRecoveryReturnsEachWorkflowsExecutor(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	simple := func(ctx Context, input string) (string, error) { return input, nil }
	RegisterWorkflow(dbosCtx, simple, WithWorkflowName("recovery-executor-workflow"))

	// Nothing is launched, so rows stay where the test puts them.
	owners := map[string]string{}
	for _, executorID := range []string{"dead-a", "dead-b", "dead-b"} {
		handle, err := Enqueue[string](dbosCtx, "recovery-executor-queue", "recovery-executor-workflow", "x")
		require.NoError(t, err)
		markWorkflowPending(t, dbosCtx, handle.GetWorkflowID(), executorID)
		owners[handle.GetWorkflowID()] = executorID
	}

	recovered, err := recoverExecutorWorkflows(dbosCtx.(*dbosContext), []string{"dead-a", "dead-b"}, "")
	require.NoError(t, err)
	got := map[string]string{}
	for _, workflow := range recovered {
		got[workflow.ID] = workflow.ExecutorID
	}
	assert.Equal(t, owners, got)
}
