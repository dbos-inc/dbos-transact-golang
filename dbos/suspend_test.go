package dbos

// Suspend mode's wiring: Config.SuspendMode is entitlement-gated at construction, needs
// the commercial module, and gets its backend from the factory that module registers.

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeSuspendBackend stands in for the enterprise backend.
type fakeSuspendBackend struct{}

func (fakeSuspendBackend) ParkRecv(context.Context, SuspendRecvInput) (bool, bool, error) {
	return false, false, nil
}
func (fakeSuspendBackend) ParkSleep(context.Context, SuspendSleepInput) (bool, time.Duration, error) {
	return true, 0, nil
}
func (fakeSuspendBackend) ParkResult(context.Context, SuspendResultInput) (bool, time.Duration, error) {
	return true, 0, nil
}
func (fakeSuspendBackend) TransitionSuspendedWorkflows(context.Context) error { return nil }

// registerSuspendBackend registers factory until the test ends.
func registerSuspendBackend(t *testing.T, factory SuspendBackendFactory) {
	t.Helper()
	RegisterSuspendBackend(factory)
	t.Cleanup(func() { RegisterSuspendBackend(nil) })
}

// suspendConfig turns suspend mode on, its key checked against the stand-in.
func suspendConfig(t *testing.T, conductor *entitlementsStandIn) Config {
	t.Helper()
	return Config{
		AppName:               "test-app",
		DatabaseURL:           sqliteURL(t),
		SuspendMode:           true,
		TransactEnterpriseKey: "enterprise-key",
		ConductorURL:          conductor.url(),
	}
}

func TestSuspendModeWiring(t *testing.T) {
	t.Setenv("DBOS__CLOUD", "")
	t.Setenv("DBOS_DOMAIN", "")

	// launchesWithout checks a refused construction left nothing behind on databaseURL.
	launchesWithout := func(t *testing.T, databaseURL string) {
		t.Helper()
		ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: databaseURL})
		require.NoError(t, err)
		t.Cleanup(func() { Shutdown(ctx, 10*time.Second) })
		require.NoError(t, ctx.Launch())
		assert.Nil(t, ctx.(*dbosContext).suspend)
	}

	t.Run("SuspendModeRequiresAKey", func(t *testing.T) {
		built := 0
		registerSuspendBackend(t, func(Context) (SuspendBackend, error) { built++; return fakeSuspendBackend{}, nil })
		databaseURL := sqliteURL(t)
		_, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: databaseURL, SuspendMode: true})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "Suspending workflows on recv and sleep requires a DBOS key")
		assert.Zero(t, built)
		launchesWithout(t, databaseURL)
	})

	t.Run("TheFlagNeedsTheEnterpriseModule", func(t *testing.T) {
		RegisterSuspendBackend(nil)
		conductor := newEntitlementsStandIn(t)
		_, err := NewContext(context.Background(), suspendConfig(t, conductor))
		require.Error(t, err)
		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr), "expected *Error, got %T", err)
		assert.Equal(t, ErrorCodeInitialization, dbosErr.Code)
		assert.Contains(t, dbosErr.Message, "Suspending workflows on recv and sleep requires go.dbos.dev/dbos-enterprise-go")
		assert.Contains(t, dbosErr.Message, `import _ "go.dbos.dev/dbos-enterprise-go"`)
		// The key was checked first.
		assert.Equal(t, []string{"Bearer enterprise-key"}, conductor.bearers())
	})

	t.Run("ConstructionRefusesWhenNotEntitled", func(t *testing.T) {
		built := 0
		registerSuspendBackend(t, func(Context) (SuspendBackend, error) { built++; return fakeSuspendBackend{}, nil })
		conductor := newEntitlementsStandIn(t)
		conductor.entitle(map[string]any{"sharding": true, "autoUpgrade": true, "suspendWorkflows": false})
		config := suspendConfig(t, conductor)
		_, err := NewContext(context.Background(), config)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not entitled to suspendWorkflows (Suspending workflows on recv and sleep)")
		assert.Contains(t, err.Error(), "plan does not include it")
		assert.Zero(t, built)
		launchesWithout(t, config.DatabaseURL)
	})

	t.Run("TheFactoryBuildsTheBackendOnTheRootContext", func(t *testing.T) {
		backend := &fakeSuspendBackend{}
		var gotCtx Context
		var hadSystemDB bool
		registerSuspendBackend(t, func(ctx Context) (SuspendBackend, error) {
			gotCtx = ctx
			hadSystemDB = ctx.(*dbosContext).SystemDB() != nil
			return backend, nil
		})
		conductor := newEntitlementsStandIn(t)
		ctx, err := NewContext(context.Background(), suspendConfig(t, conductor))
		require.NoError(t, err)
		t.Cleanup(func() { Shutdown(ctx, 10*time.Second) })

		assert.Same(t, ctx, gotCtx, "the factory gets the root context")
		assert.True(t, hadSystemDB, "the system database is open when the factory runs")
		assert.Same(t, backend, ctx.(*dbosContext).suspend)
		assert.Equal(t, []string{"Bearer enterprise-key"}, conductor.bearers())
		require.NoError(t, ctx.Launch())
	})

	t.Run("AFactoryErrorIsAnInitializationError", func(t *testing.T) {
		registerSuspendBackend(t, func(Context) (SuspendBackend, error) { return nil, errors.New("no backend") })
		conductor := newEntitlementsStandIn(t)
		config := suspendConfig(t, conductor)
		_, err := NewContext(context.Background(), config)
		require.Error(t, err)
		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr), "expected *Error, got %T", err)
		assert.Equal(t, ErrorCodeInitialization, dbosErr.Code)
		assert.Contains(t, dbosErr.Message, "failed to initialize suspend mode: no backend")
		launchesWithout(t, config.DatabaseURL)
	})

	t.Run("OffByDefault", func(t *testing.T) {
		built := 0
		registerSuspendBackend(t, func(Context) (SuspendBackend, error) { built++; return fakeSuspendBackend{}, nil })
		conductor := newEntitlementsStandIn(t)
		config := suspendConfig(t, conductor)
		config.SuspendMode = false
		ctx, err := NewContext(context.Background(), config)
		require.NoError(t, err)
		t.Cleanup(func() { Shutdown(ctx, 10*time.Second) })
		assert.Nil(t, ctx.(*dbosContext).suspend)
		assert.Zero(t, built)
		assert.Empty(t, conductor.seen(), "no feature is on, so nothing is checked")
	})

}

// A suspending Recv or Sleep is refused when suspend mode is off, and the workflow keeps running.
func TestSuspendRequiresSuspendMode(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	suspendWorkflow := func(ctx Context, _ string) (string, error) {
		if _, err := Recv[string](ctx, "topic", time.Minute, WithRecvSuspend()); !errors.Is(err, ErrInvalidOption) {
			return "", fmt.Errorf("Recv returned %v", err)
		}
		if _, err := Sleep(ctx, time.Minute, WithSleepSuspend()); !errors.Is(err, ErrInvalidOption) {
			return "", fmt.Errorf("Sleep returned %v", err)
		}
		return "refused", nil
	}
	RegisterWorkflow(dbosCtx, suspendWorkflow)
	Launch(dbosCtx)

	handle, err := RunWorkflow(dbosCtx, suspendWorkflow, "")
	require.NoError(t, err)
	result, err := handle.GetResult()
	require.NoError(t, err)
	assert.Equal(t, "refused", result)
	steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
	require.NoError(t, err)
	assert.Empty(t, steps)
}

func TestSuspendedErrorNamesTheAwaitedWorkflow(t *testing.T) {
	one := models.NewWorkflowSuspendedError("w", nil, "a")
	assert.Equal(t, "Workflow w suspended awaiting the result of workflow a", one.Message)
	assert.Equal(t, []string{"a"}, one.AwaitedWorkflowIDs)
	assert.True(t, errors.Is(one, ErrWorkflowSuspended))
	several := models.NewWorkflowSuspendedError("w", nil, "a", "b")
	assert.Equal(t, "Workflow w suspended awaiting the first of 2 workflows", several.Message)
}

// GetResult with suspend is refused outside a workflow, from a Client handle, inside a step, and in a
// workflow without suspend mode, through a handle from RunWorkflow and one from RetrieveWorkflow.
func TestGetResultSuspendIsRefusedWithoutSuspendMode(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	require.Nil(t, dbosCtx.(*dbosContext).suspend)

	target := func(ctx Context, _ string) (string, error) { return "x", nil }
	byRunHandle := func(ctx Context, _ string) (string, error) {
		handle, err := RunWorkflow(ctx, target, "")
		if err != nil {
			return "", err
		}
		return handle.GetResult(WithHandleSuspend())
	}
	byRetrievedHandle := func(ctx Context, targetID string) (string, error) {
		handle, err := RetrieveWorkflow[string](ctx, targetID)
		if err != nil {
			return "", err
		}
		return handle.GetResult(WithHandleSuspend())
	}
	inAStep := func(ctx Context, targetID string) (string, error) {
		return RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
			handle, err := RetrieveWorkflow[string](stepCtx.(Context), targetID)
			if err != nil {
				return "", err
			}
			return handle.GetResult(WithHandleSuspend())
		})
	}
	RegisterWorkflow(dbosCtx, target)
	RegisterWorkflow(dbosCtx, byRunHandle)
	RegisterWorkflow(dbosCtx, byRetrievedHandle)
	RegisterWorkflow(dbosCtx, inAStep)
	require.NoError(t, Launch(dbosCtx))

	targetHandle, err := RunWorkflow(dbosCtx, target, "")
	require.NoError(t, err)
	_, err = targetHandle.GetResult()
	require.NoError(t, err)
	targetID := targetHandle.GetWorkflowID()

	for _, wf := range []Workflow[string, string]{byRunHandle, byRetrievedHandle} {
		handle, err := RunWorkflow(dbosCtx, wf, targetID)
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrInvalidOption), "got %v", err)
		assert.Contains(t, err.Error(), "GetResult with suspend requires suspend mode")
	}
	handle, err := RunWorkflow(dbosCtx, inAStep, targetID)
	require.NoError(t, err)
	_, err = handle.GetResult()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot call GetResult within a step")

	retrieved, err := RetrieveWorkflow[string](dbosCtx, targetID)
	require.NoError(t, err)
	_, err = retrieved.GetResult(WithHandleSuspend())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "GetResult with suspend must be called from within a workflow")
	_, err = targetHandle.GetResult(WithHandleSuspend())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "GetResult with suspend must be called from within a workflow")

	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })
	fromClient, err := RetrieveWorkflow[string](client, targetID)
	require.NoError(t, err)
	_, err = fromClient.GetResult(WithHandleSuspend())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "A Client handle cannot suspend")
}

// refusalSysDB is a system database that reports only whether it is sharded and its dialect.
type refusalSysDB struct {
	sysdb.SystemDatabase
	sharded bool
	dialect sysdb.Dialect
}

func (s refusalSysDB) Sharded() bool          { return s.sharded }
func (s refusalSysDB) Dialect() sysdb.Dialect { return s.dialect }

func TestGetResultSuspendIsRefusedWhenShardedOrCockroach(t *testing.T) {
	for _, tc := range []struct {
		systemDB refusalSysDB
		refusal  string
	}{
		{refusalSysDB{sharded: true, dialect: sysdb.PostgresDialect{}}, "GetResult with suspend is not supported on a sharded system database"},
		{refusalSysDB{dialect: sysdb.CockroachDialect{}}, "GetResult with suspend is not supported on CockroachDB"},
	} {
		c := &dbosContext{
			ctx:      context.WithValue(context.Background(), workflowStateKey, &workflowState{workflowID: "w"}),
			config:   &Config{},
			suspend:  fakeSuspendBackend{},
			systemDB: tc.systemDB,
		}
		err := c.refuseResultSuspend()
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrInvalidOption), "got %v", err)
		assert.Contains(t, err.Error(), tc.refusal)
	}
}

// Waiters parked by hand, as the enterprise GetResult would park them: a success, an error, a cancel, a dead
// letter and the timeout sweep each make the awaited workflow's waiters due, the one in a wait for the first of
// several included, and keep its list; a listed waiter parked on another workflow stays parked.
func TestCompletionWakesResultWaitersWithoutSuspendMode(t *testing.T) {
	skipIfCockroach(t, "completions do not wake result waiters on CockroachDB, where GetResult refuses to suspend")
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	require.Nil(t, dbosCtx.(*dbosContext).suspend)
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
	prefix := sysDB.Dialect().SchemaPrefix(sysDB.Schema())
	bg := context.Background()

	release := make(chan struct{})
	target := func(ctx Context, fail bool) (string, error) {
		select {
		case <-release:
		case <-ctx.Done():
			return "", ctx.Err()
		}
		if fail {
			return "", errors.New("failed")
		}
		return "done", nil
	}
	RegisterWorkflow(dbosCtx, target)
	require.NoError(t, Launch(dbosCtx))

	park := func(suspendKey string) string {
		id := insertSuspendedWorkflow(t, dbosCtx, &suspendKey, 0, nil)
		_, err := sysDB.Pool().Exec(bg, sysDB.RenderSQL(`UPDATE %sworkflow_status SET delay_until_epoch_ms = NULL WHERE workflow_uuid = $1`, prefix), id)
		require.NoError(t, err)
		return id
	}
	delayOf := func(id string) *int64 {
		var delay *int64
		require.NoError(t, sysDB.Pool().QueryRow(bg, sysDB.RenderSQL(`SELECT delay_until_epoch_ms FROM %sworkflow_status WHERE workflow_uuid = $1`, prefix), id).Scan(&delay))
		return delay
	}
	type started struct {
		handle  WorkflowHandle[string]
		waiters []string
		other   string
	}
	start := func(fail bool) started {
		handle, err := RunWorkflow(dbosCtx, target, fail)
		require.NoError(t, err)
		key := sysdb.ResultSuspendKey(handle.GetWorkflowID())
		s := started{handle: handle, waiters: []string{park(key), park(key), park(sysdb.WaitFirstSuspendKey)}, other: park(sysdb.ResultSuspendKey(uuid.NewString()))}
		listed, err := sysdb.EncodeResultWaiterIDs(sysDB.Dialect(), append(append([]string{}, s.waiters...), s.other))
		require.NoError(t, err)
		_, err = sysDB.Pool().Exec(bg, sysDB.RenderSQL(`UPDATE %sworkflow_status SET result_waiter_ids = $1 WHERE workflow_uuid = $2`, prefix), listed, handle.GetWorkflowID())
		require.NoError(t, err)
		return s
	}
	check := func(s started) {
		t.Helper()
		for _, waiter := range s.waiters {
			assert.Equal(t, ptrTo(int64(0)), delayOf(waiter), "a waiter on the completed workflow is due")
		}
		assert.Nil(t, delayOf(s.other), "a waiter parked on another workflow stays parked")
		assert.Equal(t, append(append([]string{}, s.waiters...), s.other), resultWaitersOf(t, dbosCtx, s.handle.GetWorkflowID()), "the completed workflow keeps its list")
	}

	succeeded, failed := start(false), start(true)
	cancelled := start(false)
	require.NoError(t, CancelWorkflow(dbosCtx, cancelled.handle.GetWorkflowID()))
	check(cancelled)
	dead := start(false)
	require.NoError(t, sysDB.DeadLetterWorkflows(bg, []string{dead.handle.GetWorkflowID()}, 0))
	check(dead)
	timedOut := start(false)
	_, err := sysDB.Pool().Exec(bg, sysDB.RenderSQL(`UPDATE %sworkflow_status SET workflow_deadline_epoch_ms = 1 WHERE workflow_uuid = $1`, prefix), timedOut.handle.GetWorkflowID())
	require.NoError(t, err)
	// The background sweep may cancel it first; either sweep wakes its waiters.
	require.Eventually(t, func() bool {
		if _, err := sysDB.CancelTimedOutWorkflows(bg, sysdb.CancelTimedOutWorkflowsDBInput{Limit: 100}); err != nil {
			return false
		}
		status, err := timedOut.handle.GetStatus()
		return err == nil && status.Status == WorkflowStatusCancelled
	}, 10*time.Second, 100*time.Millisecond)
	check(timedOut)

	close(release)
	result, err := succeeded.handle.GetResult()
	require.NoError(t, err)
	assert.Equal(t, "done", result)
	check(succeeded)
	_, err = failed.handle.GetResult()
	require.Error(t, err)
	check(failed)
}

func ptrTo[T any](v T) *T { return &v }

// resultWaitersOf reads a workflow's result_waiter_ids.
func resultWaitersOf(t *testing.T, ctx Context, workflowID string) []string {
	t.Helper()
	sysDB := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)
	var dest any = new([]string)
	if sysDB.Dialect().Name() == DialectSQLite {
		dest = new(*string)
	}
	require.NoError(t, sysDB.Pool().QueryRow(context.Background(), sysDB.RenderSQL(
		`SELECT result_waiter_ids FROM %sworkflow_status WHERE workflow_uuid = $1`, sysDB.Dialect().SchemaPrefix(sysDB.Schema())), workflowID).Scan(dest))
	if p, ok := dest.(**string); ok {
		dest = *p
	}
	ids, err := sysdb.DecodeResultWaiterIDs(dest)
	require.NoError(t, err)
	return ids
}
