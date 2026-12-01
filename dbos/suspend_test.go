package dbos

// Suspend mode's wiring: Config.SuspendMode is entitlement-gated at construction, needs
// the commercial module, and gets its backend from the factory that module registers.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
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
		pending string
	}
	// pendingOn is a listed workflow under the awaited workflow's key, but PENDING: the wake must leave it alone.
	pendingOn := func(suspendKey string) string {
		id := insertSuspendedWorkflow(t, dbosCtx, &suspendKey, farWakeAt, nil)
		_, err := sysDB.Pool().Exec(bg, sysDB.RenderSQL(`UPDATE %sworkflow_status SET status = $1 WHERE workflow_uuid = $2`, prefix), WorkflowStatusPending, id)
		require.NoError(t, err)
		return id
	}
	listedOf := func(s started) []string { return append(append([]string{}, s.waiters...), s.other, s.pending) }
	start := func(fail bool) started {
		handle, err := RunWorkflow(dbosCtx, target, fail)
		require.NoError(t, err)
		key := sysdb.ResultSuspendKey(handle.GetWorkflowID())
		s := started{handle: handle, waiters: []string{park(key), park(key), park(sysdb.WaitFirstSuspendKey)}, other: park(sysdb.ResultSuspendKey(uuid.NewString())), pending: pendingOn(key)}
		listed, err := sysdb.EncodeResultWaiterIDs(sysDB.Dialect(), listedOf(s))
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
		assert.Equal(t, ptrTo(farWakeAt), delayOf(s.pending), "a listed workflow that is not SUSPENDED is left alone")
		assert.Equal(t, listedOf(s), resultWaitersOf(t, dbosCtx, s.handle.GetWorkflowID()), "the completed workflow keeps its list")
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

// parkNothingBackend parks every Sleep but no GetResult, and counts the GetResult parks.
type parkNothingBackend struct {
	fakeSuspendBackend
	resultParks atomic.Int32
}

func (b *parkNothingBackend) ParkResult(context.Context, SuspendResultInput) (bool, time.Duration, error) {
	b.resultParks.Add(1)
	return false, 0, nil
}

// resultReadFaultPool fails the next reads of the armed workflow's outcome, as CheckWorkflowResult reads it.
type resultReadFaultPool struct {
	Pool
	mu       sync.Mutex
	target   string
	failures int // -1: every read
	err      error
	fired    int
}

func (p *resultReadFaultPool) arm(target string, failures int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.target, p.failures, p.err, p.fired = target, failures, err, 0
}

func (p *resultReadFaultPool) QueryRow(ctx context.Context, query string, args ...any) Row {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.target != "" && p.failures != 0 && strings.Contains(query, "COALESCE(workflow_output.output") && len(args) > 0 && args[0] == any(p.target) {
		if p.failures > 0 {
			p.failures--
		}
		p.fired++
		return errRow{p.err}
	}
	return p.Pool.QueryRow(ctx, query, args...)
}

// A suspending GetResult replayed past its deadline reads the awaited workflow's outcome for real: a read that
// fails is retried as any other, and never taken for the timeout. The backend parks nothing, so every call
// finds its deadline passed, as a replay woken by the deadline does.
func TestGetResultSuspendReadFailurePastTheDeadline(t *testing.T) {
	t.Setenv("DBOS__CLOUD", "")
	t.Setenv("DBOS_DOMAIN", "")
	backend := &parkNothingBackend{}
	registerSuspendBackend(t, func(Context) (SuspendBackend, error) { return backend, nil })
	ctx, err := NewContext(context.Background(), suspendConfig(t, newEntitlementsStandIn(t)))
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(ctx, 10*time.Second) })
	sysDB := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)
	faults := &resultReadFaultPool{Pool: sysDB.Pool()}
	sysDB.SetPool(faults)

	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	target := func(ctx Context, _ string) (string, error) {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return "done", nil
	}
	waiter := func(ctx Context, targetID string) (string, error) {
		handle, err := RetrieveWorkflow[string](ctx, targetID)
		if err != nil {
			return "", err
		}
		return handle.GetResult(WithHandleSuspend(), WithHandleTimeout(time.Hour))
	}
	RegisterWorkflow(ctx, target)
	RegisterWorkflow(ctx, waiter)
	require.NoError(t, ctx.Launch())
	getResultSteps := func(t *testing.T, id string) []StepInfo {
		t.Helper()
		steps, err := GetWorkflowSteps(ctx, id)
		require.NoError(t, err)
		var found []StepInfo
		for _, step := range steps {
			if step.StepName == "DBOS.getResult" {
				found = append(found, step)
			}
		}
		return found
	}

	t.Run("ATransientReadFailureIsRetriedThenTheTimeoutIsRecorded", func(t *testing.T) {
		targetHandle, err := RunWorkflow(ctx, target, "")
		require.NoError(t, err)
		faults.arm(targetHandle.GetWorkflowID(), 1, errors.New("conn closed"))
		handle, err := RunWorkflow(ctx, waiter, targetHandle.GetWorkflowID())
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.True(t, errors.Is(err, ErrTimeout), "got %v", err)
		steps := getResultSteps(t, handle.GetWorkflowID())
		require.Len(t, steps, 1, "a timeout is returned only with its recorded step")
		assert.True(t, errors.Is(steps[0].Error, ErrTimeout), "got %v", steps[0].Error)
		assert.Equal(t, 1, faults.fired)
	})

	t.Run("AReadThatKeepsFailingIsNotATimeout", func(t *testing.T) {
		targetHandle, err := RunWorkflow(ctx, target, "")
		require.NoError(t, err)
		faults.arm(targetHandle.GetWorkflowID(), -1, errors.New("read failed for good"))
		handle, err := RunWorkflow(ctx, waiter, targetHandle.GetWorkflowID())
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.Error(t, err)
		assert.False(t, errors.Is(err, ErrTimeout), "got %v", err)
		assert.Contains(t, err.Error(), "read failed for good")
		assert.Empty(t, getResultSteps(t, handle.GetWorkflowID()), "a failed read records nothing")
	})
}

// When the child a suspending GetResult awaits in place suspends itself, the handle falls back to polling
// without suspending again: the call parks once.
func TestGetResultSuspendFallbackToPollingDoesNotParkAgain(t *testing.T) {
	t.Setenv("DBOS__CLOUD", "")
	t.Setenv("DBOS_DOMAIN", "")
	backend := &parkNothingBackend{}
	registerSuspendBackend(t, func(Context) (SuspendBackend, error) { return backend, nil })
	ctx, err := NewContext(context.Background(), suspendConfig(t, newEntitlementsStandIn(t)))
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(ctx, 10*time.Second) })

	sleeper := func(ctx Context, _ string) (string, error) {
		if _, err := Sleep(ctx, time.Hour, WithSleepSuspend()); err != nil {
			return "", err
		}
		return "slept", nil
	}
	childIDs := make(chan string, 1)
	parent := func(ctx Context, _ string) (string, error) {
		child, err := RunWorkflow(ctx, sleeper, "")
		if err != nil {
			return "", err
		}
		childIDs <- child.GetWorkflowID()
		return child.GetResult(WithHandleSuspend())
	}
	RegisterWorkflow(ctx, sleeper)
	RegisterWorkflow(ctx, parent)
	require.NoError(t, ctx.Launch())

	handle, err := RunWorkflow(ctx, parent, "")
	require.NoError(t, err)
	childID := <-childIDs
	// The child's execution exits suspended, and the parent now polls its row.
	time.Sleep(time.Second)
	require.NoError(t, CancelWorkflow(ctx, childID))
	_, err = handle.GetResult()
	require.True(t, errors.Is(err, ErrAwaitedWorkflowCancelled), "got %v", err)
	assert.Equal(t, int32(1), backend.resultParks.Load(), "the fallback must not suspend again")
}

// A completion reads a malformed waiter list, which only a direct write can store, without failing: NULL and
// non-string elements are dropped, and the listed waiters are still woken.
func TestCompletionToleratesAMalformedWaiterList(t *testing.T) {
	skipIfCockroach(t, "completions do not read result waiters on CockroachDB")
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
	prefix := sysDB.Dialect().SchemaPrefix(sysDB.Schema())
	bg := context.Background()

	release := make(chan struct{})
	target := func(ctx Context, _ string) (string, error) {
		<-release
		return "done", nil
	}
	RegisterWorkflow(dbosCtx, target)
	require.NoError(t, Launch(dbosCtx))

	// Each list names the waiter as $1, if at all.
	lists := []string{`ARRAY[$1::text, NULL]`}
	if sysDB.Dialect().Name() == DialectSQLite {
		lists = []string{`json_array($1, NULL, 3, json('{"a": 1}'))`, `'{"not": "an array"}'`, `'not json'`}
	}
	type malformed struct {
		handle WorkflowHandle[string]
		waiter string
		listed bool
	}
	var targets []malformed
	for _, list := range lists {
		handle, err := RunWorkflow(dbosCtx, target, "")
		require.NoError(t, err)
		key := sysdb.ResultSuspendKey(handle.GetWorkflowID())
		m := malformed{handle: handle, waiter: insertSuspendedWorkflow(t, dbosCtx, &key, farWakeAt, nil), listed: strings.Contains(list, "$1")}
		_, err = sysDB.Pool().Exec(bg, sysDB.RenderSQL(`UPDATE %sworkflow_status SET result_waiter_ids = `+list+` WHERE workflow_uuid = $2`, prefix), m.waiter, handle.GetWorkflowID())
		require.NoError(t, err)
		targets = append(targets, m)
	}

	close(release)
	for i, m := range targets {
		result, err := m.handle.GetResult()
		require.NoError(t, err, "list %s", lists[i])
		assert.Equal(t, "done", result)
		status, err := m.handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusSuccess, status.Status, "list %s", lists[i])
		want := farWakeAt
		if m.listed {
			want = 0
		}
		assert.Equal(t, ptrTo(want), wakeTimeOfNullable(t, dbosCtx, m.waiter), "list %s", lists[i])
	}
}

const farWakeAt = int64(4102444800000)

func wakeTimeOfNullable(t *testing.T, ctx Context, workflowID string) *int64 {
	t.Helper()
	sysDB := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)
	var wakeAt *int64
	require.NoError(t, sysDB.Pool().QueryRow(context.Background(), sysDB.RenderSQL(
		`SELECT delay_until_epoch_ms FROM %sworkflow_status WHERE workflow_uuid = $1`, sysDB.Dialect().SchemaPrefix(sysDB.Schema())), workflowID).Scan(&wakeAt))
	return wakeAt
}

// resultWaitersOf reads a workflow's result_waiter_ids.
func resultWaitersOf(t *testing.T, ctx Context, workflowID string) []string {
	t.Helper()
	sysDB := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)
	waiters := sysdb.NewResultWaiterIDs(sysDB.Dialect())
	require.NoError(t, sysDB.Pool().QueryRow(context.Background(), sysDB.RenderSQL(
		`SELECT result_waiter_ids FROM %sworkflow_status WHERE workflow_uuid = $1`, sysDB.Dialect().SchemaPrefix(sysDB.Schema())), workflowID).Scan(waiters.Dest()))
	return waiters.IDs()
}
