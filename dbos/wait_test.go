package dbos

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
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
	"go.uber.org/goleak"
)

// waitPool counts a wait's checks, and fails the next ones or holds them until their context ends.
type waitPool struct {
	Pool
	mu     sync.Mutex
	checks int
	fail   []error
	hold   chan struct{} // Receives once per held check
}

func (p *waitPool) check(ctx context.Context, query string) error {
	if !strings.HasPrefix(query, "SELECT workflow_uuid FROM") || !strings.Contains(query, "status") {
		return nil
	}
	p.mu.Lock()
	p.checks++
	hold := p.hold
	var err error
	if len(p.fail) > 0 {
		err, p.fail = p.fail[0], p.fail[1:]
	}
	p.mu.Unlock()
	if hold != nil {
		hold <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	return err
}

func (p *waitPool) QueryRow(ctx context.Context, query string, args ...any) Row {
	if err := p.check(ctx, query); err != nil {
		return errRow{err}
	}
	return p.Pool.QueryRow(ctx, query, args...)
}

func (p *waitPool) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	if err := p.check(ctx, query); err != nil {
		return nil, err
	}
	return p.Pool.Query(ctx, query, args...)
}

func (p *waitPool) set(hold chan struct{}, fail ...error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.hold, p.fail = hold, fail
}

func (p *waitPool) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.checks
}

func useWaitPool(ctx Client) *waitPool {
	sysDB := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)
	pool := &waitPool{Pool: sysDB.Pool()}
	sysDB.SetPool(pool)
	return pool
}

// insertWorkflowIn inserts a workflow that nothing runs, in status.
func insertWorkflowIn(t *testing.T, ctx Context, status WorkflowStatusType) string {
	t.Helper()
	id := insertSuspendedWorkflow(t, ctx, nil, farWakeAt, nil)
	setStatusOf(t, ctx, id, status)
	return id
}

func setStatusOf(t *testing.T, ctx Context, id string, status WorkflowStatusType) {
	t.Helper()
	rawExec(t, ctx, `UPDATE %sworkflow_status SET status = $1 WHERE workflow_uuid = $2`, status, id)
}

func handlesTo(ctx Context, ids ...string) []WorkflowHandle[string] {
	handles := make([]WorkflowHandle[string], len(ids))
	for i, id := range ids {
		handles[i] = newWorkflowPollingHandle[string](ctx, id, "")
	}
	return handles
}

// shortly is a context that ends before a wait that never completes hangs the test.
func shortly(t *testing.T, ctx Context) Context {
	t.Helper()
	derived, cancel := WithTimeout(ctx, 350*time.Millisecond)
	t.Cleanup(cancel)
	return derived
}

var waitCompletedStatuses = []WorkflowStatusType{WorkflowStatusSuccess, WorkflowStatusError, WorkflowStatusCancelled, WorkflowStatusMaxRecoveryAttemptsExceeded}

func TestWaitWorkflow(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	pool := useWaitPool(dbosCtx)
	target := func(ctx Context, fail bool) (string, error) {
		if fail {
			return "", errors.New("target failed")
		}
		return "done", nil
	}
	blocked := func(ctx Context, _ string) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	RegisterWorkflow(dbosCtx, target)
	RegisterWorkflow(dbosCtx, blocked)
	require.NoError(t, Launch(dbosCtx))

	t.Run("EachCompletedStatusFinishesAWait", func(t *testing.T) {
		pending := insertWorkflowIn(t, dbosCtx, WorkflowStatusPending)
		var completed []string
		for _, status := range waitCompletedStatuses {
			id := insertWorkflowIn(t, dbosCtx, status)
			completed = append(completed, id)
			winner, err := WaitFirstByID(dbosCtx, []string{pending, id})
			require.NoError(t, err, status)
			assert.Equal(t, id, winner, status)
		}
		require.NoError(t, WaitAllByID(dbosCtx, completed))
		winner, err := WaitFirstByID(dbosCtx, completed)
		require.NoError(t, err)
		assert.Contains(t, completed, winner)
	})

	t.Run("OtherStatusesAndMissingWorkflowsStayOutstanding", func(t *testing.T) {
		outstanding := []string{uuid.NewString()}
		for _, status := range []WorkflowStatusType{WorkflowStatusPending, WorkflowStatusEnqueued, WorkflowStatusDelayed, WorkflowStatusSuspended, "A_LATER_STATUS"} {
			outstanding = append(outstanding, insertWorkflowIn(t, dbosCtx, status))
		}
		_, err := WaitFirstByID(shortly(t, dbosCtx), outstanding)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.ErrorIs(t, err, ErrTimeout)
		for _, id := range outstanding {
			assert.ErrorIs(t, WaitAllByID(shortly(t, dbosCtx), []string{id}), context.DeadlineExceeded)
		}
	})

	t.Run("WaitFirstReturnsTheCallersOwnHandleAndCancelsNothing", func(t *testing.T) {
		running, err := RunWorkflow(dbosCtx, blocked, "")
		require.NoError(t, err)
		failed, err := RunWorkflow(dbosCtx, target, true)
		require.NoError(t, err)
		winner, err := WaitFirst(dbosCtx, []WorkflowHandle[string]{running, failed})
		require.NoError(t, err, "a workflow's failure is not the wait's")
		assert.Same(t, failed, winner)
		_, err = winner.GetResult()
		assert.ErrorContains(t, err, "target failed", "the result was left to the handle")

		status, err := running.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusPending, status.Status)
		require.NoError(t, CancelWorkflow(dbosCtx, running.GetWorkflowID()))
		require.NoError(t, WaitAll(dbosCtx, []WorkflowHandle[string]{running, failed}))
	})

	t.Run("AWorkflowThatAppearsLaterIsWaitedFor", func(t *testing.T) {
		id := uuid.NewString()
		waited := make(chan error, 1)
		before := pool.count()
		go func() {
			waited <- WaitAllByID(dbosCtx, []string{id}, WithWaitPollingInterval(10*time.Millisecond))
		}()
		require.Eventually(t, func() bool { return pool.count() > before }, 5*time.Second, 5*time.Millisecond)
		_, err := RunWorkflow(dbosCtx, target, false, WithWorkflowID(id))
		require.NoError(t, err)
		require.NoError(t, <-waited)
	})

	t.Run("ItChecksAtOnceThenAtEachInterval", func(t *testing.T) {
		done := insertWorkflowIn(t, dbosCtx, WorkflowStatusSuccess)
		before := pool.count()
		started := time.Now()
		_, err := WaitFirstByID(dbosCtx, []string{done}, WithWaitPollingInterval(time.Hour))
		require.NoError(t, err)
		require.NoError(t, WaitAllByID(dbosCtx, []string{done}, WithWaitPollingInterval(time.Hour)))
		assert.Less(t, time.Since(started), time.Minute)
		assert.Equal(t, before+2, pool.count())

		assert.Equal(t, sysdb.DBRetryInterval, resolveWaitOptions([]WaitOption{WithWaitPollingInterval(0), WithWaitPollingInterval(-time.Second)}).pollInterval)
		assert.Equal(t, time.Minute, resolveWaitOptions([]WaitOption{WithWaitPollingInterval(time.Minute), WithWaitPollingInterval(0)}).pollInterval)
	})

	t.Run("WaitAllCountsARepeatedWorkflowOnce", func(t *testing.T) {
		done := insertWorkflowIn(t, dbosCtx, WorkflowStatusSuccess)
		require.NoError(t, WaitAllByID(dbosCtx, []string{done, done}))
		require.NoError(t, WaitAll(dbosCtx, handlesTo(dbosCtx, done, done)))
	})

	t.Run("ATransientFailureIsRetried", func(t *testing.T) {
		done := insertWorkflowIn(t, dbosCtx, WorkflowStatusSuccess)
		pool.set(nil, errors.New("conn closed"))
		_, err := WaitFirstByID(dbosCtx, []string{done}, WithWaitPollingInterval(time.Hour))
		require.NoError(t, err)
		pool.set(nil, errors.New("conn closed"))
		require.NoError(t, WaitAllByID(dbosCtx, []string{done}, WithWaitPollingInterval(time.Hour)))

		pool.set(nil, errors.New("read failed for good"))
		_, err = WaitFirstByID(dbosCtx, []string{done})
		assert.ErrorContains(t, err, "read failed for good")
		pool.set(nil, errors.New("read failed for good"))
		assert.ErrorContains(t, WaitAllByID(dbosCtx, []string{done}), "read failed for good")
	})

	t.Run("CancellationInterruptsAPauseACheckAndARetry", func(t *testing.T) {
		pending := []string{insertWorkflowIn(t, dbosCtx, WorkflowStatusPending)}
		waits := map[string]func(ctx Context) error{
			"WaitFirst": func(ctx Context) error {
				_, err := WaitFirstByID(ctx, pending, WithWaitPollingInterval(time.Hour))
				return err
			},
			"WaitAll": func(ctx Context) error {
				return WaitAllByID(ctx, pending, WithWaitPollingInterval(time.Hour))
			},
		}
		for name, wait := range waits {
			interrupt := func(reached func() bool) {
				t.Helper()
				ctx, cancel := WithCancelCause(dbosCtx)
				result := make(chan error, 1)
				go func() { result <- wait(ctx) }()
				require.Eventually(t, reached, 5*time.Second, time.Millisecond)
				cancel(errors.New("caller gave up"))
				select {
				case err := <-result:
					assert.ErrorIs(t, err, context.Canceled, name)
					assert.ErrorContains(t, err, "caller gave up", name)
				case <-time.After(5 * time.Second):
					require.Fail(t, name+" did not return when cancelled")
				}
			}
			before := pool.count()
			interrupt(func() bool { return pool.count() > before })

			held := make(chan struct{}, 1)
			pool.set(held)
			interrupt(func() bool { return len(held) == 1 })

			// Many failures in a row: the backoff between them outlasts the test.
			pool.set(nil, slices.Repeat([]error{errors.New("conn closed")}, 20)...)
			before = pool.count()
			interrupt(func() bool { return pool.count() > before+2 })
			pool.set(nil)
		}

		ended, cancel := WithCancel(dbosCtx)
		cancel()
		before := pool.count()
		for name, wait := range waits {
			assert.ErrorIs(t, wait(ended), context.Canceled, name)
		}
		assert.Equal(t, before, pool.count(), "an ended context checks nothing")
	})
}

func TestWaitWorkflowValidation(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	pool := useWaitPool(dbosCtx)
	refused := func(err error, message string) {
		t.Helper()
		assert.ErrorIs(t, err, ErrInvalidOption)
		assert.ErrorContains(t, err, message)
	}
	first := func(ctx Client, handles []WorkflowHandle[string], opts ...WaitOption) error {
		handle, err := WaitFirst(ctx, handles, opts...)
		assert.Nil(t, handle)
		return err
	}
	firstByID := func(ctx Client, ids []string, opts ...WaitOption) error {
		_, err := WaitFirstByID(ctx, ids, opts...)
		return err
	}

	assert.ErrorContains(t, first(nil, nil), "ctx cannot be nil")
	assert.ErrorContains(t, WaitAll[string](nil, nil), "ctx cannot be nil")
	assert.ErrorContains(t, firstByID(nil, nil), "ctx cannot be nil")
	assert.ErrorContains(t, WaitAllByID(nil, nil), "ctx cannot be nil")

	refused(first(dbosCtx, nil), "at least one workflow")
	refused(first(dbosCtx, []WorkflowHandle[string]{}), "at least one workflow")
	refused(firstByID(dbosCtx, nil), "at least one workflow")
	refused(firstByID(dbosCtx, []string{}), "at least one workflow")
	require.NoError(t, WaitAll[string](dbosCtx, nil))
	require.NoError(t, WaitAllByID(dbosCtx, []string{}))

	refused(firstByID(dbosCtx, []string{"a", "b", "a"}), "workflow a more than once")
	refused(first(dbosCtx, handlesTo(dbosCtx, "a", "a")), "workflow a more than once")

	for _, missing := range []WorkflowHandle[string]{nil, (*workflowPollingHandle[string])(nil), (*workflowHandle[string])(nil)} {
		handles := append(handlesTo(dbosCtx, "a"), missing)
		refused(first(dbosCtx, handles), "nil handle at index 1")
		refused(WaitAll(dbosCtx, handles), "nil handle at index 1")
	}

	t.Run("DistinctSchemas", func(t *testing.T) {
		other := &dbosContext{config: &Config{DatabaseURL: dbosCtx.(*dbosContext).config.DatabaseURL, DatabaseSchema: "other"}}
		_, _, err := bindWaitHandles(dbosCtx, "WaitAll", handlesTo(other, "a"))
		refused(err, "different system database")
	})

	keyed := func(id, key string) WorkflowHandle[string] {
		return newWorkflowPollingHandle[string](dbosCtx, id, key)
	}
	for _, handles := range [][]WorkflowHandle[string]{
		{keyed("a", "ka"), keyed("a", "kb")},
		{keyed("a", ""), keyed("a", "kb")},
	} {
		refused(first(dbosCtx, handles), "workflow a under two shard keys")
		refused(WaitAll(dbosCtx, handles), "workflow a under two shard keys")
	}

	// A key on an unsharded system database is refused, as every operation refuses it.
	refused(first(dbosCtx, []WorkflowHandle[string]{keyed("a", "ka")}), "not sharded")
	refused(WaitAllByID(BindShardKey(dbosCtx, "a", "ka"), []string{"a"}), "not sharded")

	// Outside a workflow nothing can suspend, and WaitAll never can, an empty one included.
	refused(firstByID(dbosCtx, []string{"a"}, WithWaitSuspend()), "WaitFirst with suspend must be called from within a workflow")
	refused(WaitAllByID(dbosCtx, []string{"a"}, WithWaitSuspend()), "only WaitFirst can suspend")
	refused(WaitAll[string](dbosCtx, nil, WithWaitSuspend()), "only WaitFirst can suspend")

	assert.Zero(t, pool.count(), "a refused wait checks nothing")
}

func TestWaitWorkflowInAWorkflow(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	pool := useWaitPool(dbosCtx)

	var body func(ctx Context) (string, error)
	calling := func(ctx Context, _ string) (string, error) { return body(ctx) }
	RegisterWorkflow(dbosCtx, calling)
	require.NoError(t, Launch(dbosCtx))
	run := func(t *testing.T) (string, []StepInfo, string) {
		t.Helper()
		handle, err := RunWorkflow(dbosCtx, calling, "")
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err)
		return result, steps, handle.GetWorkflowID()
	}
	after := func(ctx Context) error {
		_, err := RunAsStep(ctx, func(context.Context) (string, error) { return "", nil }, WithStepName("after"))
		return err
	}

	t.Run("EachCallIsOneStepAndAReplayChecksNothing", func(t *testing.T) {
		a, b := insertWorkflowIn(t, dbosCtx, WorkflowStatusPending), insertWorkflowIn(t, dbosCtx, WorkflowStatusError)
		body = func(ctx Context) (string, error) {
			winner, err := WaitFirst(ctx, handlesTo(ctx, a, b))
			if err != nil {
				return "", err
			}
			if err := WaitAll(ctx, handlesTo(ctx, b, b)); err != nil {
				return "", err
			}
			if err := WaitAll[string](ctx, nil); err != nil {
				return "", err
			}
			return winner.GetWorkflowID(), after(ctx)
		}
		winner, steps, workflowID := run(t)
		assert.Equal(t, b, winner)
		assert.Equal(t, []string{"DBOS.waitFirst", "DBOS.waitAll", "after"}, stepNames(steps), "an empty WaitAll records nothing")
		assert.Equal(t, []int{0, 1, 2}, stepIDs(steps))
		assert.Equal(t, fmt.Sprintf("%q", b), steps[0].Output, "the winner's ID alone")
		assert.Empty(t, steps[0].ChildWorkflowID)
		assert.Nil(t, steps[1].Output)

		// The other is complete too by now, and the winner is no longer: the replay returns the recorded one.
		setStatusOf(t, dbosCtx, a, WorkflowStatusSuccess)
		setStatusOf(t, dbosCtx, b, WorkflowStatusPending)
		before := pool.count()
		assert.Equal(t, b, replayAll[string](t, dbosCtx, workflowID))
		assert.Equal(t, b, rerunInPlace[string](t, dbosCtx, workflowID))
		assert.Equal(t, before, pool.count())
	})

	t.Run("AReplayWithoutTheRecordedWinnerIsNondeterministic", func(t *testing.T) {
		done, other := insertWorkflowIn(t, dbosCtx, WorkflowStatusSuccess), insertWorkflowIn(t, dbosCtx, WorkflowStatusSuccess)
		waited := []string{done}
		body = func(ctx Context) (string, error) {
			_, err := WaitFirstByID(ctx, waited)
			if err != nil {
				return fmt.Sprint(errors.Is(err, ErrStepNondeterminism), " ", err), nil
			}
			return "waited", nil
		}
		_, _, workflowID := run(t)
		waited = []string{other}
		result := rerunInPlace[string](t, dbosCtx, workflowID)
		assert.Contains(t, result, "true ")
		assert.Contains(t, result, fmt.Sprintf("Step 0 of workflow %s, DBOS.waitFirst, recorded that workflow %s completed first", workflowID, done))
	})

	t.Run("ARefusedCallRecordsNothingAndTakesNoStepID", func(t *testing.T) {
		done := insertWorkflowIn(t, dbosCtx, WorkflowStatusSuccess)
		body = func(ctx Context) (string, error) {
			self, err := GetWorkflowID(ctx)
			if err != nil {
				return "", err
			}
			_, duplicate := WaitFirstByID(ctx, []string{done, done})
			_, firstSelf := WaitFirstByID(ctx, []string{done, self})
			allSelf := WaitAll(ctx, handlesTo(ctx, done, self))
			_, suspend := WaitFirstByID(ctx, []string{done}, WithWaitSuspend())
			var messages []string
			for _, err := range []error{duplicate, firstSelf, allSelf, suspend} {
				if !errors.Is(err, ErrInvalidOption) {
					return "", fmt.Errorf("not refused: %w", err)
				}
				messages = append(messages, err.Error())
			}
			return strings.Join(messages, "\n"), after(ctx)
		}
		result, steps, workflowID := run(t)
		assert.Contains(t, result, "more than once")
		assert.Contains(t, result, "WaitFirst cannot wait for workflow "+workflowID+" from itself")
		assert.Contains(t, result, "WaitAll cannot wait for workflow "+workflowID+" from itself")
		assert.Contains(t, result, "WaitFirst with suspend requires suspend mode")
		assert.Equal(t, []string{"after"}, stepNames(steps))
		assert.Equal(t, []int{0}, stepIDs(steps))
	})

	t.Run("AStepCannotWait", func(t *testing.T) {
		done := insertWorkflowIn(t, dbosCtx, WorkflowStatusSuccess)
		body = func(ctx Context) (string, error) {
			return RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
				_, first := WaitFirstByID(stepCtx.(Context), []string{done})
				all := WaitAllByID(stepCtx.(Context), []string{done})
				for _, err := range []error{first, all} {
					if !errors.Is(err, &Error{Code: ErrorCodeStepExecution}) {
						return "", fmt.Errorf("not refused: %w", err)
					}
				}
				return first.Error() + "\n" + all.Error(), nil
			}, WithStepName("waiting"))
		}
		result, steps, _ := run(t)
		assert.Contains(t, result, "cannot call WaitFirst within a step")
		assert.Contains(t, result, "cannot call WaitAll within a step")
		assert.Equal(t, []string{"waiting"}, stepNames(steps))
	})

	t.Run("AnErrorOrADeadlineOfTheCallAloneIsRecorded", func(t *testing.T) {
		pending := insertWorkflowIn(t, dbosCtx, WorkflowStatusPending)
		body = func(ctx Context) (string, error) {
			_, failed := WaitFirstByID(ctx, []string{pending})
			short, cancel := WithTimeout(ctx, 50*time.Millisecond)
			defer cancel()
			_, first := WaitFirstByID(short, []string{pending})
			all := WaitAllByID(short, []string{pending})
			return fmt.Sprintf("%v|%t|%t", failed, errors.Is(first, context.DeadlineExceeded), errors.Is(all, context.DeadlineExceeded)), after(ctx)
		}
		pool.set(nil, errors.New("read failed for good"))
		result, steps, workflowID := run(t)
		assert.Contains(t, result, "read failed for good|true|true")
		assert.Equal(t, []string{"DBOS.waitFirst", "DBOS.waitFirst", "DBOS.waitAll", "after"}, stepNames(steps))
		setStatusOf(t, dbosCtx, pending, WorkflowStatusSuccess)
		before := pool.count()
		assert.Equal(t, result, rerunInPlace[string](t, dbosCtx, workflowID))
		assert.Equal(t, before, pool.count())
	})

	t.Run("CancellingTheWorkflowInterruptsTheStepUnrecorded", func(t *testing.T) {
		for _, all := range []bool{false, true} {
			pending := insertWorkflowIn(t, dbosCtx, WorkflowStatusPending)
			body = func(ctx Context) (string, error) {
				if all {
					return "", WaitAllByID(ctx, []string{pending}, WithWaitPollingInterval(time.Hour))
				}
				return WaitFirstByID(ctx, []string{pending}, WithWaitPollingInterval(time.Hour))
			}
			ctx, cancel := WithCancel(dbosCtx)
			before := pool.count()
			handle, err := RunWorkflow(ctx, calling, "")
			require.NoError(t, err)
			require.Eventually(t, func() bool { return pool.count() > before }, 5*time.Second, time.Millisecond)
			cancel()
			_, err = handle.GetResult()
			require.ErrorIs(t, err, ErrWorkflowCancelled)
			steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
			require.NoError(t, err)
			assert.Empty(t, steps)
			status, err := handlesTo(dbosCtx, pending)[0].GetStatus()
			require.NoError(t, err)
			assert.Equal(t, WorkflowStatusPending, status.Status, "the awaited workflow is left alone")
		}
	})

	t.Run("AnExecutionThatLostTheWorkflowRecordsNothing", func(t *testing.T) {
		pending := insertWorkflowIn(t, dbosCtx, WorkflowStatusPending)
		waitErr := make(chan error, 1)
		body = func(ctx Context) (string, error) {
			winner, err := WaitFirstByID(ctx, []string{pending}, WithWaitPollingInterval(10*time.Millisecond))
			waitErr <- err
			return winner, err
		}
		before := pool.count()
		handle, err := RunWorkflow(dbosCtx, calling, "")
		require.NoError(t, err)
		require.Eventually(t, func() bool { return pool.count() > before }, 5*time.Second, time.Millisecond)
		setWorkflowOwner(t, dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB), handle.GetWorkflowID())
		setStatusOf(t, dbosCtx, pending, WorkflowStatusSuccess)
		assert.ErrorIs(t, <-waitErr, ErrConflictingWorkflowID)
		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err)
		assert.Empty(t, steps)
		require.NoError(t, CancelWorkflow(dbosCtx, handle.GetWorkflowID()))
	})
}

func TestWaitWorkflowClient(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	var client, elsewhere Client
	var body func(ctx Context) (string, error)
	calling := func(ctx Context, _ string) (string, error) { return body(ctx) }
	RegisterWorkflow(serverCtx, calling)
	require.NoError(t, Launch(serverCtx))
	var err error
	client, err = NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t), AppName: "test-app"})
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(client, 30*time.Second) })
	elsewhere, err = NewClient(context.Background(), ClientConfig{DatabaseURL: secondDatabaseURL(t), AppName: "test-app"})
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(elsewhere, 30*time.Second) })
	pool := useWaitPool(client)
	run := func(t *testing.T) (string, []StepInfo, string) {
		t.Helper()
		handle, err := RunWorkflow(serverCtx, calling, "")
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		steps, err := GetWorkflowSteps(serverCtx, handle.GetWorkflowID())
		require.NoError(t, err)
		return result, steps, handle.GetWorkflowID()
	}

	done, failed := insertWorkflowIn(t, serverCtx, WorkflowStatusSuccess), insertWorkflowIn(t, serverCtx, WorkflowStatusError)

	t.Run("Standalone", func(t *testing.T) {
		handle, err := RetrieveWorkflow[string](client, done)
		require.NoError(t, err)
		winner, err := WaitFirst(client, []WorkflowHandle[string]{handle})
		require.NoError(t, err)
		assert.Same(t, handle, winner)
		require.NoError(t, WaitAll(serverCtx, []WorkflowHandle[string]{handle}), "same system database")
		require.NoError(t, WaitAllByID(client, []string{done, failed}))
		_, err = WaitFirstByID(client, []string{done}, WithWaitSuspend())
		assert.ErrorIs(t, err, ErrInvalidOption)
		assert.ErrorContains(t, err, "a Client cannot suspend")
		assert.ErrorIs(t, WaitAllByID(client, []string{done}, WithWaitSuspend()), ErrInvalidOption)
	})

	t.Run("RemoteHandleRequiresTheRemoteDatabase", func(t *testing.T) {
		body = func(ctx Context) (string, error) {
			remote := BindWorkflowContext(elsewhere, ctx)
			// The same ID is already complete on the host. A wait there would silently
			// report success for the wrong workflow.
			h, err := Enqueue[string](remote, "queue", "RemoteWorkflow", "input", WithEnqueueWorkflowID(done))
			if err != nil {
				return "", err
			}
			handles := []WorkflowHandle[string]{h}
			_, first := WaitFirst(ctx, handles)
			all := WaitAll(ctx, handles)
			if !errors.Is(first, ErrInvalidOption) || !errors.Is(all, ErrInvalidOption) {
				return "", fmt.Errorf("expected both waits to reject the remote handle, got %v and %v", first, all)
			}
			if err := CancelWorkflow(remote, done); err != nil {
				return "", err
			}
			winner, err := WaitFirst(remote, handles)
			if err != nil {
				return "", err
			}
			return winner.GetWorkflowID(), WaitAll(remote, handles)
		}
		result, steps, _ := run(t)
		assert.Equal(t, done, result)
		assert.Equal(t, []string{"DBOSClient.enqueue", "DBOSClient.cancelWorkflow", "DBOSClient.waitFirst", "DBOSClient.waitAll"}, stepNames(steps))
	})

	t.Run("ForeignHandlesFailBeforePolling", func(t *testing.T) {
		remote := elsewhere.(Context)
		local := shortly(t, client.(Context))
		conductor := newFakeConductorClient(t, &conductorStandIn{})
		for _, h := range []WorkflowHandle[string]{
			newWorkflowHandle[string](remote, "missing", "", nil),
			newWorkflowPollingHandle[string](remote, "missing", ""),
			typedHandle[string](&waitMock{}, newWorkflowPollingHandle[any](remote, "missing", "")),
			newWorkflowPollingHandle[string](conductor.(Context), "missing", ""),
		} {
			before := pool.count()
			handles := append(handlesTo(local, done), h)
			_, err := WaitFirst(local, handles)
			require.ErrorIs(t, err, ErrInvalidOption)
			assert.ErrorContains(t, err, "index 1")
			assert.ErrorIs(t, WaitAll(local, handles), ErrInvalidOption)
			assert.Equal(t, before, pool.count())
		}
	})

	t.Run("BoundEachCallIsOneStepOfTheWorkflow", func(t *testing.T) {
		body = func(ctx Context) (string, error) {
			remote := BindWorkflowContext(client, ctx)
			winner, err := WaitFirst(remote, handlesTo(remote.(Context), failed))
			if err != nil {
				return "", err
			}
			if err := WaitAllByID(remote, nil); err != nil {
				return "", err
			}
			return winner.GetWorkflowID(), WaitAllByID(remote, []string{done, failed})
		}
		result, steps, workflowID := run(t)
		assert.Equal(t, failed, result)
		assert.Equal(t, []string{"DBOSClient.waitFirst", "DBOSClient.waitAll"}, stepNames(steps))
		assert.Equal(t, []int{0, 1}, stepIDs(steps))
		assert.Equal(t, fmt.Sprintf("%q", failed), steps[0].Output)
		assert.Nil(t, steps[1].Output)
		before := pool.count()
		assert.Equal(t, result, replayAll[string](t, serverCtx, workflowID))
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
		assert.Equal(t, before, pool.count())
	})

	t.Run("BoundRefusalsRecordNothing", func(t *testing.T) {
		body = func(ctx Context) (string, error) {
			self, err := GetWorkflowID(ctx)
			if err != nil {
				return "", err
			}
			remote := BindWorkflowContext(client, ctx)
			_, suspend := WaitFirstByID(remote, []string{done}, WithWaitSuspend())
			_, duplicate := WaitFirstByID(remote, []string{done, done})
			itself := WaitAllByID(remote, []string{self})
			return fmt.Sprintf("%v|%v|%v", suspend, duplicate, itself), nil
		}
		result, steps, _ := run(t)
		assert.Contains(t, result, "a Client cannot suspend")
		assert.Contains(t, result, "more than once")
		assert.Contains(t, result, "from itself")
		assert.Empty(t, steps)
	})

	t.Run("BoundToAnotherDatabaseTheCallersIDIsAnotherWorkflow", func(t *testing.T) {
		body = func(ctx Context) (string, error) {
			self, err := GetWorkflowID(ctx)
			if err != nil {
				return "", err
			}
			remote, cancel := context.WithTimeout(BindWorkflowContext(elsewhere, ctx), 50*time.Millisecond)
			defer cancel()
			err = WaitAllByID(elsewhere.(*dbosContext).clone(remote), []string{self})
			return fmt.Sprint(errors.Is(err, context.DeadlineExceeded)), nil
		}
		result, steps, _ := run(t)
		assert.Equal(t, "true", result, "waited for, not refused")
		assert.Equal(t, []string{"DBOSClient.waitAll"}, stepNames(steps))
	})
}

// waitSysDB is a sharded system database that answers only a wait's checks.
type waitSysDB struct {
	sysdb.SystemDatabase
	check func(ctx context.Context, input sysdb.CheckCompletedDBInput) ([]string, error)

	mu       sync.Mutex
	requests []sysdb.CheckCompletedDBInput
}

func (s *waitSysDB) KeyHint(ctx context.Context, workflowID string) (string, error) {
	if key := sysdb.BoundShardKey(ctx, workflowID); key != "" {
		return key, nil
	}
	return "", models.NewInvalidOptionError("No shard key for workflow " + workflowID)
}

func (s *waitSysDB) CheckCompletedWorkflowIDs(ctx context.Context, input sysdb.CheckCompletedDBInput) ([]string, error) {
	s.mu.Lock()
	s.requests = append(s.requests, input)
	s.mu.Unlock()
	return s.check(ctx, input)
}

func (s *waitSysDB) CheckFirstWorkflowID(ctx context.Context, input sysdb.CheckCompletedDBInput) (string, bool, error) {
	completed, err := s.CheckCompletedWorkflowIDs(ctx, input)
	if err != nil || len(completed) == 0 {
		return "", false, err
	}
	return completed[0], true, nil
}

// requested is the IDs asked for under each shard key, request by request.
func (s *waitSysDB) requested() map[string][]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	byKey := map[string][]string{}
	for _, request := range s.requests {
		byKey[request.ShardKey] = append(byKey[request.ShardKey], strings.Join(request.WorkflowIDs, ","))
	}
	return byKey
}

func newShardedWaitContext(check func(ctx context.Context, input sysdb.CheckCompletedDBInput) ([]string, error)) (*dbosContext, *waitSysDB) {
	systemDB := &waitSysDB{check: check}
	return &dbosContext{ctx: context.Background(), config: &Config{}, logger: slog.New(slog.DiscardHandler), systemDB: systemDB}, systemDB
}

func TestWaitWorkflowSharded(t *testing.T) {
	defer goleak.VerifyNone(t, append([]goleak.Option{goleak.IgnoreCurrent()}, testLeakIgnores...)...)
	fast := WithWaitPollingInterval(time.Millisecond)
	// manyShards are more workflows than a wait asks for at a time, each under its own key.
	manyShards := map[string]string{}
	for i := range 3 * _WAIT_MAX_CONCURRENT_REQUESTS {
		manyShards[fmt.Sprintf("wf-%02d", i)] = fmt.Sprintf("key-%02d", i)
	}
	manyIDs := slices.Sorted(maps.Keys(manyShards))
	none := func(context.Context, sysdb.CheckCompletedDBInput) ([]string, error) { return nil, nil }

	t.Run("WaitAllAsksEachShardOncePerRoundForWhatIsLeft", func(t *testing.T) {
		rounds := map[string][][]string{"ka": {{"a1"}, nil, {"a2"}}, "kb": {{"b1", "b2"}}, "kc": {nil, {"c1"}}}
		var mu sync.Mutex
		c, systemDB := newShardedWaitContext(func(_ context.Context, input sysdb.CheckCompletedDBInput) ([]string, error) {
			mu.Lock()
			defer mu.Unlock()
			completed := rounds[input.ShardKey][0]
			rounds[input.ShardKey] = rounds[input.ShardKey][1:]
			return completed, nil
		})
		handles := []WorkflowHandle[string]{
			newWorkflowPollingHandle[string](c, "a1", "ka"), newWorkflowPollingHandle[string](c, "b1", "kb"),
			newWorkflowPollingHandle[string](c, "a2", "ka"), newWorkflowPollingHandle[string](c, "b2", "kb"),
		}
		// A handle's key is its own; an unkeyed handle's comes from the context.
		ctx := BindShardKeys(Client(c), map[string]string{"c1": "kc", "a1": "overridden"})
		require.NoError(t, WaitAll(ctx, append(handles, newWorkflowPollingHandle[string](c, "c1", "")), fast))
		assert.Equal(t, map[string][]string{"ka": {"a1,a2", "a2", "a2"}, "kb": {"b1,b2"}, "kc": {"c1", "c1"}}, systemDB.requested())
	})

	t.Run("AMissingShardKeyIsRefused", func(t *testing.T) {
		c, systemDB := newShardedWaitContext(none)
		ctx := BindShardKey(Client(c), "a", "ka")
		_, err := WaitFirstByID(ctx, []string{"a", "b"})
		assert.ErrorContains(t, err, "No shard key for workflow b")
		assert.ErrorContains(t, WaitAllByID(ctx, []string{"a", "b"}), "No shard key for workflow b")
		assert.Empty(t, systemDB.requested())
	})

	t.Run("TheCallingWorkflowsIDUnderAnotherKeyIsAnotherWorkflow", func(t *testing.T) {
		c, _ := newShardedWaitContext(none)
		c = c.clone(context.WithValue(c.ctx, workflowStateKey, &workflowState{workflowID: "wf", shardKey: "ka"}))
		_, err := BindShardKey(c, "wf", "kb").waitGroups("WaitFirst", []string{"wf"})
		require.NoError(t, err)
		_, err = BindShardKey(c, "wf", "ka").waitGroups("WaitFirst", []string{"wf"})
		assert.ErrorContains(t, err, "from itself")
	})

	t.Run("OneShardIsAskedOnTheCallersGoroutine", func(t *testing.T) {
		type marker struct{}
		var derived atomic.Bool
		c, _ := newShardedWaitContext(nil)
		ctx := BindShardKeys(Client(c.clone(context.WithValue(c.ctx, marker{}, true))), map[string]string{"a": "k", "b": "k"})
		c.systemDB.(*waitSysDB).check = func(checkCtx context.Context, input sysdb.CheckCompletedDBInput) ([]string, error) {
			derived.Store(checkCtx != context.Context(ctx))
			return input.WorkflowIDs, nil
		}
		require.NoError(t, WaitAllByID(ctx, []string{"a", "b"}))
		assert.False(t, derived.Load(), "the caller's own context, with no fan-out")
	})

	t.Run("ConcurrentRequestsAreBounded", func(t *testing.T) {
		var running, most atomic.Int32
		c, systemDB := newShardedWaitContext(func(_ context.Context, input sysdb.CheckCompletedDBInput) ([]string, error) {
			now := running.Add(1)
			defer running.Add(-1)
			for seen := most.Load(); now > seen && !most.CompareAndSwap(seen, now); seen = most.Load() {
			}
			time.Sleep(5 * time.Millisecond)
			return input.WorkflowIDs, nil
		})
		require.NoError(t, WaitAllByID(BindShardKeys(Client(c), manyShards), manyIDs))
		assert.Len(t, systemDB.requested(), len(manyIDs))
		assert.LessOrEqual(t, most.Load(), int32(_WAIT_MAX_CONCURRENT_REQUESTS))
		assert.Greater(t, most.Load(), int32(1))
	})

	// hang waits for its request's cancellation, as a shard that does not answer does.
	hang := func(ctx context.Context, cancelled *atomic.Int32) ([]string, error) {
		select {
		case <-ctx.Done():
			cancelled.Add(1)
			return nil, ctx.Err()
		case <-time.After(30 * time.Second):
			return nil, errors.New("not cancelled")
		}
	}

	t.Run("AWinnerCancelsTheOtherRequests", func(t *testing.T) {
		var cancelled atomic.Int32
		hanging := make(chan struct{}, 2)
		c, _ := newShardedWaitContext(func(ctx context.Context, input sysdb.CheckCompletedDBInput) ([]string, error) {
			if input.ShardKey == "kb" {
				<-hanging
				<-hanging
				return input.WorkflowIDs, nil
			}
			hanging <- struct{}{}
			return hang(ctx, &cancelled)
		})
		winner, err := WaitFirstByID(BindShardKeys(Client(c), map[string]string{"a": "ka", "b": "kb", "c": "kc"}), []string{"a", "b", "c"})
		require.NoError(t, err)
		assert.Equal(t, "b", winner)
		assert.Equal(t, int32(2), cancelled.Load(), "no request is left running")
	})

	t.Run("TheFirstErrorCancelsTheOtherRequests", func(t *testing.T) {
		for _, all := range []bool{false, true} {
			var cancelled atomic.Int32
			hanging := make(chan struct{}, 1)
			c, _ := newShardedWaitContext(func(ctx context.Context, input sysdb.CheckCompletedDBInput) ([]string, error) {
				if input.ShardKey == "kb" {
					<-hanging
					return nil, errors.New("shard kb failed")
				}
				hanging <- struct{}{}
				return hang(ctx, &cancelled)
			})
			ctx := BindShardKeys(Client(c), map[string]string{"a": "ka", "b": "kb"})
			var err error
			if all {
				err = WaitAllByID(ctx, []string{"a", "b"})
			} else {
				_, err = WaitFirstByID(ctx, []string{"a", "b"})
			}
			assert.EqualError(t, err, "shard kb failed")
			assert.Equal(t, int32(1), cancelled.Load())
		}
	})

	t.Run("ALateReplyCannotOverrideTheFirstError", func(t *testing.T) {
		started := make(chan struct{})
		failure := errors.New("shard failed")
		c, _ := newShardedWaitContext(func(ctx context.Context, input sysdb.CheckCompletedDBInput) ([]string, error) {
			if input.ShardKey == "ka" {
				close(started)
				select {
				case <-ctx.Done():
					return input.WorkflowIDs, nil // A successful reply already in flight.
				case <-time.After(5 * time.Second):
					return nil, errors.New("request was not cancelled")
				}
			}
			<-started
			return nil, failure
		})
		ctx := BindShardKeys(Client(c), map[string]string{"a": "ka", "b": "kb"})
		_, err := WaitFirstByID(ctx, []string{"a", "b"})
		assert.ErrorIs(t, err, failure)
	})

	t.Run("CancellationReachesEveryRequest", func(t *testing.T) {
		var cancelled atomic.Int32
		hanging := make(chan struct{}, len(manyIDs))
		c, _ := newShardedWaitContext(func(ctx context.Context, _ sysdb.CheckCompletedDBInput) ([]string, error) {
			hanging <- struct{}{}
			return hang(ctx, &cancelled)
		})
		ctx, cancel := context.WithCancel(BindShardKeys(Client(c), manyShards))
		result := make(chan error, 1)
		go func() { result <- WaitAllByID(c.clone(ctx), manyIDs) }()
		for range _WAIT_MAX_CONCURRENT_REQUESTS {
			<-hanging
		}
		cancel()
		assert.ErrorIs(t, <-result, context.Canceled)
		assert.Equal(t, int32(_WAIT_MAX_CONCURRENT_REQUESTS), cancelled.Load())
		assert.Empty(t, hanging, "no request starts after the cancellation")
	})
}

func TestWaitWorkflowConductor(t *testing.T) {
	var mu sync.Mutex
	statuses := map[string]WorkflowStatusType{}
	set := func(byID map[string]WorkflowStatusType) {
		mu.Lock()
		defer mu.Unlock()
		statuses = byID
	}
	// It ignores the status filter, so a status the request did not ask for is seen too.
	fake := &conductorStandIn{listed: func(input sysdb.ListWorkflowsDBInput) []WorkflowStatus {
		mu.Lock()
		defer mu.Unlock()
		var listed []WorkflowStatus
		for _, id := range input.WorkflowIDs {
			if status, ok := statuses[id]; ok {
				listed = append(listed, WorkflowStatus{ID: id, Status: status})
			}
		}
		return listed
	}}
	client := newFakeConductorClient(t, fake)
	fast := WithWaitPollingInterval(time.Millisecond)
	requestsSince := func(from int) []sysdb.ListWorkflowsDBInput {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		var requests []sysdb.ListWorkflowsDBInput
		for _, request := range fake.requests[from:] {
			requests = append(requests, request.(sysdb.ListWorkflowsDBInput))
		}
		return requests
	}

	t.Run("DifferentConductorClientsAreRefusedEvenForTheSameApp", func(t *testing.T) {
		other := newFakeConductorClient(t, &conductorStandIn{})
		set(map[string]WorkflowStatusType{"a": WorkflowStatusSuccess})
		before := fake.callCount()
		handles := handlesTo(other.(Context), "a")
		_, err := WaitFirst(client, handles)
		assert.ErrorIs(t, err, ErrInvalidOption)
		assert.ErrorIs(t, WaitAll(client, handles), ErrInvalidOption)
		assert.Equal(t, before, fake.callCount())
	})

	t.Run("ItListsTheCompletedWithoutPayloads", func(t *testing.T) {
		set(map[string]WorkflowStatusType{"a": WorkflowStatusPending, "b": WorkflowStatusCancelled, "c": "A_LATER_STATUS"})
		before := fake.callCount()
		winner, err := WaitFirstByID(client, []string{"a", "b", "c", "missing"})
		require.NoError(t, err)
		assert.Equal(t, "b", winner)
		assert.Equal(t, []sysdb.ListWorkflowsDBInput{{WorkflowIDs: []string{"a", "b", "c", "missing"}, Status: waitCompletedStatuses}}, requestsSince(before))

		ended, cancel := context.WithTimeout(client, 30*time.Millisecond)
		defer cancel()
		assert.ErrorIs(t, WaitAllByID(client.(*dbosContext).clone(ended), []string{"a", "b", "c"}, fast), context.DeadlineExceeded)
	})

	t.Run("EachShardKeyIsItsOwnRequest", func(t *testing.T) {
		set(map[string]WorkflowStatusType{"a": WorkflowStatusSuccess, "b": WorkflowStatusSuccess, "c": WorkflowStatusError, "d": WorkflowStatusSuccess})
		before := fake.callCount()
		handles := []WorkflowHandle[string]{
			newWorkflowPollingHandle[string](client.(Context), "a", "ka"), newWorkflowPollingHandle[string](client.(Context), "b", "kb"),
			newWorkflowPollingHandle[string](client.(Context), "c", "ka"), newWorkflowPollingHandle[string](client.(Context), "d", ""),
		}
		require.NoError(t, WaitAll(client, handles))
		assert.ElementsMatch(t, []sysdb.ListWorkflowsDBInput{
			{WorkflowIDs: []string{"a", "c"}, ShardKeys: []string{"ka"}, Status: waitCompletedStatuses},
			{WorkflowIDs: []string{"b"}, ShardKeys: []string{"kb"}, Status: waitCompletedStatuses},
			{WorkflowIDs: []string{"d"}, Status: waitCompletedStatuses},
		}, requestsSince(before))
	})

	t.Run("WaitAllAsksOnlyForWhatIsLeft", func(t *testing.T) {
		set(map[string]WorkflowStatusType{"a": WorkflowStatusSuccess, "b": WorkflowStatusPending})
		before := fake.callCount()
		result := make(chan error, 1)
		go func() { result <- WaitAllByID(client, []string{"a", "b"}, fast) }()
		require.Eventually(t, func() bool { return fake.callCount() > before+2 }, 5*time.Second, time.Millisecond)
		set(map[string]WorkflowStatusType{"a": WorkflowStatusPending, "b": WorkflowStatusSuccess})
		require.NoError(t, <-result, "a workflow seen complete stays so")
		requests := requestsSince(before)
		assert.Equal(t, []string{"a", "b"}, requests[0].WorkflowIDs)
		for _, request := range requests[1:] {
			assert.Equal(t, []string{"b"}, request.WorkflowIDs)
		}
	})

	t.Run("AFailedRequestEndsTheWait", func(t *testing.T) {
		requestErr := &ConductorRequestError{Message: "no executor", Code: 2010, Retriable: true}
		fake.mu.Lock()
		fake.failNext, fake.failOnce = 1, requestErr
		fake.mu.Unlock()
		before := fake.callCount()
		_, err := WaitFirstByID(client, []string{"a"}, fast)
		assert.ErrorIs(t, err, requestErr)
		assert.Equal(t, before+1, fake.callCount(), "the client never sends a request again itself")
	})

	_, err := WaitFirstByID(client, []string{"a"}, WithWaitSuspend())
	assert.ErrorIs(t, err, ErrInvalidOption)
}

// waitSuspendBackend parks a wait as told, and keeps what it was asked.
type waitSuspendBackend struct {
	fakeSuspendBackend
	mu     sync.Mutex
	park   bool
	err    error
	inputs []SuspendResultInput
}

func (b *waitSuspendBackend) ParkResult(_ context.Context, input SuspendResultInput) (bool, time.Duration, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inputs = append(b.inputs, input)
	return b.park && b.err == nil, 0, b.err
}

func (b *waitSuspendBackend) set(park bool, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.park, b.err, b.inputs = park, err, nil
}

func (b *waitSuspendBackend) asked() []SuspendResultInput {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.inputs)
}

func TestWaitFirstSuspend(t *testing.T) {
	t.Setenv("DBOS__CLOUD", "")
	t.Setenv("DBOS_DOMAIN", "")
	backend := &waitSuspendBackend{}
	registerSuspendBackend(t, func(Context) (SuspendBackend, error) { return backend, nil })
	ctx, err := NewContext(context.Background(), suspendConfig(t, newEntitlementsStandIn(t)))
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(ctx, 10*time.Second) })
	pool := useWaitPool(ctx)
	var ids []string
	parked := make(chan error, 1)
	waiting := func(ctx Context, derived string) (string, error) {
		var cancel context.CancelFunc
		switch derived {
		case "deadline":
			ctx, cancel = WithTimeout(ctx, 10*time.Hour)
			defer cancel()
		case "cancel":
			ctx, cancel = WithCancel(ctx)
			defer cancel()
		}
		winner, err := WaitFirst(ctx, handlesTo(ctx, ids...), WithWaitSuspend())
		if errors.Is(err, ErrWorkflowSuspended) {
			parked <- err
		}
		if err != nil {
			return "", err
		}
		return winner.GetWorkflowID(), nil
	}
	waitingAll := func(ctx Context, _ string) (string, error) {
		return "", WaitAllByID(ctx, ids, WithWaitSuspend())
	}
	RegisterWorkflow(ctx, waiting)
	RegisterWorkflow(ctx, waitingAll)
	require.NoError(t, ctx.Launch())

	ids = []string{insertWorkflowIn(t, ctx, WorkflowStatusPending), insertWorkflowIn(t, ctx, WorkflowStatusPending)}
	awaitPark := func(t *testing.T) error {
		t.Helper()
		select {
		case err := <-parked:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("WaitFirst did not suspend")
			return nil
		}
	}

	t.Run("ItParksRecordingNothingAndTheReplayRecordsTheWinner", func(t *testing.T) {
		backend.set(true, nil)
		before := pool.count()
		handle, err := RunWorkflow(ctx, waiting, "")
		require.NoError(t, err)
		workflowID := handle.GetWorkflowID()
		var dbosErr *Error
		require.ErrorAs(t, awaitPark(t), &dbosErr)
		assert.Equal(t, ids, dbosErr.AwaitedWorkflowIDs)
		asked := backend.asked()
		require.Len(t, asked, 1)
		assert.NotEmpty(t, asked[0].OwnerXID)
		assert.Equal(t, SuspendResultInput{WorkflowID: workflowID, OwnerXID: asked[0].OwnerXID, AwaitedIDs: ids, MinDuration: minSuspendDuration}, asked[0])
		assert.Equal(t, before, pool.count(), "a parked wait checks nothing")
		steps, err := GetWorkflowSteps(ctx, workflowID)
		require.NoError(t, err)
		assert.Empty(t, steps)

		// Woken by the second workflow's completion, the backend finds nothing to wait for.
		setStatusOf(t, ctx, ids[1], WorkflowStatusSuccess)
		backend.set(false, nil)
		assert.Equal(t, ids[1], rerunInPlace[string](t, ctx, workflowID))
		assert.Len(t, backend.asked(), 1)
		steps, err = GetWorkflowSteps(ctx, workflowID)
		require.NoError(t, err)
		assert.Equal(t, []string{"DBOS.waitFirst"}, stepNames(steps))
		assert.Equal(t, []int{0}, stepIDs(steps))

		// Recorded, the call neither parks nor checks.
		backend.set(true, nil)
		before = pool.count()
		assert.Equal(t, ids[1], rerunInPlace[string](t, ctx, workflowID))
		assert.Empty(t, backend.asked())
		assert.Equal(t, before, pool.count())
	})

	ids = ids[:1] // The first workflow is still pending.
	for _, derived := range []string{"deadline", "cancel"} {
		t.Run("DerivedContextParks/"+derived, func(t *testing.T) {
			backend.set(true, nil)
			handle, err := RunWorkflow(ctx, waiting, derived)
			require.NoError(t, err)
			defer CancelWorkflow(ctx, handle.GetWorkflowID())
			awaitPark(t)
			require.Len(t, backend.asked(), 1)
			assert.True(t, backend.asked()[0].WakeAt.IsZero(), "a local deadline does not schedule a wake-up")
			steps, err := GetWorkflowSteps(ctx, handle.GetWorkflowID())
			require.NoError(t, err)
			assert.Empty(t, steps)
		})
	}

	t.Run("TheWorkflowsOwnDeadlineDoesNotKeepItInMemory", func(t *testing.T) {
		backend.set(true, nil)
		timed, cancel := WithTimeout(ctx, time.Hour)
		defer cancel()
		handle, err := RunWorkflow(timed, waiting, "")
		require.NoError(t, err)
		awaitPark(t)
		require.Len(t, backend.asked(), 1)
		assert.True(t, backend.asked()[0].WakeAt.IsZero(), "the system database times the workflow out")
		require.NoError(t, CancelWorkflow(ctx, handle.GetWorkflowID()))
	})

	t.Run("AFailureToParkIsRecorded", func(t *testing.T) {
		backend.set(false, errors.New("cannot park"))
		handle, err := RunWorkflow(ctx, waiting, "")
		require.NoError(t, err)
		_, err = handle.GetResult()
		assert.ErrorContains(t, err, "cannot park")
		steps, err := GetWorkflowSteps(ctx, handle.GetWorkflowID())
		require.NoError(t, err)
		require.Equal(t, []string{"DBOS.waitFirst"}, stepNames(steps))
		assert.ErrorContains(t, steps[0].Error, "cannot park")
	})

	t.Run("WaitAllIsRefused", func(t *testing.T) {
		backend.set(true, nil)
		handle, err := RunWorkflow(ctx, waitingAll, "")
		require.NoError(t, err)
		_, err = handle.GetResult()
		assert.ErrorIs(t, err, ErrInvalidOption)
		assert.Empty(t, backend.asked())
	})

	for _, tc := range []struct {
		systemDB refusalSysDB
		refusal  string
	}{
		{refusalSysDB{sharded: true, dialect: sysdb.PostgresDialect{}}, "WaitFirst with suspend is not supported on a sharded system database"},
		{refusalSysDB{dialect: sysdb.CockroachDialect{}}, "WaitFirst with suspend is not supported on CockroachDB"},
	} {
		c := &dbosContext{
			ctx:      context.WithValue(context.Background(), workflowStateKey, &workflowState{workflowID: "w"}),
			config:   &Config{},
			suspend:  backend,
			systemDB: tc.systemDB,
		}
		_, err := WaitFirstByID(c, []string{"a"}, WithWaitSuspend())
		assert.ErrorIs(t, err, ErrInvalidOption)
		assert.ErrorContains(t, err, tc.refusal)
	}
}

// waitMock is a Client that is not DBOS's own: the package functions delegate to its methods.
type waitMock struct {
	Client
	bound  map[string]string
	waited []string
	winner string
}

func (m *waitMock) BindShardKeys(_ Client, keys map[string]string) Client {
	m.bound = keys
	return m
}

func (m *waitMock) WaitFirstByID(_ Client, ids []string, _ ...WaitOption) (string, error) {
	m.waited = ids
	return m.winner, nil
}

func (m *waitMock) WaitAllByID(_ Client, ids []string, _ ...WaitOption) error {
	m.waited = ids
	return errors.New("from the mock")
}

func TestWaitWorkflowDelegates(t *testing.T) {
	m := &waitMock{winner: "b"}
	c, _ := newShardedWaitContext(nil)
	handles := []WorkflowHandle[string]{
		newWorkflowPollingHandle[string](c, "a", "ka"),
		typedHandle[string](m, newWorkflowPollingHandle[any](c, "b", "kb")), // Wrapped, it keeps its key
	}
	winner, err := WaitFirst(Client(m), handles)
	require.NoError(t, err)
	assert.Same(t, handles[1], winner)
	assert.Equal(t, []string{"a", "b"}, m.waited)
	assert.Equal(t, map[string]string{"a": "ka", "b": "kb"}, m.bound)
	assert.EqualError(t, WaitAll(Client(m), handles), "from the mock")

	m.bound, m.winner = nil, "c"
	_, err = WaitFirst(Client(m), handlesTo(c, "a"))
	assert.ErrorContains(t, err, "returned workflow c")
	assert.Nil(t, m.bound, "handles without keys bind none")
}
