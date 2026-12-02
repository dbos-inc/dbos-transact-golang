package dbos

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// storedDeadlineRounds is how many times each stored deadline is read.
// A deadline that is cut down is before the time asked in almost every read, so one pass is enough to fail.
const storedDeadlineRounds = 20

func deadlineTestWorkflow(_ Context, input string) (string, error) {
	return input, nil
}

// requireNotBefore checks that a stored deadline is not before the time asked.
func requireNotBefore(t *testing.T, stored, asked time.Time, what string) {
	t.Helper()
	require.False(t, stored.Before(asked), "%s is %v before the time asked", what, asked.Sub(stored))
}

func TestStoredDelaysNeverTakeEffectBeforeTheTimeAsked(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	queue, err := RegisterQueue(dbosCtx, "stored-delay-queue")
	require.NoError(t, err)
	RegisterWorkflow(dbosCtx, deadlineTestWorkflow)
	require.NoError(t, Launch(dbosCtx))
	fqn := resolveWorkflowFunctionName(deadlineTestWorkflow)
	const delay = time.Hour

	t.Run("EnqueueDelay", func(t *testing.T) {
		for range storedDeadlineRounds {
			before := time.Now()
			handle, err := Enqueue[string](dbosCtx, queue.GetName(), fqn, "x", WithEnqueueDelay(delay))
			require.NoError(t, err)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.DelayUntil, before.Add(delay), "the stored delay of an enqueued workflow")
		}
	})

	t.Run("RunWorkflowDelay", func(t *testing.T) {
		for range storedDeadlineRounds {
			before := time.Now()
			handle, err := RunWorkflow(dbosCtx, deadlineTestWorkflow, "x", WithQueue(queue), WithDelay(delay))
			require.NoError(t, err)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.DelayUntil, before.Add(delay), "the stored delay of a started workflow")
		}
	})

	t.Run("SetWorkflowDelayDuration", func(t *testing.T) {
		handle, err := Enqueue[string](dbosCtx, queue.GetName(), fqn, "x", WithEnqueueDelay(2*delay))
		require.NoError(t, err)
		for range storedDeadlineRounds {
			before := time.Now()
			require.NoError(t, SetWorkflowDelay(dbosCtx, handle.GetWorkflowID(), WithDelayDuration(delay)))
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.DelayUntil, before.Add(delay), "the stored delay after SetWorkflowDelay")
		}
	})

	t.Run("SetWorkflowDelayUntil", func(t *testing.T) {
		handle, err := Enqueue[string](dbosCtx, queue.GetName(), fqn, "x", WithEnqueueDelay(2*delay))
		require.NoError(t, err)
		for range storedDeadlineRounds {
			until := time.Now().Add(delay)
			require.NoError(t, SetWorkflowDelay(dbosCtx, handle.GetWorkflowID(), WithDelayUntil(until)))
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.DelayUntil, until, "the stored delay after SetWorkflowDelay with a time")
		}
	})
}

func TestStoredWorkflowTimeoutNeverEndsBeforeTheTimeAsked(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)
	blocked := func(_ Context, _ string) (string, error) {
		<-release
		return "done", nil
	}
	RegisterWorkflow(dbosCtx, blocked, WithWorkflowName("stored-timeout-workflow"))
	require.NoError(t, Launch(dbosCtx))

	t.Run("StoredDeadline", func(t *testing.T) {
		var handles []WorkflowHandle[string]
		for range storedDeadlineRounds {
			// The context stays live until the workflows end: cancelling it cancels the workflow.
			ctx, cancel := WithTimeout(dbosCtx, time.Hour)
			t.Cleanup(cancel)
			asked, ok := ctx.Deadline()
			require.True(t, ok)
			handle, err := RunWorkflow(ctx, blocked, "x")
			require.NoError(t, err)
			handles = append(handles, handle)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.Deadline, asked, "the stored deadline of a workflow with a timeout")
		}
		releaseAll()
		for _, handle := range handles {
			_, err := handle.GetResult()
			require.NoError(t, err)
		}
	})

	t.Run("RunDeadlineWithoutStoredDeadline", func(t *testing.T) {
		seen := make(chan time.Time, 1)
		probe := func(ctx Context, _ any) (any, error) {
			deadline, _ := ctx.Deadline()
			seen <- deadline
			return nil, nil
		}
		dbosCtx.(*dbosContext).executeWorkflow(probe, nil, workflowExecution{workflowID: "probe-deadline", timeout: time.Hour})
		deadline := <-seen
		assert.Zero(t, deadline.Nanosecond()%int(time.Millisecond), "the run deadline is whole milliseconds, like the stored one")
	})
}

func TestStoredDebounceDeadlineNeverEndsBeforeTheTimeAsked(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, deadlineTestWorkflow)
	const timeout = 2 * time.Hour
	deb, err := NewDebouncer(dbosCtx, deadlineTestWorkflow, WithDebouncerTimeout(timeout))
	require.NoError(t, err)
	require.NoError(t, Launch(dbosCtx))

	t.Run("DebounceDeadline", func(t *testing.T) {
		for i := range storedDeadlineRounds {
			before := time.Now()
			handle, err := deb.Debounce(dbosCtx, "deadline-key-"+strconv.Itoa(i), time.Hour, "x")
			require.NoError(t, err)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.DebounceDeadline, before.Add(timeout), "the stored debounce deadline")
		}
	})

	// A new debounced workflow gets its delay and its deadline from two clock reads that are microseconds apart.
	// The deadline is not before the time asked, but the first debounce call reads the database before the clock,
	// so a fast clock check against the time before the call cannot see a cut-down deadline on SQLite.
	// Both values are rounded up to the next millisecond, so they match in nearly every read; a cut-down deadline
	// is one millisecond below the rounded delay in every read.
	t.Run("DebounceDeadlineMatchesDelay", func(t *testing.T) {
		matches := 0
		for i := range storedDeadlineRounds {
			handle, err := deb.Debounce(dbosCtx, "match-key-"+strconv.Itoa(i), timeout, "x")
			require.NoError(t, err)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			if status.DebounceDeadline.Equal(status.DelayUntil) {
				matches++
			}
		}
		assert.GreaterOrEqual(t, matches, storedDeadlineRounds/2, "the debounce deadline is rounded up like the delay")
	})

	t.Run("BounceDelay", func(t *testing.T) {
		_, err := deb.Debounce(dbosCtx, "bounce-key", time.Hour, "x")
		require.NoError(t, err)
		for range storedDeadlineRounds {
			before := time.Now()
			handle, err := deb.Debounce(dbosCtx, "bounce-key", time.Hour+time.Minute, "x")
			require.NoError(t, err)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.DelayUntil, before.Add(time.Hour+time.Minute), "the stored delay after a bounce")
		}
	})
}

// A queued workflow gets its deadline at dequeue: the start time plus the stored timeout.
// The start time is stored in the same statement, so the gap between the two is the time the workflow may run.
func TestQueuedWorkflowTimeoutNeverEndsBeforeTheTimeAsked(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	queue, err := RegisterQueue(dbosCtx, "queued-timeout-queue")
	require.NoError(t, err)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)
	blocked := func(_ Context, _ string) (string, error) {
		<-release
		return "done", nil
	}
	RegisterWorkflow(dbosCtx, blocked, WithWorkflowName("queued-timeout-workflow"))
	require.NoError(t, Launch(dbosCtx))

	// A part of a millisecond below one half is cut down by a timeout that rounds to the nearest millisecond.
	const asked = time.Hour + 400*time.Microsecond
	var handles []WorkflowHandle[string]
	for range 3 {
		handle, err := Enqueue[string](dbosCtx, queue.GetName(), "queued-timeout-workflow", "x", WithEnqueueTimeout(asked))
		require.NoError(t, err)
		handles = append(handles, handle)
		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			return err == nil && status.Status == WorkflowStatusPending
		}, 10*time.Second, 20*time.Millisecond, "the workflow was not dequeued")
		status, err := handle.GetStatus()
		require.NoError(t, err)
		require.False(t, status.Deadline.IsZero(), "a dequeued workflow with a timeout has a deadline")
		// The stored start time is cut down, so the real start is up to 1 ms later than it.
		require.GreaterOrEqual(t, status.Deadline.Sub(status.StartedAt), asked+time.Millisecond, "the run is allowed to last at least the timeout asked")
	}
	releaseAll()
	for _, handle := range handles {
		_, err := handle.GetResult()
		require.NoError(t, err)
	}
}

// A forked workflow has its own stored timeout and gets its deadline at dequeue, like a queued workflow.
func TestForkedWorkflowTimeoutNeverEndsBeforeTheTimeAsked(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)
	var runs atomic.Int32
	// The first run ends at once, so it can be forked. A forked run waits until the test ends.
	forkable := func(_ Context, _ string) (string, error) {
		if runs.Add(1) > 1 {
			<-release
		}
		return "done", nil
	}
	RegisterWorkflow(dbosCtx, forkable, WithWorkflowName("forked-timeout-workflow"))
	require.NoError(t, Launch(dbosCtx))

	original, err := RunWorkflow(dbosCtx, forkable, "x")
	require.NoError(t, err)
	_, err = original.GetResult()
	require.NoError(t, err)

	const asked = time.Hour + 400*time.Microsecond
	forked, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: original.GetWorkflowID(), Timeout: asked})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		status, err := forked.GetStatus()
		return err == nil && status.Status == WorkflowStatusPending
	}, 10*time.Second, 20*time.Millisecond, "the forked workflow was not dequeued")
	status, err := forked.GetStatus()
	require.NoError(t, err)
	require.False(t, status.Deadline.IsZero(), "a dequeued fork with a timeout has a deadline")
	// The stored start time is cut down, so the real start is up to 1 ms later than it.
	require.GreaterOrEqual(t, status.Deadline.Sub(status.StartedAt), asked+time.Millisecond, "the fork is allowed to last at least the timeout asked")
	releaseAll()
	_, err = forked.GetResult()
	require.NoError(t, err)
}
