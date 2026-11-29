package dbos

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCeilUnixMilli(t *testing.T) {
	base := time.UnixMilli(1_700_000_000_000)

	tests := []struct {
		name string
		t    time.Time
		want int64
	}{
		{"a whole millisecond stays", base, 1_700_000_000_000},
		{"one nanosecond past goes to the next millisecond", base.Add(1), 1_700_000_000_001},
		{"half a millisecond past goes to the next millisecond", base.Add(500 * time.Microsecond), 1_700_000_000_001},
		{"the last nanosecond of a millisecond goes to the next millisecond", base.Add(time.Millisecond - 1), 1_700_000_000_001},
		{"the next whole millisecond stays", base.Add(time.Millisecond), 1_700_000_000_001},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ceilUnixMilli(tt.t)
			assert.Equal(t, tt.want, got)
			assert.False(t, time.UnixMilli(got).Before(tt.t), "the recorded time is never before the time asked")
		})
	}
}

// shortestSleep calls Sleep 30 times and returns the smallest value of (time slept minus time asked).
// A negative value means that a sleep ended before the time asked.
func shortestSleep(ctx Context, asked time.Duration) (time.Duration, error) {
	shortest := time.Hour
	for range 30 {
		start := time.Now()
		if _, err := Sleep(ctx, asked); err != nil {
			return 0, err
		}
		shortest = min(shortest, time.Since(start)-asked)
	}
	return shortest, nil
}

// recordedDeadlineMs returns the deadline that a "DBOS.sleep" step stored as its output.
func recordedDeadlineMs(t *testing.T, step StepInfo) int64 {
	t.Helper()
	switch v := step.Output.(type) {
	case int64:
		return v
	case int:
		return int64(v)
	case float64:
		return int64(v)
	case string:
		parsed, parseErr := strconv.ParseInt(v, 10, 64)
		require.NoError(t, parseErr, "step %d output %q is not whole milliseconds", step.StepID, v)
		return parsed
	default:
		require.Failf(t, "unexpected step output", "step %d output is %T", step.StepID, step.Output)
		return 0
	}
}

// requireSleepCompletionIsDeadline checks that each "DBOS.sleep" step of a workflow records the same time
// as its deadline and as its completion. The two are the same wake time, so they must not differ by 1 ms.
func requireSleepCompletionIsDeadline(t *testing.T, ctx Context, workflowID string, want int) {
	t.Helper()
	steps, err := GetWorkflowSteps(ctx, workflowID)
	require.NoError(t, err)
	checked := 0
	for _, step := range steps {
		if step.StepName != "DBOS.sleep" {
			continue
		}
		assert.Equal(t, recordedDeadlineMs(t, step), step.CompletedAt.UnixMilli(),
			"step %d recorded a completion time that is not its deadline", step.StepID)
		checked++
	}
	assert.Equal(t, want, checked, "the number of recorded sleeps")
}

// requireRecordedDeadlinesRoundedUp checks the deadlines that a workflow recorded in its "DBOS.sleep" steps.
// The step starts before it reads the clock, and the deadline is the clock plus the timeout.
// A deadline that is rounded up is therefore later than the step start plus the timeout, by at least 1 ms
// once both are cut to whole milliseconds. A deadline that is cut down can equal it.
func requireRecordedDeadlinesRoundedUp(t *testing.T, ctx Context, workflowID string, asked time.Duration, want int) {
	t.Helper()
	steps, err := GetWorkflowSteps(ctx, workflowID)
	require.NoError(t, err)
	checked := 0
	for _, step := range steps {
		if step.StepName != "DBOS.sleep" {
			continue
		}
		deadlineMs := recordedDeadlineMs(t, step)
		assert.Greater(t, deadlineMs, step.StartedAt.UnixMilli()+asked.Milliseconds(),
			"step %d recorded a deadline that is not after its start plus the timeout", step.StepID)
		checked++
	}
	assert.Equal(t, want, checked, "the number of recorded deadlines")
}

func TestWaitsNeverEndBeforeTheTimeAsked(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	const asked = 20 * time.Millisecond
	const waits = 30

	sleepWorkflow := func(ctx Context, _ string) (time.Duration, error) {
		return shortestSleep(ctx, asked)
	}
	RegisterWorkflow(dbosCtx, sleepWorkflow)

	recvWorkflow := func(ctx Context, _ string) (string, error) {
		for range waits {
			if _, err := Recv[string](ctx, "no-message-topic", asked); err != nil && !errors.Is(err, context.DeadlineExceeded) {
				return "", err
			}
		}
		return "done", nil
	}
	RegisterWorkflow(dbosCtx, recvWorkflow)

	getEventWorkflow := func(ctx Context, _ string) (string, error) {
		workflowID, err := GetWorkflowID(ctx)
		if err != nil {
			return "", err
		}
		for range waits {
			if _, err := GetEvent[string](ctx, workflowID, "no-event-key", asked); err != nil && !errors.Is(err, context.DeadlineExceeded) {
				return "", err
			}
		}
		return "done", nil
	}
	RegisterWorkflow(dbosCtx, getEventWorkflow)

	require.NoError(t, Launch(dbosCtx))

	t.Run("Sleep", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, sleepWorkflow, "")
		require.NoError(t, err)
		shortest, err := handle.GetResult()
		require.NoError(t, err)
		assert.GreaterOrEqual(t, shortest, time.Duration(0), "a sleep waits at least the time asked, like time.Sleep")
	})

	t.Run("SleepCompletionIsDeadline", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, sleepWorkflow, "")
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		requireSleepCompletionIsDeadline(t, dbosCtx, handle.GetWorkflowID(), waits)
	})

	t.Run("RecvTimeout", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, recvWorkflow, "")
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		requireRecordedDeadlinesRoundedUp(t, dbosCtx, handle.GetWorkflowID(), asked, waits)
	})

	t.Run("GetEventTimeout", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, getEventWorkflow, "")
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		requireRecordedDeadlinesRoundedUp(t, dbosCtx, handle.GetWorkflowID(), asked, waits)
	})
}
