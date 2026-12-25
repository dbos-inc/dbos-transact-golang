package dbos

import (
	"context"
	"encoding/base64"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func stepNames(steps []StepInfo) []string {
	names := make([]string, len(steps))
	for i, step := range steps {
		names[i] = step.StepName
	}
	return names
}

func stepIDs(steps []StepInfo) []int {
	ids := make([]int, len(steps))
	for i, step := range steps {
		ids[i] = step.StepID
	}
	return ids
}

func mapKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

// replayAll forks a workflow past its last step, so the fork replays every recorded step.
func replayAll[R any](t *testing.T, ctx Context, workflowID string) R {
	t.Helper()
	steps, err := GetWorkflowSteps(ctx, workflowID)
	require.NoError(t, err)
	require.NotEmpty(t, steps)
	forked, err := ForkWorkflow[R](ctx, ForkWorkflowInput{
		OriginalWorkflowID: workflowID,
		StartStep:          uint(steps[len(steps)-1].StepID + 1),
	})
	require.NoError(t, err)
	result, err := forked.GetResult()
	require.NoError(t, err)
	forkedSteps, err := GetWorkflowSteps(ctx, forked.GetWorkflowID())
	require.NoError(t, err)
	assert.Equal(t, stepNames(steps), stepNames(forkedSteps), "a replay records no step of its own")
	return result
}

// rerunInPlace re-runs a finished workflow under its own ID, as recovery does, and returns its result.
func rerunInPlace[R any](t *testing.T, ctx Context, workflowID string) R {
	t.Helper()
	setWorkflowStatusPending(t, ctx, workflowID)
	handles, err := recoverPendingWorkflows(ctx.(*dbosContext), []string{"local"})
	require.NoError(t, err)
	for _, handle := range handles {
		if handle.GetWorkflowID() == workflowID {
			result, err := handle.GetResult()
			require.NoError(t, err)
			typed, ok := result.(R)
			require.True(t, ok, "unexpected result type %T", result)
			return typed
		}
	}
	require.FailNow(t, "workflow not recovered", workflowID)
	return *new(R)
}

// querySystemDB runs a single-row query on ctx's system database.
func querySystemDB(t *testing.T, ctx Client, query string, args []any, dest ...any) {
	t.Helper()
	sysDB := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)
	query = sysDB.Dialect().RewriteQuery(fmt.Sprintf(query, sysDB.Dialect().SchemaPrefix(sysDB.Schema())))
	require.NoError(t, sysDB.Pool().QueryRow(context.Background(), query, args...).Scan(dest...))
}

// secondDatabaseURL is a system database apart from backendDatabaseURL's, migrated and empty.
func secondDatabaseURL(t *testing.T) string {
	t.Helper()
	var databaseURL string
	if useSqliteBackend() {
		databaseURL = "sqlite:" + filepath.Join(t.TempDir(), "client.db")
	} else {
		u, err := url.Parse(getDatabaseURL())
		require.NoError(t, err)
		u.Path += "_client"
		databaseURL = u.String()
		resetTestDatabase(t, databaseURL)
	}
	migrated, err := NewContext(context.Background(), Config{DatabaseURL: databaseURL, AppName: "test-app"})
	require.NoError(t, err)
	Shutdown(migrated, 30*time.Second)
	return databaseURL
}

type clientStepsPayload struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

// portableStepError is a stored portable error with structured data, as another language writes it.
const portableStepError = `{"name":"TypeError","message":"from another language","code":42,"data":{"k":"v"}}`

// registerStepsOfEveryKind registers a workflow whose steps hold an output, a DBOS error, a plain
// error and a portable error, and returns a function that runs it and returns its ID.
func registerStepsOfEveryKind(ctx Context, name string) func(t *testing.T) string {
	failures := []struct {
		name string
		err  error
	}{
		{"DBOSErrorStep", &Error{Message: "listed failure", Code: ErrorCodeQueueNotFound}},
		{"PlainErrorStep", errors.New("plain failure")},
		{"PortableErrorStep", errors.New("replaced by a portable error")},
	}
	workflow := func(ctx Context, _ string) (string, error) {
		if _, err := RunAsStep(ctx, func(context.Context) (clientStepsPayload, error) {
			return clientStepsPayload{Name: "out", Count: 1}, nil
		}, WithStepName("OutputStep")); err != nil {
			return "", err
		}
		for _, f := range failures {
			if _, err := RunAsStep(ctx, func(context.Context) (string, error) { return "", f.err }, WithStepName(f.name)); err == nil {
				return "", errors.New(f.name + " did not fail")
			}
		}
		return "done", nil
	}
	RegisterWorkflow(ctx, workflow, WithWorkflowName(name))
	return func(t *testing.T) string {
		t.Helper()
		handle, err := RunWorkflow(ctx, workflow, "")
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		rawExec(t, ctx, `UPDATE %soperation_outputs SET error = $1 WHERE workflow_uuid = $2 AND function_id = 3`, portableStepError, handle.GetWorkflowID())
		return handle.GetWorkflowID()
	}
}

// assertSameSteps checks two listings of registerStepsOfEveryKind's workflow hold the same outputs and errors.
func assertSameSteps(t *testing.T, want, got []StepInfo) {
	t.Helper()
	wantNames := []string{"OutputStep", "DBOSErrorStep", "PlainErrorStep", "PortableErrorStep"}
	require.Equal(t, wantNames, stepNames(want))
	require.Equal(t, wantNames, stepNames(got))
	assert.Equal(t, stepIDs(want), stepIDs(got))
	for i := range want {
		assert.Equal(t, want[i].Output, got[i].Output, want[i].StepName)
		assert.Equal(t, fmt.Sprintf("%T", want[i].Output), fmt.Sprintf("%T", got[i].Output), want[i].StepName)
		assert.Equal(t, fmt.Sprintf("%T", want[i].Error), fmt.Sprintf("%T", got[i].Error), want[i].StepName)
		assert.Equal(t, fmt.Sprint(want[i].Error), fmt.Sprint(got[i].Error), want[i].StepName)
		assert.Equal(t, errors.Is(want[i].Error, ErrQueueNotFound), errors.Is(got[i].Error, ErrQueueNotFound), want[i].StepName)
	}
	assert.NoError(t, got[0].Error)

	var wantDBOS, gotDBOS *Error
	require.ErrorAs(t, want[1].Error, &wantDBOS)
	require.ErrorAs(t, got[1].Error, &gotDBOS)
	assert.Equal(t, wantDBOS, gotDBOS)
	assert.ErrorIs(t, got[1].Error, ErrQueueNotFound)

	require.Error(t, got[2].Error)
	assert.Equal(t, "plain failure", got[2].Error.Error())

	var wantPortable, gotPortable *PortableWorkflowError
	require.ErrorAs(t, want[3].Error, &wantPortable)
	require.ErrorAs(t, got[3].Error, &gotPortable)
	assert.Equal(t, wantPortable, gotPortable)
	assert.Equal(t, "TypeError", gotPortable.Name)
	assert.Equal(t, "from another language", gotPortable.Message)
	assert.Equal(t, float64(42), gotPortable.Code)
	assert.Equal(t, map[string]any{"k": "v"}, gotPortable.Data)
}

type clientStepTargets struct {
	WorkflowID string // A finished workflow that set an event and wrote a closed stream
	FailedID   string // A finished workflow with a failed step that ended in an error
	Queue      string
	Schedule   string
}

type clientStepCase struct {
	steps []string
	call  func(remote Client, t clientStepTargets) (string, error)
	err   string // Part of the error the call returns, recorded as its last step's error
}

func TestClientSteps(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	serverURL := backendDatabaseURL(t) // The server's system database; a subtest's t would give a new one on SQLite

	queue, err := RegisterQueue(serverCtx, "client-steps-queue")
	require.NoError(t, err)

	// Set once the server is launched; the workflows below bind it to themselves.
	var client Client

	var targetRuns atomic.Int32 // Runs with the input "in", which only one subtest enqueues
	targetWorkflow := func(ctx Context, input string) (string, error) {
		if input == "in" {
			targetRuns.Add(1)
		}
		if err := SetEvent(ctx, "key", "event:"+input); err != nil {
			return "", err
		}
		if err := WriteStream(ctx, "stream", "stream:"+input); err != nil {
			return "", err
		}
		return "target:" + input, CloseStream(ctx, "stream")
	}
	RegisterWorkflow(serverCtx, targetWorkflow, WithWorkflowName("ClientStepsTarget"))

	failedWorkflow := func(ctx Context, _ string) (string, error) {
		_, err := RunAsStep(ctx, func(context.Context) (string, error) { return "", errors.New("step failed") }, WithStepName("failingStep"))
		return "", err
	}
	RegisterWorkflow(serverCtx, failedWorkflow, WithWorkflowName("ClientStepsFailed"))
	runStepsOfEveryKind := registerStepsOfEveryKind(serverCtx, "ClientStepsEveryKind")

	RegisterWorkflow(serverCtx, func(ctx Context, _ string) (string, error) { return "", nil }, WithWorkflowName("ClientStepsScheduled"))

	aStep := func(ctx Context) error {
		_, err := RunAsStep(ctx, func(context.Context) (string, error) { return "stepped", nil }, WithStepName("aStep"))
		return err
	}

	// call runs in the body of callingWorkflow, on the client bound to it.
	var call func(ctx Context, remote Client, t clientStepTargets) (string, error)
	callingWorkflow := func(ctx Context, t clientStepTargets) (string, error) {
		result, err := call(ctx, BindWorkflowContext(client, ctx), t)
		if err != nil {
			return "error: " + err.Error(), nil
		}
		return result, nil
	}
	RegisterWorkflow(serverCtx, callingWorkflow, WithWorkflowName("ClientStepsCalling"))

	// stepCall runs in a step of steppingWorkflow, on the client bound to the step's context.
	var stepCall func(remote Client, t clientStepTargets) (string, error)
	steppingWorkflow := func(ctx Context, t clientStepTargets) (string, error) {
		return RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
			return stepCall(BindWorkflowContext(client, stepCtx.(Context)), t)
		}, WithStepName("callingStep"))
	}
	RegisterWorkflow(serverCtx, steppingWorkflow, WithWorkflowName("ClientStepsStepping"))

	// A client created inside the workflow, from its Context, records steps once bound.
	ownClientWorkflow := func(ctx Context, _ string) (int, error) {
		own, err := NewClient(ctx, ClientConfig{DatabaseURL: serverURL, AppName: "test-app"})
		if err != nil {
			return 0, err
		}
		defer own.Shutdown(own, 30*time.Second)
		if _, err := ListWorkflows(own); err != nil {
			return 0, err
		}
		listed, err := ListWorkflows(BindWorkflowContext(own, ctx), WithFilterName("ClientStepsOwnClient"))
		if err != nil {
			return 0, err
		}
		return len(listed), aStep(ctx)
	}
	RegisterWorkflow(serverCtx, ownClientWorkflow, WithWorkflowName("ClientStepsOwnClient"))

	// listingWorkflow lists workflowID through its own Context.
	listingWorkflow := func(ctx Context, workflowID string) (string, error) {
		listed, err := ListWorkflows(ctx, WithFilterWorkflowIDs(workflowID))
		if err != nil {
			return "", err
		}
		return fmt.Sprint(len(listed)), aStep(ctx)
	}
	RegisterWorkflow(serverCtx, listingWorkflow, WithWorkflowName("ClientStepsListing"))

	// borrowingWorkflow lists workflowID through borrowed, a copy bound to another workflow, bound again to its own body.
	var borrowed Client
	borrowingWorkflow := func(ctx Context, workflowID string) (string, error) {
		listed, err := ListWorkflows(BindWorkflowContext(borrowed, ctx), WithFilterWorkflowIDs(workflowID))
		if err != nil {
			return "", err
		}
		return fmt.Sprint(len(listed)), aStep(ctx)
	}
	RegisterWorkflow(serverCtx, borrowingWorkflow, WithWorkflowName("ClientStepsBorrowing"))

	require.NoError(t, Launch(serverCtx))

	client, err = NewClient(context.Background(), ClientConfig{DatabaseURL: serverURL, AppName: "test-app"})
	require.NoError(t, err)
	t.Cleanup(func() {
		client.Shutdown(client, 30*time.Second)
	})

	newTargets := func(t *testing.T) clientStepTargets {
		t.Helper()
		target, err := RunWorkflow(serverCtx, targetWorkflow, "t")
		require.NoError(t, err)
		_, err = target.GetResult()
		require.NoError(t, err)
		failed, err := RunWorkflow(serverCtx, failedWorkflow, "")
		require.NoError(t, err)
		_, err = failed.GetResult()
		require.Error(t, err)
		targets := clientStepTargets{
			WorkflowID: target.GetWorkflowID(),
			FailedID:   failed.GetWorkflowID(),
			Queue:      "client-steps-" + uuid.NewString(),
			Schedule:   "client-steps-" + uuid.NewString(),
		}
		_, err = RegisterQueue(client, targets.Queue)
		require.NoError(t, err)
		require.NoError(t, CreateSchedule(client, ScheduleSpec{ScheduleName: targets.Schedule, WorkflowName: "ClientStepsScheduled", Schedule: "0 0 0 1 1 *"}))
		return targets
	}

	runCalling := func(t *testing.T, targets clientStepTargets) (string, []StepInfo, string) {
		t.Helper()
		handle, err := RunWorkflow(serverCtx, callingWorkflow, targets)
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		steps, err := GetWorkflowSteps(serverCtx, handle.GetWorkflowID())
		require.NoError(t, err)
		return result, steps, handle.GetWorkflowID()
	}

	asResult := func(v any, err error) (string, error) {
		if err != nil {
			return "", err
		}
		encoded, err := json.Marshal(v)
		return string(encoded), err
	}
	none := func(err error) (string, error) { return "", err }
	handleID := func(h interface{ GetWorkflowID() string }, err error) (string, error) {
		if err != nil {
			return "", err
		}
		return h.GetWorkflowID(), nil
	}

	cases := map[string]clientStepCase{
		"enqueue": {
			steps: []string{"DBOSClient.enqueue"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return handleID(Enqueue[string](remote, t.Queue, "ClientStepsTarget", "enqueued"))
			},
		},
		"enqueue through the method": {
			steps: []string{"DBOSClient.enqueue"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return handleID(remote.Enqueue(remote, t.Queue, "ClientStepsTarget", "enqueued"))
			},
		},
		"getResult and getStatus": {
			steps: []string{"DBOSClient.retrieveWorkflow", "DBOSClient.getResult", "DBOSClient.getStatus"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				handle, err := RetrieveWorkflow[string](remote, t.WorkflowID)
				if err != nil {
					return "", err
				}
				result, err := handle.GetResult()
				if err != nil {
					return "", err
				}
				status, err := handle.GetStatus()
				return result + "|" + string(status.Status), err
			},
		},
		"getStatus of a failed workflow": {
			steps: []string{"DBOSClient.retrieveWorkflow", "DBOSClient.getStatus"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				handle, err := RetrieveWorkflow[string](remote, t.FailedID)
				if err != nil {
					return "", err
				}
				status, err := handle.GetStatus()
				return fmt.Sprintf("%s:%v:%T:%v:%T", status.Status, status.Error, status.Error, status.Input, status.Input), err
			},
		},
		"getResult of a failed workflow": {
			steps: []string{"DBOSClient.retrieveWorkflow", "DBOSClient.getResult"},
			err:   "step failed",
			call: func(remote Client, t clientStepTargets) (string, error) {
				handle, err := RetrieveWorkflow[string](remote, t.FailedID)
				if err != nil {
					return "", err
				}
				return handle.GetResult()
			},
		},
		"send": {
			steps: []string{"DBOSClient.send"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(Send(remote, t.WorkflowID, "hello", "topic"))
			},
		},
		"sendBulk": {
			steps: []string{"DBOSClient.sendBulk"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(SendBulk(remote, []SendMessage{{DestinationID: t.WorkflowID, Message: "hello", Topic: "topic"}}))
			},
		},
		"getEvent": {
			steps: []string{"DBOSClient.getEvent"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return GetEvent[string](remote, t.WorkflowID, "key", 10*time.Second)
			},
		},
		"getEvent that times out": {
			steps: []string{"DBOSClient.getEvent"},
			err:   "no-such-key",
			call: func(remote Client, t clientStepTargets) (string, error) {
				return GetEvent[string](remote, t.WorkflowID, "no-such-key", 10*time.Millisecond)
			},
		},
		"readStream": {
			steps: []string{"DBOSClient.readStream"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				values, closed, err := ReadStream[string](remote, t.WorkflowID, "stream")
				return fmt.Sprintf("%v|%t", values, closed), err
			},
		},
		"storeExternalObject": {
			// A client with no store records the refusal as its step's error.
			steps: []string{"DBOSClient.storeExternalObject"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				ref, err := StoreExternalObject(remote, "value", WithExternalObjectOwner(t.WorkflowID))
				return ref.Key, err
			},
			err: "External objects require ExternalStores",
		},
		"cancelWorkflow": {
			steps: []string{"DBOSClient.cancelWorkflow"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(CancelWorkflow(remote, t.WorkflowID))
			},
		},
		"cancelWorkflow of a missing workflow": {
			steps: []string{"DBOSClient.cancelWorkflow"},
			err:   "client-steps-no-such-workflow",
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(CancelWorkflow(remote, "client-steps-no-such-workflow"))
			},
		},
		"cancelWorkflows": {
			steps: []string{"DBOSClient.cancelWorkflows"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(CancelWorkflows(remote, []string{t.WorkflowID}))
			},
		},
		"deleteWorkflow": {
			steps: []string{"DBOSClient.deleteWorkflow"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(DeleteWorkflow(remote, t.WorkflowID))
			},
		},
		"deleteWorkflows": {
			steps: []string{"DBOSClient.deleteWorkflows"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(DeleteWorkflows(remote, []string{t.WorkflowID}))
			},
		},
		"resumeWorkflow": {
			steps: []string{"DBOSClient.resumeWorkflow", "DBOSClient.getResult"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				handle, err := ResumeWorkflow[string](remote, t.WorkflowID)
				if err != nil {
					return "", err
				}
				result, err := handle.GetResult()
				return handle.GetWorkflowID() + "|" + result, err
			},
		},
		"resumeWorkflows": {
			steps: []string{"DBOSClient.resumeWorkflows"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				handles, err := ResumeWorkflows[string](remote, []string{t.WorkflowID})
				if err != nil || len(handles) != 1 {
					return "", err
				}
				return handles[0].GetWorkflowID(), nil
			},
		},
		"rewindWorkflow": {
			steps: []string{"DBOSClient.rewindWorkflow"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return handleID(RewindWorkflow[string](remote, t.WorkflowID))
			},
		},
		"forkWorkflow": {
			steps: []string{"DBOSClient.forkWorkflow", "DBOSClient.getResult"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				handle, err := ForkWorkflow[string](remote, ForkWorkflowInput{OriginalWorkflowID: t.WorkflowID, StartStep: 1})
				if err != nil {
					return "", err
				}
				result, err := handle.GetResult()
				return handle.GetWorkflowID() + "|" + result, err
			},
		},
		"forkWorkflows": {
			steps: []string{"DBOSClient.forkWorkflows"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				handles, err := ForkWorkflows[string](remote, ForkWorkflowsInput{Workflows: []ForkWorkflowSpec{{OriginalWorkflowID: t.WorkflowID, StartStep: 1}}})
				if err != nil || len(handles) != 1 {
					return "", err
				}
				return handles[0].GetWorkflowID(), nil
			},
		},
		"updateWorkflowAttributes": {
			steps: []string{"DBOSClient.updateWorkflowAttributes"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(SetWorkflowAttributes(remote, t.WorkflowID, map[string]any{"seen": true}))
			},
		},
		"setWorkflowDelay": {
			steps: []string{"DBOSClient.setWorkflowDelay"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(SetWorkflowDelay(remote, t.WorkflowID, WithDelayDuration(time.Second)))
			},
		},
		"setWorkflowPriority": {
			steps: []string{"DBOSClient.setWorkflowPriority"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(SetWorkflowPriority(remote, t.WorkflowID, 1))
			},
		},
		"listWorkflows": {
			steps: []string{"DBOSClient.listWorkflows"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				listed, err := ListWorkflows(remote, WithFilterWorkflowIDs(t.WorkflowID, t.FailedID), WithFilterSortDesc())
				if err != nil {
					return "", err
				}
				result := ""
				for _, w := range listed {
					result += fmt.Sprintf("%s:%s:%v:%T:%v:%T:%v:%T;", w.ID, w.Status, w.Error, w.Error, w.Input, w.Input, w.Output, w.Output)
				}
				return result, nil
			},
		},
		"listWorkflows through the method": {
			steps: []string{"DBOSClient.listWorkflows"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				listed, err := remote.ListWorkflows(remote, WithFilterWorkflowIDs(t.WorkflowID))
				return fmt.Sprint(len(listed)), err
			},
		},
		"listWorkflowSteps": {
			steps: []string{"DBOSClient.listWorkflowSteps"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				steps, err := GetWorkflowSteps(remote, t.FailedID)
				if err != nil {
					return "", err
				}
				result := ""
				for _, s := range steps {
					result += fmt.Sprintf("%d:%s:%v;", s.StepID, s.StepName, s.Error)
				}
				return result, nil
			},
		},
		"getWorkflowAggregates": {
			steps: []string{"DBOSClient.getWorkflowAggregates"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return asResult(GetWorkflowAggregates(remote, GetWorkflowAggregatesInput{GroupByName: true, SelectCount: true, WorkflowIDs: []string{t.WorkflowID}}))
			},
		},
		"getStepAggregates": {
			steps: []string{"DBOSClient.getStepAggregates"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return asResult(GetStepAggregates(remote, GetStepAggregatesInput{GroupByFunctionName: true, SelectCount: true, WorkflowIDPrefix: []string{t.WorkflowID}}))
			},
		},
		"registerQueue": {
			steps: []string{"DBOSClient.registerQueue"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				q, err := RegisterQueue(remote, t.Queue+"-registered", WithGlobalConcurrency(3), WithQueueBasePollingInterval(250*time.Millisecond))
				if err != nil {
					return "", err
				}
				return fmt.Sprintf("%s:%d:%s", q.GetName(), *q.GetGlobalConcurrency(), q.GetPollingInterval()), nil
			},
		},
		"listQueues": {
			steps: []string{"DBOSClient.listQueues"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				queues, err := ListQueues(remote)
				for _, q := range queues {
					if q.GetName() == t.Queue {
						return q.GetName(), err
					}
				}
				return "missing", err
			},
		},
		"deleteQueue": {
			steps: []string{"DBOSClient.deleteQueue"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(DeleteQueue(remote, t.Queue))
			},
		},
		"createSchedule": {
			steps: []string{"DBOSClient.createSchedule"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(CreateSchedule(remote, ScheduleSpec{ScheduleName: t.Schedule + "-created", WorkflowName: "ClientStepsScheduled", Schedule: "0 0 0 1 1 *"}))
			},
		},
		"applySchedules": {
			steps: []string{"DBOSClient.applySchedules"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(ApplySchedules(remote, []ScheduleSpec{{ScheduleName: t.Schedule + "-applied", WorkflowName: "ClientStepsScheduled", Schedule: "0 0 0 1 1 *"}}))
			},
		},
		"pauseSchedule": {
			steps: []string{"DBOSClient.pauseSchedule"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(PauseSchedule(remote, t.Schedule))
			},
		},
		"resumeSchedule": {
			steps: []string{"DBOSClient.resumeSchedule"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(ResumeSchedule(remote, t.Schedule))
			},
		},
		"deleteSchedule": {
			steps: []string{"DBOSClient.deleteSchedule"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return none(DeleteSchedule(remote, t.Schedule))
			},
		},
		"getSchedule": {
			steps: []string{"DBOSClient.getSchedule"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				s, err := GetSchedule(remote, t.Schedule)
				return s.ScheduleName + ":" + s.WorkflowName, err
			},
		},
		"listSchedules": {
			steps: []string{"DBOSClient.listSchedules"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				schedules, err := ListSchedules(remote, WithScheduleNames(t.Schedule))
				return fmt.Sprint(len(schedules)), err
			},
		},
		"application versions": {
			steps: []string{"DBOSClient.listApplicationVersions", "DBOSClient.getLatestApplicationVersion", "DBOSClient.setLatestApplicationVersion"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				versions, err := ListApplicationVersions(remote)
				if err != nil {
					return "", err
				}
				latest, err := GetLatestApplicationVersion(remote)
				if err != nil {
					return "", err
				}
				return fmt.Sprintf("%t|%s", len(versions) > 0, latest.Name), SetLatestApplicationVersion(remote, latest.Name)
			},
		},
		"renameApplication": {
			steps: []string{"DBOSClient.renameApplication"},
			call: func(remote Client, t clientStepTargets) (string, error) {
				return asResult(RenameApplication(remote, RenameApplicationInput{OldName: "client-steps-old-app", NewName: "client-steps-app"}))
			},
		},
	}

	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			targets := newTargets(t)
			call = func(_ Context, remote Client, t clientStepTargets) (string, error) { return c.call(remote, t) }
			result, steps, workflowID := runCalling(t, targets)

			assert.Equal(t, c.steps, stepNames(steps))
			wantIDs := make([]int, len(c.steps))
			for i := range wantIDs {
				wantIDs[i] = i
			}
			assert.Equal(t, wantIDs, stepIDs(steps))
			for i, step := range steps {
				if c.err != "" && i == len(steps)-1 {
					assert.Contains(t, result, c.err)
					require.Error(t, step.Error)
					assert.Contains(t, step.Error.Error(), c.err)
				} else {
					assert.NoError(t, step.Error, step.StepName)
				}
			}
			if c.err == "" {
				assert.NotContains(t, result, "error:")
			}

			// A replay returns what the steps recorded.
			assert.Equal(t, result, replayAll[string](t, serverCtx, workflowID))
		})
	}

	t.Run("retrieveQueue", func(t *testing.T) {
		targets := newTargets(t)
		call = func(_ Context, remote Client, t clientStepTargets) (string, error) {
			q, err := RetrieveQueue(remote, t.Queue)
			if err != nil {
				return "", err
			}
			return q.GetName(), nil
		}
		result, steps, _ := runCalling(t, targets)
		assert.Equal(t, targets.Queue, result)
		assert.Empty(t, steps)
	})

	// listStepsOn lists targetID's steps on the client bound to the calling workflow, keeping each run's listing.
	listStepsOn := func(remote func(ctx Context, bound Client) Client, targetID string, opts ...GetWorkflowStepsOption) func() [][]StepInfo {
		var mu sync.Mutex
		var listings [][]StepInfo
		call = func(ctx Context, bound Client, _ clientStepTargets) (string, error) {
			steps, err := GetWorkflowSteps(remote(ctx, bound), targetID, opts...)
			if err != nil {
				return "", err
			}
			mu.Lock()
			defer mu.Unlock()
			listings = append(listings, steps)
			return fmt.Sprint(len(steps)), nil
		}
		return func() [][]StepInfo {
			mu.Lock()
			defer mu.Unlock()
			return listings
		}
	}

	t.Run("AListingOfEveryStepKindReplays", func(t *testing.T) {
		targetID := runStepsOfEveryKind(t)
		bound := func(_ Context, bound Client) Client { return bound }
		for _, opts := range [][]GetWorkflowStepsOption{nil, {WithStepsLoadOutput(true)}} {
			listings := listStepsOn(bound, targetID, opts...)
			result, steps, workflowID := runCalling(t, newTargets(t))
			assert.Equal(t, "4", result)
			assert.Equal(t, []string{"DBOSClient.listWorkflowSteps"}, stepNames(steps))
			assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
			require.Len(t, listings(), 2, "the first run and the replay")
			assertSameSteps(t, listings()[0], listings()[1])

			// The bound listing is what the client lists outside a workflow.
			direct, err := GetWorkflowSteps(client, targetID, opts...)
			require.NoError(t, err)
			assertSameSteps(t, direct, listings()[0])
		}
	})

	t.Run("AClientOnAnotherSerializerListsTheSameTypesOnReplay", func(t *testing.T) {
		gob.Register(clientStepsPayload{})
		gobClient, err := NewClient(context.Background(), ClientConfig{DatabaseURL: serverURL, AppName: "test-app", Serializer: NewGobSerializer()})
		require.NoError(t, err)
		t.Cleanup(func() { gobClient.Shutdown(gobClient, 30*time.Second) })
		targetID := runStepsOfEveryKind(t)
		encoded, err := NewGobSerializer().Encode(clientStepsPayload{Name: "gob", Count: 2})
		require.NoError(t, err)
		rawExec(t, serverCtx, `UPDATE %soperation_outputs SET output = $1, serialization = $2 WHERE workflow_uuid = $3 AND function_id = 0`, *encoded, "DBOS_GOB", targetID)

		listings := listStepsOn(func(ctx Context, _ Client) Client { return BindWorkflowContext(gobClient, ctx) }, targetID, WithStepsLoadOutput(true))
		result, steps, workflowID := runCalling(t, newTargets(t))
		assert.Equal(t, "4", result)
		assert.Equal(t, []string{"DBOSClient.listWorkflowSteps"}, stepNames(steps))
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
		require.Len(t, listings(), 2, "the first run and the replay")
		assert.Equal(t, clientStepsPayload{Name: "gob", Count: 2}, listings()[0][0].Output)
		assertSameSteps(t, listings()[0], listings()[1])
	})

	t.Run("AClientWithACustomSerializerDecodesTheListing", func(t *testing.T) {
		spyClient, err := NewClient(context.Background(), ClientConfig{DatabaseURL: serverURL, AppName: "test-app", Serializer: &listingSpySerializer{}})
		require.NoError(t, err)
		t.Cleanup(func() { spyClient.Shutdown(spyClient, 30*time.Second) })
		targetID := runStepsOfEveryKind(t)
		rawExec(t, serverCtx, `UPDATE %soperation_outputs SET output = $1, serialization = $2 WHERE workflow_uuid = $3 AND function_id = 0`, "stored", "listing-spy", targetID)

		listings := listStepsOn(func(ctx Context, _ Client) Client { return BindWorkflowContext(spyClient, ctx) }, targetID, WithStepsLoadOutput(true))
		result, steps, workflowID := runCalling(t, newTargets(t))
		assert.Equal(t, "4", result)
		assert.Equal(t, []string{"DBOSClient.listWorkflowSteps"}, stepNames(steps))
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
		require.Len(t, listings(), 2, "the first run and the replay")
		assert.Equal(t, "spy:stored", listings()[0][0].Output)
		assertSameSteps(t, listings()[0], listings()[1])
	})

	t.Run("EventAndStreamRecordsKeepTheirKeys", func(t *testing.T) {
		call = func(_ Context, remote Client, t clientStepTargets) (string, error) {
			event, err := GetEvent[string](remote, t.WorkflowID, "key", 10*time.Second)
			if err != nil {
				return "", err
			}
			values, closed, err := ReadStream[string](remote, t.WorkflowID, "stream")
			return fmt.Sprintf("%s|%v|%t", event, values, closed), err
		}
		result, steps, workflowID := runCalling(t, newTargets(t))
		assert.Equal(t, "event:t|[stream:t]|true", result)
		require.Equal(t, []string{"DBOSClient.getEvent", "DBOSClient.readStream"}, stepNames(steps))

		// The JSON host stores each record as base64 JSON.
		stored := func(stepName string) map[string]any {
			var output string
			querySystemDB(t, serverCtx, `SELECT output FROM %soperation_outputs WHERE workflow_uuid = $1 AND function_name = $2`, []any{workflowID, stepName}, &output)
			decoded, err := base64.StdEncoding.DecodeString(output)
			require.NoError(t, err)
			var record map[string]any
			require.NoError(t, json.Unmarshal(decoded, &record), string(decoded))
			return record
		}
		assertEntry := func(entry any) {
			fields, ok := entry.(map[string]any)
			require.True(t, ok, "%T", entry)
			assert.ElementsMatch(t, []string{"value", "serialization"}, mapKeys(fields))
			assert.NotEmpty(t, fields["value"])
			assert.Equal(t, "DBOS_JSON", fields["serialization"])
		}
		assertEntry(stored("DBOSClient.getEvent"))
		stream := stored("DBOSClient.readStream")
		assert.ElementsMatch(t, []string{"values", "closed"}, mapKeys(stream))
		assert.Equal(t, true, stream["closed"])
		entries, ok := stream["values"].([]any)
		require.True(t, ok, "%T", stream["values"])
		require.Len(t, entries, 1)
		assertEntry(entries[0])
	})

	t.Run("ATimedOutGetEventIsAnUntypedNil", func(t *testing.T) {
		call = func(_ Context, remote Client, t clientStepTargets) (string, error) {
			raw, err := remote.GetEvent(remote, t.WorkflowID, "no-such-key", 10*time.Millisecond)
			return fmt.Sprintf("%t|%t", raw == nil, errors.Is(err, ErrTimeout)), nil
		}
		result, steps, workflowID := runCalling(t, newTargets(t))
		assert.Equal(t, "true|true", result)
		assert.Equal(t, []string{"DBOSClient.getEvent"}, stepNames(steps))
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
	})

	t.Run("EventsAndStreamsOfAStructInTwoSerializationsReplay", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, _ clientStepTargets) (string, error) {
			self, err := GetWorkflowID(ctx)
			if err != nil {
				return "", err
			}
			if err := SetEvent(ctx, "native", clientStepsPayload{Name: "native", Count: 1}); err != nil {
				return "", err
			}
			if err := SetEvent(ctx, "portable", clientStepsPayload{Name: "portable", Count: 2}, WithPortableSetEvent()); err != nil {
				return "", err
			}
			if err := WriteStream(ctx, "mixed", clientStepsPayload{Name: "a", Count: 1}); err != nil {
				return "", err
			}
			if err := WriteStream(ctx, "mixed", clientStepsPayload{Name: "b", Count: 2}, WithPortableWriteStream()); err != nil {
				return "", err
			}
			if err := CloseStream(ctx, "mixed"); err != nil {
				return "", err
			}
			native, err := GetEvent[clientStepsPayload](remote, self, "native", time.Second)
			if err != nil {
				return "", err
			}
			portable, err := GetEvent[clientStepsPayload](remote, self, "portable", time.Second)
			if err != nil {
				return "", err
			}
			values, closed, err := ReadStream[clientStepsPayload](remote, self, "mixed")
			return fmt.Sprintf("%+v|%+v|%+v|%t", native, portable, values, closed), err
		}
		result, steps, workflowID := runCalling(t, targets)
		assert.Equal(t, "{Name:native Count:1}|{Name:portable Count:2}|[{Name:a Count:1} {Name:b Count:2}]|true", result)
		names := stepNames(steps)
		assert.Equal(t, []string{"DBOSClient.getEvent", "DBOSClient.getEvent", "DBOSClient.readStream"}, names[len(names)-3:])
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
		assert.Equal(t, result, replayAll[string](t, serverCtx, workflowID))
	})

	t.Run("GetEventRecordsUnderAGobHost", func(t *testing.T) {
		url := secondDatabaseURL(t)
		gobCtx, err := NewContext(context.Background(), Config{DatabaseURL: url, AppName: "test-app", Serializer: NewGobSerializer()})
		require.NoError(t, err)
		t.Cleanup(func() { Shutdown(gobCtx, 30*time.Second) })
		gobClient, err := NewClient(context.Background(), ClientConfig{DatabaseURL: url, AppName: "test-app"})
		require.NoError(t, err)
		t.Cleanup(func() { gobClient.Shutdown(gobClient, 30*time.Second) })
		readsOwnEvent := func(ctx Context, _ string) (string, error) {
			self, err := GetWorkflowID(ctx)
			if err != nil {
				return "", err
			}
			if err := SetEvent(ctx, "key", "value", WithPortableSetEvent()); err != nil {
				return "", err
			}
			return GetEvent[string](BindWorkflowContext(gobClient, ctx), self, "key", time.Second)
		}
		RegisterWorkflow(gobCtx, readsOwnEvent, WithWorkflowName("ClientStepsGobHost"))
		require.NoError(t, Launch(gobCtx))

		handle, err := RunWorkflow(gobCtx, readsOwnEvent, "")
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "value", result)
		steps, err := GetWorkflowSteps(gobCtx, handle.GetWorkflowID())
		require.NoError(t, err)
		require.NotEmpty(t, steps)
		assert.Equal(t, "DBOSClient.getEvent", steps[len(steps)-1].StepName)
		assert.Equal(t, result, rerunInPlace[string](t, gobCtx, handle.GetWorkflowID()))
	})

	t.Run("EnqueueRecordsAChildAndAReplayDoesNotEnqueueAgain", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			handle, err := Enqueue[string](remote, queue.GetName(), "ClientStepsTarget", "in")
			if err != nil {
				return "", err
			}
			result, err := handle.GetResult()
			if err != nil {
				return "", err
			}
			return handle.GetWorkflowID() + "|" + result, aStep(ctx)
		}
		targetRuns.Store(0)
		result, steps, workflowID := runCalling(t, targets)
		assert.Equal(t, []string{"DBOSClient.enqueue", "DBOSClient.getResult", "aStep"}, stepNames(steps))

		// The child's ID derives from the enqueuing step, scoped by the caller's application, and each end records the other.
		childID := fmt.Sprintf("test-app:%s-%d", workflowID, steps[0].StepID)
		assert.Equal(t, childID, steps[0].ChildWorkflowID)
		assert.Equal(t, childID+"|target:in", result)
		children, err := ListWorkflows(serverCtx, WithFilterParentWorkflowID(workflowID))
		require.NoError(t, err)
		require.Len(t, children, 1)
		assert.Equal(t, childID, children[0].ID)

		assert.Equal(t, result, replayAll[string](t, serverCtx, workflowID))
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
		assert.Equal(t, int32(1), targetRuns.Load())
	})

	t.Run("EnqueueKeepsANamedWorkflowID", func(t *testing.T) {
		targets := newTargets(t)
		call = func(_ Context, remote Client, t clientStepTargets) (string, error) {
			return handleID(Enqueue[string](remote, t.Queue, "ClientStepsTarget", "named", WithEnqueueWorkflowID(t.Queue+"-child")))
		}
		result, steps, _ := runCalling(t, targets)
		assert.Equal(t, targets.Queue+"-child", result)
		require.Equal(t, []string{"DBOSClient.enqueue"}, stepNames(steps))
		assert.Equal(t, result, steps[0].ChildWorkflowID)
	})

	t.Run("EnqueueStepRecognizesItsChildWhenItRunsAgain", func(t *testing.T) {
		targets := newTargets(t)
		childID := "client-steps-rerun-" + uuid.NewString()
		call = func(_ Context, remote Client, t clientStepTargets) (string, error) {
			return handleID(Enqueue[string](remote, t.Queue, "ClientStepsTarget", "rerun",
				WithEnqueueWorkflowID(childID), WithEnqueueWorkflowIDReusePolicy(WorkflowIDReusePolicyReject)))
		}
		result, _, workflowID := runCalling(t, targets)
		require.Equal(t, childID, result)

		// The child's creator_xid names the parent's step: application, parent key, parent ID, step ID.
		sysDB := serverCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		prefix := sysDB.Dialect().SchemaPrefix(sysDB.Schema())
		var creatorXID string
		require.NoError(t, sysDB.Pool().QueryRow(context.Background(),
			sysDB.Dialect().RewriteQuery(fmt.Sprintf("SELECT creator_xid FROM %sworkflow_status WHERE workflow_uuid = $1", prefix)),
			childID).Scan(&creatorXID))
		assert.Equal(t, fmt.Sprintf("test-app::%s:0", workflowID), creatorXID)

		// The step inserted its child, then crashed before it was recorded: running it again is no reuse.
		_, err := sysDB.Pool().Exec(context.Background(),
			sysDB.Dialect().RewriteQuery(fmt.Sprintf("DELETE FROM %soperation_outputs WHERE workflow_uuid = $1", prefix)), workflowID)
		require.NoError(t, err)
		assert.Equal(t, childID, rerunInPlace[string](t, serverCtx, workflowID))
		steps, err := GetWorkflowSteps(serverCtx, workflowID)
		require.NoError(t, err)
		require.Equal(t, []string{"DBOSClient.enqueue"}, stepNames(steps))
		assert.Equal(t, childID, steps[0].ChildWorkflowID)

		// A caller outside the workflow did not create the row.
		_, err = Enqueue[string](client, targets.Queue, "ClientStepsTarget", "rerun",
			WithEnqueueWorkflowID(childID), WithEnqueueWorkflowIDReusePolicy(WorkflowIDReusePolicyReject))
		assert.ErrorIs(t, err, ErrWorkflowIDInUse)
	})

	messageUUIDs := func(t *testing.T, destinationID string) map[string]string {
		t.Helper()
		sysDB := serverCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		query := sysDB.Dialect().RewriteQuery(fmt.Sprintf("SELECT topic, message_uuid FROM %snotifications WHERE destination_uuid = $1",
			sysDB.Dialect().SchemaPrefix(sysDB.Schema())))
		rows, err := sysDB.Pool().Query(context.Background(), query, destinationID)
		require.NoError(t, err)
		defer rows.Close()
		byTopic := map[string]string{}
		for rows.Next() {
			var topic, messageUUID string
			require.NoError(t, rows.Scan(&topic, &messageUUID))
			byTopic[topic] = messageUUID
		}
		require.NoError(t, rows.Err())
		return byTopic
	}

	t.Run("SendDerivesItsIdempotencyKeyFromItsStep", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			if err := aStep(ctx); err != nil {
				return "", err
			}
			if err := Send(remote, t.WorkflowID, "derived", "derived"); err != nil {
				return "", err
			}
			return "", Send(remote, t.WorkflowID, "given", "given", WithIdempotencyKey("mine"))
		}
		result, steps, workflowID := runCalling(t, targets)
		require.Empty(t, result)
		assert.Equal(t, []string{"aStep", "DBOSClient.send", "DBOSClient.send"}, stepNames(steps))
		assert.Equal(t, []int{0, 1, 2}, stepIDs(steps))
		assert.Equal(t, map[string]string{
			"derived": fmt.Sprintf("test-app:%s::1::0::%s", workflowID, targets.WorkflowID),
			"given":   "mine::" + targets.WorkflowID,
		}, messageUUIDs(t, targets.WorkflowID))
	})

	t.Run("ASendRunAgainDeliversOnce", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			if err := Send(remote, t.WorkflowID, "once", "once"); err != nil {
				return "", err
			}
			return "", aStep(ctx)
		}
		_, _, workflowID := runCalling(t, targets)

		// The message was sent, then the process died before the send step was recorded.
		rawExec(t, serverCtx, `DELETE FROM %soperation_outputs WHERE workflow_uuid = $1 AND function_id = 0`, workflowID)
		rerunInPlace[string](t, serverCtx, workflowID)
		steps, err := GetWorkflowSteps(serverCtx, workflowID)
		require.NoError(t, err)
		assert.Equal(t, []string{"DBOSClient.send", "aStep"}, stepNames(steps))
		assert.Equal(t, []int{0, 1}, stepIDs(steps))
		assert.Equal(t, 1, rawQueryInt(t, serverCtx, `SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1`, targets.WorkflowID))
	})

	t.Run("SendBulkDerivesAKeyPerMessage", func(t *testing.T) {
		targets := newTargets(t)
		call = func(_ Context, remote Client, t clientStepTargets) (string, error) {
			return none(SendBulk(remote, []SendMessage{
				{DestinationID: t.WorkflowID, Message: 0, Topic: "first"},
				{DestinationID: t.WorkflowID, Message: 1, Topic: "given", IdempotencyKey: "mine"},
				{DestinationID: t.WorkflowID, Message: 2, Topic: "third"},
			}))
		}
		_, steps, workflowID := runCalling(t, targets)
		assert.Equal(t, []string{"DBOSClient.sendBulk"}, stepNames(steps))
		assert.Equal(t, map[string]string{
			"first": fmt.Sprintf("test-app:%s::0::0::%s", workflowID, targets.WorkflowID),
			"given": "mine::" + targets.WorkflowID,
			"third": fmt.Sprintf("test-app:%s::0::2::%s", workflowID, targets.WorkflowID),
		}, messageUUIDs(t, targets.WorkflowID))
	})

	t.Run("ASendOutsideAWorkflowDerivesNoKey", func(t *testing.T) {
		targets := newTargets(t)
		require.NoError(t, Send(client, targets.WorkflowID, "outside", "outside"))
		require.NoError(t, SendBulk(client, []SendMessage{{DestinationID: targets.WorkflowID, Message: 1, Topic: "outside-bulk"}}))
		sent := messageUUIDs(t, targets.WorkflowID)
		require.Len(t, sent, 2)
		for topic, messageUUID := range sent {
			_, err := uuid.Parse(messageUUID)
			assert.NoError(t, err, "%s: %s", topic, messageUUID)
		}
	})

	t.Run("AReplayMakesNoCall", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			listed, err := ListWorkflows(remote, WithFilterName("ClientStepsTarget"))
			return fmt.Sprint(len(listed)), err
		}
		result, steps, workflowID := runCalling(t, targets)
		assert.Equal(t, []string{"DBOSClient.listWorkflows"}, stepNames(steps))

		// Another workflow now matches, but a replay returns the recorded listing.
		_, err := RunWorkflow(serverCtx, targetWorkflow, "another")
		require.NoError(t, err)
		assert.Equal(t, result, replayAll[string](t, serverCtx, workflowID))
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
	})

	t.Run("RegisterQueueIsRebuiltFromItsStep", func(t *testing.T) {
		targets := newTargets(t)
		name := targets.Queue + "-recorded"
		call = func(_ Context, remote Client, _ clientStepTargets) (string, error) {
			q, err := RegisterQueue(remote, name, WithGlobalConcurrency(3))
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("%s:%d", q.GetName(), *q.GetGlobalConcurrency()), nil
		}
		result, _, workflowID := runCalling(t, targets)
		assert.Equal(t, name+":3", result)

		// The queue is gone: a replay reads it back from the step.
		require.NoError(t, DeleteQueue(client, name))
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
		_, err := RetrieveQueue(client, name)
		assert.ErrorIs(t, err, ErrQueueNotFound)
	})

	t.Run("NotAStepOutsideAWorkflowBody", func(t *testing.T) {
		// Bound to a Context that runs no workflow, the client is unchanged.
		assert.Same(t, client, BindWorkflowContext(client, serverCtx))
		assert.Same(t, client, BindWorkflowContext(client, nil))
		assert.Same(t, client, BindWorkflowContext(client, (*dbosContext)(nil)))

		targets := newTargets(t)
		var bodyCtx Context
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			bodyCtx = ctx
			// Unbound, the client records nothing, and a Context that is not a client is not bound.
			if _, err := ListWorkflows(client, WithFilterWorkflowIDs(t.WorkflowID)); err != nil {
				return "", err
			}
			if BindWorkflowContext(serverCtx, ctx) != serverCtx {
				return "", errors.New("a Context that is not a client was bound")
			}
			return "", nil
		}
		_, steps, _ := runCalling(t, targets)
		assert.Empty(t, steps)
		require.NotNil(t, bodyCtx)

		// Inside a step, the client records no step of its own, bound or not.
		stepCall = func(remote Client, t clientStepTargets) (string, error) {
			if remote != client {
				return "", errors.New("the client was bound inside a step")
			}
			listed, err := ListWorkflows(remote, WithFilterWorkflowIDs(t.WorkflowID))
			return fmt.Sprint(len(listed)), err
		}
		handle, err := RunWorkflow(serverCtx, steppingWorkflow, targets)
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "1", result)
		steps, err = GetWorkflowSteps(serverCtx, handle.GetWorkflowID())
		require.NoError(t, err)
		assert.Equal(t, []string{"callingStep"}, stepNames(steps))
	})

	refused := map[string]struct {
		message string
		call    func(remote Client, t clientStepTargets) error
		inStep  bool // Run it in a step too, where it is allowed
	}{
		"backfillSchedule": {
			message: "DBOSClient.backfillSchedule cannot be called from a workflow; call it from a step",
			call: func(remote Client, t clientStepTargets) error {
				_, err := BackfillSchedule(remote, t.Schedule, time.Now().Add(-time.Hour), time.Now())
				return err
			},
			inStep: true,
		},
		"triggerSchedule": {
			message: "DBOSClient.triggerSchedule cannot be called from a workflow; call it from a step",
			call: func(remote Client, t clientStepTargets) error {
				_, err := TriggerSchedule[string](remote, t.Schedule)
				return err
			},
			inStep: true,
		},
		"enqueueInTransaction": {
			message: "DBOSClient.enqueueInTransaction cannot be called from a workflow; call it from a step",
			call: func(remote Client, t clientStepTargets) error {
				_, err := Enqueue[string](remote, t.Queue, "ClientStepsTarget", "tx", WithEnqueueTransaction(struct{}{}))
				return err
			},
		},
		"sendInTransaction": {
			message: "DBOSClient.sendInTransaction cannot be called from a workflow; call it from a step",
			call: func(remote Client, t clientStepTargets) error {
				return Send(remote, t.WorkflowID, "tx", "topic", WithSendTransaction(struct{}{}))
			},
		},
		"sendBulkInTransaction": {
			message: "DBOSClient.sendBulkInTransaction cannot be called from a workflow; call it from a step",
			call: func(remote Client, t clientStepTargets) error {
				return SendBulk(remote, []SendMessage{{DestinationID: t.WorkflowID, Message: "tx", Topic: "topic"}}, WithSendTransaction(struct{}{}))
			},
		},
		"loadExternalObject": {
			message: "DBOSClient.loadExternalObject cannot be called from a workflow; call it from a step",
			call: func(remote Client, t clientStepTargets) error {
				_, err := LoadExternalObject[string](remote, ExternalObjectRef{Version: 1, Store: "s3://bucket", Key: "key"})
				return err
			},
		},
		"getResult with suspend": {
			message: "DBOSClient.getResult cannot suspend",
			call: func(remote Client, t clientStepTargets) error {
				_, err := newWorkflowPollingHandle[string](remote.(*dbosContext), t.WorkflowID, "").GetResult(WithHandleSuspend())
				return err
			},
		},
	}
	for name, r := range refused {
		t.Run("Refused/"+name, func(t *testing.T) {
			targets := newTargets(t)
			// The next step takes the step ID the refused call would have taken.
			call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
				err := r.call(remote, t)
				if stepErr := aStep(ctx); stepErr != nil {
					return "", stepErr
				}
				if err == nil {
					return "", errors.New("not refused")
				}
				return err.Error(), nil
			}
			result, steps, _ := runCalling(t, targets)
			assert.Contains(t, result, r.message)
			assert.Equal(t, []string{"aStep"}, stepNames(steps))
			assert.Equal(t, []int{0}, stepIDs(steps))

			if r.inStep {
				stepCall = func(remote Client, t clientStepTargets) (string, error) {
					return "allowed", r.call(remote, t)
				}
				handle, err := RunWorkflow(serverCtx, steppingWorkflow, targets)
				require.NoError(t, err)
				result, err := handle.GetResult()
				require.NoError(t, err)
				assert.Equal(t, "allowed", result)
			}
		})
	}

	t.Run("LoadExternalObjectIsAllowedInAStep", func(t *testing.T) {
		targets := newTargets(t)
		// In a step the load is allowed, and gets as far as the client's missing store.
		stepCall = func(remote Client, t clientStepTargets) (string, error) {
			_, err := LoadExternalObject[string](remote, ExternalObjectRef{Version: 1, Store: "s3://bucket", Key: "key"})
			if err == nil {
				return "", errors.New("loaded without a store")
			}
			return err.Error(), nil
		}
		handle, err := RunWorkflow(serverCtx, steppingWorkflow, targets)
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Contains(t, result, "External objects require ExternalStores")
	})

	t.Run("AFailedEnqueueRecordsItsErrorAndNoChild", func(t *testing.T) {
		targets := newTargets(t)
		call = func(_ Context, remote Client, t clientStepTargets) (string, error) {
			return handleID(Enqueue[string](remote, "", "ClientStepsTarget", "no queue"))
		}
		result, steps, workflowID := runCalling(t, targets)
		assert.Contains(t, result, "queue name is required")
		require.Equal(t, []string{"DBOSClient.enqueue"}, stepNames(steps))
		require.Error(t, steps[0].Error)
		assert.Contains(t, steps[0].Error.Error(), "queue name is required")
		assert.Empty(t, steps[0].ChildWorkflowID)
		children, err := ListWorkflows(serverCtx, WithFilterParentWorkflowID(workflowID))
		require.NoError(t, err)
		assert.Empty(t, children)
		assert.Equal(t, result, replayAll[string](t, serverCtx, workflowID))
	})

	t.Run("ADebouncerOnABoundCopyRecordsNothing", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			debouncer := NewDebouncerClient[string, string]("ClientStepsTarget", remote)
			first, err := debouncer.Debounce(t.Queue, time.Hour, "first")
			if err != nil {
				return "", err
			}
			second, err := debouncer.Debounce(t.Queue, time.Hour, "second")
			if err != nil {
				return "", err
			}
			return first.GetWorkflowID() + "|" + second.GetWorkflowID(), aStep(ctx)
		}
		result, steps, workflowID := runCalling(t, targets)
		assert.NotContains(t, result, "error:")
		assert.Equal(t, []string{"aStep"}, stepNames(steps))
		assert.Equal(t, []int{0}, stepIDs(steps))

		// Run again in place, the first call now bounces, and the step IDs still line up.
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
		steps, err := GetWorkflowSteps(serverCtx, workflowID)
		require.NoError(t, err)
		assert.Equal(t, []string{"aStep"}, stepNames(steps))
	})

	t.Run("InAStepNothingIsRecorded", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			read, err := RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
				// A copy bound in the body, rebuilt on the step's context, is a plain client.
				listed, err := ListWorkflows(From(remote.(Context), stepCtx), WithFilterWorkflowIDs(t.WorkflowID))
				if err != nil {
					return "", err
				}
				values, closed, err := ReadStream[string](client, t.WorkflowID, "stream")
				if err != nil {
					return "", err
				}
				event, err := GetEvent[string](client, t.WorkflowID, "key", time.Second)
				return fmt.Sprintf("%d|%v|%t|%s", len(listed), values, closed, event), err
			}, WithStepName("inStep"))
			if err != nil {
				return "", err
			}
			return read, aStep(ctx)
		}
		result, steps, workflowID := runCalling(t, targets)
		assert.Equal(t, "1|[stream:t]|true|event:t", result)
		assert.Equal(t, []string{"inStep", "aStep"}, stepNames(steps))
		assert.Equal(t, []int{0, 1}, stepIDs(steps))
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
	})

	t.Run("ADebouncerHandleOnABoundCopyRecordsItsReads", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			debouncer := NewDebouncerClient[string, string]("ClientStepsTarget", remote)
			if _, err := debouncer.Debounce(t.Queue, time.Hour, "first"); err != nil {
				return "", err
			}
			handle, err := debouncer.Debounce(t.Queue, 10*time.Millisecond, "second")
			if err != nil {
				return "", err
			}
			status, err := handle.GetStatus()
			if err != nil {
				return "", err
			}
			result, err := handle.GetResult()
			if err != nil {
				return "", err
			}
			return status.Name + "|" + result, aStep(ctx)
		}
		result, steps, workflowID := runCalling(t, targets)
		assert.Equal(t, "ClientStepsTarget|target:second", result)
		assert.Equal(t, []string{"DBOSClient.getStatus", "DBOSClient.getResult", "aStep"}, stepNames(steps))
		assert.Equal(t, []int{0, 1, 2}, stepIDs(steps))
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
	})

	t.Run("ADebouncerOnABoundCopyIgnoresTheHostTimeout", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			plain, err := NewDebouncerClient[string, string]("ClientStepsTarget", remote).Debounce(t.Queue+"-plain", time.Hour, "plain")
			if err != nil {
				return "", err
			}
			// A deadline set on the copy itself still times the debounced workflow.
			timed, cancel := WithTimeout(remote.(Context), 5*time.Minute)
			defer cancel()
			own, err := NewDebouncerClient[string, string]("ClientStepsTarget", timed).Debounce(t.Queue+"-timed", time.Hour, "timed")
			if err != nil {
				return "", err
			}
			return plain.GetWorkflowID() + "|" + own.GetWorkflowID(), nil
		}
		hostCtx, cancel := WithTimeout(serverCtx, 10*time.Minute)
		defer cancel()
		handle, err := RunWorkflow(hostCtx, callingWorkflow, targets)
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		ids := strings.Split(result, "|")
		require.Len(t, ids, 2, result)

		debounced, err := ListWorkflows(serverCtx, WithFilterWorkflowIDs(ids[0]))
		require.NoError(t, err)
		require.Len(t, debounced, 1)
		assert.Zero(t, debounced[0].Timeout)
		timed, err := ListWorkflows(serverCtx, WithFilterWorkflowIDs(ids[1]))
		require.NoError(t, err)
		require.Len(t, timed, 1)
		assert.Greater(t, timed[0].Timeout, 4*time.Minute)
		assert.LessOrEqual(t, timed[0].Timeout, 5*time.Minute)
	})

	t.Run("ACopyBoundTwiceIsBoundOnce", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			twice := BindWorkflowContext(remote, ctx)
			debounced, err := NewDebouncerClient[string, string]("ClientStepsTarget", twice).Debounce(t.Queue, time.Hour, "twice")
			if err != nil {
				return "", err
			}
			if _, err := ListWorkflows(twice, WithFilterWorkflowIDs(t.WorkflowID)); err != nil {
				return "", err
			}
			return debounced.GetWorkflowID(), nil
		}
		hostCtx, cancel := WithTimeout(serverCtx, 10*time.Minute)
		defer cancel()
		handle, err := RunWorkflow(hostCtx, callingWorkflow, targets)
		require.NoError(t, err)
		debouncedID, err := handle.GetResult()
		require.NoError(t, err)

		steps, err := GetWorkflowSteps(serverCtx, handle.GetWorkflowID())
		require.NoError(t, err)
		assert.Equal(t, []string{"DBOSClient.listWorkflows"}, stepNames(steps))
		assert.Equal(t, []int{0}, stepIDs(steps))
		debounced, err := ListWorkflows(serverCtx, WithFilterWorkflowIDs(debouncedID))
		require.NoError(t, err)
		require.Len(t, debounced, 1)
		assert.Zero(t, debounced[0].Timeout)
	})

	t.Run("ACopyWithATimeoutIsOneStep", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			timed, cancel := WithTimeout(remote.(Context), time.Minute)
			defer cancel()
			listed, err := ListWorkflows(timed, WithFilterWorkflowIDs(t.WorkflowID))
			if err != nil {
				return "", err
			}
			return fmt.Sprint(len(listed)), aStep(ctx)
		}
		result, steps, workflowID := runCalling(t, targets)
		assert.Equal(t, "1", result)
		assert.Equal(t, []string{"DBOSClient.listWorkflows", "aStep"}, stepNames(steps))
		assert.Equal(t, []int{0, 1}, stepIDs(steps))
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
	})

	// fromCases rebuild a client with From in a workflow body: each is a plain client, which records nothing.
	fromCases := map[string]func(ctx Context, remote Client) (Client, context.CancelFunc){
		"ACopyOnAnUnrelatedContext": func(_ Context, remote Client) (Client, context.CancelFunc) {
			return From(remote.(Context), context.Background()), func() {}
		},
		"ACopyOnABodyContext": func(ctx Context, remote Client) (Client, context.CancelFunc) {
			derived, cancel := context.WithTimeout(ctx, time.Minute)
			return From(remote.(Context), derived), cancel
		},
		"ACopyOnACopyContext": func(_ Context, remote Client) (Client, context.CancelFunc) {
			derived, cancel := context.WithTimeout(remote, time.Minute)
			return From(remote.(Context), derived), cancel
		},
		"AClientOnABodyContext": func(ctx Context, _ Client) (Client, context.CancelFunc) {
			derived, cancel := context.WithTimeout(ctx, time.Minute)
			return From(client.(Context), derived), cancel
		},
		"AClientOnACopyContext": func(_ Context, remote Client) (Client, context.CancelFunc) {
			derived, cancel := context.WithTimeout(remote, time.Minute)
			return From(client.(Context), derived), cancel
		},
	}
	for name, rebuild := range fromCases {
		t.Run("FromIsAPlainClient/"+name, func(t *testing.T) {
			targets := newTargets(t)
			call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
				rebuilt, cancel := rebuild(ctx, remote)
				defer cancel()
				listed, err := ListWorkflows(rebuilt, WithFilterWorkflowIDs(t.WorkflowID))
				if err != nil {
					return "", err
				}
				return fmt.Sprint(len(listed)), aStep(ctx)
			}
			result, steps, workflowID := runCalling(t, targets)
			assert.Equal(t, "1", result)
			assert.Equal(t, []string{"aStep"}, stepNames(steps))
			assert.Equal(t, []int{0}, stepIDs(steps))
			assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
		})
	}

	t.Run("FromAStepContextIsAPlainClient", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			return RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
				// A workflow's Context refuses both in a step; a client does not.
				inStep := From(remote.(Context), stepCtx)
				_, backfillErr := BackfillSchedule(inStep, t.Schedule, time.Now().Add(-time.Hour), time.Now())
				_, triggerErr := TriggerSchedule[string](inStep, t.Schedule)
				return fmt.Sprintf("%v|%v", backfillErr, triggerErr), nil
			}, WithStepName("inStep"))
		}
		result, steps, _ := runCalling(t, targets)
		assert.Equal(t, "<nil>|<nil>", result)
		assert.Equal(t, []string{"inStep"}, stepNames(steps))
	})

	t.Run("RecordedOnTheWorkflowDatabaseRunOnTheClients", func(t *testing.T) {
		otherClient, err := NewClient(context.Background(), ClientConfig{DatabaseURL: secondDatabaseURL(t), AppName: "test-app"})
		require.NoError(t, err)
		t.Cleanup(func() { otherClient.Shutdown(otherClient, 30*time.Second) })
		otherQueue := "client-steps-other-" + uuid.NewString()
		_, err = RegisterQueue(otherClient, otherQueue)
		require.NoError(t, err)

		shared := client
		client = otherClient
		defer func() { client = shared }()
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			childID, err := handleID(Enqueue[string](remote, t.Queue, "ClientStepsTarget", "other"))
			if err != nil {
				return "", err
			}
			// A copy with a timeout is still bound to the body.
			timed, cancel := WithTimeout(remote.(Context), time.Minute)
			defer cancel()
			if err := Send(timed, childID, "hello", "topic"); err != nil {
				return "", err
			}
			return childID, aStep(ctx)
		}
		childID, steps, workflowID := runCalling(t, clientStepTargets{Queue: otherQueue})

		// The steps land in the workflow's database, in order.
		assert.Equal(t, "test-app:"+workflowID+"-0", childID)
		assert.Equal(t, []string{"DBOSClient.enqueue", "DBOSClient.send", "aStep"}, stepNames(steps))
		assert.Equal(t, []int{0, 1, 2}, stepIDs(steps))
		assert.Equal(t, childID, steps[0].ChildWorkflowID)
		inWorkflowDB, err := ListWorkflows(serverCtx, WithFilterWorkflowIDs(childID))
		require.NoError(t, err)
		assert.Empty(t, inWorkflowDB)

		// The client's database holds the child, naming its parent, and no step.
		var clientSteps int
		querySystemDB(t, otherClient, "SELECT COUNT(*) FROM %soperation_outputs WHERE workflow_uuid = $1", []any{workflowID}, &clientSteps)
		assert.Zero(t, clientSteps)
		var parentID, creatorXID string
		querySystemDB(t, otherClient, "SELECT parent_workflow_id, creator_xid FROM %sworkflow_status WHERE workflow_uuid = $1", []any{childID}, &parentID, &creatorXID)
		assert.Equal(t, workflowID, parentID)
		assert.Equal(t, fmt.Sprintf("test-app::%s:0", workflowID), creatorXID)

		// Replays, in place and by fork, enqueue and send nothing again.
		assert.Equal(t, childID, rerunInPlace[string](t, serverCtx, workflowID))
		assert.Equal(t, childID, replayAll[string](t, serverCtx, workflowID))
		var children, messages int
		querySystemDB(t, otherClient, "SELECT COUNT(*) FROM %sworkflow_status WHERE name = $1", []any{"ClientStepsTarget"}, &children)
		assert.Equal(t, 1, children)
		querySystemDB(t, otherClient, "SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1", []any{childID}, &messages)
		assert.Equal(t, 1, messages)
	})

	t.Run("FromAClientOfAnotherDatabaseIsAPlainClient", func(t *testing.T) {
		otherClient, err := NewClient(context.Background(), ClientConfig{DatabaseURL: secondDatabaseURL(t), AppName: "test-app"})
		require.NoError(t, err)
		t.Cleanup(func() { otherClient.Shutdown(otherClient, 30*time.Second) })
		otherQueue := "client-steps-other-" + uuid.NewString()
		_, err = RegisterQueue(otherClient, otherQueue)
		require.NoError(t, err)

		call = func(ctx Context, _ Client, t clientStepTargets) (string, error) {
			derived, cancel := context.WithTimeout(ctx, time.Minute)
			defer cancel()
			rebuilt := From(otherClient.(Context), derived)
			childID, err := handleID(Enqueue[string](rebuilt, t.Queue, "ClientStepsTarget", "other"))
			if err != nil {
				return "", err
			}
			listed, err := ListWorkflows(rebuilt, WithFilterWorkflowIDs(childID))
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("%s:%d", childID, len(listed)), aStep(ctx)
		}
		result, steps, workflowID := runCalling(t, clientStepTargets{Queue: otherQueue})
		childID, listed, _ := strings.Cut(result, ":")
		assert.Equal(t, "1", listed)
		assert.NotContains(t, childID, workflowID)
		assert.Equal(t, []string{"aStep"}, stepNames(steps))
		assert.Equal(t, []int{0}, stepIDs(steps))

		// The client's database holds the enqueued workflow, with no parent, and no step of the calling workflow.
		var clientSteps int
		querySystemDB(t, otherClient, "SELECT COUNT(*) FROM %soperation_outputs WHERE workflow_uuid = $1", []any{workflowID}, &clientSteps)
		assert.Zero(t, clientSteps)
		var parentID string
		querySystemDB(t, otherClient, "SELECT COALESCE(parent_workflow_id, '') FROM %sworkflow_status WHERE workflow_uuid = $1", []any{childID}, &parentID)
		assert.Empty(t, parentID)
	})

	t.Run("NewClientOnABoundCopyRecordsNothing", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			own, err := NewClient(remote.(Context), ClientConfig{DatabaseURL: serverURL, AppName: "test-app"})
			if err != nil {
				return "", err
			}
			defer own.Shutdown(own, 30*time.Second)
			listed, err := ListWorkflows(own, WithFilterWorkflowIDs(t.WorkflowID))
			if err != nil {
				return "", err
			}
			return fmt.Sprint(len(listed)), aStep(ctx)
		}
		result, steps, _ := runCalling(t, targets)
		assert.Equal(t, "1", result)
		assert.Equal(t, []string{"aStep"}, stepNames(steps))
	})

	t.Run("AWorkflowContextOnACopyContextRunsInTheWorkflow", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			derived, cancel := context.WithTimeout(remote.(Context), time.Minute)
			defer cancel()
			listed, err := ListWorkflows(From(ctx, derived), WithFilterWorkflowIDs(t.WorkflowID))
			if err != nil {
				return "", err
			}
			return fmt.Sprint(len(listed)), aStep(ctx)
		}
		result, steps, workflowID := runCalling(t, targets)
		assert.Equal(t, "1", result)
		assert.Equal(t, []string{"DBOS.listWorkflows", "aStep"}, stepNames(steps))
		assert.Equal(t, []int{0, 1}, stepIDs(steps))
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, workflowID))
	})

	t.Run("AWorkflowStartedOnACopyContextIsAChild", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			derived, cancel := context.WithTimeout(remote.(Context), time.Minute)
			defer cancel()
			handle, err := RunWorkflow(From(ctx, derived), listingWorkflow, t.WorkflowID)
			if err != nil {
				return "", err
			}
			if _, err := handle.GetResult(); err != nil {
				return "", err
			}
			return handle.GetWorkflowID(), aStep(ctx)
		}
		startedID, steps, workflowID := runCalling(t, targets)
		assert.Equal(t, []string{"ClientStepsListing", "DBOS.getResult", "aStep"}, stepNames(steps))
		assert.Equal(t, []int{0, 1, 2}, stepIDs(steps))
		assert.Equal(t, startedID, steps[0].ChildWorkflowID)
		started, err := GetWorkflowSteps(serverCtx, startedID)
		require.NoError(t, err)
		assert.Equal(t, []string{"DBOS.listWorkflows", "aStep"}, stepNames(started))
		assert.Equal(t, []int{0, 1}, stepIDs(started))
		assert.Equal(t, startedID, rerunInPlace[string](t, serverCtx, workflowID))
	})

	t.Run("ABoundCopyInAnotherWorkflowBindsThatWorkflow", func(t *testing.T) {
		targets := newTargets(t)
		call = func(ctx Context, remote Client, t clientStepTargets) (string, error) {
			borrowed = remote
			handle, err := RunWorkflow(ctx, borrowingWorkflow, t.WorkflowID)
			if err != nil {
				return "", err
			}
			if _, err := handle.GetResult(); err != nil {
				return "", err
			}
			return handle.GetWorkflowID(), nil
		}
		childID, steps, _ := runCalling(t, targets)
		for _, step := range steps {
			assert.NotContains(t, step.StepName, "DBOSClient.")
		}
		childSteps, err := GetWorkflowSteps(serverCtx, childID)
		require.NoError(t, err)
		assert.Equal(t, []string{"DBOSClient.listWorkflows", "aStep"}, stepNames(childSteps))
		assert.Equal(t, []int{0, 1}, stepIDs(childSteps))
		assert.Equal(t, "1", rerunInPlace[string](t, serverCtx, childID))
	})

	t.Run("ClientCreatedInAWorkflow", func(t *testing.T) {
		handle, err := RunWorkflow(serverCtx, ownClientWorkflow, "")
		require.NoError(t, err)
		listed, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, 1, listed)

		steps, err := GetWorkflowSteps(serverCtx, handle.GetWorkflowID())
		require.NoError(t, err)
		assert.Equal(t, []string{"DBOSClient.listWorkflows", "aStep"}, stepNames(steps))
		assert.Equal(t, listed, replayAll[int](t, serverCtx, handle.GetWorkflowID()))
	})
}

func TestClientMessageKey(t *testing.T) {
	named := &dbosContext{config: &Config{AppName: "billing"}}
	nameless := &dbosContext{config: &Config{namelessOwner: true}}
	unsharded := &workflowState{workflowID: "order-123"}
	sharded := &workflowState{workflowID: "order-123", shardKey: "eu-w1"}
	assert.Equal(t, "billing:order-123::2::0", named.clientMessageKey(unsharded, 2, 0))
	assert.Equal(t, "billing:5:eu-w1:order-123::2::0", named.clientMessageKey(sharded, 2, 0))
	assert.Equal(t, "billing:order-123::2::3", named.clientMessageKey(unsharded, 2, 3))
	assert.Equal(t, "order-123::2::0", nameless.clientMessageKey(unsharded, 2, 0))
	assert.Equal(t, "5:eu-w1:order-123::7::1", nameless.clientMessageKey(sharded, 7, 1))
}

// TestGobHostRecordsTheSDKsSteps runs each step the SDK records with its own types in a workflow
// that uses the gob serializer, and reruns it in place.
func TestGobHostRecordsTheSDKsSteps(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true, serializer: NewGobSerializer()})
	serverURL := backendDatabaseURL(t)
	queue, err := RegisterQueue(serverCtx, "gob-host-queue")
	require.NoError(t, err)

	// Portable, so the JSON client decodes its values; a struct output lists as a map.
	target := func(ctx Context, in string) (clientStepsPayload, error) {
		if err := SetEvent(ctx, "key", "event:"+in); err != nil {
			return clientStepsPayload{}, err
		}
		if err := WriteStream(ctx, "stream", "stream:"+in); err != nil {
			return clientStepsPayload{}, err
		}
		return clientStepsPayload{Name: in, Count: 1}, CloseStream(ctx, "stream")
	}
	RegisterWorkflow(serverCtx, target, WithWorkflowName("GobHostTarget"), WithWorkflowPortable())
	gob.Register(clientStepsPayload{}) // An application registers its own types, here for GetResult
	failing := func(ctx Context, _ string) (string, error) {
		_, err := RunAsStep(ctx, func(context.Context) (string, error) { return "", errors.New("step failed") }, WithStepName("failingStep"))
		return "", err
	}
	RegisterWorkflow(serverCtx, failing, WithWorkflowName("GobHostFailing"))
	RegisterWorkflow(serverCtx, func(ctx Context, _ string) (string, error) { return "", nil }, WithWorkflowName("GobHostScheduled"))

	type gobHostTargets struct{ target, failed, queue, schedule string }
	var client Client
	var targets gobHostTargets
	var call func(ctx Context, remote Client) (string, error)
	calling := func(ctx Context, _ string) (string, error) {
		result, err := call(ctx, BindWorkflowContext(client, ctx))
		if err != nil {
			return "error: " + err.Error(), nil
		}
		return result, nil
	}
	RegisterWorkflow(serverCtx, calling, WithWorkflowName("GobHostCalling"))
	require.NoError(t, Launch(serverCtx))

	client, err = NewClient(context.Background(), ClientConfig{DatabaseURL: serverURL, AppName: "test-app"})
	require.NoError(t, err)
	t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })

	targetHandle, err := RunWorkflow(serverCtx, target, "t", WithWorkflowAttributes(map[string]any{"team": "a", "tags": []any{"x"}}))
	require.NoError(t, err)
	_, err = targetHandle.GetResult()
	require.NoError(t, err)
	failedHandle, err := RunWorkflow(serverCtx, failing, "")
	require.NoError(t, err)
	_, err = failedHandle.GetResult()
	require.Error(t, err)
	targets = gobHostTargets{target: targetHandle.GetWorkflowID(), failed: failedHandle.GetWorkflowID(), queue: queue.GetName(), schedule: "gob-host-schedule"}
	require.NoError(t, CreateSchedule(client, ScheduleSpec{ScheduleName: targets.schedule, WorkflowName: "GobHostScheduled", Schedule: "0 0 0 1 1 *"}))

	statuses := func(listed []WorkflowStatus, err error) (string, error) {
		result := ""
		for _, w := range listed {
			result += fmt.Sprintf("%s:%v:%T:%v:%T:%v;", w.Status, w.Output, w.Output, w.Error, w.Error, w.Attributes)
		}
		return result, err
	}
	steps := func(listed []StepInfo, err error) (string, error) {
		result := ""
		for _, s := range listed {
			result += fmt.Sprintf("%d:%s:%v:%T:%v:%T;", s.StepID, s.StepName, s.Output, s.Output, s.Error, s.Error)
		}
		return result, err
	}
	asJSON := func(v any, err error) (string, error) {
		if err != nil {
			return "", err
		}
		encoded, err := json.Marshal(v)
		return string(encoded), err
	}
	// A period and a polling interval in seconds that truncation read back from the database as 2.089999999s.
	zeroConcurrencyQueue := []QueueOption{WithGlobalConcurrency(0), WithWorkerConcurrency(0),
		WithRateLimiter(&RateLimiter{Limit: 1, Period: 2090 * time.Millisecond}), WithQueueBasePollingInterval(2090 * time.Millisecond)}
	queueShape := func(q Queue, err error) (string, error) {
		if err != nil {
			return "", err
		}
		cfg := q.Config()
		limit := func(p *int) string {
			if p == nil {
				return "nil"
			}
			return fmt.Sprint(*p)
		}
		return fmt.Sprintf("%s:gc=%s:wc=%s:period=%v:polling=%v", q.GetName(), limit(cfg.GlobalConcurrency), limit(cfg.WorkerConcurrency), cfg.RateLimit.Period, cfg.BasePollingInterval), nil
	}
	cases := map[string]func(ctx Context, remote Client) (string, error){
		"client enqueue and getResult": func(_ Context, remote Client) (string, error) {
			handle, err := Enqueue[clientStepsPayload](remote, targets.queue, "GobHostTarget", "in", WithEnqueuePortableWorkflow())
			if err != nil {
				return "", err
			}
			result, err := handle.GetResult()
			return fmt.Sprintf("%+v", result), err
		},
		"client getStatus": func(_ Context, remote Client) (string, error) {
			handle, err := RetrieveWorkflow[clientStepsPayload](remote, targets.target)
			if err != nil {
				return "", err
			}
			status, err := handle.GetStatus()
			return statuses([]WorkflowStatus{status}, err)
		},
		"client getStatus of a failed workflow": func(_ Context, remote Client) (string, error) {
			handle, err := RetrieveWorkflow[string](remote, targets.failed)
			if err != nil {
				return "", err
			}
			status, err := handle.GetStatus()
			return statuses([]WorkflowStatus{status}, err)
		},
		"client send": func(_ Context, remote Client) (string, error) {
			return "sent", Send(remote, targets.target, "hello", "topic")
		},
		"client getEvent": func(_ Context, remote Client) (string, error) {
			return GetEvent[string](remote, targets.target, "key", 10*time.Second)
		},
		"client getEvent that times out": func(_ Context, remote Client) (string, error) {
			return GetEvent[string](remote, targets.target, "no-such-key", 10*time.Millisecond)
		},
		"client readStream": func(_ Context, remote Client) (string, error) {
			values, closed, err := ReadStream[string](remote, targets.target, "stream")
			return fmt.Sprintf("%v|%t", values, closed), err
		},
		"client listWorkflows": func(_ Context, remote Client) (string, error) {
			return statuses(ListWorkflows(remote, WithFilterWorkflowIDs(targets.target, targets.failed), WithFilterSortDesc(), WithFilterLoadOutput(true)))
		},
		"client getWorkflowAggregates": func(_ Context, remote Client) (string, error) {
			return asJSON(GetWorkflowAggregates(remote, GetWorkflowAggregatesInput{GroupByName: true, SelectCount: true, WorkflowIDs: []string{targets.target}}))
		},
		"client getWorkflowAggregates grouped on a NULL value": func(_ Context, remote Client) (string, error) {
			return asJSON(GetWorkflowAggregates(remote, GetWorkflowAggregatesInput{GroupByQueueName: true, SelectCount: true, SelectMaxQueueWaitMs: true, WorkflowIDs: []string{targets.target}}))
		},
		"client getStepAggregates": func(_ Context, remote Client) (string, error) {
			return asJSON(GetStepAggregates(remote, GetStepAggregatesInput{GroupByFunctionName: true, SelectCount: true, WorkflowIDPrefix: []string{targets.target}}))
		},
		"client cancelWorkflow": func(_ Context, remote Client) (string, error) {
			return "cancelled", CancelWorkflow(remote, targets.failed)
		},
		"client forkWorkflows": func(_ Context, remote Client) (string, error) {
			handles, err := ForkWorkflows[clientStepsPayload](remote, ForkWorkflowsInput{Workflows: []ForkWorkflowSpec{{OriginalWorkflowID: targets.target, StartStep: 1}}})
			return fmt.Sprint(len(handles)), err
		},
		"client registerQueue": func(_ Context, remote Client) (string, error) {
			q, err := RegisterQueue(remote, targets.queue+"-registered", WithGlobalConcurrency(3))
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("%s:%d", q.GetName(), *q.GetGlobalConcurrency()), nil
		},
		"client registerQueue with a concurrency of 0": func(_ Context, remote Client) (string, error) {
			return queueShape(RegisterQueue(remote, targets.queue+"-client-zero", zeroConcurrencyQueue...))
		},
		"client listQueues": func(_ Context, remote Client) (string, error) {
			queues, err := ListQueues(remote)
			return fmt.Sprint(len(queues) > 0), err
		},
		"client listWorkflowSteps": func(_ Context, remote Client) (string, error) {
			return steps(GetWorkflowSteps(remote, targets.target))
		},
		"client listWorkflowSteps with a failed step": func(_ Context, remote Client) (string, error) {
			return steps(GetWorkflowSteps(remote, targets.failed))
		},
		"client listSchedules": func(_ Context, remote Client) (string, error) {
			schedules, err := ListSchedules(remote, WithScheduleNames(targets.schedule))
			return fmt.Sprint(len(schedules)), err
		},
		"client getSchedule": func(_ Context, remote Client) (string, error) {
			schedule, err := GetSchedule(remote, targets.schedule)
			return schedule.ScheduleName, err
		},
		"client application versions": func(_ Context, remote Client) (string, error) {
			versions, err := ListApplicationVersions(remote)
			if err != nil {
				return "", err
			}
			latest, err := GetLatestApplicationVersion(remote)
			return fmt.Sprintf("%t|%s", len(versions) > 0, latest.Name), err
		},
		"client renameApplication": func(_ Context, remote Client) (string, error) {
			return asJSON(RenameApplication(remote, RenameApplicationInput{OldName: "gob-host-old-app", NewName: "gob-host-app"}))
		},
		"listWorkflows": func(ctx Context, _ Client) (string, error) {
			return statuses(ListWorkflows(ctx, WithFilterWorkflowIDs(targets.target, targets.failed), WithFilterSortDesc()))
		},
		"getWorkflowSteps": func(ctx Context, _ Client) (string, error) {
			return steps(GetWorkflowSteps(ctx, targets.target))
		},
		"getWorkflowSteps with a failed step": func(ctx Context, _ Client) (string, error) {
			return steps(GetWorkflowSteps(ctx, targets.failed))
		},
		"getStatus": func(ctx Context, _ Client) (string, error) {
			handle, err := RetrieveWorkflow[clientStepsPayload](ctx, targets.target)
			if err != nil {
				return "", err
			}
			status, err := handle.GetStatus()
			return statuses([]WorkflowStatus{status}, err)
		},
		"getWorkflowAggregates": func(ctx Context, _ Client) (string, error) {
			return asJSON(GetWorkflowAggregates(ctx, GetWorkflowAggregatesInput{GroupByName: true, SelectCount: true, WorkflowIDs: []string{targets.target}}))
		},
		"getWorkflowAggregates grouped on a NULL value": func(ctx Context, _ Client) (string, error) {
			return asJSON(GetWorkflowAggregates(ctx, GetWorkflowAggregatesInput{GroupByQueueName: true, SelectCount: true, SelectMaxQueueWaitMs: true, WorkflowIDs: []string{targets.target}}))
		},
		"getStepAggregates": func(ctx Context, _ Client) (string, error) {
			return asJSON(GetStepAggregates(ctx, GetStepAggregatesInput{GroupByFunctionName: true, SelectCount: true, WorkflowIDPrefix: []string{targets.target}}))
		},
		"listSchedules": func(ctx Context, _ Client) (string, error) {
			schedules, err := ListSchedules(ctx, WithScheduleNames(targets.schedule))
			return fmt.Sprint(len(schedules)), err
		},
		"getSchedule": func(ctx Context, _ Client) (string, error) {
			schedule, err := GetSchedule(ctx, targets.schedule)
			return schedule.ScheduleName, err
		},
		"registerQueue": func(ctx Context, _ Client) (string, error) {
			q, err := RegisterQueue(ctx, targets.queue+"-ordinary", WithGlobalConcurrency(3))
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("%s:%d", q.GetName(), *q.GetGlobalConcurrency()), nil
		},
		"registerQueue with a concurrency of 0": func(ctx Context, _ Client) (string, error) {
			return queueShape(RegisterQueue(ctx, targets.queue+"-zero", zeroConcurrencyQueue...))
		},
		"listQueues": func(ctx Context, _ Client) (string, error) {
			queues, err := ListQueues(ctx)
			return fmt.Sprint(len(queues) > 0), err
		},
		"deleteQueue": func(ctx Context, _ Client) (string, error) {
			return "deleted", DeleteQueue(ctx, targets.queue+"-deleted")
		},
	}
	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			call = run
			handle, err := RunWorkflow(serverCtx, calling, name)
			require.NoError(t, err)
			result, err := handle.GetResult()
			require.NoError(t, err)
			if strings.HasSuffix(name, "times out") {
				assert.Contains(t, result, "no-such-key")
			} else {
				assert.NotContains(t, result, "error:")
			}
			if strings.HasSuffix(name, "grouped on a NULL value") {
				assert.Contains(t, result, `"queue_name":null`)
			}
			if strings.HasSuffix(name, "with a concurrency of 0") {
				assert.Contains(t, result, ":gc=0:wc=0:period=2.09s:polling=2.09s")
			}
			assert.Equal(t, result, rerunInPlace[string](t, serverCtx, handle.GetWorkflowID()))
		})
	}
}
