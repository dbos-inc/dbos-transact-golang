package dbos

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// conductorStandIn stands in for the enterprise Conductor client: it records each request and answers from its fields.
type conductorStandIn struct {
	mu        sync.Mutex
	calls     []string
	requests  []any
	listed    func(input ConductorListInput) []WorkflowStatus
	steps     []sysdb.StepRow
	event     func(call int) (*string, string)
	eventRuns int
	failWith  error // every request but CheckConnection and Shutdown fails with it
	failNext  int   // the next requests that fail with failOnce
	failOnce  error
	checkErr  error
	stopped   bool
}

func (f *conductorStandIn) record(name string, request any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, name)
	f.requests = append(f.requests, request)
	if f.failNext > 0 {
		f.failNext--
		return f.failOnce
	}
	return f.failWith
}

func (f *conductorStandIn) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *conductorStandIn) last() (string, any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.calls) == 0 {
		return "", nil
	}
	return f.calls[len(f.calls)-1], f.requests[len(f.requests)-1]
}

func (f *conductorStandIn) CheckConnection(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "CheckConnection")
	f.requests = append(f.requests, nil)
	return f.checkErr
}

func (f *conductorStandIn) Shutdown(time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "Shutdown")
	f.requests = append(f.requests, nil)
	f.stopped = true
	return nil
}

func (f *conductorStandIn) ListWorkflows(_ context.Context, input ConductorListInput) ([]WorkflowStatus, error) {
	if err := f.record("ListWorkflows", input); err != nil {
		return nil, err
	}
	if f.listed == nil {
		return nil, nil
	}
	return f.listed(input), nil
}

func (f *conductorStandIn) ListSteps(_ context.Context, input sysdb.GetWorkflowStepsInput, shardKey string) ([]sysdb.StepRow, error) {
	if err := f.record("ListSteps", []any{input, shardKey}); err != nil {
		return nil, err
	}
	return f.steps, nil
}

func (f *conductorStandIn) CancelWorkflows(_ context.Context, input ConductorWorkflowsInput) error {
	return f.record("CancelWorkflows", input)
}

func (f *conductorStandIn) DeleteWorkflows(_ context.Context, input ConductorWorkflowsInput) error {
	return f.record("DeleteWorkflows", input)
}

func (f *conductorStandIn) ResumeWorkflows(_ context.Context, input ConductorWorkflowsInput) error {
	return f.record("ResumeWorkflows", input)
}

func (f *conductorStandIn) ForkWorkflow(_ context.Context, input ConductorForkInput) (string, error) {
	return input.NewWorkflowID, f.record("ForkWorkflow", input)
}

func (f *conductorStandIn) RewindWorkflow(_ context.Context, input ConductorRewindInput) error {
	return f.record("RewindWorkflow", input)
}

func (f *conductorStandIn) Enqueue(_ context.Context, input ConductorEnqueueInput) (string, error) {
	return input.WorkflowID, f.record("Enqueue", input)
}

func (f *conductorStandIn) Send(_ context.Context, input sysdb.WorkflowSendInput) error {
	return f.record("Send", input)
}

func (f *conductorStandIn) GetEvent(_ context.Context, workflowID, key, shardKey string) (*string, string, error) {
	if err := f.record("GetEvent", []string{workflowID, key, shardKey}); err != nil {
		return nil, "", err
	}
	f.mu.Lock()
	f.eventRuns++
	run := f.eventRuns
	f.mu.Unlock()
	if f.event == nil {
		return nil, "", nil
	}
	value, serialization := f.event(run)
	return value, serialization, nil
}

func (f *conductorStandIn) SetWorkflowAttributes(_ context.Context, input ConductorAttributesInput) error {
	return f.record("SetWorkflowAttributes", input)
}

func (f *conductorStandIn) SetWorkflowDelay(_ context.Context, input ConductorDelayInput) error {
	return f.record("SetWorkflowDelay", input)
}

// useConductorFactory registers factory for the test, and the previous one again after it.
func useConductorFactory(t *testing.T, factory ConductorClientFactory) {
	previous := registeredConductorClientFactory()
	RegisterConductorClientFactory(factory)
	t.Cleanup(func() { RegisterConductorClientFactory(previous) })
}

// newFakeConductorClient is a Client in Conductor mode over fake.
func newFakeConductorClient(t *testing.T, fake *conductorStandIn) Client {
	t.Helper()
	useConductorFactory(t, func(ConductorClientOptions) (ConductorClient, error) { return fake, nil })
	client, err := NewClient(context.Background(), ClientConfig{ConductorAPIKey: "key", AppName: "app"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = Shutdown(client, 10*time.Second) })
	return client
}

// encodedJSON is value as the default serializer stores it.
func encodedJSON(t *testing.T, value any) *string {
	t.Helper()
	encoded, err := newJSONSerializer[any]().Encode(value)
	require.NoError(t, err)
	return encoded
}

func isConductorRefusal(err error) bool {
	return err != nil && strings.Contains(err.Error(), "is not supported on a Client that reaches its application through Conductor")
}

func TestConductorClientConfig(t *testing.T) {
	var options ConductorClientOptions
	fake := &conductorStandIn{}
	useConductorFactory(t, func(opts ConductorClientOptions) (ConductorClient, error) {
		options = opts
		return fake, nil
	})

	refused := map[string]ClientConfig{
		"a key and a database URL":      {ConductorAPIKey: "key", AppName: "app", DatabaseURL: "postgres://localhost/db"},
		"a key and a SQLite database":   {ConductorAPIKey: "key", AppName: "app", SQLiteSystemDB: &sql.DB{}},
		"a URL without a key":           {ConductorURL: "wss://example.com", AppName: "app"},
		"a key without an app name":     {ConductorAPIKey: "key"},
		"a key with a sharded database": {ConductorAPIKey: "key", AppName: "app", Sharding: true},
	}
	for name, config := range refused {
		t.Run(name, func(t *testing.T) {
			_, err := NewClient(context.Background(), config)
			require.Error(t, err)
			assert.True(t, errors.Is(err, &Error{Code: ErrorCodeInitialization}), "got %v", err)
		})
	}

	t.Run("the default URL follows DBOS_DOMAIN", func(t *testing.T) {
		t.Setenv("DBOS_DOMAIN", "staging.dbos.dev")
		client, err := NewClient(context.Background(), ClientConfig{ConductorAPIKey: "key", AppName: "app"})
		require.NoError(t, err)
		defer Shutdown(client, time.Second)
		assert.Equal(t, ConductorClientOptions{AppName: "app", URL: "wss://staging.dbos.dev/conductor/v1alpha1", APIKey: "key", Logger: options.Logger}, options)
		name, _ := fake.last()
		assert.Equal(t, "CheckConnection", name, "NewClient checks the connection")
	})

	t.Run("a given URL is used", func(t *testing.T) {
		client, err := NewClient(context.Background(), ClientConfig{ConductorAPIKey: "key", ConductorURL: "ws://localhost:1234", AppName: "app"})
		require.NoError(t, err)
		defer Shutdown(client, time.Second)
		assert.Equal(t, "ws://localhost:1234", options.URL)
	})

	t.Run("a failed connection check fails NewClient and stops the connection", func(t *testing.T) {
		checkErr := &ConductorRequestError{Message: "Not connected to Conductor", Retriable: true}
		failing := &conductorStandIn{checkErr: checkErr}
		useConductorFactory(t, func(ConductorClientOptions) (ConductorClient, error) { return failing, nil })
		_, err := NewClient(context.Background(), ClientConfig{ConductorAPIKey: "key", AppName: "app"})
		require.ErrorIs(t, err, checkErr)
		assert.True(t, failing.stopped)
	})

	t.Run("without the enterprise module", func(t *testing.T) {
		useConductorFactory(t, nil)
		_, err := NewClient(context.Background(), ClientConfig{ConductorAPIKey: "key", AppName: "app"})
		require.Error(t, err)
		assert.True(t, errors.Is(err, &Error{Code: ErrorCodeInitialization}), "got %v", err)
	})
}

// TestConductorClientEveryMethod calls every Client method in Conductor mode: each must send a request
// or return the refusal, and none may reach the missing system database.
func TestConductorClientEveryMethod(t *testing.T) {
	fake := &conductorStandIn{
		listed: func(input ConductorListInput) []WorkflowStatus {
			return []WorkflowStatus{{ID: "wf", Status: WorkflowStatusSuccess, Output: encodedJSON(t, "out")}}
		},
		event: func(int) (*string, string) { return encodedJSON(t, "value"), "" },
	}
	client := newFakeConductorClient(t, fake)
	ctx := context.Background()
	never := time.Now().Add(time.Hour)

	type outcome int
	const (
		sends outcome = iota
		refuses
		local // a context operation, which sends nothing
	)
	calls := map[string]struct {
		want outcome
		call func(c Client) error
	}{
		"Enqueue": {sends, func(c Client) error {
			_, err := c.Enqueue(c, "queue", "workflow", "input")
			return err
		}},
		"Send":     {sends, func(c Client) error { return c.Send(c, "wf", "message", "topic") }},
		"SendBulk": {sends, func(c Client) error { return c.SendBulk(c, []SendMessage{{DestinationID: "wf", Message: 1}}) }},
		"GetEvent": {sends, func(c Client) error {
			_, err := c.GetEvent(c, "wf", "key", time.Second)
			return err
		}},
		"ReadStream": {refuses, func(c Client) error {
			_, _, err := c.ReadStream(c, "wf", "key")
			return err
		}},
		"ReadStreamAsync": {refuses, func(c Client) error {
			_, err := c.ReadStreamAsync(c, "wf", "key")
			return err
		}},
		"RetrieveWorkflow": {sends, func(c Client) error {
			handle, err := c.RetrieveWorkflow(c, "wf")
			if err != nil {
				return err
			}
			if _, err := handle.GetStatus(); err != nil {
				return err
			}
			_, err = handle.GetResult()
			return err
		}},
		"CancelWorkflow":        {sends, func(c Client) error { return c.CancelWorkflow(c, "wf") }},
		"CancelWorkflows":       {sends, func(c Client) error { return c.CancelWorkflows(c, []string{"wf"}) }},
		"SetWorkflowAttributes": {sends, func(c Client) error { return c.SetWorkflowAttributes(c, "wf", map[string]any{"a": 1}) }},
		"SetWorkflowDelay":      {sends, func(c Client) error { return c.SetWorkflowDelay(c, "wf", WithDelayUntil(never)) }},
		"ResumeWorkflow": {sends, func(c Client) error {
			_, err := c.ResumeWorkflow(c, "wf")
			return err
		}},
		"ResumeWorkflows": {sends, func(c Client) error {
			_, err := c.ResumeWorkflows(c, []string{"wf"})
			return err
		}},
		"RewindWorkflow": {sends, func(c Client) error {
			_, err := c.RewindWorkflow(c, "wf")
			return err
		}},
		"ForkWorkflow": {sends, func(c Client) error {
			_, err := c.ForkWorkflow(c, ForkWorkflowInput{OriginalWorkflowID: "wf"})
			return err
		}},
		"ForkWorkflows": {refuses, func(c Client) error {
			_, err := c.ForkWorkflows(c, ForkWorkflowsInput{Workflows: []ForkWorkflowSpec{{OriginalWorkflowID: "wf"}}})
			return err
		}},
		"ListWorkflows": {sends, func(c Client) error {
			_, err := c.ListWorkflows(c)
			return err
		}},
		"GetWorkflowSteps": {sends, func(c Client) error {
			_, err := c.GetWorkflowSteps(c, "wf")
			return err
		}},
		"GetWorkflowAggregates": {refuses, func(c Client) error {
			_, err := c.GetWorkflowAggregates(c, GetWorkflowAggregatesInput{GroupByStatus: true})
			return err
		}},
		"GetStepAggregates": {refuses, func(c Client) error {
			_, err := c.GetStepAggregates(c, GetStepAggregatesInput{GroupByFunctionName: true})
			return err
		}},
		"DeleteWorkflows": {sends, func(c Client) error { return c.DeleteWorkflows(c, []string{"wf"}) }},
		"BindShardKeys": {local, func(c Client) error {
			c.BindShardKeys(c, map[string]string{"wf": "key"})
			return nil
		}},
		"BindShardKey": {local, func(c Client) error {
			c.BindShardKey(c, "wf", "key")
			return nil
		}},
		"RegisterQueue": {refuses, func(c Client) error {
			_, err := c.RegisterQueue(c, "queue")
			return err
		}},
		"RetrieveQueue": {refuses, func(c Client) error {
			_, err := c.RetrieveQueue(c, "queue")
			return err
		}},
		"ListQueues": {refuses, func(c Client) error {
			_, err := c.ListQueues(c)
			return err
		}},
		"DeleteQueue": {refuses, func(c Client) error { return c.DeleteQueue(c, "queue") }},
		"CreateSchedule": {refuses, func(c Client) error {
			return c.CreateSchedule(c, ScheduleSpec{ScheduleName: "s", WorkflowName: "w", Schedule: "* * * * * *"})
		}},
		"ApplySchedules": {refuses, func(c Client) error {
			return c.ApplySchedules(c, []ScheduleSpec{{ScheduleName: "s", WorkflowName: "w", Schedule: "* * * * * *"}})
		}},
		"PauseSchedule":  {refuses, func(c Client) error { return c.PauseSchedule(c, "s") }},
		"ResumeSchedule": {refuses, func(c Client) error { return c.ResumeSchedule(c, "s") }},
		"DeleteSchedule": {refuses, func(c Client) error { return c.DeleteSchedule(c, "s") }},
		"GetSchedule": {refuses, func(c Client) error {
			_, err := c.GetSchedule(c, "s")
			return err
		}},
		"ListSchedules": {refuses, func(c Client) error {
			_, err := c.ListSchedules(c)
			return err
		}},
		"BackfillSchedule": {refuses, func(c Client) error {
			_, err := c.BackfillSchedule(c, "s", time.Now().Add(-time.Hour), time.Now())
			return err
		}},
		"TriggerSchedule": {refuses, func(c Client) error {
			_, err := c.TriggerSchedule(c, "s")
			return err
		}},
		"ListApplicationVersions": {refuses, func(c Client) error {
			_, err := c.ListApplicationVersions(c)
			return err
		}},
		"GetLatestApplicationVersion": {refuses, func(c Client) error {
			_, err := c.GetLatestApplicationVersion(c)
			return err
		}},
		"SetLatestApplicationVersion": {refuses, func(c Client) error { return c.SetLatestApplicationVersion(c, "v1") }},
		"RenameApplication": {refuses, func(c Client) error {
			_, err := c.RenameApplication(c, RenameApplicationInput{OldName: "a", NewName: "b"})
			return err
		}},
		"CheckConnection": {sends, func(c Client) error { return c.CheckConnection(c) }},
		"Shutdown":        {sends, func(c Client) error { return c.Shutdown(c, time.Second) }},
		"Debounce (DebouncerClient)": {refuses, func(c Client) error {
			_, err := NewDebouncerClient[string, string]("workflow", c).Debounce("key", time.Second, "input")
			return err
		}},
	}

	// Every method of Client is in the table, but context.Context's.
	contextMethods := map[string]bool{"Deadline": true, "Done": true, "Err": true, "Value": true}
	clientType := reflect.TypeOf((*Client)(nil)).Elem()
	for i := 0; i < clientType.NumMethod(); i++ {
		name := clientType.Method(i).Name
		if contextMethods[name] {
			continue
		}
		_, ok := calls[name]
		assert.True(t, ok, "Client.%s is not called by this test", name)
	}

	names := make([]string, 0, len(calls))
	for name := range calls {
		if name != "Shutdown" {
			names = append(names, name)
		}
	}
	names = append(names, "Shutdown") // last
	for _, name := range names {
		entry := calls[name]
		t.Run(name, func(t *testing.T) {
			before := fake.callCount()
			var err error
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("Client.%s panicked in Conductor mode: %v", name, r)
					}
				}()
				err = entry.call(client)
			}()
			sent := fake.callCount() > before
			switch entry.want {
			case sends:
				assert.NoError(t, err)
				assert.True(t, sent, "Client.%s sent no request", name)
			case refuses:
				assert.True(t, isConductorRefusal(err), "Client.%s: want the refusal, got %v", name, err)
				assert.False(t, sent, "Client.%s sent a request it refuses", name)
			case local:
				assert.NoError(t, err)
				assert.False(t, sent)
			}
		})
	}
	_ = ctx
}

// invalidOptionError keeps the test's imports to the package's own.
func invalidOptionError(message string) error {
	return &Error{Code: ErrorCodeInvalidOption, Message: message}
}

// TestDatabaseClientLoadsPayloads: a client loads inputs, outputs and step outputs by default, a Context
// not launched yet does not.
func TestDatabaseClientLoadsPayloads(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: false})
	workflow := func(ctx Context, input string) (string, error) {
		return RunAsStep(ctx, func(context.Context) (string, error) { return "step:" + input, nil }, WithStepName("s"))
	}
	RegisterWorkflow(serverCtx, workflow)
	require.NoError(t, Launch(serverCtx))
	handle, err := RunWorkflow(serverCtx, workflow, "in")
	require.NoError(t, err)
	_, err = handle.GetResult()
	require.NoError(t, err)
	id := handle.GetWorkflowID()

	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t), AppName: "test-app"})
	require.NoError(t, err)
	defer Shutdown(client, 10*time.Second)

	listed, err := ListWorkflows(client, WithFilterWorkflowIDs(id))
	require.NoError(t, err)
	require.Len(t, listed, 1)
	assert.Equal(t, `"in"`, listed[0].Input)
	assert.Equal(t, `"step:in"`, listed[0].Output)

	retrieved, err := RetrieveWorkflow[string](client, id)
	require.NoError(t, err)
	status, err := retrieved.GetStatus()
	require.NoError(t, err)
	assert.Equal(t, `"in"`, status.Input)

	steps, err := GetWorkflowSteps(client, id)
	require.NoError(t, err)
	require.Len(t, steps, 1)
	assert.Equal(t, `"step:in"`, steps[0].Output)

	steps, err = GetWorkflowSteps(client, id, WithStepsLoadOutput(false))
	require.NoError(t, err)
	assert.Nil(t, steps[0].Output)

	// A Context not launched keeps its rule.
	unlaunched, err := NewContext(context.Background(), Config{DatabaseURL: backendDatabaseURL(t), AppName: "test-app"})
	require.NoError(t, err)
	defer Shutdown(unlaunched, 10*time.Second)
	listed, err = ListWorkflows(unlaunched, WithFilterWorkflowIDs(id))
	require.NoError(t, err)
	require.Len(t, listed, 1)
	assert.Nil(t, listed[0].Input)
	steps, err = GetWorkflowSteps(unlaunched, id)
	require.NoError(t, err)
	assert.Nil(t, steps[0].Output)
}

// TestListWorkflowsAsStored lists with the enterprise runtime's skip-serialization option: from a plain
// context, inside a workflow step, from a bound client and through Conductor, each listing returns
// input, output and error as stored, and a replay returns the same.
func TestListWorkflowsAsStored(t *testing.T) {
	t.Run("JSON host", func(t *testing.T) { listWorkflowsAsStored(t, nil) })
	t.Run("gob host", func(t *testing.T) { listWorkflowsAsStored(t, NewGobSerializer()) })

	t.Run("through Conductor", func(t *testing.T) {
		stored := serializeWorkflowError(nil, invalidOptionError("stored failure"), "")
		fake := &conductorStandIn{listed: func(ConductorListInput) []WorkflowStatus {
			return []WorkflowStatus{{ID: "a", Status: WorkflowStatusError, Input: encodedJSON(t, "in"), Error: errors.New(stored)}}
		}}
		client := newFakeConductorClient(t, fake)
		listed, err := ListWorkflows(client, WithFilterWorkflowIDs("a"), skipSerialization)
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Equal(t, encodedJSON(t, "in"), listed[0].Input, "the reply's input, undecoded")
		assert.EqualError(t, listed[0].Error, stored, "the reply's error text, undecoded")
		decoded, err := ListWorkflows(client, WithFilterWorkflowIDs("a"))
		require.NoError(t, err)
		assert.Equal(t, `"in"`, decoded[0].Input)
		assert.True(t, errors.Is(decoded[0].Error, &Error{Code: ErrorCodeInvalidOption}), "got %v", decoded[0].Error)
	})
}

var skipSerialization = ListWorkflowsOption(func(p *models.ListWorkflowsInput) { p.SkipSerialization = true })

// storedListing renders listed workflows with the types of their input, output and error.
func storedListing(listed []WorkflowStatus, err error) (string, error) {
	text := func(v any) string {
		if s, ok := v.(*string); ok && s != nil {
			return *s
		}
		return fmt.Sprint(v)
	}
	result := ""
	for _, w := range listed {
		errText := ""
		if w.Error != nil {
			errText = w.Error.Error()
		}
		result += fmt.Sprintf("%s:%T:%s:%T:%s:%T:%s;", w.Status, w.Input, text(w.Input), w.Output, text(w.Output), w.Error, errText)
	}
	return result, err
}

func listWorkflowsAsStored(t *testing.T, serializer Serializer[any]) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: false, serializer: serializer})
	target := func(ctx Context, in string) (string, error) { return "out:" + in, nil }
	RegisterWorkflow(serverCtx, target, WithWorkflowName("AsStoredTarget"))
	failing := func(ctx Context, in string) (string, error) {
		return "", &Error{Code: ErrorCodeInvalidOption, Message: "stored failure"}
	}
	RegisterWorkflow(serverCtx, failing, WithWorkflowName("AsStoredFailing"))
	var ids []string
	var client Client
	calling := func(ctx Context, bound bool) (string, error) {
		if bound {
			return storedListing(ListWorkflows(BindWorkflowContext(client, ctx), WithFilterWorkflowIDs(ids...), WithFilterSortDesc(), skipSerialization))
		}
		return storedListing(ListWorkflows(ctx, WithFilterWorkflowIDs(ids...), WithFilterSortDesc(), skipSerialization))
	}
	RegisterWorkflow(serverCtx, calling, WithWorkflowName("AsStoredCalling"))
	require.NoError(t, Launch(serverCtx))
	var err error
	client, err = NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t), AppName: "test-app"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = Shutdown(client, 10*time.Second) })

	ok, err := RunWorkflow(serverCtx, target, "in")
	require.NoError(t, err)
	_, err = ok.GetResult()
	require.NoError(t, err)
	failed, err := RunWorkflow(serverCtx, failing, "in")
	require.NoError(t, err)
	_, err = failed.GetResult()
	require.Error(t, err)
	ids = []string{ok.GetWorkflowID(), failed.GetWorkflowID()}

	// Outside a workflow: the stored columns.
	outside, err := storedListing(ListWorkflows(serverCtx, WithFilterWorkflowIDs(ids...), WithFilterSortDesc(), skipSerialization))
	require.NoError(t, err)
	assert.Contains(t, outside, "SUCCESS:*string:")
	assert.Contains(t, outside, "ERROR:*string:")
	assert.NotContains(t, outside, "stored failure", "the error is not decoded")
	assert.NotContains(t, outside, "out:in", "the output is not decoded")
	fromClient, err := storedListing(ListWorkflows(client, WithFilterWorkflowIDs(ids...), WithFilterSortDesc(), skipSerialization))
	require.NoError(t, err)
	assert.Equal(t, outside, fromClient)

	for _, bound := range []bool{false, true} {
		name := "a workflow step"
		if bound {
			name = "a bound client's step"
		}
		t.Run(name, func(t *testing.T) {
			handle, err := RunWorkflow(serverCtx, calling, bound)
			require.NoError(t, err)
			first, err := handle.GetResult()
			require.NoError(t, err)
			assert.Equal(t, outside, first)
			assert.Equal(t, first, replayAll[string](t, serverCtx, handle.GetWorkflowID()))
		})
	}
}
