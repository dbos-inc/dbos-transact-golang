package dbos

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"slices"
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
	listed    func(input sysdb.ListWorkflowsDBInput) []WorkflowStatus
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

func (f *conductorStandIn) ListWorkflows(_ context.Context, input sysdb.ListWorkflowsDBInput) ([]WorkflowStatus, error) {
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

func (f *conductorStandIn) CancelWorkflows(_ context.Context, input sysdb.CancelWorkflowsDBInput, shardKey string) error {
	return f.record("CancelWorkflows", []any{input, shardKey})
}

func (f *conductorStandIn) DeleteWorkflows(_ context.Context, input sysdb.DeleteWorkflowsDBInput, shardKey string) error {
	return f.record("DeleteWorkflows", []any{input, shardKey})
}

func (f *conductorStandIn) ResumeWorkflows(_ context.Context, input sysdb.ResumeWorkflowsDBInput, shardKey string) error {
	return f.record("ResumeWorkflows", []any{input, shardKey})
}

func (f *conductorStandIn) ForkWorkflow(_ context.Context, input ForkWorkflowInput, shardKey string) (string, error) {
	return input.ForkedWorkflowID, f.record("ForkWorkflow", []any{input, shardKey})
}

func (f *conductorStandIn) RewindWorkflow(_ context.Context, input models.RewindWorkflowInput, shardKey string) error {
	return f.record("RewindWorkflow", []any{input, shardKey})
}

func (f *conductorStandIn) Enqueue(_ context.Context, queueName string, options models.EnqueueOptions) (string, error) {
	return options.WorkflowID, f.record("Enqueue", []any{queueName, options})
}

// enqueued is a recorded Enqueue's queue name and options.
func enqueued(request any) (string, models.EnqueueOptions) {
	recorded := request.([]any)
	return recorded[0].(string), recorded[1].(models.EnqueueOptions)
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

func (f *conductorStandIn) SetWorkflowAttributes(_ context.Context, input sysdb.SetWorkflowAttributesDBInput, shardKey string) error {
	return f.record("SetWorkflowAttributes", []any{input, shardKey})
}

func (f *conductorStandIn) SetWorkflowDelay(_ context.Context, workflowID string, delay time.Duration, delayUntil time.Time, shardKey string) error {
	return f.record("SetWorkflowDelay", []any{workflowID, delay, delayUntil, shardKey})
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
		"a key with external stores":    {ConductorAPIKey: "key", AppName: "app", ExternalStores: []ExternalStore{&memoryExternalStore{id: "s"}}},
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
		listed: func(input sysdb.ListWorkflowsDBInput) []WorkflowStatus {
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
		"StoreExternalObject": {refuses, func(c Client) error {
			_, err := c.StoreExternalObject(c, "value", WithExternalObjectOwner("wf-id"))
			return err
		}},
		"LoadExternalObject": {refuses, func(c Client) error {
			_, err := c.LoadExternalObject(c, ExternalObjectRef{Version: 1, Store: "s3://bucket", Key: "key"})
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
		"DeleteWorkflow":  {sends, func(c Client) error { return c.DeleteWorkflow(c, "wf") }},
		"DeleteWorkflows": {sends, func(c Client) error { return c.DeleteWorkflows(c, []string{"wf"}) }},
		"WaitFirstByID": {sends, func(c Client) error {
			_, err := c.WaitFirstByID(c, []string{"wf"})
			return err
		}},
		"WaitAllByID": {sends, func(c Client) error { return c.WaitAllByID(c, []string{"wf"}) }},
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

	// Conductor's rewind request has no field for the option, so a Client refuses it.
	t.Run("RewindWorkflowKeepMessages", func(t *testing.T) {
		before := fake.callCount()
		_, err := client.RewindWorkflow(client, "wf", WithRewindKeepMessages())
		assert.True(t, isConductorRefusal(err), "want the refusal, got %v", err)
		assert.Equal(t, before, fake.callCount(), "a refused rewind sends no request")
	})
}

func TestConductorClientRequests(t *testing.T) {
	stored := map[string]WorkflowStatus{}
	var listedMu sync.Mutex
	fake := &conductorStandIn{listed: func(input sysdb.ListWorkflowsDBInput) []WorkflowStatus {
		listedMu.Lock()
		defer listedMu.Unlock()
		var out []WorkflowStatus
		for _, id := range input.WorkflowIDs {
			if wf, ok := stored[id]; ok {
				out = append(out, wf)
			}
		}
		return out
	}}
	client := newFakeConductorClient(t, fake)
	setStored := func(wf WorkflowStatus) {
		listedMu.Lock()
		defer listedMu.Unlock()
		stored[wf.ID] = wf
	}

	t.Run("enqueue chooses the workflow ID and the creator", func(t *testing.T) {
		handle, err := Enqueue[string, int](client, "queue", "workflow", 7, WithEnqueuePriority(3), WithEnqueueDelay(2*time.Second), WithEnqueueTimeout(time.Minute),
			WithEnqueueQueuePartitionKey("partition"), WithEnqueueDeduplicationID("dedup"))
		require.NoError(t, err)
		_, request := fake.last()
		queueName, enqueue := enqueued(request)
		assert.NotEmpty(t, enqueue.WorkflowID)
		assert.Equal(t, handle.GetWorkflowID(), enqueue.WorkflowID)
		assert.NotEmpty(t, enqueue.Serialized.CreatorXID)
		assert.Equal(t, "workflow", enqueue.WorkflowName)
		assert.Equal(t, "queue", queueName)
		assert.Equal(t, uint(3), enqueue.Priority)
		assert.Equal(t, 2*time.Second, enqueue.DelayDuration)
		assert.Equal(t, time.Minute, enqueue.WorkflowTimeout)
		assert.Equal(t, "partition", enqueue.QueuePartitionKey)
		assert.Equal(t, "dedup", enqueue.DeduplicationID)
		assert.Equal(t, encodedJSON(t, 7), enqueue.Serialized.Input)
		assert.Equal(t, "DBOS_JSON", enqueue.Serialized.Serialization)
		assert.Empty(t, enqueue.ApplicationVersion, "a client leaves the version to the application")

		_, err = Enqueue[string, int](client, "queue", "workflow", 7, WithEnqueueWorkflowID("given"))
		require.NoError(t, err)
		_, request = fake.last()
		_, given := enqueued(request)
		assert.Equal(t, "given", given.WorkflowID)
	})

	t.Run("enqueue refuses the options Conductor does not carry", func(t *testing.T) {
		before := fake.callCount()
		_, err := Enqueue[string, int](client, "queue", "workflow", 7, WithEnqueueAssumedRole("admin"))
		assert.True(t, isConductorRefusal(err), "got %v", err)
		_, err = Enqueue[string, int](client, "queue", "workflow", 7, WithEnqueueTransaction(nil))
		assert.True(t, isConductorRefusal(err), "got %v", err)
		_, err = Enqueue[string, int](client, "", "workflow", 7)
		assert.Error(t, err)
		assert.Equal(t, before, fake.callCount())
	})

	t.Run("a portable enqueue sends portable JSON", func(t *testing.T) {
		_, err := Enqueue[string](client, "queue", "workflow", PortableWorkflowArgs{PositionalArgs: []any{1}})
		require.NoError(t, err)
		_, request := fake.last()
		_, portable := enqueued(request)
		assert.Equal(t, PortableSerializerName, portable.Serialized.Serialization)
	})

	t.Run("send gives each message an idempotency key", func(t *testing.T) {
		require.NoError(t, SendBulk(client, []SendMessage{
			{DestinationID: "a", Message: "m1", Topic: "t"},
			{DestinationID: "b", Message: "m2", IdempotencyKey: "mine", ShardKey: "s"},
		}, WithSendToForks()))
		_, request := fake.last()
		send := request.(sysdb.WorkflowSendInput)
		require.Len(t, send.Messages, 2)
		assert.NotEmpty(t, send.Messages[0].IdempotencyKey)
		assert.Equal(t, "mine", send.Messages[1].IdempotencyKey)
		assert.Equal(t, "s", send.Messages[1].ShardKey)
		assert.Equal(t, encodedJSON(t, "m1"), send.Messages[0].Message)
		assert.True(t, send.SendToForks)

		require.NoError(t, Send(BindShardKey(client, "c", "key-c"), "c", "m", ""))
		_, request = fake.last()
		assert.Equal(t, "key-c", request.(sysdb.WorkflowSendInput).Messages[0].ShardKey)
	})

	t.Run("fork chooses the new ID and refuses what Conductor does not carry", func(t *testing.T) {
		handle, err := ForkWorkflow[string](client, ForkWorkflowInput{OriginalWorkflowID: "wf", StartStep: 2, QueueName: "q"})
		require.NoError(t, err)
		_, request := fake.last()
		fork := request.([]any)[0].(ForkWorkflowInput)
		assert.NotEmpty(t, fork.ForkedWorkflowID)
		assert.Equal(t, handle.GetWorkflowID(), fork.ForkedWorkflowID)
		assert.Equal(t, uint(2), fork.StartStep)
		assert.Equal(t, "q", fork.QueueName)

		_, err = ForkWorkflow[string](client, ForkWorkflowInput{OriginalWorkflowID: "wf", QueuePartitionKey: "k"})
		require.NoError(t, err, "a key alone overrides the original's key")
		_, request = fake.last()
		fork = request.([]any)[0].(ForkWorkflowInput)
		assert.Equal(t, "", fork.QueueName)
		assert.Equal(t, "k", fork.QueuePartitionKey)

		_, err = ForkWorkflow[string](client, ForkWorkflowInput{OriginalWorkflowID: "wf", Timeout: time.Second})
		assert.True(t, isConductorRefusal(err), "got %v", err)
		_, err = ForkWorkflow[string](client, ForkWorkflowInput{OriginalWorkflowID: "wf", ReplacementChildren: map[string]string{"a": "b"}})
		assert.True(t, isConductorRefusal(err), "got %v", err)
	})

	t.Run("cancel, delete and resume address their IDs with the shard key bound to them", func(t *testing.T) {
		keyed := BindShardKeys(client, map[string]string{"a": "ka", "b": "ka"})
		require.NoError(t, CancelWorkflows(keyed, []string{"a", "b"}, WithCancelChildren()))
		_, request := fake.last()
		assert.Equal(t, []any{sysdb.CancelWorkflowsDBInput{WorkflowIDs: []string{"a", "b"}, CancelChildren: true}, "ka"}, request)

		require.NoError(t, DeleteWorkflows(client, []string{"a"}, WithDeleteChildren()))
		_, request = fake.last()
		assert.Equal(t, []any{sysdb.DeleteWorkflowsDBInput{WorkflowIDs: []string{"a"}, DeleteChildren: true}, ""}, request)

		require.NoError(t, DeleteWorkflow(BindShardKey(client, "a", "ka"), "a", WithDeleteChildren()))
		_, request = fake.last()
		assert.Equal(t, []any{sysdb.DeleteWorkflowsDBInput{WorkflowIDs: []string{"a"}, DeleteChildren: true}, "ka"}, request)

		setStored(WorkflowStatus{ID: "a", Status: WorkflowStatusCancelled})
		setStored(WorkflowStatus{ID: "b", Status: WorkflowStatusCancelled})
		handles, err := ResumeWorkflows[string](keyed, []string{"a"}, WithResumeQueue("q"))
		require.NoError(t, err)
		require.Len(t, handles, 1)
		_, request = fake.last()
		assert.Equal(t, []any{sysdb.ResumeWorkflowsDBInput{WorkflowIDs: []string{"a"}, QueueName: "q"}, "ka"}, request)

		_, err = ResumeWorkflow[string](client, "b", WithResumeQueue("q"), WithResumeQueuePartitionKey("p"))
		require.NoError(t, err)
		_, request = fake.last()
		assert.Equal(t, []any{sysdb.ResumeWorkflowsDBInput{WorkflowIDs: []string{"b"}, QueueName: "q", QueuePartitionKey: "p"}, ""}, request)

		before := fake.callCount()
		require.NoError(t, CancelWorkflows(client, nil))
		assert.Equal(t, before, fake.callCount(), "an empty list sends nothing")
	})

	t.Run("listing refuses the filters Conductor does not carry", func(t *testing.T) {
		_, err := ListWorkflows(client, WithFilterDeduplicationID("d"))
		assert.True(t, isConductorRefusal(err), "got %v", err)
		_, err = ListWorkflows(client, WithFilterIsDebounced(true))
		assert.True(t, isConductorRefusal(err), "got %v", err)
	})

	t.Run("listing loads and decodes inputs and outputs by default", func(t *testing.T) {
		setStored(WorkflowStatus{ID: "listed", Status: WorkflowStatusError, Input: encodedJSON(t, "in"), Output: encodedJSON(t, "out"), Error: errors.New("plain failure")})
		listed, err := ListWorkflows(client, WithFilterWorkflowIDs("listed"))
		require.NoError(t, err)
		_, request := fake.last()
		assert.True(t, request.(sysdb.ListWorkflowsDBInput).LoadInput)
		assert.True(t, request.(sysdb.ListWorkflowsDBInput).LoadOutput)
		require.Len(t, listed, 1)
		assert.Equal(t, `"in"`, listed[0].Input)
		assert.Equal(t, `"out"`, listed[0].Output)
		assert.EqualError(t, listed[0].Error, "plain failure")

		fake.steps = []sysdb.StepRow{{StepID: 0, StepName: "s", Output: encodedJSON(t, 5)}}
		steps, err := GetWorkflowSteps(BindShardKey(client, "listed", "key"), "listed")
		require.NoError(t, err)
		_, request = fake.last()
		assert.Equal(t, []any{sysdb.GetWorkflowStepsInput{WorkflowID: "listed", LoadOutput: true}, "key"}, request)
		require.Len(t, steps, 1)
		assert.Equal(t, "5", steps[0].Output)
	})

	t.Run("a handle polls until the workflow completes, and decodes its result", func(t *testing.T) {
		setStored(WorkflowStatus{ID: "running", Status: WorkflowStatusPending})
		handle, err := RetrieveWorkflow[int](client, "running")
		require.NoError(t, err)
		go func() {
			time.Sleep(300 * time.Millisecond)
			setStored(WorkflowStatus{ID: "running", Status: WorkflowStatusSuccess, Output: encodedJSON(t, 42)})
		}()
		result, err := handle.GetResult(WithHandlePollingInterval(50 * time.Millisecond))
		require.NoError(t, err)
		assert.Equal(t, 42, result)
		_, request := fake.last()
		assert.False(t, request.(sysdb.ListWorkflowsDBInput).LoadInput, "polling lists without input")

		stepErr := serializeWorkflowError(nil, invalidOptionError("stored failure"), "")
		setStored(WorkflowStatus{ID: "failed", Status: WorkflowStatusError, Error: errors.New(stepErr)})
		failed, err := RetrieveWorkflow[int](client, "failed")
		require.NoError(t, err)
		_, err = failed.GetResult()
		assert.True(t, errors.Is(err, &Error{Code: ErrorCodeInvalidOption}), "the stored error is decoded: %v", err)

		setStored(WorkflowStatus{ID: "cancelled", Status: WorkflowStatusCancelled})
		cancelled, _ := RetrieveWorkflow[int](client, "cancelled")
		_, err = cancelled.GetResult()
		assert.ErrorIs(t, err, ErrAwaitedWorkflowCancelled)

		setStored(WorkflowStatus{ID: "dead", Status: WorkflowStatusMaxRecoveryAttemptsExceeded})
		dead, _ := RetrieveWorkflow[int](client, "dead")
		_, err = dead.GetResult()
		assert.ErrorIs(t, err, ErrDeadLetterQueue)
		var deadErr *Error
		require.ErrorAs(t, err, &deadErr)
		assert.Equal(t, "Workflow dead has been moved to the dead-letter queue after exceeding its maximum recovery attempts", deadErr.Message)
		assert.Zero(t, deadErr.MaxRetries, "the listing does not carry the attempts")
		assert.Equal(t, "dead", deadErr.WorkflowID)

		setStored(WorkflowStatus{ID: "withheld", Status: WorkflowStatusSuccess})
		withheld, _ := RetrieveWorkflow[int](client, "withheld")
		_, err = withheld.GetResult()
		assert.ErrorContains(t, err, "the workflow's output")
		assert.ErrorContains(t, err, "metadata-only mode")

		setStored(WorkflowStatus{ID: "withheld-error", Status: WorkflowStatusError})
		withheldError, _ := RetrieveWorkflow[int](client, "withheld-error")
		_, err = withheldError.GetResult()
		assert.ErrorContains(t, err, "the workflow's error")
		assert.ErrorContains(t, err, "metadata-only mode")

		_, err = handle.GetResult(WithHandleSuspend())
		assert.True(t, isConductorRefusal(err), "got %v", err)

		setStored(WorkflowStatus{ID: "slow", Status: WorkflowStatusPending})
		slow, _ := RetrieveWorkflow[int](client, "slow")
		_, err = slow.GetResult(WithHandleTimeout(200*time.Millisecond), WithHandlePollingInterval(50*time.Millisecond))
		assert.ErrorIs(t, err, ErrTimeout)
	})

	t.Run("a missing workflow", func(t *testing.T) {
		_, err := RetrieveWorkflow[int](client, "missing")
		assert.True(t, errors.Is(err, &Error{Code: ErrorCodeNonExistentWorkflow}), "got %v", err)

		handle, err := Enqueue[int](client, "queue", "workflow", 1, WithEnqueueWorkflowID("never-listed"))
		require.NoError(t, err)
		_, err = handle.GetStatus()
		assert.True(t, errors.Is(err, &Error{Code: ErrorCodeNonExistentWorkflow}), "got %v", err)

		// Resume and cancel list the workflow first, and send nothing for one that does not exist.
		_, err = ResumeWorkflow[int](client, "missing")
		assert.True(t, errors.Is(err, &Error{Code: ErrorCodeNonExistentWorkflow}), "got %v", err)
		call, _ := fake.last()
		assert.Equal(t, "ListWorkflows", call)
		err = CancelWorkflow(client, "missing")
		assert.True(t, errors.Is(err, &Error{Code: ErrorCodeNonExistentWorkflow}), "got %v", err)
		call, _ = fake.last()
		assert.Equal(t, "ListWorkflows", call)

		setStored(WorkflowStatus{ID: "existing", Status: WorkflowStatusCancelled})
		handles, err := ResumeWorkflows[int](client, []string{"missing", "existing"})
		require.NoError(t, err)
		require.Len(t, handles, 1, "a handle for each workflow that exists")
		assert.Equal(t, "existing", handles[0].GetWorkflowID())
		_, request := fake.last()
		assert.Equal(t, []any{sysdb.ResumeWorkflowsDBInput{WorkflowIDs: []string{"missing", "existing"}}, ""}, request)
		require.NoError(t, CancelWorkflows(client, []string{"missing"}), "the plural cancel skips a missing workflow")
	})

	t.Run("what is not a Client method refuses or does nothing", func(t *testing.T) {
		before := fake.callCount()
		require.NotPanics(t, func() {
			_, err := NewDataSource(client, &sql.DB{})
			assert.True(t, isConductorRefusal(err), "NewDataSource: got %v", err)
			asContext := client.(Context)
			err = Launch(asContext)
			assert.True(t, isConductorRefusal(err), "Launch: got %v", err)
			asContext.ListenQueues(asContext, "queue")
			assert.Empty(t, asContext.ListenedQueues(asContext))
		})
		assert.Equal(t, before, fake.callCount())
	})

	t.Run("get event polls every second until the event is set, or times out", func(t *testing.T) {
		fake.mu.Lock()
		fake.eventRuns = 0
		fake.event = func(run int) (*string, string) {
			if run < 2 {
				return nil, ""
			}
			return encodedJSON(t, "set"), "DBOS_JSON"
		}
		fake.mu.Unlock()
		start := time.Now()
		value, err := GetEvent[string](client, "wf", "key", 5*time.Second)
		require.NoError(t, err)
		assert.Equal(t, "set", value)
		assert.GreaterOrEqual(t, time.Since(start), 900*time.Millisecond)

		fake.mu.Lock()
		fake.event = nil
		fake.mu.Unlock()
		_, err = GetEvent[string](client, "wf", "key", 300*time.Millisecond)
		assert.ErrorIs(t, err, ErrTimeout)
	})

	t.Run("a failed request is returned as sent", func(t *testing.T) {
		requestErr := &ConductorRequestError{Message: "Conductor cancel request failed: boom", Code: 2010, Retriable: true}
		fake.mu.Lock()
		fake.failWith = requestErr
		fake.mu.Unlock()
		defer func() {
			fake.mu.Lock()
			fake.failWith = nil
			fake.mu.Unlock()
		}()
		err := CancelWorkflow(client, "wf")
		var got *ConductorRequestError
		require.ErrorAs(t, err, &got)
		assert.Equal(t, requestErr, got)
	})

	t.Run("attributes are checked before they are sent", func(t *testing.T) {
		before := fake.callCount()
		err := SetWorkflowAttributes(client, "wf", map[string]any{"f": func() {}})
		assert.True(t, errors.Is(err, &Error{Code: ErrorCodeInvalidOption}), "got %v", err)
		err = SetWorkflowAttributes(client, "wf", nil, WithMergeAttributes())
		assert.Error(t, err)
		assert.Equal(t, before, fake.callCount())
		require.NoError(t, SetWorkflowAttributes(client, "wf", map[string]any{"a": 1}, WithMergeAttributes()))
		_, request := fake.last()
		assert.Equal(t, []any{sysdb.SetWorkflowAttributesDBInput{WorkflowID: "wf", Attributes: map[string]any{"a": 1}, Merge: true}, ""}, request)
	})

	t.Run("a delay is sent as given", func(t *testing.T) {
		require.NoError(t, SetWorkflowDelay(client, "wf", WithDelayDuration(3*time.Second)))
		_, request := fake.last()
		assert.Equal(t, []any{"wf", 3 * time.Second, time.Time{}, ""}, request)
	})
}

// TestConductorClientOneShardKeyPerOperation: an operation through Conductor addresses its workflows under the
// one shard key bound to them, and is refused when they are bound to several, or only some are bound.
func TestConductorClientOneShardKeyPerOperation(t *testing.T) {
	stored := []WorkflowStatus{
		{ID: "order-1", ShardKey: "tenant-a", Status: WorkflowStatusSuccess},
		{ID: "order-1", ShardKey: "tenant-b", Status: WorkflowStatusPending},
		{ID: "order-2", ShardKey: "tenant-b", Status: WorkflowStatusSuccess},
	}
	fake := &conductorStandIn{listed: func(input sysdb.ListWorkflowsDBInput) []WorkflowStatus {
		var out []WorkflowStatus
		for _, workflow := range stored {
			if slices.Contains(input.WorkflowIDs, workflow.ID) && (input.ShardKeys == nil || slices.Contains(input.ShardKeys, workflow.ShardKey)) {
				out = append(out, workflow)
			}
		}
		return out
	}}
	client := newFakeConductorClient(t, fake)
	placed := func(workflows []WorkflowStatus) []string {
		out := make([]string, len(workflows))
		for i, workflow := range workflows {
			out[i] = workflow.ID + "@" + workflow.ShardKey
		}
		return out
	}
	tenantB := BindShardKeys(client, map[string]string{"order-1": "tenant-b", "order-2": "tenant-b"})

	t.Run("IDs bound to one key are listed under it", func(t *testing.T) {
		listed, err := ListWorkflows(tenantB, WithFilterWorkflowIDs("order-1", "order-2"), WithFilterLimit(5))
		require.NoError(t, err)
		assert.Equal(t, []string{"order-1@tenant-b", "order-2@tenant-b"}, placed(listed), "not tenant-a's order-1")
		_, request := fake.last()
		input := request.(sysdb.ListWorkflowsDBInput)
		assert.Equal(t, []string{"order-1", "order-2"}, input.WorkflowIDs)
		assert.Equal(t, []string{"tenant-b"}, input.ShardKeys)
		assert.Equal(t, 5, *input.Limit)
	})

	t.Run("unbound IDs are listed under any key", func(t *testing.T) {
		listed, err := ListWorkflows(client, WithFilterWorkflowIDs("order-1"))
		require.NoError(t, err)
		assert.Equal(t, []string{"order-1@tenant-a", "order-1@tenant-b"}, placed(listed))
		_, request := fake.last()
		assert.Nil(t, request.(sysdb.ListWorkflowsDBInput).ShardKeys)
	})

	t.Run("a shard key filter still applies", func(t *testing.T) {
		listed, err := ListWorkflows(tenantB, WithFilterWorkflowIDs("order-1", "order-2"), WithFilterShardKeys("tenant-a", "tenant-b"))
		require.NoError(t, err)
		assert.Equal(t, []string{"order-1@tenant-b", "order-2@tenant-b"}, placed(listed))

		before := fake.callCount()
		listed, err = ListWorkflows(tenantB, WithFilterWorkflowIDs("order-1"), WithFilterShardKeys("tenant-a"))
		require.NoError(t, err)
		assert.Empty(t, listed)
		assert.Equal(t, before, fake.callCount(), "nothing to list")
	})

	t.Run("IDs under several keys, or only some under a key, are refused", func(t *testing.T) {
		twoKeys := BindShardKeys(client, map[string]string{"order-1": "tenant-a", "order-2": "tenant-b"})
		someKeyed := BindShardKey(client, "order-1", "tenant-a")
		ids := []string{"order-1", "order-2"}
		before := fake.callCount()
		for name, keyed := range map[string]Client{"two keys": twoKeys, "some keyed": someKeyed} {
			_, err := ListWorkflows(keyed, WithFilterWorkflowIDs(ids...))
			assert.True(t, errors.Is(err, &Error{Code: ErrorCodeInvalidOption}), "%s, list: %v", name, err)
			assert.ErrorContains(t, err, "once per shard key")
			err = CancelWorkflows(keyed, ids)
			assert.True(t, errors.Is(err, &Error{Code: ErrorCodeInvalidOption}), "%s, cancel: %v", name, err)
			err = DeleteWorkflows(keyed, ids)
			assert.True(t, errors.Is(err, &Error{Code: ErrorCodeInvalidOption}), "%s, delete: %v", name, err)
			_, err = ResumeWorkflows[string](keyed, ids)
			assert.True(t, errors.Is(err, &Error{Code: ErrorCodeInvalidOption}), "%s, resume: %v", name, err)
		}
		assert.Equal(t, before, fake.callCount(), "a refused operation sends nothing")

		// Once per key, as the caller is told.
		require.NoError(t, CancelWorkflows(twoKeys, []string{"order-1"}))
		_, request := fake.last()
		assert.Equal(t, []any{sysdb.CancelWorkflowsDBInput{WorkflowIDs: []string{"order-1"}}, "tenant-a"}, request)
		require.NoError(t, CancelWorkflows(twoKeys, []string{"order-2"}))
		_, request = fake.last()
		assert.Equal(t, []any{sysdb.CancelWorkflowsDBInput{WorkflowIDs: []string{"order-2"}}, "tenant-b"}, request)
	})

	t.Run("a handle reads the workflow under its key", func(t *testing.T) {
		handle, err := RetrieveWorkflow[string](BindShardKey(client, "order-1", "tenant-b"), "order-1")
		require.NoError(t, err)
		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, "tenant-b", status.ShardKey)
		assert.Equal(t, WorkflowStatusPending, status.Status)

		resumed, err := ResumeWorkflows[string](tenantB, []string{"order-1", "order-2"})
		require.NoError(t, err)
		require.Len(t, resumed, 2)
		status, err = resumed[0].GetStatus()
		require.NoError(t, err)
		assert.Equal(t, "tenant-b", status.ShardKey, "a resumed workflow's handle carries the key")
	})
}

// invalidOptionError keeps the test's imports to the package's own.
func invalidOptionError(message string) error {
	return &Error{Code: ErrorCodeInvalidOption, Message: message}
}

// TestConductorClientFromWorkflow binds a Conductor-mode client to a workflow: each call is a step, whose
// replay returns what it recorded and sends nothing, and a failed request is the step's error.
func TestConductorClientFromWorkflow(t *testing.T) {
	t.Run("JSON host", func(t *testing.T) { conductorClientFromWorkflow(t, nil) })
	t.Run("gob host", func(t *testing.T) { conductorClientFromWorkflow(t, NewGobSerializer()) })
}

func TestConductorClientSendFromWorkflow(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: false})
	fake := &conductorStandIn{}
	var client Client
	sending := func(ctx Context, _ string) (string, error) {
		remote := BindWorkflowContext(client, ctx)
		if err := Send(remote, "remote", "m", "t"); err != nil {
			return "", err
		}
		return "", SendBulk(remote, []SendMessage{
			{DestinationID: "remote", Message: 1},
			{DestinationID: "remote", Message: 2, IdempotencyKey: "mine"},
		})
	}
	RegisterWorkflow(serverCtx, sending, WithWorkflowName("ConductorClientSending"))
	require.NoError(t, Launch(serverCtx))
	client = newFakeConductorClient(t, fake)

	handle, err := RunWorkflow(serverCtx, sending, "")
	require.NoError(t, err)
	_, err = handle.GetResult()
	require.NoError(t, err)

	fake.mu.Lock()
	var keys []string
	for i, name := range fake.calls {
		if name == "Send" {
			for _, m := range fake.requests[i].(sysdb.WorkflowSendInput).Messages {
				keys = append(keys, m.IdempotencyKey)
			}
		}
	}
	fake.mu.Unlock()
	workflowID := handle.GetWorkflowID()
	assert.Equal(t, []string{
		fmt.Sprintf("test-app:%s::0::0", workflowID),
		fmt.Sprintf("test-app:%s::1::0", workflowID),
		"mine",
	}, keys, "keys derive from the host's application, workflow and send step")
}

func conductorClientFromWorkflow(t *testing.T, serializer Serializer[any]) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: false, serializer: serializer})
	fake := &conductorStandIn{listed: func(sysdb.ListWorkflowsDBInput) []WorkflowStatus {
		return []WorkflowStatus{{ID: "remote", Status: WorkflowStatusSuccess}}
	}}
	var client Client
	calling := func(ctx Context, fail bool) (string, error) {
		remote := BindWorkflowContext(client, ctx)
		listed, err := ListWorkflows(remote, WithFilterWorkflowIDs("remote"))
		if fail {
			var requestErr *ConductorRequestError
			if !errors.As(err, &requestErr) {
				return fmt.Sprintf("not a request error: %T %v", err, err), nil
			}
			return fmt.Sprintf("request error %d %t: %s", requestErr.Code, requestErr.Retriable, requestErr.Message), nil
		}
		if err != nil {
			return "", err
		}
		handle, err := Enqueue[string, string](remote, "queue", "workflow", "x")
		if err != nil {
			return "", err
		}
		_, err = RunAsStep(ctx, func(context.Context) (string, error) { return "after", nil }, WithStepName("after"))
		return fmt.Sprintf("listed %d %s", len(listed), handle.GetWorkflowID()), err
	}
	RegisterWorkflow(serverCtx, calling, WithWorkflowName("ConductorClientCalling"))
	describe := func(err error) string {
		var requestErr *ConductorRequestError
		if !errors.As(err, &requestErr) {
			return fmt.Sprintf("not a request error: %T %v", err, err)
		}
		return fmt.Sprintf("%T %d %t %s | %v", err, requestErr.Code, requestErr.Retriable, requestErr.Message, err)
	}
	never := time.Now().Add(time.Hour)
	operations := map[string]func(remote Client) error{
		"enqueue": func(r Client) error { _, err := Enqueue[string](r, "queue", "workflow", "x"); return err },
		"send":    func(r Client) error { return Send(r, "remote", "m", "t") },
		"sendBulk": func(r Client) error {
			return SendBulk(r, []SendMessage{{DestinationID: "remote", Message: 1}})
		},
		"getEvent":         func(r Client) error { _, err := GetEvent[string](r, "remote", "key", time.Second); return err },
		"retrieveWorkflow": func(r Client) error { _, err := RetrieveWorkflow[string](r, "remote"); return err },
		"getStatus": func(r Client) error {
			_, err := newWorkflowPollingHandle[any](r.(Context), "remote", "").GetStatus()
			return err
		},
		"getResult": func(r Client) error {
			_, err := newWorkflowPollingHandle[any](r.(Context), "remote", "").GetResult()
			return err
		},
		"cancelWorkflow":  func(r Client) error { return CancelWorkflow(r, "remote") },
		"cancelWorkflows": func(r Client) error { return CancelWorkflows(r, []string{"remote"}) },
		"deleteWorkflow":  func(r Client) error { return DeleteWorkflow(r, "remote") },
		"deleteWorkflows": func(r Client) error { return DeleteWorkflows(r, []string{"remote"}) },
		"waitFirst":       func(r Client) error { _, err := WaitFirstByID(r, []string{"remote"}); return err },
		"waitAll":         func(r Client) error { return WaitAllByID(r, []string{"remote"}) },
		"resumeWorkflow":  func(r Client) error { _, err := ResumeWorkflow[string](r, "remote"); return err },
		"resumeWorkflows": func(r Client) error { _, err := ResumeWorkflows[string](r, []string{"remote"}); return err },
		"rewindWorkflow":  func(r Client) error { _, err := RewindWorkflow[string](r, "remote"); return err },
		"forkWorkflow": func(r Client) error {
			_, err := ForkWorkflow[string](r, ForkWorkflowInput{OriginalWorkflowID: "remote"})
			return err
		},
		"listWorkflows":         func(r Client) error { _, err := ListWorkflows(r); return err },
		"getWorkflowSteps":      func(r Client) error { _, err := GetWorkflowSteps(r, "remote"); return err },
		"setWorkflowAttributes": func(r Client) error { return SetWorkflowAttributes(r, "remote", map[string]any{"a": 1}) },
		"setWorkflowDelay":      func(r Client) error { return SetWorkflowDelay(r, "remote", WithDelayUntil(never)) },
	}
	failingCall := func(ctx Context, operation string) (string, error) {
		return describe(operations[operation](BindWorkflowContext(client, ctx))), nil
	}
	RegisterWorkflow(serverCtx, failingCall, WithWorkflowName("ConductorClientFailingCall"))
	retrying := func(ctx Context, _ string) (string, error) {
		remote := BindWorkflowContext(client, ctx)
		result := ""
		for range 3 {
			listed, err := ListWorkflows(remote, WithFilterWorkflowIDs("remote"))
			var requestErr *ConductorRequestError
			if errors.As(err, &requestErr) && requestErr.Retriable {
				result += describe(err) + "; "
				continue
			}
			if err != nil {
				return "", err
			}
			return result + fmt.Sprintf("then listed %d", len(listed)), nil
		}
		return result, nil
	}
	RegisterWorkflow(serverCtx, retrying, WithWorkflowName("ConductorClientRetrying"))
	require.NoError(t, Launch(serverCtx))
	client = newFakeConductorClient(t, fake)

	handle, err := RunWorkflow(serverCtx, calling, false)
	require.NoError(t, err)
	first, err := handle.GetResult()
	require.NoError(t, err)
	_, request := fake.last()
	_, enqueue := enqueued(request)
	// Scoped by the calling workflow's application, not the client's.
	childID := "test-app:" + handle.GetWorkflowID() + "-1"
	assert.Equal(t, "listed 1 "+childID, first)
	assert.Equal(t, childID, enqueue.WorkflowID, "the child's ID is derived from the parent's step")
	assert.Equal(t, handle.GetWorkflowID(), enqueue.Serialized.ParentWorkflowID, "the enqueue sends the parent")
	assert.Empty(t, enqueue.Serialized.ParentShardKey, "an unsharded parent sends no shard key")
	assert.Equal(t, fmt.Sprintf("test-app::%s:1", handle.GetWorkflowID()), enqueue.Serialized.CreatorXID, "the creator is the parent's step")

	steps, err := GetWorkflowSteps(serverCtx, handle.GetWorkflowID())
	require.NoError(t, err)
	require.Len(t, steps, 3)
	assert.Equal(t, "DBOSClient.listWorkflows", steps[0].StepName)
	assert.Equal(t, "DBOSClient.enqueue", steps[1].StepName)
	assert.Equal(t, childID, steps[1].ChildWorkflowID, "the step records the child")

	// A fork from the last step replays the two client steps.
	before := fake.callCount()
	forked, err := ForkWorkflow[string](serverCtx, ForkWorkflowInput{OriginalWorkflowID: handle.GetWorkflowID(), StartStep: 2})
	require.NoError(t, err)
	replayed, err := forked.GetResult()
	require.NoError(t, err)
	assert.Equal(t, first, replayed)
	assert.Equal(t, before, fake.callCount(), "a replay sends nothing")

	// A failed request is recorded as the step's error, and replayed with its type, code and retriable flag.
	fake.mu.Lock()
	fake.failWith = &ConductorRequestError{Message: "Conductor list_workflows request failed: no executor", Code: 2010, Retriable: true}
	fake.mu.Unlock()
	failing, err := RunWorkflow(serverCtx, calling, true)
	require.NoError(t, err)
	failed, err := failing.GetResult()
	require.NoError(t, err)
	assert.Equal(t, "request error 2010 true: Conductor list_workflows request failed: no executor", failed)
	steps, err = GetWorkflowSteps(serverCtx, failing.GetWorkflowID())
	require.NoError(t, err)
	require.Len(t, steps, 1)
	assert.Equal(t, "DBOSClient.listWorkflows", steps[0].StepName)
	var recorded *ConductorRequestError
	require.ErrorAs(t, steps[0].Error, &recorded)
	assert.Equal(t, &ConductorRequestError{Message: "Conductor list_workflows request failed: no executor", Code: 2010, Retriable: true}, recorded)

	fake.mu.Lock()
	fake.failWith = nil
	fake.mu.Unlock()
	before = fake.callCount()
	forked, err = ForkWorkflow[string](serverCtx, ForkWorkflowInput{OriginalWorkflowID: failing.GetWorkflowID(), StartStep: 1})
	require.NoError(t, err)
	replayed, err = forked.GetResult()
	require.NoError(t, err)
	assert.Equal(t, failed, replayed, "the replayed error keeps its type, code and retriable flag")
	assert.Equal(t, before, fake.callCount(), "a replay sends nothing")

	// Each bound operation: the replay returns the error the request returned, with its type, code and retriable flag.
	requestErr := &ConductorRequestError{Message: "Conductor request failed: no executor", Code: 2010, Retriable: true}
	for name := range operations {
		t.Run(name, func(t *testing.T) {
			fake.mu.Lock()
			fake.failWith = requestErr
			fake.mu.Unlock()
			handle, err := RunWorkflow(serverCtx, failingCall, name)
			require.NoError(t, err)
			first, err := handle.GetResult()
			require.NoError(t, err)
			fake.mu.Lock()
			fake.failWith = nil
			fake.mu.Unlock()
			assert.Contains(t, first, " 2010 true Conductor request failed: no executor | ")
			before := fake.callCount()
			assert.Equal(t, first, replayAll[string](t, serverCtx, handle.GetWorkflowID()))
			assert.Equal(t, before, fake.callCount(), "a replay sends nothing")
		})
	}

	// A retriable failure, retried as a new step: both steps replay.
	fake.mu.Lock()
	fake.failNext, fake.failOnce = 1, requestErr
	fake.mu.Unlock()
	retried, err := RunWorkflow(serverCtx, retrying, "")
	require.NoError(t, err)
	retriedResult, err := retried.GetResult()
	require.NoError(t, err)
	assert.Equal(t, "*dbos.ConductorRequestError 2010 true Conductor request failed: no executor | Conductor request failed: no executor; then listed 1", retriedResult)
	steps, err = GetWorkflowSteps(serverCtx, retried.GetWorkflowID())
	require.NoError(t, err)
	assert.Equal(t, []string{"DBOSClient.listWorkflows", "DBOSClient.listWorkflows"}, stepNames(steps))
	require.Error(t, steps[0].Error)
	assert.NoError(t, steps[1].Error)
	before = fake.callCount()
	assert.Equal(t, retriedResult, replayAll[string](t, serverCtx, retried.GetWorkflowID()))
	assert.Equal(t, before, fake.callCount(), "a replay sends nothing")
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
		fake := &conductorStandIn{listed: func(sysdb.ListWorkflowsDBInput) []WorkflowStatus {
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
