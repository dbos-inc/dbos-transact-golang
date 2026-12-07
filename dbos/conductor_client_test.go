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
