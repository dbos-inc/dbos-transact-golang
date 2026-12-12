package dbos

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeKafkaIntegration stands in for the commercial module's Kafka integration.
type fakeKafkaIntegration struct {
	startErr error
	onStart  func(ctx Context)

	mu          sync.Mutex
	events      []string
	startCtx    Context // The context its factory received, as the commercial module keeps it
	stopTimeout time.Duration
	stopSawLive bool // Whether the root context was still live when Stop ran
}

func (f *fakeKafkaIntegration) Start() error {
	f.mu.Lock()
	f.events = append(f.events, "start")
	ctx := f.startCtx
	f.mu.Unlock()
	if f.onStart != nil {
		f.onStart(ctx)
	}
	return f.startErr
}

func (f *fakeKafkaIntegration) Stop(timeout time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, "stop")
	f.stopTimeout = timeout
	if f.startCtx != nil {
		f.stopSawLive = f.startCtx.Err() == nil
	}
}

func (f *fakeKafkaIntegration) eventLog() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.events)
}

// factoryCall is what one call of the Kafka integration factory received.
type factoryCall struct {
	ctx       Context
	consumers []any
	config    any
}

// registerKafkaFactory registers a factory returning integration, and returns the calls it received.
func registerKafkaFactory(t *testing.T, integration *fakeKafkaIntegration) *[]factoryCall {
	t.Helper()
	var mu sync.Mutex
	calls := &[]factoryCall{}
	RegisterKafkaIntegrationFactory(func(ctx Context, consumers []any, config any) KafkaIntegration {
		mu.Lock()
		defer mu.Unlock()
		*calls = append(*calls, factoryCall{ctx: ctx, consumers: consumers, config: config})
		integration.mu.Lock()
		integration.startCtx = ctx
		integration.mu.Unlock()
		return integration
	})
	t.Cleanup(func() { RegisterKafkaIntegrationFactory(nil) })
	return calls
}

// addKafkaConsumer registers a consumer as the commercial module does, so launch builds the integration.
func addKafkaConsumer(t *testing.T, ctx Context) {
	t.Helper()
	require.NoError(t, ctx.(*dbosContext).RegisterKafkaConsumer("consumer"))
}

// enterpriseKeyConfig gives an enterprise key and a Conductor to check it with, but no Conductor connection.
func enterpriseKeyConfig(t *testing.T, conductor *entitlementsStandIn) Config {
	t.Helper()
	return Config{
		AppName:               "test-app",
		DatabaseURL:           sqliteURL(t),
		TransactEnterpriseKey: "enterprise-key",
		ConductorURL:          conductor.url(),
	}
}

func TestKafkaIntegrationWiring(t *testing.T) {
	t.Setenv("DBOS__CLOUD", "")
	t.Setenv("DBOS_DOMAIN", "")

	t.Run("NoConsumerNoFactoryCall", func(t *testing.T) {
		calls := registerKafkaFactory(t, &fakeKafkaIntegration{})
		ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
		require.NoError(t, err)
		require.NoError(t, ctx.Launch())
		assert.Empty(t, *calls)
		assert.Nil(t, ctx.(*dbosContext).kafkaRegistration.integration)
		assert.Equal(t, []string{models.InternalQueueName}, internalQueueNames(ctx))
		require.NoError(t, Shutdown(ctx, 10*time.Second))
	})

	t.Run("AnIntegrationRequiresAKey", func(t *testing.T) {
		integration := &fakeKafkaIntegration{}
		registerKafkaFactory(t, integration)
		ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
		require.NoError(t, err)
		addKafkaConsumer(t, ctx)
		err = ctx.Launch()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "Consuming Kafka messages requires a DBOS key")
		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr))
		assert.Equal(t, ErrorCodeInitialization, dbosErr.Code)
		assert.Empty(t, integration.eventLog())
	})

	t.Run("AnIntegrationMustBeEntitled", func(t *testing.T) {
		integration := &fakeKafkaIntegration{}
		registerKafkaFactory(t, integration)
		conductor := newEntitlementsStandIn(t)
		conductor.entitle(map[string]any{"messageQueueIntegration": false})
		ctx, err := NewContext(context.Background(), enterpriseKeyConfig(t, conductor))
		require.NoError(t, err)
		addKafkaConsumer(t, ctx)
		assert.Empty(t, conductor.seen(), "construction checks nothing for Kafka")
		err = ctx.Launch()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "messageQueueIntegration")
		assert.Contains(t, err.Error(), "plan does not include it")
		assert.Equal(t, []string{"Bearer enterprise-key"}, conductor.bearers())
		assert.Empty(t, integration.eventLog())
		assert.Nil(t, ctx.(*dbosContext).kafkaRegistration.integration)
	})

	t.Run("StartsBeforeRecoveryAndTheQueueRunnerAndStopsFirst", func(t *testing.T) {
		databaseURL := sqliteURL(t)
		blocking := func(ctx Context, _ string) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		}

		// Leave a PENDING workflow on this executor for the next launch to recover.
		RegisterKafkaIntegrationFactory(nil)
		first, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: databaseURL})
		require.NoError(t, err)
		RegisterWorkflow(first, blocking)
		require.NoError(t, first.Launch())
		handle, err := RunWorkflow(first, blocking, "x")
		require.NoError(t, err)
		workflowID := handle.GetWorkflowID()
		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			return err == nil && status.Status == WorkflowStatusPending
		}, 5*time.Second, 10*time.Millisecond)
		require.NoError(t, Shutdown(first, 10*time.Second))

		conductor := newEntitlementsStandIn(t)
		config := enterpriseKeyConfig(t, conductor)
		config.DatabaseURL = databaseURL
		var queueRunnerStarted, recovered bool
		var startErr error
		integration := &fakeKafkaIntegration{}
		integration.onStart = func(ctx Context) {
			c := ctx.(*dbosContext)
			queueRunnerStarted = c.queueRunnerStarted.Load()
			var statuses []models.WorkflowStatus
			statuses, startErr = c.systemDB.ListWorkflows(c, sysdb.ListWorkflowsDBInput{WorkflowIDs: []string{workflowID}})
			recovered = len(statuses) != 1 || statuses[0].QueueName != ""
		}
		registerKafkaFactory(t, integration)
		ctx, err := NewContext(context.Background(), config)
		require.NoError(t, err)
		addKafkaConsumer(t, ctx)
		RegisterWorkflow(ctx, blocking)
		require.NoError(t, ctx.Launch())
		c := ctx.(*dbosContext)
		require.NoError(t, startErr)
		assert.False(t, queueRunnerStarted, "Start runs before the queue runner")
		assert.False(t, recovered, "Start runs before recovery")
		assert.Same(t, c, integration.startCtx.(*dbosContext))
		assert.Equal(t, []string{"Bearer enterprise-key"}, conductor.bearers())
		assert.Same(t, integration, c.kafkaRegistration.integration)
		// Recovery ran afterwards.
		statuses, err := c.systemDB.ListWorkflows(c, sysdb.ListWorkflowsDBInput{WorkflowIDs: []string{workflowID}})
		require.NoError(t, err)
		require.Len(t, statuses, 1)
		assert.Equal(t, models.InternalQueueName, statuses[0].QueueName)

		require.NoError(t, Shutdown(ctx, 7*time.Second))
		assert.Equal(t, []string{"start", "stop"}, integration.eventLog())
		assert.Equal(t, 7*time.Second, integration.stopTimeout)
		assert.True(t, integration.stopSawLive, "Stop runs before the context is cancelled")
	})

	t.Run("AFailedStartFailsTheLaunchAndIsStopped", func(t *testing.T) {
		integration := &fakeKafkaIntegration{startErr: errors.New("no broker")}
		registerKafkaFactory(t, integration)
		conductor := newEntitlementsStandIn(t)
		ctx, err := NewContext(context.Background(), enterpriseKeyConfig(t, conductor))
		require.NoError(t, err)
		addKafkaConsumer(t, ctx)
		err = ctx.Launch()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no broker")
		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr))
		assert.Equal(t, ErrorCodeInitialization, dbosErr.Code)
		assert.Equal(t, []string{"start", "stop"}, integration.eventLog())
		assert.False(t, ctx.(*dbosContext).queueRunnerStarted.Load())
	})

	t.Run("ASecondShutdownDoesNotStopItAgain", func(t *testing.T) {
		t.Setenv("DBOS__CLOUD", "true")
		integration := &fakeKafkaIntegration{}
		registerKafkaFactory(t, integration)
		ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
		require.NoError(t, err)
		addKafkaConsumer(t, ctx)
		release := make(chan struct{})
		stuck := func(ctx Context, _ string) (string, error) {
			<-release
			return "", nil
		}
		RegisterWorkflow(ctx, stuck)
		require.NoError(t, ctx.Launch())
		_, err = RunWorkflow(ctx, stuck, "x")
		require.NoError(t, err)
		// A workflow ignoring the cancellation makes the first Shutdown time out.
		require.Error(t, Shutdown(ctx, 200*time.Millisecond))
		close(release)
		require.NoError(t, Shutdown(ctx, 10*time.Second))
		assert.Equal(t, []string{"start", "stop"}, integration.eventLog())
	})

	t.Run("DBOSCloudStartsWithoutACheck", func(t *testing.T) {
		t.Setenv("DBOS__CLOUD", "true")
		integration := &fakeKafkaIntegration{}
		registerKafkaFactory(t, integration)
		ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
		require.NoError(t, err)
		addKafkaConsumer(t, ctx)
		require.NoError(t, ctx.Launch())
		require.NoError(t, Shutdown(ctx, 10*time.Second))
		assert.Equal(t, []string{"start", "stop"}, integration.eventLog())
	})
}

type kafkaTestKey struct{}

func TestKafkaRegistrations(t *testing.T) {
	t.Setenv("DBOS__CLOUD", "true")
	rootOf := func(c Context) *dbosContext { return c.(*dbosContext) }
	requireRefused := func(t *testing.T, err error, contains string) {
		t.Helper()
		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr), "%v", err)
		assert.Equal(t, ErrorCodeInitialization, dbosErr.Code)
		assert.Contains(t, err.Error(), contains)
	}

	t.Run("SharedByDerivedContextsAndHandedOverOnceAtLaunch", func(t *testing.T) {
		integration := &fakeKafkaIntegration{}
		calls := registerKafkaFactory(t, integration)
		ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
		require.NoError(t, err)
		valued := WithValue(ctx, kafkaTestKey{}, 1)
		timed, cancel := WithTimeout(ctx, time.Hour)
		defer cancel()
		from := From(ctx, context.Background())

		require.NoError(t, rootOf(valued).RegisterKafkaConsumer("a"))
		require.NoError(t, rootOf(timed).RegisterKafkaConsumer("b"))
		require.NoError(t, rootOf(from).ConfigureKafka("first"))
		require.NoError(t, rootOf(valued).ConfigureKafka("config"))
		assert.Empty(t, *calls, "the factory runs at launch")

		require.NoError(t, ctx.Launch())
		require.Len(t, *calls, 1)
		assert.Same(t, rootOf(ctx), (*calls)[0].ctx.(*dbosContext))
		assert.Equal(t, []any{"a", "b"}, (*calls)[0].consumers)
		assert.Equal(t, "config", (*calls)[0].config)
		assert.Equal(t, []string{"start"}, integration.eventLog())

		for _, c := range []Context{ctx, valued, from} {
			requireRefused(t, rootOf(c).RegisterKafkaConsumer("late"), "after DBOS is launched")
			requireRefused(t, rootOf(c).ConfigureKafka("late"), "before DBOS is launched")
		}

		require.NoError(t, Shutdown(ctx, 10*time.Second))
		assert.Equal(t, []string{"start", "stop"}, integration.eventLog())
		assert.Len(t, *calls, 1, "handed over once")
	})
}

func internalQueueNames(ctx Context) []string {
	var names []string
	for _, q := range ctx.(*dbosContext).queueRunner.internalQueueList() {
		names = append(names, q.Name)
	}
	return names
}

func TestInternalQueues(t *testing.T) {
	t.Run("RegisteringANameTwiceReturnsTheFirstQueue", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		c := ctx.(*dbosContext)
		first, err := c.RegisterInternalQueue("_test_ordered_queue",
			WithPartitionConcurrency(1), WithQueueBasePollingInterval(20*time.Millisecond))
		require.NoError(t, err)
		again, err := c.RegisterInternalQueue("_test_ordered_queue", WithQueueBasePollingInterval(time.Second))
		require.NoError(t, err)
		for _, q := range []Queue{first, again} {
			assert.Equal(t, "_test_ordered_queue", q.GetName())
			assert.Equal(t, 20*time.Millisecond, q.GetPollingInterval())
			require.NotNil(t, q.GetPartitionConcurrency())
			assert.Equal(t, 1, *q.GetPartitionConcurrency())
			assert.True(t, q.GetPartitionQueue())
		}
		assert.Equal(t, []string{models.InternalQueueName, "_test_ordered_queue"}, internalQueueNames(ctx))
		// _dbos_internal_queue is on the list already.
		internal, err := c.RegisterInternalQueue(models.InternalQueueName, WithWorkerConcurrency(1))
		require.NoError(t, err)
		assert.Nil(t, internal.GetWorkerConcurrency())
		assert.Len(t, internalQueueNames(ctx), 2)
	})

	t.Run("InvalidQueuesAreRefused", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		c := ctx.(*dbosContext)
		_, err := c.RegisterInternalQueue("")
		require.Error(t, err)
		_, err = c.RegisterInternalQueue("_test_bad", WithPartitionConcurrency(0))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "partition concurrency must be at least 1")
		_, err = c.RegisterInternalQueue("_test_bad", WithQueueBasePollingInterval(0))
		require.Error(t, err)
		_, err = c.RegisterInternalQueue("_test_bad", WithPartitionQueue(), WithPartitionConcurrency(1))
		require.Error(t, err)
		assert.Equal(t, []string{models.InternalQueueName}, internalQueueNames(ctx))
	})

	t.Run("NotStoredNorChangeableAndItsNameIsReserved", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		c := ctx.(*dbosContext)
		q, err := c.RegisterInternalQueue("_test_local_queue")
		require.NoError(t, err)
		require.NoError(t, Launch(ctx))
		_, err = RetrieveQueue(ctx, "_test_local_queue")
		require.ErrorIs(t, err, &models.Error{Code: models.ErrorCodeQueueNotFound})
		require.Error(t, q.SetPollingInterval(ctx, time.Second))
		for _, name := range []string{"_test_local_queue", models.InternalQueueName} {
			_, err = RegisterQueue(ctx, name)
			require.Error(t, err, name)
			assert.Contains(t, err.Error(), "reserved for a DBOS internal queue")
		}
	})

	t.Run("DequeuedWhateverListenQueuesSays", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		c := ctx.(*dbosContext)
		if c.systemDB.Sharded() {
			t.Skip("the batch enqueue refuses a sharded system database")
		}

		var mu sync.Mutex
		running := map[string]int{}
		overlapped := map[string]bool{}
		order := map[string][]string{}
		consume := func(ctx Context, msg string) (string, error) {
			key := msg[:2]
			mu.Lock()
			running[key]++
			if running[key] > 1 {
				overlapped[key] = true
			}
			order[key] = append(order[key], msg)
			mu.Unlock()
			time.Sleep(30 * time.Millisecond)
			mu.Lock()
			running[key]--
			mu.Unlock()
			return "done-" + msg, nil
		}
		RegisterWorkflow(ctx, consume, WithWorkflowName("consume"))
		ListenQueues(ctx, "some-other-queue")

		// One queue registered before launch, as the Kafka integration does, one after.
		_, err := c.RegisterInternalQueue("_test_ordered_queue",
			WithPartitionConcurrency(1), WithQueueBasePollingInterval(10*time.Millisecond))
		require.NoError(t, err)
		require.NoError(t, Launch(ctx))
		_, err = c.RegisterInternalQueue("_test_unordered_queue", WithQueueBasePollingInterval(10*time.Millisecond))
		require.NoError(t, err)

		// Build the rows as the commercial module does, through the runtime.
		name, err := c.ResolveWorkflowName(consume)
		require.NoError(t, err)
		assert.Equal(t, "consume", name)
		serialization, err := c.ResolveWorkflowSerialization(consume)
		require.NoError(t, err)
		row := func(id, queue, partitionKey, msg string) WorkflowStatus {
			input, err := c.EncodeWorkflowInput(msg, serialization)
			require.NoError(t, err)
			return WorkflowStatus{
				ID:                 id,
				Status:             WorkflowStatusEnqueued,
				Name:               name,
				QueueName:          queue,
				QueuePartitionKey:  partitionKey,
				Input:              input,
				Serialization:      serialization,
				ExecutorID:         ctx.GetExecutorID(),
				ApplicationVersion: ctx.GetApplicationVersion(),
				ApplicationID:      ctx.GetApplicationID(),
			}
		}
		var rows []WorkflowStatus
		var ids []string
		expected := map[string][]string{}
		for _, key := range []string{"k1", "k2"} {
			for i := range 5 {
				msg := fmt.Sprintf("%s-%d", key, i)
				// IDs sort against the batch order, which per-key order follows.
				id := fmt.Sprintf("ordered-%d-%s", 9-i, key)
				rows = append(rows, row(id, "_test_ordered_queue", key, msg))
				ids = append(ids, id)
				expected[key] = append(expected[key], msg)
			}
		}
		for i := range 3 {
			id := fmt.Sprintf("unordered-%d", i)
			rows = append(rows, row(id, "_test_unordered_queue", "", fmt.Sprintf("u%d", i)))
			ids = append(ids, id)
		}
		inserted, err := c.systemDB.EnqueueWorkflows(c, sysdb.EnqueueWorkflowsDBInput{Workflows: rows})
		require.NoError(t, err)
		assert.Len(t, inserted, len(rows))

		for _, id := range ids {
			handle, err := RetrieveWorkflow[string](ctx, id)
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				status, err := handle.GetStatus()
				return err == nil && status.Status == WorkflowStatusSuccess
			}, 20*time.Second, 20*time.Millisecond, id)
			result, err := handle.GetResult()
			require.NoError(t, err, id)
			assert.Contains(t, result, "done-")
		}
		mu.Lock()
		defer mu.Unlock()
		for _, key := range []string{"k1", "k2"} {
			assert.Equal(t, expected[key], order[key], "a key's workflows run in enqueue order")
			assert.False(t, overlapped[key], "a key's workflows run one at a time")
		}
	})
}

// The runtime methods the Kafka integration builds its rows with.
func TestKafkaRuntimeAccessors(t *testing.T) {
	ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(ctx, 5*time.Second) })
	c := ctx.(*dbosContext)

	named := func(ctx Context, msg string) (string, error) { return msg, nil }
	unnamed := func(ctx Context, msg string) (string, error) { return msg, nil }
	portable := func(ctx Context, msg string) (string, error) { return msg, nil }
	unregistered := func(ctx Context, msg string) (string, error) { return msg, nil }
	instance := &upgradeInstance{name: "inst"}
	RegisterWorkflow(ctx, named, WithWorkflowName("named"))
	RegisterWorkflow(ctx, unnamed)
	RegisterWorkflow(ctx, portable, WithWorkflowName("portable"), WithWorkflowPortable())
	RegisterWorkflow(ctx, instance.Run, WithInstance(instance))
	RegisterDurableObject[testPortableBox](ctx, "PortableBox", nil, WithDurableObjectPortable())
	RegisterObjectWorkflow(ctx, (*testPortableBox).Put)

	t.Run("ResolveWorkflowName", func(t *testing.T) {
		name, err := c.ResolveWorkflowName(named)
		require.NoError(t, err)
		assert.Equal(t, "named", name)
		name, err = c.ResolveWorkflowName(unnamed)
		require.NoError(t, err)
		assert.Contains(t, name, "TestKafkaRuntimeAccessors")

		for _, fn := range []any{unregistered, instance.Run, nil, "not a function"} {
			_, err := c.ResolveWorkflowName(fn)
			require.Error(t, err, "%T", fn)
			assert.ErrorIs(t, err, &models.Error{Code: models.ErrorCodeInvalidOption})
			assert.NotContains(t, err.Error(), "scheduled workflows")
		}
		// The scheduler's resolution keeps its hint.
		_, err = c.resolveScheduleWorkflowName(ScheduleSpec{Workflow: func(ctx Context, _ ScheduledWorkflowInput) (string, error) { return "", nil }})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "scheduled workflows")
	})

	t.Run("ResolveWorkflowSerialization", func(t *testing.T) {
		for _, fn := range []any{portable, (*testPortableBox).Put} {
			serialization, err := c.ResolveWorkflowSerialization(fn)
			require.NoError(t, err)
			assert.Equal(t, PortableSerializerName, serialization, funcName(fn))
		}
		for _, fn := range []any{named, unnamed} {
			serialization, err := c.ResolveWorkflowSerialization(fn)
			require.NoError(t, err)
			assert.Equal(t, "DBOS_JSON", serialization)
		}

		for _, fn := range []any{unregistered, instance.Run, nil, "not a function"} {
			_, err := c.ResolveWorkflowSerialization(fn)
			require.Error(t, err, "%T", fn)
			assert.ErrorIs(t, err, &models.Error{Code: models.ErrorCodeInvalidOption})
		}
	})

	t.Run("EncodeWorkflowInput", func(t *testing.T) {
		input := map[string]any{"key": "k", "value": []byte{0, 1, 2}}
		for _, serialization := range []string{"DBOS_JSON", ""} {
			encoded, err := c.EncodeWorkflowInput(input, serialization)
			require.NoError(t, err)
			decoded, err := c.DecodeStoredValue(*encoded, serialization)
			require.NoError(t, err)
			assert.Equal(t, map[string]any{"key": "k", "value": "AAEC"}, decoded)
		}

		// Portable input is the positional-arguments envelope.
		encoded, err := c.EncodeWorkflowInput(input, PortableSerializerName)
		require.NoError(t, err)
		assert.JSONEq(t, `{"positionalArgs":[{"key":"k","value":"AAEC"}],"namedArgs":{}}`, *encoded)
		_, err = c.DecodeStoredValue(*encoded, PortableSerializerName)
		require.NoError(t, err)

		_, err = c.EncodeWorkflowInput(func() {}, "DBOS_JSON")
		require.Error(t, err)

		// A serialization the context cannot write, the gob one included when it is not configured.
		for _, serialization := range []string{"NOT_A_FORMAT", NewGobSerializer().Name()} {
			_, err = c.EncodeWorkflowInput("message", serialization)
			require.Error(t, err)
			assert.Contains(t, err.Error(), serialization)
		}
	})

	t.Run("ConfiguredSerializer", func(t *testing.T) {
		gobCtx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t), Serializer: NewGobSerializer()})
		require.NoError(t, err)
		t.Cleanup(func() { Shutdown(gobCtx, 5*time.Second) })
		gc := gobCtx.(*dbosContext)
		RegisterWorkflow(gobCtx, named, WithWorkflowName("named"))
		RegisterWorkflow(gobCtx, portable, WithWorkflowName("portable"), WithWorkflowPortable())

		serialization, err := gc.ResolveWorkflowSerialization(named)
		require.NoError(t, err)
		assert.Equal(t, NewGobSerializer().Name(), serialization)
		serialization, err = gc.ResolveWorkflowSerialization(portable)
		require.NoError(t, err)
		assert.Equal(t, PortableSerializerName, serialization)

		// The custom serializer, and the default one still, which rows stored before it was configured use.
		for _, serialization := range []string{NewGobSerializer().Name(), "DBOS_JSON"} {
			encoded, err := gc.EncodeWorkflowInput("message", serialization)
			require.NoError(t, err)
			decoded, err := gc.DecodeStoredValue(*encoded, serialization)
			require.NoError(t, err, serialization)
			assert.Equal(t, "message", decoded)
		}
	})
}
