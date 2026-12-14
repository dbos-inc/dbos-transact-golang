package dbos

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testAgent is a durable object whose init function records the ID it built the object for.
type testAgent struct {
	DurableObject
	builtFor string
}

func (a *testAgent) OnMessage(ctx Context, text string) (string, error) {
	echoed, err := RunAsStep(ctx, func(context.Context) (string, error) {
		return text + "/" + a.builtFor, nil
	}, WithStepName("echo"))
	return a.ObjectID() + ":" + echoed, err
}

// Blocks until the test releases it, so a test can hold an object's partition.
func (a *testAgent) Block(ctx Context, tag string) (string, error) {
	gate := objectGates[tag]
	gate.started.Set()
	gate.release.Wait()
	return tag, nil
}

type objectGate struct{ started, release *Event }

var objectGates map[string]objectGate

type testInbox struct{ DurableObject }

func (i *testInbox) Receive(ctx Context, text string) (string, error) {
	return i.ObjectID() + ":" + text, nil
}

type pointerEmbeddedObject struct{ *DurableObject }

type configuredObject struct{ DurableObject }

type otherObject struct{ DurableObject }

func (configuredObject) ConfigName() string { return "configured" }

func objectPlainWorkflow(ctx Context, text string) (string, error) { return "plain:" + text, nil }

// testPortableBox is a durable object type registered portable, whose methods name no format.
type testPortableBox struct{ DurableObject }

func (b *testPortableBox) Put(ctx Context, value int) (int, error) {
	if err := SetObjectState(ctx, b, "v", value); err != nil {
		return 0, err
	}
	if err := SetObjectState(ctx, b, "p", value, WithPortableSetObjectState()); err != nil {
		return 0, err
	}
	_, err := RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
		return "", SetObjectState(stepCtx.(Context), b, "s", value)
	}, WithStepName("putFromStep"))
	return value, err
}

func (b *testPortableBox) Tick(ctx Context, _ ScheduledWorkflowInput) (string, error) {
	return b.ObjectID(), nil
}

func (b *testPortableBox) Echo(ctx Context, at time.Time) (time.Time, error) { return at, nil }

// PutPortable and TickPortable are registered with WithWorkflowPortable.
func (b *testPortableBox) PutPortable(ctx Context, value int) (int, error) { return value, nil }

func (b *testPortableBox) TickPortable(ctx Context, _ ScheduledWorkflowInput) (string, error) {
	return b.ObjectID(), nil
}

func objectPortableWorkflow(ctx Context, text string) (string, error) { return "portable:" + text, nil }

// Bounds each wait on a durable object's workflow, so a broken dispatch fails rather than hangs.
const objectTestWait = 20 * time.Second

func funcName(fn any) string { return runtime.FuncForPC(reflect.ValueOf(fn).Pointer()).Name() }

// Registering a type, building its objects with Ref, and the refusals of both.
func TestDurableObjectRegistration(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	_, err := Ref[testAgent](dbosCtx, "a")
	require.ErrorIs(t, err, ErrInvalidOption)
	assert.Contains(t, err.Error(), "not a registered durable object type")

	var builds atomic.Int64
	RegisterDurableObject(dbosCtx, "Agent", func(a *testAgent) error {
		builds.Add(1)
		a.builtFor = a.ObjectID()
		return nil
	})
	RegisterObjectWorkflow(dbosCtx, (*testAgent).OnMessage)

	_, err = Ref[testAgent](dbosCtx, "")
	require.ErrorIs(t, err, ErrInvalidOption)
	assert.Contains(t, err.Error(), "a durable object ID must be a non-empty string")
	assert.Zero(t, builds.Load(), "a refused Ref builds nothing")

	a, err := Ref[testAgent](dbosCtx, "a")
	require.NoError(t, err)
	assert.Equal(t, []string{"Agent", "a", "a"}, []string{a.ObjectName(), a.ObjectID(), a.builtFor})
	again, err := Ref[testAgent](dbosCtx, "a")
	require.NoError(t, err)
	assert.NotSame(t, a, again, "each Ref builds a new object")
	assert.Equal(t, int64(2), builds.Load(), "each Ref runs the init function")

	initErr := errors.New("dependency unavailable")
	RegisterDurableObject(dbosCtx, "Inbox", func(*testInbox) error { return initErr })
	_, err = Ref[testInbox](dbosCtx, "i")
	require.ErrorIs(t, err, initErr, "Ref returns the init function's error")

	RegisterDurableObject[testSharing](dbosCtx, "Sharing", nil)
	RegisterObjectWorkflow(dbosCtx, (*testSharing).Forwarded)

	for _, refused := range []struct {
		name     string
		register func()
		msg      string
	}{
		{"a type registered twice", func() { RegisterDurableObject[testAgent](dbosCtx, "Agent2", nil) }, "dbos.testAgent (as durable object Agent) is already registered"},
		{"a name taken", func() { RegisterDurableObject[otherObject](dbosCtx, "Agent", nil) }, "Agent is already registered"},
		{"an empty name", func() { RegisterDurableObject[otherObject](dbosCtx, "", nil) }, "a durable object name must be a non-empty string"},
		{"a generic type", func() { RegisterDurableObject[testBox[int]](dbosCtx, "Box", nil) }, "is a generic type, which cannot be a durable object"},
		{"a pointer to a DurableObject", func() { RegisterDurableObject[pointerEmbeddedObject](dbosCtx, "Pointer", nil) }, "must embed dbos.DurableObject"},
		{"a configured instance", func() { RegisterDurableObject[configuredObject](dbosCtx, "Configured", nil) }, "cannot also be a configured instance"},
		{"a method of an unregistered type", func() { RegisterObjectWorkflow(dbosCtx, (*pointerEmbeddedObject).ObjectID2) }, "is not a registered durable object type"},
		{"a function that is not a method expression", func() {
			RegisterObjectWorkflow(dbosCtx, func(a *testAgent, ctx Context, s string) (string, error) { return s, nil })
		}, "is not a method expression of *dbos.testAgent"},
		{"a function declared in a method of the type", func() { RegisterObjectWorkflow(dbosCtx, a.closure()) }, "is not a method expression of *dbos.testAgent"},
		{"a method value", func() { RegisterObjectWorkflow(dbosCtx, a.Takes) }, "is not a method expression of *dbos.testAgent"},
		{"a value-receiver method", func() { RegisterObjectWorkflow(dbosCtx, (*testSharing).ByValue) }, "must be declared on dbos.testSharing with a pointer receiver"},
		{"a promoted method", func() { RegisterObjectWorkflow(dbosCtx, (*testSharing).Shared) }, "must be declared on dbos.testSharing with a pointer receiver"},
		{"a method registered twice", func() { RegisterObjectWorkflow(dbosCtx, (*testAgent).OnMessage) }, "is already registered"},
		{"a method name taken on its type", func() {
			RegisterObjectWorkflow(dbosCtx, (*testAgent).Block, WithWorkflowName(funcName((*testAgent).OnMessage)))
		}, "is already registered"},
	} {
		assertPanicContains(t, refused.register, refused.msg, refused.name)
	}
	_, err = Ref[configuredObject](dbosCtx, "c")
	require.ErrorIs(t, err, ErrInvalidOption, "a refused type is not registered")

	require.NoError(t, Launch(dbosCtx))
	assertPanicContains(t, func() { RegisterDurableObject[otherObject](dbosCtx, "Late", nil) }, "after DBOS has launched", "registration after launch")
	assertPanicContains(t, func() { RegisterObjectWorkflow(dbosCtx, (*testAgent).Block) }, "after DBOS has launched", "a method registered after launch")
	late, err := Ref[testAgent](dbosCtx, "late")
	require.NoError(t, err, "Ref works after launch")
	assert.Equal(t, "late", late.builtFor)
}

// Takes has the signature of a method expression of testAgent, so its method value could pass for one.
func (a *testAgent) Takes(other *testAgent, ctx Context, s string) (string, error) { return s, nil }

// closure returns a function declared in a method of testAgent.
func (a *testAgent) closure() func(*testAgent, Context, string) (string, error) {
	return func(other *testAgent, ctx Context, s string) (string, error) { return s, nil }
}

type testBox[T any] struct{ DurableObject }

type testShared struct{}

func (*testShared) Shared(ctx Context, s string) (string, error) { return s, nil }

// testSharing has a value-receiver method, a method promoted from testShared, and one that forwards to it.
type testSharing struct {
	DurableObject
	testShared
}

func (s testSharing) ByValue(ctx Context, in string) (string, error) { return in, nil }

func (s *testSharing) Forwarded(ctx Context, in string) (string, error) {
	return s.testShared.Shared(ctx, in)
}

// ObjectID2 is a method of a type never registered.
func (p *pointerEmbeddedObject) ObjectID2(ctx Context, s string) (string, error) { return s, nil }

func assertPanicContains(t *testing.T, fn func(), msg, name string) {
	t.Helper()
	defer func() {
		r := recover()
		require.NotNil(t, r, "%s: expected a panic", name)
		text := ""
		switch v := r.(type) {
		case error:
			text = v.Error()
		case string:
			text = v
		}
		assert.Contains(t, text, msg, name)
	}()
	fn()
}

// A method runs on its object, started directly, enqueued, by name, through a client, and
// from a batch; a fork keeps the object and recovery rebuilds it.
func TestDurableObjectWorkflows(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	dbosCtx.(*dbosContext).queueRunner.internalQueues[0].basePollingInterval = 10 * time.Millisecond

	var builds atomic.Int64
	RegisterDurableObject(dbosCtx, "Agent", func(a *testAgent) error {
		builds.Add(1)
		a.builtFor = a.ObjectID()
		return nil
	})
	RegisterObjectWorkflow(dbosCtx, (*testAgent).OnMessage)
	RegisterDurableObject[testInbox](dbosCtx, "Inbox", nil)
	RegisterObjectWorkflow(dbosCtx, (*testInbox).Receive, WithWorkflowName("Inbox.receive"), WithWorkflowPortable())
	// A plain workflow under the same name lives apart from the object's method.
	RegisterWorkflow(dbosCtx, objectPlainWorkflow, WithWorkflowName("Inbox.receive"))
	RegisterWorkflow(dbosCtx, objectPortableWorkflow, WithWorkflowName("Plain.receive"), WithWorkflowPortable())
	RegisterDurableObject[testPortableBox](dbosCtx, "PortableBox", nil, WithDurableObjectPortable())
	RegisterObjectWorkflow(dbosCtx, (*testPortableBox).Put)
	RegisterObjectWorkflow(dbosCtx, (*testPortableBox).Tick)
	RegisterObjectWorkflow(dbosCtx, (*testPortableBox).Echo)
	RegisterObjectWorkflow(dbosCtx, (*testPortableBox).PutPortable, WithWorkflowPortable())
	RegisterObjectWorkflow(dbosCtx, (*testPortableBox).TickPortable, WithWorkflowPortable())
	queue, err := RegisterQueue(dbosCtx, "object-queue", WithQueueBasePollingInterval(10*time.Millisecond))
	require.NoError(t, err)
	require.NoError(t, Launch(dbosCtx))

	databaseURL := backendDatabaseURL(t)
	onMessage := funcName((*testAgent).OnMessage)
	a, err := Ref[testAgent](dbosCtx, "a")
	require.NoError(t, err)
	b, err := Ref[testAgent](dbosCtx, "b")
	require.NoError(t, err)

	t.Run("RunsOnItsObject", func(t *testing.T) {
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, a.OnMessage, "hi", WithWorkflowID(workflowID), WithRunObject(a))
		require.NoError(t, err)
		result, err := handle.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "a:hi/a", result)

		listed, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(workflowID), WithFilterLoadInput(true))
		require.NoError(t, err)
		require.Len(t, listed, 1)
		status := listed[0]
		assert.Equal(t, onMessage, status.Name, "the workflow keeps its ordinary name")
		assert.Equal(t, "Agent", status.ObjectName)
		assert.Equal(t, "a", status.ObjectID)
		assert.Empty(t, status.ClassName)
		assert.Nil(t, status.ConfigName)
		plain, err := RunWorkflow(dbosCtx, objectPlainWorkflow, "hi")
		require.NoError(t, err)
		_, err = plain.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		plainListed, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(plain.GetWorkflowID()), WithFilterLoadInput(true))
		require.NoError(t, err)
		require.Len(t, plainListed, 1)
		assert.Equal(t, plainListed[0].Input, status.Input, "the inputs leave out the object")
		steps, err := GetWorkflowSteps(dbosCtx, workflowID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
		assert.Equal(t, "echo", steps[0].StepName)

		// The object the option names runs the method, whatever object the method value came from.
		handle, err = RunWorkflow(dbosCtx, a.OnMessage, "yo", WithRunObject(b))
		require.NoError(t, err)
		result, err = handle.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "b:yo/b", result)
	})

	t.Run("Enqueued", func(t *testing.T) {
		before := builds.Load()
		handle, err := RunWorkflow(dbosCtx, a.OnMessage, "queued", WithQueue(queue), WithRunObject(a))
		require.NoError(t, err)
		result, err := handle.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "a:queued/a", result)
		assert.Equal(t, before+1, builds.Load(), "the dequeue rebuilds the object")

		byName, err := Enqueue[string](dbosCtx, queue.GetName(), onMessage, "by-name", WithEnqueueObject("Agent", "c"))
		require.NoError(t, err)
		result, err = byName.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "c:by-name/c", result)
	})

	t.Run("Refusals", func(t *testing.T) {
		for _, refused := range []struct {
			name string
			run  func() error
			msg  string
		}{
			{"an object's method without its object", func() error {
				_, err := RunWorkflow(dbosCtx, a.OnMessage, "x")
				return err
			}, "is a method of durable object Agent: name the object with WithRunObject"},
			{"an object built by hand", func() error {
				_, err := RunWorkflow(dbosCtx, a.OnMessage, "x", WithRunObject(&testAgent{}))
				return err
			}, "has no durable object name or ID: get it with Ref"},
			{"a nil object", func() error {
				_, err := RunWorkflow(dbosCtx, a.OnMessage, "x", WithRunObject((*testAgent)(nil)))
				return err
			}, "the durable object is nil"},
			{"an object of another type", func() error {
				inbox, err := Ref[testInbox](dbosCtx, "i")
				require.NoError(t, err)
				_, err = RunWorkflow(dbosCtx, a.OnMessage, "x", WithRunObject(inbox))
				return err
			}, "is a method of *dbos.testAgent, not of *dbos.testInbox"},
			{"a workflow that is not an object's method", func() error {
				_, err := RunWorkflow(dbosCtx, objectPlainWorkflow, "x", WithRunObject(a))
				return err
			}, "is not a durable object's method"},
			{"a debounce's option", func() error {
				_, err := RunWorkflow(dbosCtx, a.OnMessage, "x", WithRunObject(a), WithDebounceObject("Agent", "a"))
				return err
			}, "WithDebounceObject applies to a debounce"},
			{"an object's method enqueued without its object", func() error {
				_, err := Enqueue[string](dbosCtx, queue.GetName(), onMessage, "x")
				return err
			}, "is a method of durable object Agent: name the object with WithEnqueueObject"},
			{"an enqueue onto a registered type without the method", func() error {
				_, err := Enqueue[string](dbosCtx, queue.GetName(), onMessage, "x", WithEnqueueObject("Inbox", "i1"))
				return err
			}, "WithEnqueueObject: workflow " + onMessage + " is not a method of durable object Inbox"},
		} {
			err := refused.run()
			require.ErrorIs(t, err, ErrInvalidOption, refused.name)
			assert.Contains(t, err.Error(), refused.msg, refused.name)
		}

		// Enqueued for another application, the method is not checked against this process's registry.
		other, err := Enqueue[string](dbosCtx, "object-unserved-queue", onMessage, "x", WithEnqueueApplicationName("other-app"))
		require.NoError(t, err, "an enqueue addressed to another application passes")
		require.NoError(t, CancelWorkflow(dbosCtx, other.GetWorkflowID()))
	})

	t.Run("ClientEnqueueByName", func(t *testing.T) {
		client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: databaseURL})
		require.NoError(t, err)
		t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })
		handle, err := Enqueue[string](client, queue.GetName(), "Inbox.receive", "hello", WithEnqueueObject("Inbox", "i1"))
		require.NoError(t, err)
		result, err := handle.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "i1:hello", result, "the enqueued workflow runs on the object, not the plain workflow of that name")
		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, "Inbox", status.ObjectName)
		assert.Equal(t, "i1", status.ObjectID)
	})

	t.Run("PortableByTheObjectsRegistration", func(t *testing.T) {
		// Nothing serves this queue: the rows stay ENQUEUED.
		const unserved = "object-unserved-queue"
		serializationOf := func(workflowName string, opts ...EnqueueOption) string {
			handle, err := Enqueue[string](dbosCtx, unserved, workflowName, "x", opts...)
			require.NoError(t, err)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			require.NoError(t, CancelWorkflow(dbosCtx, handle.GetWorkflowID()))
			return status.Serialization
		}
		assert.Equal(t, PortableSerializerName, serializationOf("Inbox.receive", WithEnqueueObject("Inbox", "i1")), "the object's method is portable")
		assert.NotEqual(t, PortableSerializerName, serializationOf("Inbox.receive"), "the plain workflow of that name is not")
		// Addressed to another application, which this process does not check the method against.
		assert.NotEqual(t, PortableSerializerName, serializationOf("Plain.receive", WithEnqueueObject("Inbox", "i1"), WithEnqueueApplicationName("other-app")),
			"a plain portable workflow of the name does not make an object's enqueue portable")
	})

	t.Run("PortableObjectType", func(t *testing.T) {
		box := func(id string) *testPortableBox {
			object, err := Ref[testPortableBox](dbosCtx, id)
			require.NoError(t, err)
			return object
		}
		handles := make(map[string]WorkflowHandle[int])
		direct, err := RunWorkflow(dbosCtx, box("direct").Put, 1, WithRunObject(box("direct")))
		require.NoError(t, err)
		handles["direct"] = direct
		queued, err := RunWorkflow(dbosCtx, box("queued").Put, 2, WithQueue(queue), WithRunObject(box("queued")))
		require.NoError(t, err)
		handles["queued"] = queued
		byName, err := Enqueue[int](dbosCtx, queue.GetName(), funcName((*testPortableBox).Put), 3, WithEnqueueObject("PortableBox", "by-name"))
		require.NoError(t, err)
		handles["by-name"] = byName
		debouncer, err := NewDebouncer(dbosCtx, (&testPortableBox{}).Put, WithDebouncerQueue(queue.GetName()))
		require.NoError(t, err)
		pending, err := debouncer.Debounce(dbosCtx, "k", time.Hour, 0, WithRunObject(box("debounced")))
		require.NoError(t, err)
		debounced, err := debouncer.Debounce(dbosCtx, "k", 100*time.Millisecond, 4, WithRunObject(box("debounced")))
		require.NoError(t, err)
		require.Equal(t, pending.GetWorkflowID(), debounced.GetWorkflowID(), "the second debounce bounces the first")
		handles["debounced"] = debounced
		// A debounce by name, through a DebouncerClient on the application's context.
		byNameDebouncer := NewDebouncerClient[int, int](funcName((*testPortableBox).Put), dbosCtx, WithDebouncerQueue(queue.GetName()))
		debouncedByName, err := byNameDebouncer.Debounce("k", 100*time.Millisecond, 6, WithDebounceObject("PortableBox", "debounced-by-name"))
		require.NoError(t, err)
		handles["debounced-by-name"] = debouncedByName
		ownName, err := Enqueue[int](dbosCtx, queue.GetName(), funcName((*testPortableBox).PutPortable), 5, WithEnqueueObject("PortableBox", "own-by-name"))
		require.NoError(t, err)
		ownDebouncer := NewDebouncerClient[int, int](funcName((*testPortableBox).PutPortable), dbosCtx, WithDebouncerQueue(queue.GetName()))
		ownPending, err := ownDebouncer.Debounce("k", time.Hour, 0, WithDebounceObject("PortableBox", "own-debounced"))
		require.NoError(t, err)
		ownBounced, err := ownDebouncer.Debounce("k", 100*time.Millisecond, 7, WithDebounceObject("PortableBox", "own-debounced"))
		require.NoError(t, err)
		require.Equal(t, ownPending.GetWorkflowID(), ownBounced.GetWorkflowID(), "the second debounce by name bounces the first")
		native := nativeEncoder(dbosCtx.(*dbosContext)).Name()
		want := map[string]int{"direct": 1, "queued": 2, "by-name": 3, "debounced": 4, "debounced-by-name": 6}
		// A start by name takes the method's own registration, not its object type's.
		formats := map[string]string{"direct": PortableSerializerName, "queued": PortableSerializerName, "by-name": native,
			"debounced": PortableSerializerName, "debounced-by-name": native}
		for id, handle := range handles {
			result, err := handle.GetResult(WithHandleTimeout(objectTestWait))
			require.NoError(t, err, id)
			assert.Equal(t, want[id], result, id)
			status, err := handle.GetStatus()
			require.NoError(t, err, id)
			assert.Equal(t, formats[id], status.Serialization, "%s: the run's format", id)
			// A write in the workflow, one that names portable JSON, and one from a step.
			for _, key := range []string{"v", "p", "s"} {
				assert.Equal(t, PortableSerializerName, objectStateColumn(t, dbosCtx, "serialization", "PortableBox", id, key), "%s/%s", id, key)
			}
		}

		result, err := ownName.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, 5, result)
		status, err := ownName.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, PortableSerializerName, status.Serialization, "an enqueue by name of a method registered portable")
		result, err = ownBounced.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, 7, result)
		status, err = ownBounced.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, PortableSerializerName, status.Serialization, "a bounce by name of a method registered portable")

		// A scheduled run takes the method's own registration, not its object type's.
		for _, scheduled := range []struct {
			workflow any
			format   string
		}{
			{(*testPortableBox).Tick, native},
			{(*testPortableBox).TickPortable, PortableSerializerName},
		} {
			name := funcName(scheduled.workflow)
			require.NoError(t, CreateSchedule(dbosCtx, ScheduleSpec{
				ScheduleName: "portable-box", Schedule: "0 0 0 1 1 *", Workflow: scheduled.workflow,
				ObjectName: "PortableBox", ObjectID: "scheduled", QueueName: queue.GetName(),
			}))
			triggered, err := TriggerSchedule[string](dbosCtx, "portable-box")
			require.NoError(t, err, name)
			objectID, err := triggered.GetResult(WithHandleTimeout(objectTestWait))
			require.NoError(t, err, name)
			assert.Equal(t, "scheduled", objectID, name)
			status, err := triggered.GetStatus()
			require.NoError(t, err, name)
			assert.Equal(t, scheduled.format, status.Serialization, "a scheduled run of %s", name)
			require.NoError(t, DeleteSchedule(dbosCtx, "portable-box"))
		}

		// Outside a workflow too, a write takes the object type's format.
		require.NoError(t, SetObjectStates(dbosCtx, box("outside"), map[string]int{"v": 8}))
		assert.Equal(t, PortableSerializerName, objectStateColumn(t, dbosCtx, "serialization", "PortableBox", "outside", "v"))
		v, found, err := GetObjectState[int](dbosCtx, box("direct"), "v")
		require.NoError(t, err)
		assert.True(t, found)
		assert.Equal(t, 1, v)

		// A type registered without the option keeps the context's format.
		agentRun, err := RunWorkflow(dbosCtx, a.OnMessage, "native", WithRunObject(a))
		require.NoError(t, err)
		_, err = agentRun.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		status, err = agentRun.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, native, status.Serialization)
		require.NoError(t, SetObjectState(dbosCtx, a, "native", 1))
		assert.Equal(t, native, objectStateColumn(t, dbosCtx, "serialization", "Agent", "a", "native"))
	})

	t.Run("DequeuedKeepsItsRowsFormat", func(t *testing.T) {
		// Stored in the client's format, on a portable object type: the run decodes it, and stores its output, in that format.
		client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: databaseURL})
		require.NoError(t, err)
		t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })
		at := time.Now()
		handle, err := Enqueue[time.Time](client, queue.GetName(), funcName((*testPortableBox).Echo), at, WithEnqueueObject("PortableBox", "dated"))
		require.NoError(t, err)
		result, err := handle.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.True(t, at.Equal(result), "got %v, want %v", result, at)
		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.NotEqual(t, PortableSerializerName, status.Serialization, "the run keeps the format its row stores")
	})

	t.Run("NotRegisteredIsSkipped", func(t *testing.T) {
		// A client holds no registry: it enqueues what this application's own Enqueue refuses.
		client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: databaseURL})
		require.NoError(t, err)
		t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })
		buildsBefore := builds.Load()
		var skipped []string
		for _, row := range []struct {
			enqueuer Client
			name     string
			opts     []EnqueueOption
		}{
			{dbosCtx, "Agent.unknown", []EnqueueOption{WithEnqueueObject("Missing", "m")}}, // an object type not registered
			{client, "Agent.unknown", []EnqueueOption{WithEnqueueObject("Inbox", "i1")}},   // a name that is not a method of the type
			{client, onMessage, nil}, // an object's method without its object
		} {
			handle, err := Enqueue[string](row.enqueuer, queue.GetName(), row.name, "x", row.opts...)
			require.NoError(t, err)
			skipped = append(skipped, handle.GetWorkflowID())
		}
		// The dequeuer claims each row, finds no workflow to run it, and leaves it PENDING.
		require.Eventually(t, func() bool {
			listed, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(skipped...), WithFilterStatus(WorkflowStatusPending))
			return err == nil && len(listed) == len(skipped)
		}, 10*time.Second, 20*time.Millisecond)
		// Far longer than any of these workflows runs: a row that ran would have left PENDING.
		time.Sleep(time.Second)
		listed, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(skipped...), WithFilterStatus(WorkflowStatusPending))
		require.NoError(t, err)
		assert.Len(t, listed, len(skipped), "the rows are still PENDING")
		for _, id := range skipped {
			steps, err := GetWorkflowSteps(dbosCtx, id)
			require.NoError(t, err)
			assert.Empty(t, steps, "no function ran for %s", id)
		}
		assert.Equal(t, buildsBefore, builds.Load(), "no object was built")
		require.NoError(t, CancelWorkflows(dbosCtx, skipped))
	})

	t.Run("BatchEnqueue", func(t *testing.T) {
		c := dbosCtx.(*dbosContext)
		input, err := c.EncodeWorkflowInput("batch", nativeEncoder(c).Name())
		require.NoError(t, err)
		id := uuid.NewString()
		_, err = c.systemDB.EnqueueWorkflows(c, sysdb.EnqueueWorkflowsDBInput{Workflows: []WorkflowStatus{{
			ID:                 id,
			Status:             WorkflowStatusEnqueued,
			Name:               onMessage,
			QueueName:          queue.GetName(),
			Input:              input,
			Serialization:      nativeEncoder(c).Name(),
			ApplicationVersion: dbosCtx.GetApplicationVersion(),
			ObjectName:         "Agent",
			ObjectID:           "bt",
		}}})
		require.NoError(t, err)
		handle, err := RetrieveWorkflow[string](dbosCtx, id)
		require.NoError(t, err)
		result, err := handle.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "bt:batch/bt", result)
	})

	t.Run("ForkAndRecovery", func(t *testing.T) {
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, a.OnMessage, "f", WithWorkflowID(workflowID), WithRunObject(a))
		require.NoError(t, err)
		_, err = handle.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)

		forked, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: workflowID, StartStep: 1})
		require.NoError(t, err)
		result, err := forked.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "a:f/a", result)
		status, err := forked.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, "Agent/a", status.ObjectName+"/"+status.ObjectID, "a fork keeps the object")

		markWorkflowPending(t, dbosCtx, workflowID, "dead-executor")
		before := builds.Load()
		handles, err := RecoverWorkflows[string](dbosCtx, []string{"dead-executor"})
		require.NoError(t, err)
		require.Len(t, handles, 1)
		result, err = handles[0].GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "a:f/a", result)
		assert.Equal(t, before+1, builds.Load(), "recovery rebuilds the object")
	})

	require.True(t, queueEntriesAreCleanedUp(dbosCtx), "expected queue entries to be cleaned up")
}

// On a queue partitioned by object ID with partition concurrency 1, each object runs one
// workflow at a time, an init function that fails fails its workflow, and one that blocks
// does not hold up another object.
func TestDurableObjectQueues(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	dbosCtx.(*dbosContext).queueRunner.internalQueues[0].basePollingInterval = 10 * time.Millisecond

	var mu sync.Mutex
	failing, blocking := false, false
	building, releaseBuild := NewEvent(), NewEvent()
	RegisterDurableObject(dbosCtx, "Agent", func(a *testAgent) error {
		mu.Lock()
		fail, block := failing, blocking
		mu.Unlock()
		if fail {
			return errors.New("dependency unavailable")
		}
		if block && a.ObjectID() == "slow" {
			building.Set()
			releaseBuild.Wait()
		}
		a.builtFor = a.ObjectID()
		return nil
	})
	RegisterObjectWorkflow(dbosCtx, (*testAgent).OnMessage)
	RegisterObjectWorkflow(dbosCtx, (*testAgent).Block)
	mailbox, err := RegisterQueue(dbosCtx, "object-mailbox", WithPartitionConcurrency(1), WithQueueBasePollingInterval(10*time.Millisecond))
	require.NoError(t, err)
	require.NoError(t, Launch(dbosCtx))

	ref := func(id string) *testAgent {
		object, err := Ref[testAgent](dbosCtx, id)
		require.NoError(t, err)
		return object
	}
	send := func(object *testAgent, text string) WorkflowHandle[string] {
		handle, err := RunWorkflow(dbosCtx, object.OnMessage, text, WithQueue(mailbox), WithQueuePartitionKey(object.ObjectID()), WithRunObject(object))
		require.NoError(t, err)
		return handle
	}

	t.Run("OneWorkflowPerObject", func(t *testing.T) {
		objectGates = map[string]objectGate{}
		release := NewEvent()
		for _, tag := range []string{"a1", "a2", "b1"} {
			objectGates[tag] = objectGate{started: NewEvent(), release: release}
		}
		a, b := ref("a"), ref("b")
		var handles []WorkflowHandle[string]
		for _, call := range []struct {
			object *testAgent
			tag    string
		}{{a, "a1"}, {a, "a2"}, {b, "b1"}} {
			handle, err := RunWorkflow(dbosCtx, call.object.Block, call.tag, WithQueue(mailbox), WithQueuePartitionKey(call.object.ObjectID()), WithRunObject(call.object))
			require.NoError(t, err)
			handles = append(handles, handle)
		}
		// The other object's workflow runs alongside, but a's second waits for its first.
		objectGates["a1"].started.Wait()
		objectGates["b1"].started.Wait()
		status, err := handles[1].GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusEnqueued, status.Status)
		release.Set()
		for i, want := range []string{"a1", "a2", "b1"} {
			result, err := handles[i].GetResult(WithHandleTimeout(objectTestWait))
			require.NoError(t, err)
			assert.Equal(t, want, result)
		}
	})

	t.Run("FailingInitFailsTheWorkflow", func(t *testing.T) {
		flaky := ref("f")
		mu.Lock()
		failing = true
		mu.Unlock()
		first := send(flaky, "1")
		_, err := first.GetResult(WithHandleTimeout(objectTestWait))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "dependency unavailable")
		status, err := first.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusError, status.Status)

		// The object's partition is free again, and a fork re-runs the failed call.
		mu.Lock()
		failing = false
		mu.Unlock()
		result, err := send(flaky, "2").GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "f:2/f", result)
		forked, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: first.GetWorkflowID()})
		require.NoError(t, err)
		result, err = forked.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "f:1/f", result)
	})

	t.Run("ForkKeepsTheObjectAndItsPartition", func(t *testing.T) {
		// A fork, alone or in a bulk call, takes its own original's object, queue, partition key, and priority.
		var originals []string
		for i, object := range []*testAgent{ref("k1"), ref("k2")} {
			handle, err := RunWorkflow(dbosCtx, object.OnMessage, "m", WithQueue(mailbox), WithQueuePartitionKey(object.ObjectID()), WithPriority(uint(i+1)), WithRunObject(object))
			require.NoError(t, err)
			_, err = handle.GetResult(WithHandleTimeout(objectTestWait))
			require.NoError(t, err)
			originals = append(originals, handle.GetWorkflowID())
		}
		single, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: originals[0]})
		require.NoError(t, err)
		bulk, err := ForkWorkflows[string](dbosCtx, ForkWorkflowsInput{Workflows: []ForkWorkflowSpec{{OriginalWorkflowID: originals[0]}, {OriginalWorkflowID: originals[1]}}})
		require.NoError(t, err)
		want := [][]any{
			{"Agent", "k1", mailbox.GetName(), "k1", 1},
			{"Agent", "k1", mailbox.GetName(), "k1", 1},
			{"Agent", "k2", mailbox.GetName(), "k2", 2},
		}
		for i, fork := range append([]WorkflowHandle[string]{single}, bulk...) {
			result, err := fork.GetResult(WithHandleTimeout(objectTestWait))
			require.NoError(t, err)
			assert.Equal(t, fmt.Sprintf("%s:m/%s", want[i][1], want[i][1]), result)
			status, err := fork.GetStatus()
			require.NoError(t, err)
			assert.Equal(t, want[i], []any{status.ObjectName, status.ObjectID, status.QueueName, status.QueuePartitionKey, status.Priority}, "fork %d", i)
		}
	})

	t.Run("BlockedInitDoesNotHoldUpAnotherObject", func(t *testing.T) {
		slow, fast := ref("slow"), ref("fast")
		mu.Lock()
		blocking = true
		mu.Unlock()
		slowHandle := send(slow, "s")
		building.Wait()
		// The init function blocks a dequeued workflow, not the queue's dispatch.
		fastResult, err := send(fast, "x").GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "fast:x/fast", fastResult)
		releaseBuild.Set()
		slowResult, err := slowHandle.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "slow:s/slow", slowResult)
	})

	require.True(t, queueEntriesAreCleanedUp(dbosCtx), "expected queue entries to be cleaned up")
}

// shardedSysDB reports a sharded system database over a real one.
type shardedSysDB struct{ sysdb.SystemDatabase }

func (shardedSysDB) Sharded() bool { return true }

// Launch refuses a registered durable object type on a sharded system database.
func TestDurableObjectsRefusedWhenSharded(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	RegisterDurableObject[testInbox](dbosCtx, "Inbox", nil)
	c := dbosCtx.(*dbosContext)
	c.systemDB = shardedSysDB{c.systemDB}
	err := Launch(dbosCtx)
	require.Error(t, err)
	assert.True(t, errors.Is(err, &Error{Code: ErrorCodeInitialization}), "got %v", err)
	assert.Contains(t, err.Error(), "Durable objects are not supported on a sharded system database")
}

// testStore is a durable object whose workflows read and write its state.
type testStore struct{ DurableObject }

func (s *testStore) Write(ctx Context, _ string) (map[string]any, error) {
	if err := SetObjectStates(ctx, s, map[string]any{"a": 1, "b": []int{1, 2}}); err != nil {
		return nil, err
	}
	if err := SetObjectState(ctx, s, "p", map[string]int{"x": 1}, WithPortableSetObjectState()); err != nil {
		return nil, err
	}
	if err := ClearObjectState(ctx, s, "b"); err != nil {
		return nil, err
	}
	if _, err := RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
		return "", SetObjectState(stepCtx.(Context), s, "s", "from-step")
	}, WithStepName("saveFromStep")); err != nil {
		return nil, err
	}
	return GetObjectStates[any](ctx, s, []string{"a", "b", "p", "s", "missing"})
}

func (s *testStore) Wipe(ctx Context, _ string) ([]string, error) {
	if err := ClearAllObjectState(ctx, s); err != nil {
		return nil, err
	}
	return ObjectStateKeys(ctx, s)
}

func (s *testStore) Bump(ctx Context, _ string) (int, error) {
	n, _, err := GetObjectState[int](ctx, s, "n")
	if err != nil {
		return 0, err
	}
	return n + 1, SetObjectState(ctx, s, "n", n+1)
}

func (s *testStore) WriteFromPortable(ctx Context, value string) (string, error) {
	return value, SetObjectState(ctx, s, "fromPortable", value)
}

// stealWorkflow takes the workflow from its owner in StolenStepWrite's step, before the write;
// stolenStepWriteErrs receives the step's error.
var (
	stealWorkflow       func(workflowID string)
	stolenStepWriteErrs = make(chan error, 1)
)

func (s *testStore) StolenStepWrite(ctx Context, key string) (string, error) {
	_, err := RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
		workflowID, err := GetWorkflowID(stepCtx.(Context))
		if err != nil {
			return "", err
		}
		stealWorkflow(workflowID)
		return "", SetObjectState(stepCtx.(Context), s, key, 1)
	}, WithStepName("stolenStepWrite"))
	stolenStepWriteErrs <- err
	return "", err
}

// testDeletable cancels its pending workflows and clears its state when deleted.
type testDeletable struct{ DurableObject }

func (d *testDeletable) Remember(ctx Context, text string) (string, error) {
	return text, SetObjectState(ctx, d, "text", text)
}

func (d *testDeletable) OnDelete(ctx Context, _ string) (int, error) {
	pending, err := ListWorkflows(ctx, WithFilterObjectName(d.ObjectName()), WithFilterObjectID(d.ObjectID()),
		WithFilterStatus(WorkflowStatusEnqueued, WorkflowStatusDelayed))
	if err != nil {
		return 0, err
	}
	for _, wf := range pending {
		if err := CancelWorkflow(ctx, wf.ID); err != nil {
			return 0, err
		}
	}
	return len(pending), ClearAllObjectState(ctx, d)
}

// objectStateColumn reads one column of a stored state row.
func objectStateColumn(t *testing.T, ctx Context, column, objectName, objectID, key string) string {
	t.Helper()
	sdb := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)
	query := sdb.Dialect().RewriteQuery(fmt.Sprintf(
		`SELECT %s FROM %sdurable_object_state WHERE object_name = $1 AND object_id = $2 AND key = $3`,
		column, sdb.Dialect().SchemaPrefix(sdb.Schema())))
	var value string
	require.NoError(t, sdb.Pool().QueryRow(context.Background(), query, objectName, objectID, key).Scan(&value))
	return value
}

// An object's state: its operations in a workflow, in a step and outside, each recorded as
// one step in a workflow, replayed from its record, and its refusals.
func TestDurableObjectState(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	dbosCtx.(*dbosContext).queueRunner.internalQueues[0].basePollingInterval = 10 * time.Millisecond

	RegisterDurableObject[testStore](dbosCtx, "Store", nil)
	RegisterObjectWorkflow(dbosCtx, (*testStore).Write)
	RegisterObjectWorkflow(dbosCtx, (*testStore).Wipe)
	RegisterObjectWorkflow(dbosCtx, (*testStore).Bump)
	RegisterObjectWorkflow(dbosCtx, (*testStore).WriteFromPortable, WithWorkflowPortable())
	RegisterObjectWorkflow(dbosCtx, (*testStore).StolenStepWrite)
	RegisterDurableObject[testDeletable](dbosCtx, "Deletable", nil)
	RegisterObjectWorkflow(dbosCtx, (*testDeletable).Remember)
	RegisterObjectWorkflow(dbosCtx, (*testDeletable).OnDelete)
	queue, err := RegisterQueue(dbosCtx, "object-state-queue", WithQueueBasePollingInterval(10*time.Millisecond))
	require.NoError(t, err)

	ref := func(id string) *testStore {
		object, err := Ref[testStore](dbosCtx, id)
		require.NoError(t, err)
		return object
	}
	err = SetObjectState(dbosCtx, ref("early"), "k", 1)
	require.True(t, errors.Is(err, &Error{Code: ErrorCodeInitialization}), "state before Launch: got %v", err)
	require.NoError(t, Launch(dbosCtx))

	stepNames := func(workflowID string) []string {
		steps, err := GetWorkflowSteps(dbosCtx, workflowID)
		require.NoError(t, err)
		names := make([]string, len(steps))
		for i, step := range steps {
			names[i] = step.StepName
		}
		return names
	}
	reexecute := func(workflowID string) any {
		markWorkflowPending(t, dbosCtx, workflowID, "dead-executor")
		handles, err := RecoverWorkflows[any](dbosCtx, []string{"dead-executor"})
		require.NoError(t, err)
		require.Len(t, handles, 1)
		result, err := handles[0].GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		return result
	}

	t.Run("Operations", func(t *testing.T) {
		store := ref("one")
		writeID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, store.Write, "", WithWorkflowID(writeID), WithRunObject(store))
		require.NoError(t, err)
		written, err := handle.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		// Read as any, a JSON value is its JSON text, and a portable one its generic value.
		want := map[string]any{"a": "1", "p": map[string]any{"x": float64(1)}, "s": `"from-step"`}
		assert.Equal(t, want, written, "the step's write is read back, the cleared and unset keys are left out")
		assert.Equal(t, []string{
			"DBOS.objectState.setMany", "DBOS.objectState.set", "DBOS.objectState.clear", "saveFromStep", "DBOS.objectState.getMany",
		}, stepNames(writeID))

		keys, err := ObjectStateKeys(dbosCtx, store)
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "p", "s"}, keys)
		typed, err := GetObjectStates[int](dbosCtx, store, []string{"a", "missing"})
		require.NoError(t, err)
		assert.Equal(t, map[string]int{"a": 1}, typed)
		p, found, err := GetObjectState[map[string]int](dbosCtx, store, "p")
		require.NoError(t, err)
		assert.True(t, found)
		assert.Equal(t, map[string]int{"x": 1}, p)
		missing, found, err := GetObjectState[string](dbosCtx, store, "missing")
		require.NoError(t, err)
		assert.False(t, found)
		assert.Empty(t, missing)
		assert.Equal(t, PortableSerializerName, objectStateColumn(t, dbosCtx, "serialization", "Store", "one", "p"))
		assert.Equal(t, "DBOS_JSON", objectStateColumn(t, dbosCtx, "serialization", "Store", "one", "a"))

		// Outside a workflow, plain reads and writes; a stored nil is a value, not an unset key.
		require.NoError(t, SetObjectState(dbosCtx, store, "outside", 3))
		outside, found, err := GetObjectState[int](dbosCtx, store, "outside")
		require.NoError(t, err)
		assert.True(t, found)
		assert.Equal(t, 3, outside)
		require.NoError(t, SetObjectState[*int](dbosCtx, store, "nil", nil))
		stored, found, err := GetObjectState[*int](dbosCtx, store, "nil")
		require.NoError(t, err)
		assert.True(t, found)
		assert.Nil(t, stored)
		otherKeys, err := ObjectStateKeys(dbosCtx, ref("two"))
		require.NoError(t, err)
		assert.Empty(t, otherKeys, "each object has its own state")

		wipeID := uuid.NewString()
		wipe, err := RunWorkflow(dbosCtx, store.Wipe, "", WithWorkflowID(wipeID), WithRunObject(store))
		require.NoError(t, err)
		left, err := wipe.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Empty(t, left)
		assert.Equal(t, []string{"DBOS.objectState.clearAll", "DBOS.objectState.keys"}, stepNames(wipeID))
		after, err := GetObjectStates[int](dbosCtx, store, []string{"a", "outside"})
		require.NoError(t, err)
		assert.Empty(t, after)

		// A replay returns the recorded read and repeats none of the writes.
		assert.Equal(t, want, reexecute(writeID))
		keys, err = ObjectStateKeys(dbosCtx, store)
		require.NoError(t, err)
		assert.Empty(t, keys, "a replay writes nothing")

		// Keys sort by their bytes, whatever the database's collation or the order they were written in.
		ordered := ref("ordered")
		for _, key := range []string{"a", "_", "B"} {
			require.NoError(t, SetObjectState(dbosCtx, ordered, key, 1))
		}
		keys, err = ObjectStateKeys(dbosCtx, ordered)
		require.NoError(t, err)
		assert.Equal(t, []string{"B", "_", "a"}, keys)

		// A portable workflow stores state in the context's format.
		portable, err := RunWorkflow(dbosCtx, store.WriteFromPortable, "v", WithRunObject(store))
		require.NoError(t, err)
		_, err = portable.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "DBOS_JSON", objectStateColumn(t, dbosCtx, "serialization", "Store", "one", "fromPortable"))
	})

	t.Run("Replay", func(t *testing.T) {
		store := ref("replayed")
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, store.Bump, "", WithWorkflowID(workflowID), WithRunObject(store))
		require.NoError(t, err)
		result, err := handle.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, 1, result)
		assert.Equal(t, []string{"DBOS.objectState.get", "DBOS.objectState.set"}, stepNames(workflowID))

		require.NoError(t, SetObjectState(dbosCtx, store, "n", 100))
		assert.Equal(t, float64(1), reexecute(workflowID), "a replay returns the recorded read")
		n, _, err := GetObjectState[int](dbosCtx, store, "n")
		require.NoError(t, err)
		assert.Equal(t, 100, n, "a replay skips the recorded write")
	})

	t.Run("DeletePattern", func(t *testing.T) {
		d, err := Ref[testDeletable](dbosCtx, "d")
		require.NoError(t, err)
		remembered, err := RunWorkflow(dbosCtx, d.Remember, "kept until deleted", WithRunObject(d))
		require.NoError(t, err)
		_, err = remembered.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		later, err := RunWorkflow(dbosCtx, d.Remember, "too late", WithQueue(queue), WithDelay(time.Hour), WithRunObject(d))
		require.NoError(t, err)

		deleted, err := RunWorkflow(dbosCtx, d.OnDelete, "", WithRunObject(d))
		require.NoError(t, err)
		cancelled, err := deleted.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, 1, cancelled)
		keys, err := ObjectStateKeys(dbosCtx, d)
		require.NoError(t, err)
		assert.Empty(t, keys)
		status, err := later.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusCancelled, status.Status)
	})

	t.Run("StepWriteChecksOwner", func(t *testing.T) {
		// A step's write commits only while its workflow is owned by the step's execution.
		sdb := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		store := ref("owned")
		var newOwner string
		stealWorkflow = func(workflowID string) { newOwner = setWorkflowOwner(t, sdb, workflowID) }
		handle, err := RunWorkflow(dbosCtx, store.StolenStepWrite, "stolen", WithRunObject(store))
		require.NoError(t, err)
		require.ErrorIs(t, <-stolenStepWriteErrs, ErrConflictingWorkflowID)
		_, found, err := GetObjectState[int](dbosCtx, store, "stolen")
		require.NoError(t, err)
		assert.False(t, found, "a write that fails the owner check commits nothing")

		// The new owner records the outcome.
		recorded, err := sdb.UpdateWorkflowOutcome(context.Background(), sysdb.UpdateWorkflowOutcomeDBInput{
			WorkflowID: handle.GetWorkflowID(), Status: WorkflowStatusSuccess, OwnerXID: newOwner,
		})
		require.NoError(t, err)
		require.True(t, recorded)
		_, err = handle.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
	})

	t.Run("WriteRetriesDeadlock", func(t *testing.T) {
		skipIfSqlite(t, "SQLite takes no row locks")
		skipIfCockroach(t, "the lock cycle below is Postgres's deadlock detection")
		ctx := context.Background()
		sdb := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		store := ref("deadlocked")
		require.NoError(t, SetObjectStates(dbosCtx, store, map[string]int{"a": 0, "z": 0}))
		lock := func(tx Tx, key string) error {
			_, err := tx.Exec(ctx, sdb.RenderSQL(`UPDATE %sdurable_object_state SET updated_at = updated_at
				WHERE object_name = 'Store' AND object_id = 'deadlocked' AND key = $1`, sdb.Dialect().SchemaPrefix(sdb.Schema())), key)
			return err
		}

		// One lock cycle: the partner locks z; the write locks a, then waits for z; the partner asks for a.
		// Postgres checks the write once, a second after its wait began, and aborts it if the cycle is
		// closed by then; else it aborts the partner. Reports whether it aborted the write.
		cycle := func(value int) bool {
			partner, err := sdb.Pool().BeginTx(ctx, TxOptions{})
			require.NoError(t, err)
			defer partner.Rollback(ctx)
			var superuser string
			require.NoError(t, partner.QueryRow(ctx, `SELECT current_setting('is_superuser')`).Scan(&superuser))
			if superuser == "on" {
				// The partner checks for the cycle long after the write does.
				_, err = partner.Exec(ctx, `SET LOCAL deadlock_timeout = '5s'`)
				require.NoError(t, err)
			}
			require.NoError(t, lock(partner, "z"))
			written := make(chan error, 1)
			go func() { written <- SetObjectStates(dbosCtx, store, map[string]int{"a": value, "z": value}) }()
			require.Eventually(t, func() bool {
				var waiting int
				err := sdb.Pool().QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
					WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO%durable_object_state%'`).Scan(&waiting)
				return err == nil && waiting == 1
			}, 10*time.Second, 5*time.Millisecond, "the write never waited for z")

			err = lock(partner, "a")
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == pgerrcode.DeadlockDetected {
				// Closed too late: the partner is the victim, and the write goes through.
				require.NoError(t, partner.Rollback(ctx))
				require.NoError(t, <-written)
				return false
			}
			require.NoError(t, err)
			require.NoError(t, partner.Commit(ctx))
			require.NoError(t, <-written, "a write that loses a deadlock runs again")
			return true
		}
		value := 1
		for ; !cycle(value); value++ {
			require.Less(t, value, 5, "the write was never the deadlock's victim")
		}
		values, err := GetObjectStates[int](dbosCtx, store, []string{"a", "z"})
		require.NoError(t, err)
		assert.Equal(t, map[string]int{"a": value, "z": value}, values)
	})

	t.Run("Refusals", func(t *testing.T) {
		store := ref("refused")
		for _, refused := range []struct {
			name string
			run  func() error
			msg  string
		}{
			{"an empty key read", func() error { _, _, err := GetObjectState[int](dbosCtx, store, ""); return err }, "a durable object state key must be a non-empty string"},
			{"an empty key in a read of several", func() error { _, err := GetObjectStates[int](dbosCtx, store, []string{"a", ""}); return err }, "a durable object state key must be a non-empty string"},
			{"an empty key write", func() error { return SetObjectState(dbosCtx, store, "", 1) }, "a durable object state key must be a non-empty string"},
			{"an empty key in a write of several", func() error { return SetObjectStates(dbosCtx, store, map[string]int{"": 1}) }, "a durable object state key must be a non-empty string"},
			{"an empty key clear", func() error { return ClearObjectState(dbosCtx, store, "") }, "a durable object state key must be a non-empty string"},
			{"an object built by hand", func() error { return SetObjectState(dbosCtx, &testStore{}, "k", 1) }, "has no durable object name or ID: get it with Ref"},
			{"a nil object", func() error { return ClearAllObjectState(dbosCtx, (*testStore)(nil)) }, "the durable object is nil"},
			{"a value that is not an object", func() error { _, _, err := dbosCtx.GetObjectState(dbosCtx, "Store", "k"); return err }, "string is not a durable object"},
		} {
			err := refused.run()
			require.ErrorIs(t, err, ErrInvalidOption, refused.name)
			assert.Contains(t, err.Error(), refused.msg, refused.name)
		}
		keys, err := ObjectStateKeys(dbosCtx, store)
		require.NoError(t, err)
		assert.Empty(t, keys, "a refused write writes nothing")
	})

	require.True(t, queueEntriesAreCleanedUp(dbosCtx), "expected queue entries to be cleaned up")
}

// testTicker is a durable object whose scheduled method stores the schedule's context in its state.
type testTicker struct{ DurableObject }

func (t *testTicker) Tick(ctx Context, input ScheduledWorkflowInput) (string, error) {
	scheduleContext, err := DecodeScheduleContext[string](input)
	if err != nil {
		return "", err
	}
	return t.ObjectID(), SetObjectState(ctx, t, "context", scheduleContext)
}

// A schedule runs an object's method on its object, in the object's partition of a queue,
// from the application and from a client, and refuses a method without its object, an
// object without the method, and a queue and partition key that disagree.
func TestDurableObjectSchedules(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true, schedulerPollingInterval: 100 * time.Millisecond})
	dbosCtx.(*dbosContext).queueRunner.internalQueues[0].basePollingInterval = 10 * time.Millisecond
	RegisterDurableObject[testTicker](dbosCtx, "Ticker", nil)
	RegisterObjectWorkflow(dbosCtx, (*testTicker).Tick, WithWorkflowPortable())
	RegisterDurableObject[testInbox](dbosCtx, "Inbox", nil)
	RegisterWorkflow(dbosCtx, testWorkflowForSchedule)
	const other = "ticker-other-workflow"
	RegisterWorkflow(dbosCtx, testWorkflowForScheduleCustomName, WithWorkflowName(other))
	mailbox, err := RegisterQueue(dbosCtx, "ticker-mailbox", WithPartitionConcurrency(1), WithQueueBasePollingInterval(10*time.Millisecond))
	require.NoError(t, err)
	// callInWorkflow runs in the body of callingWorkflow, on boundClient bound to it.
	var boundClient Client
	var callInWorkflow func(remote Client) error
	callingWorkflow := func(ctx Context, _ string) (string, error) {
		return "", callInWorkflow(BindWorkflowContext(boundClient, ctx))
	}
	RegisterWorkflow(dbosCtx, callingWorkflow, WithWorkflowName("ticker-client-caller"))
	require.NoError(t, Launch(dbosCtx))

	databaseURL := backendDatabaseURL(t)
	tick := funcName((*testTicker).Tick)
	ticker := func(id string) *testTicker {
		object, err := Ref[testTicker](dbosCtx, id)
		require.NoError(t, err)
		return object
	}
	contextOf := func(id string) string {
		value, _, err := GetObjectState[string](dbosCtx, ticker(id), "context")
		require.NoError(t, err)
		return value
	}
	assertNotCreated := func(t *testing.T, ctx Client, name string) {
		t.Helper()
		_, err := GetSchedule(ctx, name)
		require.ErrorIs(t, err, ErrScheduleNotFound, "schedule %s should not have been created", name)
	}

	t.Run("Refusals", func(t *testing.T) {
		for _, refused := range []struct {
			name string
			spec ScheduleSpec
			msg  string
		}{
			{"an object's method without its object", ScheduleSpec{Workflow: (*testTicker).Tick},
				"is a method of durable object Ticker: name the object with ScheduleSpec.ObjectName and ScheduleSpec.ObjectID"},
			{"an object's method by name without its object", ScheduleSpec{WorkflowName: tick},
				"is a method of durable object Ticker: name the object with ScheduleSpec.ObjectName"},
			{"a workflow that is not a method of the object", ScheduleSpec{Workflow: testWorkflowForSchedule, ObjectName: "Ticker", ObjectID: "t1"},
				"is not a method of durable object Ticker"},
			{"an object of another type", ScheduleSpec{Workflow: (*testTicker).Tick, ObjectName: "Inbox", ObjectID: "i1"},
				"is not a method of durable object Inbox"},
			{"by name, an object whose type has no such method", ScheduleSpec{WorkflowName: tick, ObjectName: "Inbox", ObjectID: "i1"},
				"ScheduleSpec.ObjectName and ScheduleSpec.ObjectID: workflow " + tick + " is not a method of durable object Inbox"},
			{"a partitioned queue without a key", ScheduleSpec{Workflow: (*testTicker).Tick, ObjectName: "Ticker", ObjectID: "t1", QueueName: mailbox.GetName()},
				"runs on partitioned queue 'ticker-mailbox', so it needs a queue partition key"},
			{"a key without a queue", ScheduleSpec{Workflow: (*testTicker).Tick, ObjectName: "Ticker", ObjectID: "t1", QueuePartitionKey: "t1"},
				"ScheduleSpec.QueuePartitionKey requires a ScheduleSpec.QueueName"},
		} {
			refused.spec.ScheduleName = "refused"
			refused.spec.Schedule = "* * * * * *"
			for _, apply := range []bool{false, true} {
				if apply {
					err = ApplySchedules(dbosCtx, []ScheduleSpec{refused.spec})
				} else {
					err = CreateSchedule(dbosCtx, refused.spec)
				}
				require.ErrorIs(t, err, ErrInvalidOption, "%s (apply: %v)", refused.name, apply)
				assert.Contains(t, err.Error(), refused.msg, "%s (apply: %v)", refused.name, apply)
			}
		}
		err := CreateSchedule(dbosCtx, ScheduleSpec{ScheduleName: "refused", Schedule: "* * * * * *", Workflow: ticker("t1").Tick, ObjectName: "Ticker", ObjectID: "t1"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "schedule a durable object's method by its method expression", "a method value")
		assertNotCreated(t, dbosCtx, "refused")
	})

	t.Run("RunsOnTheObject", func(t *testing.T) {
		require.NoError(t, CreateSchedule(dbosCtx, ScheduleSpec{
			ScheduleName:      "ticker-t1",
			Schedule:          "* * * * * *",
			Workflow:          (*testTicker).Tick,
			ObjectName:        "Ticker",
			ObjectID:          "t1",
			Context:           "ctx",
			QueueName:         mailbox.GetName(),
			QueuePartitionKey: "t1",
		}))
		schedule, err := GetSchedule(dbosCtx, "ticker-t1")
		require.NoError(t, err)
		assert.Equal(t, []string{tick, "", "Ticker", "t1", "t1"},
			[]string{schedule.WorkflowName, schedule.WorkflowClassName, schedule.ObjectName, schedule.ObjectID, schedule.QueuePartitionKey})

		// Ticks run on the object, in its partition.
		require.Eventually(t, func() bool { return contextOf("t1") == "ctx" }, objectTestWait, 50*time.Millisecond)
		runs, err := ListWorkflows(dbosCtx, WithFilterObjectName("Ticker"), WithFilterObjectID("t1"))
		require.NoError(t, err)
		require.NotEmpty(t, runs)
		for _, run := range runs {
			assert.Equal(t, []string{mailbox.GetName(), "t1", "ticker-t1"}, []string{run.QueueName, run.QueuePartitionKey, run.ScheduleName})
			assert.Equal(t, PortableSerializerName, run.Serialization, "a tick encodes its input by the object method's registration")
		}

		// A triggered run and a backfilled one carry the object and the partition key too.
		triggered, err := TriggerSchedule[string](dbosCtx, "ticker-t1")
		require.NoError(t, err)
		result, err := triggered.GetResult(WithHandleTimeout(objectTestWait))
		require.NoError(t, err)
		assert.Equal(t, "t1", result)
		status, err := triggered.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, []string{"Ticker", "t1", "t1"}, []string{status.ObjectName, status.ObjectID, status.QueuePartitionKey})
		assert.Equal(t, PortableSerializerName, status.Serialization, "a trigger encodes its input by the object method's registration")

		// A backfill's runs take increasing created_at values in their partition, and dequeue, in tick order.
		start := time.Now().Add(-time.Hour)
		backfilled, err := BackfillSchedule(dbosCtx, "ticker-t1", start, start.Add(5*time.Second))
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(backfilled), 4)
		var previous WorkflowStatus
		for _, id := range backfilled {
			handle, err := RetrieveWorkflow[string](dbosCtx, id)
			require.NoError(t, err)
			result, err = handle.GetResult(WithHandleTimeout(objectTestWait))
			require.NoError(t, err)
			assert.Equal(t, "t1", result)
			status, err = handle.GetStatus()
			require.NoError(t, err)
			assert.Equal(t, []string{"Ticker", "t1", "t1"}, []string{status.ObjectName, status.ObjectID, status.QueuePartitionKey})
			assert.Equal(t, PortableSerializerName, status.Serialization, "a backfill encodes its input by the object method's registration")
			assert.True(t, status.CreatedAt.After(previous.CreatedAt), "backfilled run %s was created at %v, not after the tick before it, at %v", id, status.CreatedAt, previous.CreatedAt)
			assert.False(t, status.StartedAt.Before(previous.StartedAt), "backfilled run %s started at %v, before the tick before it, at %v", id, status.StartedAt, previous.StartedAt)
			previous = status
		}
		require.NoError(t, DeleteSchedule(dbosCtx, "ticker-t1"))
	})

	t.Run("ApplyRetargets", func(t *testing.T) {
		// Moving a schedule to another object, with nothing else changed, re-arms it there.
		apply := func(objectID string) {
			require.NoError(t, ApplySchedules(dbosCtx, []ScheduleSpec{{
				ScheduleName:      "ticker-apply",
				Schedule:          "* * * * * *",
				Workflow:          (*testTicker).Tick,
				ObjectName:        "Ticker",
				ObjectID:          objectID,
				Context:           "applied",
				QueueName:         mailbox.GetName(),
				QueuePartitionKey: objectID,
			}}))
			schedule, err := GetSchedule(dbosCtx, "ticker-apply")
			require.NoError(t, err)
			assert.Equal(t, []string{objectID, objectID}, []string{schedule.ObjectID, schedule.QueuePartitionKey}, "the upsert overwrites the object and the key")
			require.Eventually(t, func() bool { return contextOf(objectID) == "applied" }, objectTestWait, 50*time.Millisecond)
		}
		apply("t2")
		apply("t3")
		require.NoError(t, DeleteSchedule(dbosCtx, "ticker-apply"))
	})

	t.Run("ApplyKeepsEachWorkflow", func(t *testing.T) {
		// Out of name order, each on a workflow of its own.
		specs := []ScheduleSpec{
			{ScheduleName: "ticker-each-c", Schedule: "0 0 0 1 1 *", Workflow: testWorkflowForSchedule},
			{ScheduleName: "ticker-each-a", Schedule: "0 0 0 1 1 *", Workflow: (*testTicker).Tick,
				ObjectName: "Ticker", ObjectID: "t6", QueueName: mailbox.GetName(), QueuePartitionKey: "t6"},
			{ScheduleName: "ticker-each-b", Schedule: "0 0 0 1 1 *", WorkflowName: other},
		}
		require.NoError(t, ApplySchedules(dbosCtx, specs))
		for _, want := range []struct{ name, workflow, objectName, objectID, partitionKey string }{
			{"ticker-each-c", funcName(testWorkflowForSchedule), "", "", ""},
			{"ticker-each-a", tick, "Ticker", "t6", "t6"},
			{"ticker-each-b", other, "", "", ""},
		} {
			schedule, err := GetSchedule(dbosCtx, want.name)
			require.NoError(t, err)
			assert.Equal(t, []string{want.workflow, want.objectName, want.objectID, want.partitionKey},
				[]string{schedule.WorkflowName, schedule.ObjectName, schedule.ObjectID, schedule.QueuePartitionKey}, want.name)
			require.NoError(t, DeleteSchedule(dbosCtx, want.name))
		}
	})

	t.Run("TickAfterBackfill", func(t *testing.T) {
		// Nothing serves this queue: the runs stay ENQUEUED. The partition's cursor starts an hour ahead of the clock.
		const unserved = "ticker-unserved"
		ahead := seedPartitionAhead(t, dbosCtx, unserved, "t9", tick, WithEnqueueObject("Ticker", "t9"))
		require.NoError(t, CreateSchedule(dbosCtx, ScheduleSpec{
			ScheduleName: "ticker-t9", Schedule: "* * * * * *", Workflow: (*testTicker).Tick,
			ObjectName: "Ticker", ObjectID: "t9", QueueName: unserved, QueuePartitionKey: "t9",
		}))
		require.NoError(t, PauseSchedule(dbosCtx, "ticker-t9"))
		start := time.Now().Add(-time.Hour)
		backfilled, err := BackfillSchedule(dbosCtx, "ticker-t9", start, start.Add(3*time.Second))
		require.NoError(t, err)
		require.NotEmpty(t, backfilled)

		// The backfilled runs are stamped from the seeded partition: above the seeded row, in tick order.
		slices.Sort(backfilled)
		createdAtOf := func(ids ...string) map[string]time.Time {
			runs, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(ids...))
			require.NoError(t, err)
			require.Len(t, runs, len(ids))
			createdAt := make(map[string]time.Time, len(runs))
			for _, run := range runs {
				createdAt[run.ID] = run.CreatedAt
			}
			return createdAt
		}
		createdAt := createdAtOf(append([]string{ahead}, backfilled...)...)
		previous, previousID := createdAt[ahead], ahead
		for _, id := range backfilled {
			assert.True(t, createdAt[id].After(previous), "backfilled run %s, created at %v, is not after %s, created at %v",
				id, createdAt[id], previousID, previous)
			previous, previousID = createdAt[id], id
		}

		// A live tick after the backfill sorts after the last backfilled run.
		c := dbosCtx.(*dbosContext)
		tickTime := time.Now().Add(-30 * time.Minute).Truncate(time.Second)
		ticked, err := c.systemDB.EnqueueScheduledWorkflows(c, sysdb.EnqueueScheduledWorkflowsDBInput{
			Ticks:          []sysdb.ScheduledTick{{Schedule: scheduleOf(t, dbosCtx, "ticker-t9"), At: tickTime}},
			StampLastFired: true,
		})
		require.NoError(t, err)
		require.Len(t, ticked, 1)
		last := backfilled[len(backfilled)-1]
		createdAt = createdAtOf(ticked[0], last)
		assert.True(t, createdAt[ticked[0]].After(createdAt[last]), "the tick, created at %v, is not after the last backfilled run %s, created at %v",
			createdAt[ticked[0]], last, createdAt[last])

		for _, id := range append([]string{ticked[0], ahead}, backfilled...) {
			require.NoError(t, CancelWorkflow(dbosCtx, id))
		}
		require.NoError(t, DeleteSchedule(dbosCtx, "ticker-t9"))
	})

	t.Run("Client", func(t *testing.T) {
		client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: databaseURL})
		require.NoError(t, err)
		t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })
		base := ScheduleSpec{WorkflowName: tick, Schedule: "0 0 0 1 1 *", ScheduleName: "c-refused"}
		for _, refused := range []struct {
			name   string
			change func(*ScheduleSpec)
			msg    string
		}{
			{"a name without an ID", func(s *ScheduleSpec) { s.ObjectName = "Ticker" }, "the object name and ID cannot be empty"},
			{"an ID without a name", func(s *ScheduleSpec) { s.ObjectID = "c1" }, "the object name and ID cannot be empty"},
			{"an object with a class name", func(s *ScheduleSpec) { s.ObjectName, s.ObjectID, s.WorkflowClassName = "Ticker", "c1", "X" }, "cannot be combined"},
			{"a partitioned queue without a key", func(s *ScheduleSpec) { s.ObjectName, s.ObjectID, s.QueueName = "Ticker", "c1", mailbox.GetName() }, "so it needs a queue partition key"},
			{"a key without a queue", func(s *ScheduleSpec) { s.ObjectName, s.ObjectID, s.QueuePartitionKey = "Ticker", "c1", "c1" }, "requires a ScheduleSpec.QueueName"},
		} {
			spec := base
			refused.change(&spec)
			for _, apply := range []bool{false, true} {
				if apply {
					err = ApplySchedules(client, []ScheduleSpec{spec})
				} else {
					err = CreateSchedule(client, spec)
				}
				require.ErrorIs(t, err, ErrInvalidOption, "%s (apply: %v)", refused.name, apply)
				assert.Contains(t, err.Error(), refused.msg, "%s (apply: %v)", refused.name, apply)
			}
		}
		assertNotCreated(t, client, "c-refused")

		// Each way a client creates a schedule keeps its object and its queue partition key.
		boundClient = client
		inWorkflow := func(call func(Client, ScheduleSpec) error) func(ScheduleSpec) error {
			return func(spec ScheduleSpec) error {
				callInWorkflow = func(remote Client) error { return call(remote, spec) }
				handle, err := RunWorkflow(dbosCtx, callingWorkflow, "")
				if err != nil {
					return err
				}
				_, err = handle.GetResult(WithHandleTimeout(objectTestWait))
				return err
			}
		}
		create := func(c Client, spec ScheduleSpec) error { return CreateSchedule(c, spec) }
		apply := func(c Client, spec ScheduleSpec) error { return ApplySchedules(c, []ScheduleSpec{spec}) }
		for i, creator := range []struct {
			name   string
			create func(ScheduleSpec) error
		}{
			{"CreateSchedule", func(spec ScheduleSpec) error { return create(client, spec) }},
			{"ApplySchedules", func(spec ScheduleSpec) error { return apply(client, spec) }},
			{"CreateSchedule bound to a workflow", inWorkflow(create)},
			{"ApplySchedules bound to a workflow", inWorkflow(apply)},
		} {
			id := fmt.Sprintf("c%d", i+1)
			spec := base
			spec.ScheduleName, spec.ObjectName, spec.ObjectID, spec.QueueName, spec.QueuePartitionKey = "c-ok-"+id, "Ticker", id, mailbox.GetName(), id
			require.NoError(t, creator.create(spec), creator.name)
			schedule, err := GetSchedule(client, spec.ScheduleName)
			require.NoError(t, err, creator.name)
			assert.Equal(t, []string{tick, "Ticker", id, mailbox.GetName(), id},
				[]string{schedule.WorkflowName, schedule.ObjectName, schedule.ObjectID, schedule.QueueName, schedule.QueuePartitionKey}, creator.name)
			require.NoError(t, DeleteSchedule(client, spec.ScheduleName), creator.name)
			assertNotCreated(t, client, spec.ScheduleName)
		}
	})
}
