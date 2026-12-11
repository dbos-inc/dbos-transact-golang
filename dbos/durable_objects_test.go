package dbos

import (
	"context"
	"errors"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
	"github.com/google/uuid"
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
