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
