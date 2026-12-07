package dbos

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// fakeConductor stands in for the enterprise client.
type fakeConductor struct {
	launched  atomic.Int32
	shutdowns atomic.Int32
	timeout   time.Duration
}

func (f *fakeConductor) Launch() { f.launched.Add(1) }
func (f *fakeConductor) Shutdown(timeout time.Duration) error {
	f.shutdowns.Add(1)
	f.timeout = timeout
	return nil
}

// fakeConductorFactory records what core passes and returns conn.
func fakeConductorFactory(conn ConductorConnection) ConductorFactory {
	return func(ctx Context, opts ConductorOptions) (ConductorConnection, error) {
		return conn, nil
	}
}

func sqliteURL(t *testing.T) string {
	t.Helper()
	return "sqlite:" + filepath.Join(t.TempDir(), "dbos.db")
}

func TestEnterprise(t *testing.T) {
	t.Cleanup(func() { RegisterConductorFactory(nil) })

	t.Run("AbsentModuleGetsTheImportHint", func(t *testing.T) {
		RegisterConductorFactory(nil)
		_, err := NewContext(context.Background(), Config{
			AppName:         "test-app",
			DatabaseURL:     sqliteURL(t),
			ConductorAPIKey: "test-key",
		})
		require.Error(t, err)
		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr), "expected *Error, got %T", err)
		assert.Equal(t, ErrorCodeInitialization, dbosErr.Code)
		assert.Contains(t, dbosErr.Message, `import _ "go.dbos.dev/dbos-enterprise-go"`)
		assert.Contains(t, dbosErr.Message, "go get go.dbos.dev/dbos-enterprise-go")
	})

	t.Run("RefusedConstructionLeavesNothingBehind", func(t *testing.T) {
		RegisterConductorFactory(nil)
		databaseURL := sqliteURL(t)
		_, err := NewContext(context.Background(), Config{
			AppName:         "test-app",
			DatabaseURL:     databaseURL,
			ConductorAPIKey: "test-key",
		})
		require.Error(t, err)

		// A fresh context on the same database launches without Conductor.
		ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: databaseURL})
		require.NoError(t, err)
		t.Cleanup(func() { Shutdown(ctx, 10*time.Second) })
		require.NoError(t, ctx.Launch())
		assert.Equal(t, "local", ctx.GetExecutorID())
	})

	t.Run("CloudAlwaysRequiresTheModule", func(t *testing.T) {
		RegisterConductorFactory(nil)
		t.Setenv("DBOS__CLOUD", "true")
		t.Setenv("DBOS__CONDUCTOR_APP_NAME", "cloud-app")
		t.Setenv("DBOS__CONDUCTOR_KEY", "cloud-key")
		t.Setenv("DBOS__CONDUCTOR_URL", "wss://conductor.invalid/v1alpha1")
		// No key in code: DBOS Cloud connects to Conductor regardless.
		_, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "go.dbos.dev/dbos-enterprise-go")
	})

	t.Run("FactoryReceivesResolvedOptions", func(t *testing.T) {
		var got ConductorOptions
		var gotCtx Context
		conn := &fakeConductor{}
		RegisterConductorFactory(func(ctx Context, opts ConductorOptions) (ConductorConnection, error) {
			gotCtx, got = ctx, opts
			return conn, nil
		})
		ctx, err := NewContext(context.Background(), Config{
			AppName:                   "test-app",
			DatabaseURL:               sqliteURL(t),
			ConductorAPIKey:           "test-key",
			ConductorExecutorMetadata: map[string]any{"region": "us-east-1"},
			ConductorMetadataOnlyMode: true,
		})
		require.NoError(t, err)

		assert.Same(t, ctx, gotCtx, "the factory gets the root context")
		assert.Equal(t, ConductorOptions{
			AppName:          "test-app",
			URL:              "wss://cloud.dbos.dev/conductor/v1alpha1",
			APIKey:           "test-key",
			ExecutorMetadata: map[string]any{"region": "us-east-1"},
			MetadataOnlyMode: true,
		}, got)
		assert.NotEqual(t, "local", ctx.GetExecutorID(), "a Conductor-connected executor gets a unique ID")

		// Not launched yet, so not connected yet.
		assert.EqualValues(t, 0, conn.launched.Load())
		require.NoError(t, ctx.Launch())
		assert.EqualValues(t, 1, conn.launched.Load())
		require.NoError(t, Shutdown(ctx, 7*time.Second))
		assert.EqualValues(t, 1, conn.shutdowns.Load())
		assert.Equal(t, 7*time.Second, conn.timeout)
	})

	t.Run("ExplicitURLAndCloudEnvironmentPassThrough", func(t *testing.T) {
		var got ConductorOptions
		RegisterConductorFactory(func(ctx Context, opts ConductorOptions) (ConductorConnection, error) {
			got = opts
			return &fakeConductor{}, nil
		})
		ctx, err := NewContext(context.Background(), Config{
			AppName:         "test-app",
			DatabaseURL:     sqliteURL(t),
			ConductorAPIKey: "test-key",
			ConductorURL:    "ws://localhost:8090/",
		})
		require.NoError(t, err)
		require.NoError(t, Shutdown(ctx, 5*time.Second))
		assert.Equal(t, "ws://localhost:8090/", got.URL)

		t.Setenv("DBOS__CLOUD", "true")
		t.Setenv("DBOS__CONDUCTOR_APP_NAME", "cloud-app")
		t.Setenv("DBOS__CONDUCTOR_KEY", "cloud-key")
		t.Setenv("DBOS__CONDUCTOR_URL", "wss://conductor.invalid/v1alpha1")
		ctx, err = NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
		require.NoError(t, err)
		require.NoError(t, Shutdown(ctx, 5*time.Second))
		assert.Equal(t, ConductorOptions{AppName: "cloud-app", URL: "wss://conductor.invalid/v1alpha1", APIKey: "cloud-key"}, got)
	})

	t.Run("FactoryErrorIsAnInitializationError", func(t *testing.T) {
		RegisterConductorFactory(func(ctx Context, opts ConductorOptions) (ConductorConnection, error) {
			return nil, errors.New("bad key")
		})
		before := goleak.IgnoreCurrent()
		_, err := NewContext(context.Background(), Config{
			AppName:         "test-app",
			DatabaseURL:     sqliteURL(t),
			ConductorAPIKey: "test-key",
		})
		require.Error(t, err)
		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr))
		assert.Equal(t, ErrorCodeInitialization, dbosErr.Code)
		assert.Contains(t, dbosErr.Message, "failed to initialize conductor: bad key")
		// The system database was already open; the refusal must close it.
		require.Eventually(t, func() bool { return goleak.Find(before) == nil }, 5*time.Second, 50*time.Millisecond,
			"a refused context must not leave database goroutines behind")
	})

	t.Run("NoKeyNeedsNoModule", func(t *testing.T) {
		RegisterConductorFactory(nil)
		ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
		require.NoError(t, err)
		require.Nil(t, ctx.(*dbosContext).conductor)
		require.NoError(t, Shutdown(ctx, 5*time.Second))
	})
}

// The accessors behind dbos/internals.Runtime.
func TestEnterpriseRuntimeAccessors(t *testing.T) {
	ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(ctx, 5*time.Second) })
	c := ctx.(*dbosContext)

	assert.NotNil(t, c.SystemDB())
	assert.Same(t, c.logger, c.Logger())
	assert.NotEmpty(t, c.DBOSVersion())

	assert.Nil(t, c.AlertHandler())
	handler := func(name, message string, metadata map[string]string) {}
	SetAlertHandler(ctx, handler)
	assert.NotNil(t, c.AlertHandler())

	// Default JSON rows are stored base64-encoded; the decoder returns the raw JSON text.
	encoded, err := newJSONSerializer[any]().Encode(map[string]any{"a": 1})
	require.NoError(t, err)
	decoded, err := c.DecodeStoredValue(*encoded, "")
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"a": float64(1)}, decoded)

	_, err = c.DecodeStoredValue("x", "NOT_A_FORMAT")
	assert.Error(t, err)

	handles, err := c.RecoverPendingWorkflows([]string{"nobody"})
	require.NoError(t, err)
	assert.Empty(t, handles)
}

// The root Context reports the background-jobs lock while its loop holds it.
func TestEnterpriseRuntimeReportsTheBackgroundJobsLock(t *testing.T) {
	ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
	require.NoError(t, err)
	c := ctx.(*dbosContext)
	assert.False(t, c.HoldsBackgroundJobsLock())

	require.NoError(t, Launch(ctx))
	require.Eventually(t, c.HoldsBackgroundJobsLock, 5*time.Second, 20*time.Millisecond)
	// A derived Context carries none of the root's lifecycle state.
	assert.False(t, WithValue(ctx, struct{}{}, 1).(*dbosContext).HoldsBackgroundJobsLock())

	require.NoError(t, Shutdown(ctx, 10*time.Second))
	assert.False(t, c.HoldsBackgroundJobsLock())
}

// EnqueueSerialized enqueues as Enqueue does, with the input and parent a client sent.
func TestEnterpriseEnqueueSerialized(t *testing.T) {
	ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	echo := func(_ Context, in string) (string, error) { return "echo-" + in, nil }
	RegisterWorkflow(ctx, echo, WithWorkflowName("serialized-echo"))
	_, err := RegisterQueue(ctx, "serialized-queue")
	require.NoError(t, err)
	require.NoError(t, Launch(ctx))
	c := ctx.(*dbosContext)

	portable, err := c.EncodeWorkflowInput("hello", PortableSerializerName)
	require.NoError(t, err)
	native, err := newJSONSerializer[any]().Encode("hello")
	require.NoError(t, err)
	status := func(t *testing.T, workflowID string) WorkflowStatus {
		t.Helper()
		listed, err := ListWorkflows(ctx, WithFilterWorkflowIDs(workflowID), WithFilterLoadInput(false))
		require.NoError(t, err)
		require.Len(t, listed, 1)
		return listed[0]
	}

	t.Run("StoresTheInputAsGiven", func(t *testing.T) {
		// Enqueue would store this workflow's input natively; the client chose portable.
		id, err := c.EnqueueSerialized("serialized-queue", "serialized-echo",
			models.EnqueueSerializedInput{Input: portable, Serialization: PortableSerializerName},
			WithEnqueueWorkflowID("as-given"))
		require.NoError(t, err)
		assert.Equal(t, "as-given", id)
		result, err := RetrieveWorkflow[string](ctx, id)
		require.NoError(t, err)
		out, err := result.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "echo-hello", out)
		assert.Equal(t, PortableSerializerName, status(t, id).Serialization)
	})

	t.Run("LeavesTheVersionUnsetAndRecordsTheParent", func(t *testing.T) {
		id, err := c.EnqueueSerialized("serialized-queue", "serialized-echo",
			models.EnqueueSerializedInput{Input: native, Serialization: "DBOS_JSON", ParentWorkflowID: "remote-parent", CreatorXID: "remote-creator"},
			WithEnqueueWorkflowID("from-a-client"), WithEnqueueDelay(time.Hour))
		require.NoError(t, err)
		got := status(t, id)
		assert.Equal(t, WorkflowStatusDelayed, got.Status)
		assert.Empty(t, got.ApplicationVersion)
		assert.Equal(t, "remote-parent", got.ParentWorkflowID)
		assert.Equal(t, "test-app", got.ApplicationName)
		assert.Equal(t, "DBOS_JSON", got.Serialization)

		// Enqueue itself still stamps this context's version.
		handle, err := Enqueue[string](ctx, "serialized-queue", "serialized-echo", "hello",
			WithEnqueueWorkflowID("from-the-app"), WithEnqueueDelay(time.Hour))
		require.NoError(t, err)
		assert.Equal(t, c.GetApplicationVersion(), status(t, handle.GetWorkflowID()).ApplicationVersion)
		assert.Empty(t, status(t, handle.GetWorkflowID()).ParentWorkflowID)
	})

	t.Run("RecognizesItsOwnRowUnderReject", func(t *testing.T) {
		enqueue := func(creatorXID string) (string, error) {
			return c.EnqueueSerialized("serialized-queue", "serialized-echo",
				models.EnqueueSerializedInput{Input: native, Serialization: "DBOS_JSON", CreatorXID: creatorXID},
				WithEnqueueWorkflowID("rejecting"), WithEnqueueWorkflowIDReusePolicy(WorkflowIDReusePolicyReject),
				WithEnqueueDelay(time.Hour))
		}
		id, err := enqueue("first-creator")
		require.NoError(t, err)
		assert.Equal(t, "rejecting", id)
		// The same request delivered again is its own row.
		id, err = enqueue("first-creator")
		require.NoError(t, err)
		assert.Equal(t, "rejecting", id)
		_, err = enqueue("another-creator")
		assert.ErrorIs(t, err, ErrWorkflowIDInUse)
	})

	t.Run("ReturnsTheDeduplicatedHolder", func(t *testing.T) {
		enqueue := func(workflowID string) (string, error) {
			return c.EnqueueSerialized("serialized-queue", "serialized-echo",
				models.EnqueueSerializedInput{Input: native, Serialization: "DBOS_JSON"},
				WithEnqueueWorkflowID(workflowID), WithEnqueueDeduplicationID("dedup"),
				WithEnqueueDeduplicationPolicy(DeduplicationPolicyReturnExisting), WithEnqueueDelay(time.Hour))
		}
		first, err := enqueue("dedup-first")
		require.NoError(t, err)
		assert.Equal(t, "dedup-first", first)
		second, err := enqueue("dedup-second")
		require.NoError(t, err)
		assert.Equal(t, "dedup-first", second)
	})

	t.Run("StoresNullInputs", func(t *testing.T) {
		id, err := c.EnqueueSerialized("serialized-queue", "serialized-echo",
			models.EnqueueSerializedInput{Serialization: "DBOS_JSON"},
			WithEnqueueWorkflowID("null-inputs"), WithEnqueueDelay(time.Hour))
		require.NoError(t, err)
		// As stored: NULL, not an encoded null.
		listed, err := c.systemDB.ListWorkflows(c, sysdb.ListWorkflowsDBInput{WorkflowIDs: []string{id}, LoadInput: true})
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Nil(t, listed[0].Input.(*string))
	})
}

// CheckSerialization accepts the formats the application reads, its own serializer's included.
func TestEnterpriseCheckSerialization(t *testing.T) {
	ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t), Serializer: &chickenSerializer{}})
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(ctx, 5*time.Second) })
	c := ctx.(*dbosContext)
	for _, readable := range []string{"", "DBOS_JSON", PortableSerializerName, "chicken"} {
		assert.NoError(t, c.CheckSerialization(readable), readable)
	}
	assert.Error(t, c.CheckSerialization("custom_serializer"))

	plain, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(plain, 5*time.Second) })
	assert.Error(t, plain.(*dbosContext).CheckSerialization("chicken"))
}
