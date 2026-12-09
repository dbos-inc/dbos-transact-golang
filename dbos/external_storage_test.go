package dbos

// External objects' wiring: Config.ExternalStores is entitlement-gated at construction, needs the
// commercial module, and gets its storage from the factory that module registers.

import (
	"context"
	"encoding/gob"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// memoryExternalStore is a store held in memory.
type memoryExternalStore struct {
	id      string
	mu      sync.Mutex
	objects map[string][]byte
}

func (s *memoryExternalStore) StoreID() string { return s.id }
func (s *memoryExternalStore) Put(_ context.Context, key string, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.objects == nil {
		s.objects = make(map[string][]byte)
	}
	s.objects[key] = append([]byte(nil), data...)
	return nil
}
func (s *memoryExternalStore) Get(_ context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[key]
	if !ok {
		return nil, ErrExternalObjectNotFound
	}
	return append([]byte(nil), data...), nil
}
func (s *memoryExternalStore) Delete(_ context.Context, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range keys {
		delete(s.objects, key)
	}
	return nil
}

// fakeExternalStorage stands in for the enterprise storage: it keeps the bytes it is given.
type fakeExternalStorage struct {
	mu       sync.Mutex
	stored   []ExternalObjectStoreInput
	released []string
}

func (f *fakeExternalStorage) Store(_ context.Context, input ExternalObjectStoreInput) (ExternalObjectRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stored = append(f.stored, input)
	return ExternalObjectRef{Version: 1, Store: "fake", Key: input.OwnerWorkflowID + "/" + input.Key, Size: int64(len(input.Data)),
		Serialization: input.Serialization, Encoding: input.Encoding}, nil
}

func (f *fakeExternalStorage) Load(_ context.Context, input ExternalObjectLoadInput) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, stored := range f.stored {
		if stored.OwnerWorkflowID+"/"+stored.Key == input.Ref.Key {
			if err := input.Decode(stored.Data); err != nil {
				return nil, err
			}
			return stored.Data, nil
		}
	}
	return nil, errors.New("not stored")
}

func (f *fakeExternalStorage) ReleaseWorkflow(workflowID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.released = append(f.released, workflowID)
}

func (f *fakeExternalStorage) releasedIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.released...)
}

// registerExternalStorage registers factory until the test ends.
func registerExternalStorage(t *testing.T, factory ExternalStorageFactory) {
	t.Helper()
	RegisterExternalStorage(factory)
	t.Cleanup(func() { RegisterExternalStorage(nil) })
}

// externalStorageConfig configures one store, its key checked against the stand-in.
func externalStorageConfig(t *testing.T, conductor *entitlementsStandIn) Config {
	t.Helper()
	return Config{
		AppName:               "test-app",
		DatabaseURL:           sqliteURL(t),
		ExternalStores:        []ExternalStore{&memoryExternalStore{id: "mem"}},
		TransactEnterpriseKey: "enterprise-key",
		ConductorURL:          conductor.url(),
	}
}

func TestExternalStorageFeature(t *testing.T) {
	store := &memoryExternalStore{id: "mem"}
	assert.Equal(t, []enterpriseFeature{externalStorageFeature}, enabledFeatures(&Config{ExternalStores: []ExternalStore{store}}))
	// An empty list needs no entitlement.
	assert.Empty(t, enabledFeatures(&Config{ExternalStores: []ExternalStore{}}))
	// A client needs the module, and no entitlement.
	assert.Empty(t, enabledFeatures(&Config{ExternalStores: []ExternalStore{store}, isClient: true}))
	assert.Equal(t, "externalStorage", externalStorageFeature.entitlement)
	assert.Equal(t, "Using external storage", externalStorageFeature.description)

	// Every feature has its own entitlement.
	all := enabledFeatures(&Config{AutoUpgrade: true, Sharding: true, SuspendMode: true, ExternalStores: []ExternalStore{store}})
	all = append(all, messageQueueIntegrationFeature)
	names := make(map[string]bool)
	for _, feature := range all {
		assert.False(t, names[feature.entitlement], "%s is entitled twice", feature.entitlement)
		names[feature.entitlement] = true
	}
	assert.Len(t, names, 5)
}

func TestExternalStorageWiring(t *testing.T) {
	t.Setenv("DBOS__CLOUD", "")
	t.Setenv("DBOS_DOMAIN", "")

	t.Run("ExternalStoresRequireAKey", func(t *testing.T) {
		built := 0
		registerExternalStorage(t, func(Context, ExternalStorageOptions) (ExternalStorage, error) {
			built++
			return &fakeExternalStorage{}, nil
		})
		_, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t), ExternalStores: []ExternalStore{&memoryExternalStore{id: "mem"}}})
		require.Error(t, err)
		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr), "expected *Error, got %T", err)
		assert.Equal(t, ErrorCodeInitialization, dbosErr.Code)
		assert.Contains(t, err.Error(), "Using external storage requires a DBOS key")
		assert.Zero(t, built)
	})

	t.Run("ConstructionRefusesWhenNotEntitled", func(t *testing.T) {
		built := 0
		registerExternalStorage(t, func(Context, ExternalStorageOptions) (ExternalStorage, error) {
			built++
			return &fakeExternalStorage{}, nil
		})
		conductor := newEntitlementsStandIn(t)
		entitlements := allEntitled()
		entitlements["externalStorage"] = false
		conductor.entitle(entitlements)
		_, err := NewContext(context.Background(), externalStorageConfig(t, conductor))
		require.Error(t, err)
		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr), "expected *Error, got %T", err)
		assert.Equal(t, ErrorCodeInitialization, dbosErr.Code)
		assert.Contains(t, err.Error(), "not entitled to externalStorage")
		assert.Equal(t, []entitlementRequest{{"/v2/entitlements", "Bearer enterprise-key"}}, conductor.seen())
		assert.Zero(t, built)
	})

	t.Run("TheStoresNeedTheEnterpriseModule", func(t *testing.T) {
		RegisterExternalStorage(nil)
		conductor := newEntitlementsStandIn(t)
		_, err := NewContext(context.Background(), externalStorageConfig(t, conductor))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "Using external storage requires go.dbos.dev/dbos-enterprise-go")
		assert.Contains(t, err.Error(), `import _ "go.dbos.dev/dbos-enterprise-go"`)
	})

	t.Run("RepeatedStoreIDsAreRefused", func(t *testing.T) {
		registerExternalStorage(t, func(Context, ExternalStorageOptions) (ExternalStorage, error) { return &fakeExternalStorage{}, nil })
		stores := []ExternalStore{
			&memoryExternalStore{id: "only"}, &memoryExternalStore{id: "b"}, &memoryExternalStore{id: "only"}, &memoryExternalStore{id: "b"},
		}
		_, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t), ExternalStores: stores})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "Each external store needs its own store ID, but these repeat: b, only")
		_, err = NewClient(context.Background(), ClientConfig{DatabaseURL: sqliteURL(t), ExternalStores: stores})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "these repeat: b, only")
		_, err = NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t), ExternalStores: []ExternalStore{nil}})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "externalStores[0] is nil")
		// "" is how a call names no store, so no store may have it as its ID.
		unnamed := []ExternalStore{&memoryExternalStore{id: "a"}, &memoryExternalStore{}}
		_, err = NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t), ExternalStores: unnamed})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "externalStores[1] has an empty store ID")
		_, err = NewClient(context.Background(), ClientConfig{DatabaseURL: sqliteURL(t), ExternalStores: unnamed})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "externalStores[1] has an empty store ID")
	})

	t.Run("AClientNeedsTheModuleBeforeItConnects", func(t *testing.T) {
		RegisterExternalStorage(nil)
		path := filepath.Join(t.TempDir(), "client.db")
		_, err := NewClient(context.Background(), ClientConfig{DatabaseURL: "sqlite:" + path, ExternalStores: []ExternalStore{&memoryExternalStore{id: "refused-store"}}})
		require.Error(t, err)
		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr), "expected *Error, got %T", err)
		assert.Equal(t, ErrorCodeInitialization, dbosErr.Code)
		assert.Contains(t, err.Error(), `import _ "go.dbos.dev/dbos-enterprise-go"`)
		// No system database was opened, so none was created.
		_, statErr := os.Stat(path)
		assert.True(t, errors.Is(statErr, os.ErrNotExist), "the client created its system database: %v", statErr)
	})

	t.Run("AConductorClientRefusesStores", func(t *testing.T) {
		_, err := NewClient(context.Background(), ClientConfig{ConductorAPIKey: "key", AppName: "app", ExternalStores: []ExternalStore{&memoryExternalStore{id: "s"}}})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "ExternalStores are not supported with a ConductorAPIKey")
	})

	t.Run("TheFactoryGetsTheStoresAndTheRunningWorkflows", func(t *testing.T) {
		storage := &fakeExternalStorage{}
		var got ExternalStorageOptions
		var gotCtx Context
		registerExternalStorage(t, func(ctx Context, opts ExternalStorageOptions) (ExternalStorage, error) {
			gotCtx, got = ctx, opts
			return storage, nil
		})
		conductor := newEntitlementsStandIn(t)
		config := externalStorageConfig(t, conductor)
		ctx, err := NewContext(context.Background(), config)
		require.NoError(t, err)
		t.Cleanup(func() { Shutdown(ctx, 10*time.Second) })
		assert.Same(t, ctx, gotCtx, "the factory gets the root context")
		assert.Equal(t, config.ExternalStores, got.Stores)
		require.NotNil(t, got.IsActiveWorkflow)
		assert.Equal(t, config.ExternalStores, ctx.(*dbosContext).ExternalStores())

		// The storage is told when a workflow's last execution here ends.
		release := make(chan struct{})
		var active bool
		workflow := func(ctx Context, _ string) (string, error) {
			id, err := GetWorkflowID(ctx)
			if err != nil {
				return "", err
			}
			active = got.IsActiveWorkflow(id)
			<-release
			return id, nil
		}
		RegisterWorkflow(ctx, workflow)
		require.NoError(t, ctx.Launch())
		handle, err := RunWorkflow(ctx, workflow, "")
		require.NoError(t, err)
		close(release)
		id, err := handle.GetResult()
		require.NoError(t, err)
		assert.True(t, active, "a running workflow is active")
		require.Eventually(t, func() bool { return len(storage.releasedIDs()) > 0 }, 5*time.Second, 10*time.Millisecond)
		assert.Equal(t, []string{id}, storage.releasedIDs())
		assert.False(t, got.IsActiveWorkflow(id))

		// A client builds the storage with no way to cache.
		client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: config.DatabaseURL, ExternalStores: config.ExternalStores})
		require.NoError(t, err)
		t.Cleanup(func() { Shutdown(client, 10*time.Second) })
		assert.Nil(t, got.IsActiveWorkflow)
	})

	t.Run("AFactoryErrorIsAnInitializationError", func(t *testing.T) {
		registerExternalStorage(t, func(Context, ExternalStorageOptions) (ExternalStorage, error) { return nil, errors.New("no storage") })
		conductor := newEntitlementsStandIn(t)
		_, err := NewContext(context.Background(), externalStorageConfig(t, conductor))
		require.Error(t, err)
		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr), "expected *Error, got %T", err)
		assert.Equal(t, ErrorCodeInitialization, dbosErr.Code)
		assert.Contains(t, dbosErr.Message, "failed to initialize external storage: no storage")
	})
}

func TestExternalObjectsWithoutStores(t *testing.T) {
	ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	require.NoError(t, Launch(ctx))
	ref := ExternalObjectRef{Version: 1, Store: "s3://bucket", Key: "key", Size: 0, SHA256: "", Serialization: "DBOS_JSON", Encoding: "raw"}

	_, err := StoreExternalObject(ctx, "value", WithExternalObjectOwner("owner"))
	require.ErrorIs(t, err, ErrExternalStoreNotConfigured)
	assert.Contains(t, err.Error(), "External objects require ExternalStores")
	_, err = LoadExternalObject[string](ctx, ref)
	require.ErrorIs(t, err, ErrExternalStoreNotConfigured)

	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(client, 10*time.Second) })
	_, err = StoreExternalObject(client, "value", WithExternalObjectOwner("owner"))
	require.ErrorIs(t, err, ErrExternalStoreNotConfigured)
	_, err = LoadExternalObject[string](client, ref)
	require.ErrorIs(t, err, ErrExternalStoreNotConfigured)
}

func TestExternalObjectEncoding(t *testing.T) {
	type report struct {
		Name string `json:"name"`
		Rows []int  `json:"rows"`
	}
	type namedBytes []byte
	for name, c := range map[string]struct {
		value         any
		encoder       Serializer[any]
		data          string
		serialization string
		encoding      string
	}{
		"BytesAsTheyAre":              {[]byte("raw"), newJSONSerializer[any](), "raw", "bytes", "raw"},
		"BytesAsTheyAreWhenPortable":  {[]byte("raw"), newPortableSerializer[any](), "raw", "bytes", "raw"},
		"TheDefaultJSONWithoutBase64": {report{"r", []int{1}}, newJSONSerializer[any](), `{"name":"r","rows":[1]}`, "DBOS_JSON", "raw"},
		"NilAsJSONNull":               {nil, newJSONSerializer[any](), "null", "DBOS_JSON", "raw"},
		"PortableJSON":                {report{"r", []int{1}}, newPortableSerializer[any](), `{"name":"r","rows":[1]}`, "portable_json", "utf8"},
		"PortableNil":                 {nil, newPortableSerializer[any](), "null", "portable_json", "utf8"},
		"ANamedByteSliceIsSerialized": {namedBytes("ab"), newJSONSerializer[any](), `"YWI="`, "DBOS_JSON", "raw"},
	} {
		t.Run(name, func(t *testing.T) {
			data, serialization, encoding, err := encodeExternalObject(c.encoder, c.value)
			require.NoError(t, err)
			assert.Equal(t, c.data, string(data))
			assert.Equal(t, c.serialization, serialization)
			assert.Equal(t, c.encoding, encoding)
		})
	}

	t.Run("EachFormatRoundTrips", func(t *testing.T) {
		value := report{"r", []int{1, 2}}
		gob.Register(report{})
		custom := NewGobSerializer()
		for _, encoder := range []Serializer[any]{newJSONSerializer[any](), newPortableSerializer[any](), custom} {
			data, serialization, encoding, err := encodeExternalObject(encoder, value)
			require.NoError(t, err)
			got, err := decodeExternalObject[report](&externalObjectValue{data, serialization, encoding}, custom)
			require.NoError(t, err, serialization)
			assert.Equal(t, value, got, serialization)
			nilData, nilSerialization, nilEncoding, err := encodeExternalObject(encoder, nil)
			require.NoError(t, err)
			gotNil, err := decodeExternalObject[*report](&externalObjectValue{nilData, nilSerialization, nilEncoding}, custom)
			require.NoError(t, err, serialization)
			assert.Nil(t, gotNil, serialization)
		}
	})

	t.Run("AFailedDecodeNamesTheType", func(t *testing.T) {
		for _, value := range []*externalObjectValue{{[]byte(`"text"`), "DBOS_JSON", "raw"}, {[]byte(`"text"`), "portable_json", "utf8"}} {
			_, err := decodeExternalObject[int](value, nil)
			assert.ErrorContains(t, err, "decoding external object to type int", value.serialization)
		}
	})

	t.Run("BytesLoadAsBytesOnly", func(t *testing.T) {
		got, err := decodeExternalObject[[]byte](&externalObjectValue{[]byte("raw"), "bytes", "raw"}, nil)
		require.NoError(t, err)
		assert.Equal(t, []byte("raw"), got)
		_, err = decodeExternalObject[string](&externalObjectValue{[]byte("raw"), "bytes", "raw"}, nil)
		assert.ErrorContains(t, err, "do not load as string")
	})

	t.Run("OnlyKnownEncodingsLoad", func(t *testing.T) {
		check := checkExternalObjectDecodable(nil)
		assert.NoError(t, check("bytes", "raw"))
		assert.NoError(t, check("DBOS_JSON", "raw"))
		assert.NoError(t, check("portable_json", "utf8"))
		assert.NoError(t, check("DBOS_JSON", "utf8"))
		assert.ErrorContains(t, check("py_pickle", "raw"), "Unsupported external object encoding raw (serialization py_pickle)")
		assert.ErrorContains(t, check("bytes", "utf8"), "Unsupported external object serialization bytes")
		assert.ErrorContains(t, check("js_superjson", "utf8"), "Unsupported external object serialization js_superjson")
		assert.ErrorContains(t, check("portable_json", "base64"), "Unsupported external object encoding base64")
		_, err := decodeExternalObject[string](&externalObjectValue{[]byte("x"), "py_pickle", "raw"}, nil)
		assert.ErrorContains(t, err, "Unsupported external object encoding raw (serialization py_pickle)")
	})
}

func TestExternalObjectCalls(t *testing.T) {
	storage := &fakeExternalStorage{}
	registerExternalStorage(t, func(Context, ExternalStorageOptions) (ExternalStorage, error) { return storage, nil })
	conductor := newEntitlementsStandIn(t)
	config := externalStorageConfig(t, conductor)
	ctx, err := NewContext(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(ctx, 10*time.Second) })

	var stepRef ExternalObjectRef
	workflow := func(ctx Context, key string) (ExternalObjectRef, error) {
		ref, err := StoreExternalObject(ctx, map[string]int{"a": 1}, WithExternalObjectKey(key))
		if err != nil {
			return ExternalObjectRef{}, err
		}
		if _, err := LoadExternalObject[map[string]int](ctx, ref); err == nil {
			return ExternalObjectRef{}, errors.New("loaded in the workflow body")
		} else if !strings.Contains(err.Error(), "may not be called from a workflow") {
			return ExternalObjectRef{}, err
		}
		stepRef, err = RunAsStep(ctx, func(stepCtx context.Context) (ExternalObjectRef, error) {
			if _, err := LoadExternalObject[map[string]int](stepCtx.(Context), ref); err != nil {
				return ExternalObjectRef{}, err
			}
			return StoreExternalObject(stepCtx.(Context), []byte("in a step"), WithExternalObjectKey(key+"-step"), WithStoreCache(false))
		}, WithStepName("storing"))
		return ref, err
	}
	RegisterWorkflow(ctx, workflow)
	portableWorkflow := func(ctx Context, key string) (ExternalObjectRef, error) {
		return RunAsStep(ctx, func(stepCtx context.Context) (ExternalObjectRef, error) {
			return StoreExternalObject(stepCtx.(Context), map[string]int{"a": 1}, WithExternalObjectKey(key))
		})
	}
	RegisterWorkflow(ctx, portableWorkflow, WithWorkflowPortable())
	emptyOwner := func(ctx Context, _ string) (ExternalObjectRef, error) {
		return StoreExternalObject(ctx, "value", WithExternalObjectOwner(""))
	}
	RegisterWorkflow(ctx, emptyOwner)
	require.NoError(t, ctx.Launch())

	t.Run("AWorkflowStoresAsAStepAndLoadsInSteps", func(t *testing.T) {
		handle, err := RunWorkflow(ctx, workflow, "k", WithWorkflowID("wf-store"))
		require.NoError(t, err)
		ref, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "wf-store/k", ref.Key)
		assert.Equal(t, "DBOS_JSON", ref.Serialization)
		assert.Equal(t, "raw", ref.Encoding)
		steps, err := GetWorkflowSteps(ctx, "wf-store")
		require.NoError(t, err)
		assert.Equal(t, []string{storeExternalObjectStep, "storing"}, stepNames(steps))

		storage.mu.Lock()
		stored := append([]ExternalObjectStoreInput(nil), storage.stored...)
		storage.mu.Unlock()
		require.Len(t, stored, 2)
		assert.Equal(t, `{"a":1}`, string(stored[0].Data))
		assert.Equal(t, ExternalObjectStoreInput{
			Data: stored[0].Data, Serialization: "DBOS_JSON", Encoding: "raw", OwnerWorkflowID: "wf-store", Key: "k", HasKey: true,
			Cache: true, CallerWorkflowID: "wf-store", CallerOwnerXID: stored[0].CallerOwnerXID,
		}, stored[0])
		assert.NotEmpty(t, stored[0].CallerOwnerXID)
		// From a step, the caller is the step's workflow, which owns the object.
		assert.Equal(t, "wf-store", stored[1].OwnerWorkflowID)
		assert.Equal(t, "wf-store", stored[1].CallerWorkflowID)
		assert.Equal(t, "bytes", stored[1].Serialization)
		assert.False(t, stored[1].Cache)
		assert.Equal(t, "wf-store/k-step", stepRef.Key)

		// The checkpointed ref, a step output, reads back through the workflow's handle.
		got, err := LoadExternalObject[map[string]int](ctx, ref)
		require.NoError(t, err)
		assert.Equal(t, map[string]int{"a": 1}, got)
	})

	t.Run("APortableWorkflowStoresPortableJSONFromItsSteps", func(t *testing.T) {
		handle, err := RunWorkflow(ctx, portableWorkflow, "p")
		require.NoError(t, err)
		ref, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "portable_json", ref.Serialization)
		assert.Equal(t, "utf8", ref.Encoding)
	})

	t.Run("OutsideAWorkflowTheOwnerIsRequired", func(t *testing.T) {
		_, err := StoreExternalObject(ctx, "value")
		require.ErrorIs(t, err, ErrInvalidOption)
		assert.Contains(t, err.Error(), "requires an owner")
		ref, err := StoreExternalObject(ctx, []int{1, 2}, WithExternalObjectOwner("not-started-yet"), WithExternalObjectKey("k"), WithPortableExternalObject())
		require.NoError(t, err)
		assert.Equal(t, "portable_json", ref.Serialization)
		got, err := LoadExternalObject[[]int](ctx, ref)
		require.NoError(t, err)
		assert.Equal(t, []int{1, 2}, got)
	})

	t.Run("AnOptionGivenEmptyIsRefused", func(t *testing.T) {
		storage.mu.Lock()
		before := len(storage.stored)
		storage.mu.Unlock()
		// In a workflow, an empty owner is not the calling workflow.
		handle, err := RunWorkflow(ctx, emptyOwner, "")
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.ErrorIs(t, err, ErrInvalidOption)
		assert.ErrorContains(t, err, "invalid external object owner: a workflow ID must be a non-empty string")
		_, err = StoreExternalObject(ctx, "value", WithExternalObjectOwner("owner"), WithExternalStoreID(""))
		require.ErrorIs(t, err, ErrInvalidOption)
		assert.ErrorContains(t, err, "invalid store ID: a store ID must be a non-empty string")
		_, err = StoreExternalObject(ctx, "value", WithExternalObjectOwner("owner"), WithExternalObjectShardKey(""))
		require.ErrorIs(t, err, ErrInvalidOption)
		assert.ErrorContains(t, err, "invalid shard key: a shard key must be a non-empty string")
		storage.mu.Lock()
		defer storage.mu.Unlock()
		assert.Len(t, storage.stored, before)
	})

	t.Run("ADirectLoadChecksTheFormats", func(t *testing.T) {
		pickled, err := StoreExternalObject(ctx, []byte("pickle"), WithExternalObjectOwner("owner"), WithExternalObjectKey("pickled"))
		require.NoError(t, err)
		pickled.Serialization = "py_pickle"
		_, err = ctx.LoadExternalObject(ctx, pickled)
		assert.ErrorContains(t, err, "Unsupported external object encoding raw (serialization py_pickle)")
		value, err := ctx.LoadExternalObject(ctx, ExternalObjectRef{Key: "owner/pickled", Serialization: "bytes", Encoding: "raw"})
		require.NoError(t, err)
		assert.Equal(t, []byte("pickle"), value.(*externalObjectValue).data)
	})

	t.Run("AClientRequiresAnOwnerAndCachesNothing", func(t *testing.T) {
		client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: config.DatabaseURL, ExternalStores: config.ExternalStores})
		require.NoError(t, err)
		t.Cleanup(func() { Shutdown(client, 10*time.Second) })
		_, err = StoreExternalObject(client, "value")
		require.ErrorIs(t, err, ErrInvalidOption)
		assert.Contains(t, err.Error(), "DBOSClient.StoreExternalObject requires an owner")
		ref, err := StoreExternalObject(client, "value", WithExternalObjectOwner("owner"), WithExternalObjectKey("client"))
		require.NoError(t, err)
		storage.mu.Lock()
		last := storage.stored[len(storage.stored)-1]
		storage.mu.Unlock()
		assert.Empty(t, last.CallerWorkflowID)
		assert.Empty(t, last.CallerOwnerXID)
		got, err := LoadExternalObject[string](client, ref)
		require.NoError(t, err)
		assert.Equal(t, "value", got)
	})
}
