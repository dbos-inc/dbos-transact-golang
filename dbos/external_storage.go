package dbos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
)

// ExternalObjectRef is a reference to a value stored with StoreExternalObject.
type ExternalObjectRef struct {
	Version       int    `json:"version"`
	Store         string `json:"store"`         // The store's ID
	Key           string `json:"key"`           // The object's key in the store
	Size          int64  `json:"size"`          // The stored bytes' length
	SHA256        string `json:"sha256"`        // The stored bytes' SHA-256, in lower-case hex
	Serialization string `json:"serialization"` // How the value was serialized: "bytes" for a []byte
	Encoding      string `json:"encoding"`      // How the serialized value was stored: "raw" or "utf8"
}

// ExternalStore is where external objects' bytes live; each call retries its own transient failures.
type ExternalStore interface {
	StoreID() string // Must not change while refs to the store exist
	Put(ctx context.Context, key string, data []byte) error
	Get(ctx context.Context, key string) ([]byte, error) // ErrExternalObjectNotFound when no object has the key
	Delete(ctx context.Context, keys []string) error     // Keys with no object are ignored
}

// ErrExternalObjectNotFound is what an ExternalStore's Get returns when no object has the key.
var ErrExternalObjectNotFound = errors.New("external object not found")

const (
	externalObjectRefVersion = 1
	storeExternalObjectStep  = "DBOS.storeExternalObject"

	ExternalObjectBytes = "bytes" // The serialization of a []byte, stored as it is
	ExternalObjectRaw   = "raw"   // The encoding of bytes stored as they are
	ExternalObjectUTF8  = "utf8"  // The encoding of serialized text stored as UTF-8
)

type storeExternalObjectOptions struct {
	owner    *string
	key      *string
	shardKey *string
	storeID  *string
	cache    bool
	portable bool
}

// StoreExternalObjectOption configures a StoreExternalObject call.
type StoreExternalObjectOption func(*storeExternalObjectOptions)

// WithExternalObjectOwner names the workflow the object is kept for; defaults to the calling workflow.
func WithExternalObjectOwner(workflowID string) StoreExternalObjectOption {
	return func(o *storeExternalObjectOptions) { o.owner = &workflowID }
}

// WithExternalObjectKey stores the object under key in its owner's namespace, so storing again overwrites it.
func WithExternalObjectKey(key string) StoreExternalObjectOption {
	return func(o *storeExternalObjectOptions) { o.key = &key }
}

// WithExternalObjectShardKey names the owner's shard key, on a sharded system database.
func WithExternalObjectShardKey(key string) StoreExternalObjectOption {
	return func(o *storeExternalObjectOptions) { o.shardKey = &key }
}

// WithExternalStoreID names the store to use; required when several stores are configured.
func WithExternalStoreID(storeID string) StoreExternalObjectOption {
	return func(o *storeExternalObjectOptions) { o.storeID = &storeID }
}

// WithStoreCache keeps the stored bytes in memory for the calling workflow while it runs here (default true).
func WithStoreCache(cache bool) StoreExternalObjectOption {
	return func(o *storeExternalObjectOptions) { o.cache = cache }
}

// WithPortableExternalObject serializes the value in the portable JSON format, readable by every DBOS SDK.
func WithPortableExternalObject() StoreExternalObjectOption {
	return func(o *storeExternalObjectOptions) { o.portable = true }
}

type loadExternalObjectOptions struct {
	cache  bool
	decode func(value *externalObjectValue, customSer Serializer[any]) error // LoadExternalObject[R]'s typed decode
}

// LoadExternalObjectOption configures a LoadExternalObject call.
type LoadExternalObjectOption func(*loadExternalObjectOptions)

// WithLoadCache keeps the downloaded bytes in memory for the calling workflow while it runs here (default true).
func WithLoadCache(cache bool) LoadExternalObjectOption {
	return func(o *loadExternalObjectOptions) { o.cache = cache }
}

// withExternalObjectDecode hands the method LoadExternalObject[R]'s typed decode.
func withExternalObjectDecode(decode func(value *externalObjectValue, customSer Serializer[any]) error) LoadExternalObjectOption {
	return func(o *loadExternalObjectOptions) { o.decode = decode }
}

// externalObjectValue is what LoadExternalObject returns: the verified bytes, decoded by LoadExternalObject[R].
type externalObjectValue struct {
	data          []byte
	serialization string
	encoding      string
}

func (c *dbosContext) StoreExternalObject(_ Client, value any, opts ...StoreExternalObjectOption) (ExternalObjectRef, error) {
	options := storeExternalObjectOptions{cache: true}
	for _, opt := range opts {
		opt(&options)
	}
	if host, client := c.boundWorkflow(); host != nil {
		return clientStep(host, "storeExternalObject", func() (ExternalObjectRef, error) {
			return client.StoreExternalObject(client, value, opts...)
		})
	}
	if c.conductorClient != nil {
		return ExternalObjectRef{}, conductorRefusal("StoreExternalObject")
	}
	if c.externalStorage == nil {
		return ExternalObjectRef{}, models.NewExternalStoreNotConfiguredError("", nil)
	}
	switch {
	case options.owner != nil && *options.owner == "":
		return ExternalObjectRef{}, models.NewInvalidOptionError("invalid external object owner: a workflow ID must be a non-empty string")
	case options.storeID != nil && *options.storeID == "":
		return ExternalObjectRef{}, models.NewInvalidOptionError("invalid store ID: a store ID must be a non-empty string")
	case options.shardKey != nil && *options.shardKey == "":
		return ExternalObjectRef{}, models.NewInvalidOptionError("invalid shard key: a shard key must be a non-empty string")
	}
	isClient := c.config != nil && c.config.isClient
	var wfState *workflowState
	if !isClient {
		wfState, _ = c.Value(workflowStateKey).(*workflowState)
	}
	var owner string
	switch {
	case options.owner != nil:
		owner = *options.owner
	case isClient:
		return ExternalObjectRef{}, models.NewInvalidOptionError("DBOSClient.StoreExternalObject requires an owner: pass WithExternalObjectOwner")
	case wfState == nil:
		return ExternalObjectRef{}, models.NewInvalidOptionError("StoreExternalObject called outside a workflow requires an owner: pass WithExternalObjectOwner")
	default:
		owner = wfState.workflowID
	}
	var shardKey string
	if options.shardKey != nil {
		shardKey = *options.shardKey
	}
	// Another key would hide the object from its owner, so retention would collect it while the owner lives.
	if wfState != nil && owner == wfState.workflowID && wfState.shardKey != "" && shardKey != "" && shardKey != wfState.shardKey {
		return ExternalObjectRef{}, models.NewInvalidOptionError(fmt.Sprintf(
			"StoreExternalObject's shard key %q differs from workflow %s's shard key %q", shardKey, owner, wfState.shardKey))
	}
	encoder := externalObjectEncoder(c, wfState, options.portable)
	input := ExternalObjectStoreInput{
		OwnerWorkflowID: owner,
		Cache:           options.cache,
	}
	if options.key != nil {
		input.Key, input.HasKey = *options.key, true
	}
	if options.storeID != nil {
		input.StoreID = *options.storeID
	}
	if wfState != nil {
		input.CallerWorkflowID = wfState.workflowID
		input.CallerOwnerXID = wfState.ownerXID
	}
	store := func(ctx context.Context) (ExternalObjectRef, error) {
		data, serialization, encoding, err := encodeExternalObject(encoder, value)
		if err != nil {
			return ExternalObjectRef{}, err
		}
		stored := input
		stored.Data, stored.Serialization, stored.Encoding = data, serialization, encoding
		return c.externalStorage.Store(sysdb.WithShardKey(ctx, owner, shardKey), stored)
	}
	if wfState != nil && !wfState.isWithinStep {
		return RunAsStep(c, store, WithStepName(storeExternalObjectStep))
	}
	return store(c)
}

func (c *dbosContext) LoadExternalObject(_ Client, ref ExternalObjectRef, opts ...LoadExternalObjectOption) (any, error) {
	options := loadExternalObjectOptions{cache: true}
	for _, opt := range opts {
		opt(&options)
	}
	if host, _ := c.boundWorkflow(); host != nil {
		return nil, refusedInWorkflowBody("loadExternalObject")
	}
	if c.conductorClient != nil {
		return nil, conductorRefusal("LoadExternalObject")
	}
	isClient := c.config != nil && c.config.isClient
	var wfState *workflowState
	if !isClient {
		wfState, _ = c.Value(workflowStateKey).(*workflowState)
	}
	// A load is I/O, so it belongs in a step's retries and checkpointed errors, not a workflow body.
	if wfState != nil && !wfState.isWithinStep {
		return nil, models.NewInvalidOptionError("LoadExternalObject may not be called from a workflow. Call it from a step and use the value there: " +
			"a step's return value is checkpointed, so return only a small result.")
	}
	if c.externalStorage == nil {
		return nil, models.NewExternalStoreNotConfiguredError("", nil)
	}
	decode := options.decode
	if decode == nil {
		// A direct call decodes nothing, so it only checks this process can read the formats.
		decode = func(value *externalObjectValue, customSer Serializer[any]) error {
			return checkExternalObjectDecodable(customSer)(value.serialization, value.encoding)
		}
	}
	input := ExternalObjectLoadInput{Ref: ref, Cache: options.cache, Decode: func(data []byte) error {
		return decode(&externalObjectValue{data: data, serialization: ref.Serialization, encoding: ref.Encoding}, c.serializer)
	}}
	if wfState != nil {
		input.CallerWorkflowID = wfState.workflowID
	}
	data, err := c.externalStorage.Load(c, input)
	if err != nil {
		return nil, err
	}
	return &externalObjectValue{data: data, serialization: ref.Serialization, encoding: ref.Encoding}, nil
}

// externalObjectEncoder is the serializer of an object stored from c: the calling workflow's format, as for a send.
func externalObjectEncoder(c *dbosContext, wfState *workflowState, portable bool) Serializer[any] {
	if portable {
		return newPortableSerializer[any]()
	}
	// A step's state does not carry its workflow's format.
	if wfState != nil && wfState.isWithinStep && wfState.workflowCtx != nil {
		if body, ok := wfState.workflowCtx.Value(workflowStateKey).(*workflowState); ok && body != nil && body.isPortableWorkflow {
			return newPortableSerializer[any]()
		}
	}
	return resolveEncoder(c)
}

// encodeExternalObject returns the bytes to store for value, and how to read them back.
func encodeExternalObject(encoder Serializer[any], value any) ([]byte, string, string, error) {
	// Exactly []byte: a named byte-slice type goes through the serializer, and loads as its own type.
	if data, ok := value.([]byte); ok {
		return data, ExternalObjectBytes, ExternalObjectRaw, nil
	}
	// The default serializer's JSON is stored as it is, without the base64 it stores in the system database.
	if js, ok := encoder.(*jsonSerializer[any]); ok && !js.portable {
		if isNilValue(value) {
			return []byte("null"), js.Name(), ExternalObjectRaw, nil
		}
		data, err := json.Marshal(value)
		if err != nil {
			return nil, "", "", fmt.Errorf("failed to serialize external object: %w", err)
		}
		return data, js.Name(), ExternalObjectRaw, nil
	}
	encoded, err := encoder.Encode(value)
	if err != nil {
		return nil, "", "", fmt.Errorf("failed to serialize external object: %w", err)
	}
	if encoded == nil {
		return nil, "", "", fmt.Errorf("serializer %s produced no output for an external object", encoder.Name())
	}
	return []byte(*encoded), encoder.Name(), ExternalObjectUTF8, nil
}

// checkExternalObjectDecodable errors unless an object stored with serialization and encoding can be decoded here.
func checkExternalObjectDecodable(customSer Serializer[any]) func(serialization, encoding string) error {
	return func(serialization, encoding string) error {
		switch {
		case encoding == ExternalObjectRaw && (serialization == ExternalObjectBytes || serialization == "DBOS_JSON"):
			return nil
		case encoding == ExternalObjectUTF8:
			if _, err := resolveDecoder[any](serialization, customSer); err != nil {
				return models.NewInvalidOptionError(fmt.Sprintf("Unsupported external object serialization %s: %v", serialization, err))
			}
			return nil
		}
		return models.NewInvalidOptionError(fmt.Sprintf(
			"Unsupported external object encoding %s (serialization %s); store the object as bytes or with portable serialization to read it from Go",
			encoding, serialization))
	}
}

// decodeExternalObject decodes verified bytes into R.
func decodeExternalObject[R any](value *externalObjectValue, customSer Serializer[any]) (R, error) {
	if err := checkExternalObjectDecodable(customSer)(value.serialization, value.encoding); err != nil {
		return *new(R), err
	}
	if value.encoding == ExternalObjectRaw && value.serialization == ExternalObjectBytes {
		typed, ok := any(value.data).(R)
		if !ok {
			return *new(R), fmt.Errorf("external object holds bytes, which do not load as %T", *new(R))
		}
		return typed, nil
	}
	text := string(value.data)
	if value.encoding == ExternalObjectRaw {
		// The default serializer's JSON, stored without its base64.
		typed, err := newPortableSerializer[R]().Decode(&text)
		if err != nil {
			return *new(R), fmt.Errorf("decoding external object to type %T: %w", *new(R), err)
		}
		return typed, nil
	}
	decoder, err := resolveDecoder[R](value.serialization, customSer)
	if err != nil {
		return *new(R), err
	}
	typed, err := decoder.Decode(&text)
	if err != nil {
		return *new(R), fmt.Errorf("decoding external object to type %T: %w", *new(R), err)
	}
	return typed, nil
}

// StoreExternalObject uploads value to an external store and returns a ref to it; a []byte is stored as it is.
func StoreExternalObject[P any](ctx Client, value P, opts ...StoreExternalObjectOption) (ExternalObjectRef, error) {
	if ctx == nil {
		return ExternalObjectRef{}, errors.New("ctx cannot be nil")
	}
	return ctx.StoreExternalObject(ctx, value, opts...)
}

// LoadExternalObject returns the value ref points to; call it from a step, not a workflow body.
func LoadExternalObject[R any](ctx Client, ref ExternalObjectRef, opts ...LoadExternalObjectOption) (R, error) {
	if ctx == nil {
		return *new(R), errors.New("ctx cannot be nil")
	}
	var typed R
	decoded := false
	decode := func(value *externalObjectValue, customSer Serializer[any]) error {
		v, err := decodeExternalObject[R](value, customSer)
		if err != nil {
			return err
		}
		typed, decoded = v, true
		return nil
	}
	value, err := ctx.LoadExternalObject(ctx, ref, append(opts[:len(opts):len(opts)], withExternalObjectDecode(decode))...)
	if err != nil {
		return *new(R), err
	}
	if decoded {
		return typed, nil
	}
	// A mock's value is returned as it is.
	mocked, ok := value.(R)
	if !ok && value != nil {
		return *new(R), models.NewWorkflowUnexpectedResultType("", fmt.Sprintf("%T", *new(R)), fmt.Sprintf("%T", value))
	}
	return mocked, nil
}

// checkExternalStores errors unless each configured store is set and has its own, non-empty ID.
func checkExternalStores(stores []ExternalStore) error {
	counts := make(map[string]int, len(stores))
	for i, store := range stores {
		if store == nil {
			return fmt.Errorf("externalStores[%d] is nil", i)
		}
		if store.StoreID() == "" {
			return fmt.Errorf("externalStores[%d] has an empty store ID", i)
		}
		counts[store.StoreID()]++
	}
	var repeated []string
	for id, n := range counts {
		if n > 1 {
			repeated = append(repeated, id)
		}
	}
	if len(repeated) > 0 {
		slices.Sort(repeated)
		return fmt.Errorf("Each external store needs its own store ID, but these repeat: %s", strings.Join(repeated, ", "))
	}
	return nil
}
