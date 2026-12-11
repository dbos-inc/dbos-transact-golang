package dbos

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
)

type setObjectStateOptions struct {
	usePortableSerializer bool
}

// SetObjectStateOption is a functional option for SetObjectState and SetObjectStates.
type SetObjectStateOption func(*setObjectStateOptions)

// WithPortableSetObjectState stores the values in the portable JSON format, which
// applications in other languages can read. Without it, a value is stored in portable JSON
// when the object's type is registered with WithDurableObjectPortable, else with the
// context's serializer, the configured one or JSON, whatever the format of the calling
// workflow.
func WithPortableSetObjectState() SetObjectStateOption {
	return func(opts *setObjectStateOptions) {
		opts.usePortableSerializer = true
	}
}

// checkObjectState returns the object's identity, refusing an object Ref did not build, an empty key, and a context not launched.
func (c *dbosContext) checkObjectState(object any, keys ...string) (models.EnqueueObject, error) {
	if !c.launched.Load() {
		return models.EnqueueObject{}, models.NewInitializationError("DBOS must be launched before using durable object state; call Launch first")
	}
	if object == nil {
		return models.EnqueueObject{}, models.NewInvalidOptionError("the durable object is nil: get it with Ref")
	}
	ref, ok := object.(durableObjectRef)
	if !ok {
		return models.EnqueueObject{}, models.NewInvalidOptionError(fmt.Sprintf("%T is not a durable object: get it with Ref", object))
	}
	identity, err := identityOf(ref)
	if err != nil {
		return models.EnqueueObject{}, err
	}
	for _, key := range keys {
		if key == "" {
			return models.EnqueueObject{}, models.NewInvalidOptionError("a durable object state key must be a non-empty string")
		}
	}
	return identity, nil
}

// readObjectState reads keys of an object, in a workflow as the step stepName, which records the stored values.
func (c *dbosContext) readObjectState(stepName string, identity models.EnqueueObject, keys []string) (map[string]sysdb.ObjectStateValue, error) {
	input := sysdb.GetObjectStateDBInput{ObjectName: identity.Name, ObjectID: identity.ID, Keys: keys}
	if wfState, ok := c.Value(workflowStateKey).(*workflowState); ok && wfState != nil && !wfState.isWithinStep {
		return runAsTxn(c, func(ctx context.Context, tx Tx) (map[string]sysdb.ObjectStateValue, error) {
			input.Tx = tx
			return c.systemDB.GetObjectState(ctx, input)
		}, WithStepName(stepName))
	}
	return sysdb.RetryWithResult(c, func() (map[string]sysdb.ObjectStateValue, error) {
		return c.systemDB.GetObjectState(WithoutCancel(c), input)
	}, sysdb.WithRetrierLogger(c.logger))
}

// writeObjectState applies a write, in a workflow as the step stepName, and from a step while its workflow owns it.
func (c *dbosContext) writeObjectState(stepName string, input sysdb.WriteObjectStateDBInput) error {
	wfState, ok := c.Value(workflowStateKey).(*workflowState)
	if ok && wfState != nil && !wfState.isWithinStep {
		_, err := c.runAsTxn(c, func(ctx context.Context, tx Tx) (any, error) {
			input.Tx = tx
			return nil, c.systemDB.WriteObjectState(ctx, input)
		}, WithStepName(stepName))
		return err
	}
	if ok && wfState != nil {
		input.OwnerWorkflowID = wfState.workflowID
		input.OwnerXID = wfState.ownerXID
	}
	return sysdb.Retry(c, func() error {
		return c.systemDB.WriteObjectState(WithoutCancel(c), input)
	}, sysdb.WithRetrierLogger(c.logger), sysdb.WithRetryCondition(c.systemDB.Dialect().IsRetryableTransaction))
}

// encodeObjectState encodes values in portable JSON when the write or the object's type asks for it, else with the context's serializer.
func (c *dbosContext) encodeObjectState(identity models.EnqueueObject, values map[string]any, opts []SetObjectStateOption) (map[string]sysdb.ObjectStateValue, error) {
	options := &setObjectStateOptions{}
	for _, opt := range opts {
		opt(options)
	}
	ser := nativeEncoder(c)
	if objectType, ok := c.durableObjects.named(identity.Name); options.usePortableSerializer || (ok && objectType.portable) {
		ser = newPortableSerializer[any]()
	}
	encoded := make(map[string]sysdb.ObjectStateValue, len(values))
	for key, value := range values {
		data, err := ser.Encode(value)
		if err != nil {
			return nil, fmt.Errorf("failed to serialize durable object state %q: %w", key, err)
		}
		if data == nil {
			return nil, fmt.Errorf("failed to serialize durable object state %q: serializer %s returned nil", key, ser.Name())
		}
		encoded[key] = sysdb.ObjectStateValue{Value: *data, Serialization: ser.Name()}
	}
	return encoded, nil
}

func (c *dbosContext) GetObjectState(_ Context, object any, key string) (any, bool, error) {
	identity, err := c.checkObjectState(object, key)
	if err != nil {
		return nil, false, err
	}
	values, err := c.readObjectState("DBOS.objectState.get", identity, []string{key})
	if err != nil {
		return nil, false, err
	}
	value, found := values[key]
	if !found {
		return nil, false, nil
	}
	return value, true, nil
}

func (c *dbosContext) GetObjectStates(_ Context, object any, keys []string) (map[string]any, error) {
	identity, err := c.checkObjectState(object, keys...)
	if err != nil {
		return nil, err
	}
	values, err := c.readObjectState("DBOS.objectState.getMany", identity, keys)
	if err != nil {
		return nil, err
	}
	result := make(map[string]any, len(values))
	for key, value := range values {
		result[key] = value
	}
	return result, nil
}

func (c *dbosContext) ObjectStateKeys(_ Context, object any) ([]string, error) {
	identity, err := c.checkObjectState(object)
	if err != nil {
		return nil, err
	}
	input := sysdb.GetObjectStateKeysDBInput{ObjectName: identity.Name, ObjectID: identity.ID}
	if wfState, ok := c.Value(workflowStateKey).(*workflowState); ok && wfState != nil && !wfState.isWithinStep {
		return runAsTxn(c, func(ctx context.Context, tx Tx) ([]string, error) {
			input.Tx = tx
			return c.systemDB.GetObjectStateKeys(ctx, input)
		}, WithStepName("DBOS.objectState.keys"))
	}
	return sysdb.RetryWithResult(c, func() ([]string, error) {
		return c.systemDB.GetObjectStateKeys(WithoutCancel(c), input)
	}, sysdb.WithRetrierLogger(c.logger))
}

func (c *dbosContext) SetObjectState(_ Context, object any, key string, value any, opts ...SetObjectStateOption) error {
	identity, err := c.checkObjectState(object, key)
	if err != nil {
		return err
	}
	encoded, err := c.encodeObjectState(identity, map[string]any{key: value}, opts)
	if err != nil {
		return err
	}
	return c.writeObjectState("DBOS.objectState.set", sysdb.WriteObjectStateDBInput{ObjectName: identity.Name, ObjectID: identity.ID, Values: encoded})
}

func (c *dbosContext) SetObjectStates(_ Context, object any, values map[string]any, opts ...SetObjectStateOption) error {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	identity, err := c.checkObjectState(object, keys...)
	if err != nil {
		return err
	}
	encoded, err := c.encodeObjectState(identity, values, opts)
	if err != nil {
		return err
	}
	return c.writeObjectState("DBOS.objectState.setMany", sysdb.WriteObjectStateDBInput{ObjectName: identity.Name, ObjectID: identity.ID, Values: encoded})
}

func (c *dbosContext) ClearObjectState(_ Context, object any, key string) error {
	identity, err := c.checkObjectState(object, key)
	if err != nil {
		return err
	}
	return c.writeObjectState("DBOS.objectState.clear", sysdb.WriteObjectStateDBInput{ObjectName: identity.Name, ObjectID: identity.ID, ClearKeys: []string{key}})
}

func (c *dbosContext) ClearAllObjectState(_ Context, object any) error {
	identity, err := c.checkObjectState(object)
	if err != nil {
		return err
	}
	return c.writeObjectState("DBOS.objectState.clearAll", sysdb.WriteObjectStateDBInput{ObjectName: identity.Name, ObjectID: identity.ID, ClearAll: true})
}

// decodeObjectState decodes a stored value into T by its format; with bestEffort and T any, as listings decode.
func decodeObjectState[T any](ctx Context, object durableObjectRef, key string, stored any, bestEffort bool) (T, error) {
	if stored == nil {
		return *new(T), nil
	}
	value, ok := stored.(sysdb.ObjectStateValue)
	if !ok {
		// A mocked Context returns typed values.
		typed, ok := stored.(T)
		if !ok {
			return *new(T), fmt.Errorf("durable object state value is %T, expected %T", stored, *new(T))
		}
		return typed, nil
	}
	if bestEffort && reflect.TypeFor[T]() == reflect.TypeFor[any]() {
		decoded, err := decodeListingValue(&value.Value, value.Serialization, getCustomSerializerFromCtx(ctx))
		if dc, ok := ctx.(*dbosContext); ok && err != nil {
			base := object.durableObject()
			dc.logger.Warn("failed to decode durable object state, returning raw value",
				"object_name", base.ObjectName(), "object_id", base.ObjectID(), "key", key, "error", err)
		}
		typed, _ := decoded.(T)
		return typed, nil
	}
	decoder, err := resolveDecoder[T](value.Serialization, getCustomSerializerFromCtx(ctx))
	if err != nil {
		return *new(T), err
	}
	typed, err := decoder.Decode(&value.Value)
	if err != nil {
		return *new(T), fmt.Errorf("decoding durable object state to type %T: %w", *new(T), err)
	}
	return typed, nil
}

// GetObjectState returns the value stored under key in the state of object, an object Ref
// returned, decoded into T by the format it was stored in, and whether the key is set. An
// unset key returns the zero value of T and false. In a workflow, the read is a step named
// DBOS.objectState.get that records the stored value, so a replay returns it; elsewhere it
// is a plain read. Refuses an empty key, an object Ref did not build, and a context not
// launched.
//
// Example:
//
//	count, found, err := dbos.GetObjectState[int](ctx, counter, "count")
func GetObjectState[T any](ctx Context, object durableObjectRef, key string) (T, bool, error) {
	if ctx == nil {
		return *new(T), false, errors.New("ctx cannot be nil")
	}
	stored, found, err := ctx.GetObjectState(ctx, object, key)
	if err != nil || !found {
		return *new(T), false, err
	}
	value, err := decodeObjectState[T](ctx, object, key, stored, false)
	if err != nil {
		return *new(T), false, err
	}
	return value, true, nil
}

// GetObjectStates returns the values stored under keys in the state of object, read in one
// statement and decoded into T; unset keys are left out. With T any, each value is decoded
// as the listed workflows' inputs and outputs are, by the format it was stored in: portable
// JSON into its generic value, the configured serializer's with it, and JSON into its raw
// JSON text. In a workflow, the read is a step named DBOS.objectState.getMany that records
// the stored values; elsewhere it is a plain read. Refuses an empty key, an object Ref did
// not build, and a context not launched.
//
// Example:
//
//	values, err := dbos.GetObjectStates[string](ctx, agent, []string{"name", "topic"})
func GetObjectStates[T any](ctx Context, object durableObjectRef, keys []string) (map[string]T, error) {
	if ctx == nil {
		return nil, errors.New("ctx cannot be nil")
	}
	stored, err := ctx.GetObjectStates(ctx, object, keys)
	if err != nil {
		return nil, err
	}
	values := make(map[string]T, len(stored))
	for key, value := range stored {
		if values[key], err = decodeObjectState[T](ctx, object, key, value, true); err != nil {
			return nil, fmt.Errorf("durable object state %q: %w", key, err)
		}
	}
	return values, nil
}

// SetObjectState stores value under key in the state of object, an object Ref returned,
// replacing any value stored there. The value is stored with the context's serializer, the
// configured one or JSON, whatever the format of the calling workflow; with
// WithPortableSetObjectState, or on an object whose type is registered with
// WithDurableObjectPortable, in portable JSON. In a workflow, the write is a step named
// DBOS.objectState.set that commits with its record, so a replay skips it; from a step, the
// write commits only while the step's workflow still owns it; elsewhere it is a plain
// write. Refuses an empty key, an object Ref did not build, and a context not launched.
//
// Example:
//
//	err := dbos.SetObjectState(ctx, counter, "count", 42)
func SetObjectState[T any](ctx Context, object durableObjectRef, key string, value T, opts ...SetObjectStateOption) error {
	if ctx == nil {
		return errors.New("ctx cannot be nil")
	}
	return ctx.SetObjectState(ctx, object, key, value, opts...)
}

// SetObjectStates stores every value in the state of object in one transaction, so a
// reader sees all of them or none. It stores each value as SetObjectState does. In a
// workflow, the write is a step named DBOS.objectState.setMany. Refuses an empty key, an
// object Ref did not build, and a context not launched.
//
// Example:
//
//	err := dbos.SetObjectStates(ctx, agent, map[string]string{"name": "Ada", "topic": "math"})
func SetObjectStates[T any](ctx Context, object durableObjectRef, values map[string]T, opts ...SetObjectStateOption) error {
	if ctx == nil {
		return errors.New("ctx cannot be nil")
	}
	untyped := make(map[string]any, len(values))
	for key, value := range values {
		untyped[key] = value
	}
	return ctx.SetObjectStates(ctx, object, untyped, opts...)
}

// ClearObjectState removes the value stored under key in the state of object, if any. In a
// workflow, the write is a step named DBOS.objectState.clear; from a step, it commits only
// while the step's workflow still owns it. Refuses an empty key, an object Ref did not
// build, and a context not launched.
//
// Example:
//
//	err := dbos.ClearObjectState(ctx, agent, "topic")
func ClearObjectState(ctx Context, object durableObjectRef, key string) error {
	if ctx == nil {
		return errors.New("ctx cannot be nil")
	}
	return ctx.ClearObjectState(ctx, object, key)
}

// ClearAllObjectState removes every value in the state of object. In a workflow, the write
// is a step named DBOS.objectState.clearAll; from a step, it commits only while the step's
// workflow still owns it. Refuses an object Ref did not build and a context not launched.
//
// Example:
//
//	err := dbos.ClearAllObjectState(ctx, agent)
func ClearAllObjectState(ctx Context, object durableObjectRef) error {
	if ctx == nil {
		return errors.New("ctx cannot be nil")
	}
	return ctx.ClearAllObjectState(ctx, object)
}

// ObjectStateKeys returns the keys set in the state of object, sorted by their bytes. In a
// workflow, the read is a step named DBOS.objectState.keys that records the keys; elsewhere
// it is a plain read. Refuses an object Ref did not build and a context not launched.
//
// Example:
//
//	keys, err := dbos.ObjectStateKeys(ctx, agent)
func ObjectStateKeys(ctx Context, object durableObjectRef) ([]string, error) {
	if ctx == nil {
		return nil, errors.New("ctx cannot be nil")
	}
	return ctx.ObjectStateKeys(ctx, object)
}
