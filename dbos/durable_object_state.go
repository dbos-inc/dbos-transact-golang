package dbos

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
)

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
