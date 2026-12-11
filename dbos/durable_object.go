package dbos

import (
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
)

// DurableObject is embedded in an application's durable object type, and carries the
// object's name and ID. Get an object with Ref: a value built by hand has no name or ID,
// and every call that takes an object refuses it. An object encoded as a value (a
// workflow's input or output, a step's output) does not come back as a live object:
// pass its ID and call Ref.
type DurableObject struct {
	objectName string
	objectID   string
}

// ObjectName returns the name the object's type was registered under.
func (o *DurableObject) ObjectName() string { return o.objectName }

// ObjectID returns the object's ID.
func (o *DurableObject) ObjectID() string { return o.objectID }

func (o *DurableObject) durableObject() *DurableObject { return o }

// durableObjectRef is a pointer to a type that embeds DurableObject.
type durableObjectRef interface {
	durableObject() *DurableObject
}

type durableObjectType struct {
	name  string
	typ   reflect.Type // *T
	build func(objectID string) (durableObjectRef, error)
}

type objectMethodKey struct {
	objectName   string
	workflowName string
}

type durableObjectRegistry struct {
	mu      sync.RWMutex
	byName  map[string]*durableObjectType
	byType  map[reflect.Type]*durableObjectType
	methods map[objectMethodKey]string // Object name and recorded workflow name -> the method's FQN
	aliases map[string]string          // A method value's function name -> the method expression's FQN
}

func newDurableObjectRegistry() *durableObjectRegistry {
	return &durableObjectRegistry{
		byName:  make(map[string]*durableObjectType),
		byType:  make(map[reflect.Type]*durableObjectType),
		methods: make(map[objectMethodKey]string),
		aliases: make(map[string]string),
	}
}

func (r *durableObjectRegistry) clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.byName)
	clear(r.byType)
	clear(r.methods)
	clear(r.aliases)
}

func (r *durableObjectRegistry) empty() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.byName) == 0
}

func (r *durableObjectRegistry) add(objectType *durableObjectType) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.byType[objectType.typ]; ok {
		return models.NewConflictingRegistrationError(fmt.Sprintf("%s (as durable object %s)", objectType.typ.Elem(), existing.name))
	}
	if _, ok := r.byName[objectType.name]; ok {
		return models.NewConflictingRegistrationError(objectType.name)
	}
	r.byName[objectType.name] = objectType
	r.byType[objectType.typ] = objectType
	return nil
}

func (r *durableObjectRegistry) ofType(typ reflect.Type) (*durableObjectType, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	objectType, ok := r.byType[typ]
	return objectType, ok
}

// RegisterDurableObject registers the durable object type T under name, before Launch.
// T embeds DurableObject. Ref builds each object of T and then calls init, which may be
// nil, to set its dependencies; an error from init is Ref's error. Register the type's
// workflow methods with RegisterObjectWorkflow after it. Panics if name is empty or taken,
// if T is already registered, is generic, embeds *DurableObject in place of DurableObject,
// or is a ConfiguredInstance, or after Launch. Launch refuses a registered durable object type on
// a sharded system database.
//
// Example:
//
//	type Agent struct {
//	    dbos.DurableObject
//	    llm *llm.Client
//	}
//
//	dbos.RegisterDurableObject(ctx, "Agent", func(a *Agent) error { a.llm = sharedLLM; return nil })
func RegisterDurableObject[T any, PT interface {
	*T
	durableObjectRef
}](ctx Context, name string, init func(*T) error) {
	if ctx == nil {
		panic("ctx cannot be nil")
	}
	c, ok := ctx.(*dbosContext)
	if !ok {
		return
	}
	if c.launched.Load() {
		panic("Cannot register a durable object after DBOS has launched")
	}
	if name == "" {
		panic("a durable object name must be a non-empty string")
	}
	typ := reflect.TypeFor[*T]()
	if strings.Contains(typ.Elem().Name(), "[") {
		panic(fmt.Sprintf("durable object %s: %s is a generic type, which cannot be a durable object", name, typ.Elem()))
	}
	if PT(new(T)).durableObject() == nil {
		panic(fmt.Sprintf("durable object %s: %s must embed dbos.DurableObject", name, typ.Elem()))
	}
	if _, ok := any(new(T)).(ConfiguredInstance); ok {
		panic(fmt.Sprintf("durable object %s: %s cannot also be a configured instance", name, typ.Elem()))
	}
	build := func(objectID string) (durableObjectRef, error) {
		object := new(T)
		base := PT(object).durableObject()
		base.objectName, base.objectID = name, objectID
		if init != nil {
			if err := init(object); err != nil {
				return nil, err
			}
		}
		return PT(object), nil
	}
	if err := c.durableObjects.add(&durableObjectType{name: name, typ: typ, build: build}); err != nil {
		panic(err)
	}
}

// Ref returns the object of the durable object type T with the given ID. It reads no
// database: it builds a new *T, sets its name and ID, and calls the type's init function,
// every time. Refuses an unregistered type and an empty ID, and returns init's error. Two
// calls return distinct pointers. An object encoded as a value does not come back as a
// live object: pass its ID and call Ref.
//
// Example:
//
//	agent, err := dbos.Ref[Agent](ctx, "user-42")
func Ref[T any](ctx Context, objectID string) (*T, error) {
	if ctx == nil {
		return nil, errors.New("ctx cannot be nil")
	}
	object, err := ctx.Ref(ctx, reflect.TypeFor[*T](), objectID)
	if err != nil {
		return nil, err
	}
	typed, ok := object.(*T)
	if !ok {
		return nil, fmt.Errorf("durable object is %T, expected *%s", object, reflect.TypeFor[T]())
	}
	return typed, nil
}

func (c *dbosContext) Ref(_ Context, objectType reflect.Type, objectID string) (any, error) {
	registered, ok := c.durableObjects.ofType(objectType)
	if !ok {
		return nil, models.NewInvalidOptionError(fmt.Sprintf("%v is not a registered durable object type: register it with RegisterDurableObject", objectType))
	}
	if objectID == "" {
		return nil, models.NewInvalidOptionError("a durable object ID must be a non-empty string")
	}
	return registered.build(objectID)
}
