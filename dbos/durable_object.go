package dbos

import (
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"unicode/utf8"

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

// identityOf returns the name and ID of an object, refusing one Ref did not build.
func identityOf(object durableObjectRef) (models.EnqueueObject, error) {
	if v := reflect.ValueOf(object); object == nil || (v.Kind() == reflect.Pointer && v.IsNil()) {
		return models.EnqueueObject{}, models.NewInvalidOptionError("the durable object is nil: get it with Ref")
	}
	base := object.durableObject()
	if base == nil || base.objectName == "" || base.objectID == "" {
		return models.EnqueueObject{}, models.NewInvalidOptionError(fmt.Sprintf("the %T has no durable object name or ID: get it with Ref", object))
	}
	return models.EnqueueObject{Name: base.objectName, ID: base.objectID}, nil
}

type durableObjectType struct {
	name     string
	typ      reflect.Type // *T
	build    func(objectID string) (durableObjectRef, error)
	portable bool // WithDurableObjectPortable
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
}

func newDurableObjectRegistry() *durableObjectRegistry {
	return &durableObjectRegistry{
		byName:  make(map[string]*durableObjectType),
		byType:  make(map[reflect.Type]*durableObjectType),
		methods: make(map[objectMethodKey]string),
	}
}

func (r *durableObjectRegistry) clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.byName)
	clear(r.byType)
	clear(r.methods)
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

func (r *durableObjectRegistry) named(name string) (*durableObjectType, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	objectType, ok := r.byName[name]
	return objectType, ok
}

func (r *durableObjectRegistry) addMethod(objectType *durableObjectType, workflowName, fqn string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := objectMethodKey{objectName: objectType.name, workflowName: workflowName}
	if _, ok := r.methods[key]; ok {
		return models.NewConflictingRegistrationError(objectType.name + "/" + workflowName)
	}
	r.methods[key] = fqn
	return nil
}

func (r *durableObjectRegistry) method(objectName, workflowName string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	fqn, ok := r.methods[objectMethodKey{objectName: objectName, workflowName: workflowName}]
	return fqn, ok
}

// methodOf returns an object type that has a method recorded under workflowName.
func (r *durableObjectRegistry) methodOf(workflowName string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for key := range r.methods {
		if key.workflowName == workflowName {
			return key.objectName, true
		}
	}
	return "", false
}

// loadWorkflowEntry also finds a durable object's method by the name of its method value, which is the method's FQN followed by "-fm".
func (c *dbosContext) loadWorkflowEntry(fqn string) (WorkflowRegistryEntry, bool) {
	if entry, ok := c.workflowRegistry.Load(fqn); ok {
		return entry.(WorkflowRegistryEntry), true
	}
	if methodFQN, ok := strings.CutSuffix(fqn, "-fm"); ok {
		if entry, ok := c.workflowRegistry.Load(methodFQN); ok && entry.(WorkflowRegistryEntry).object != nil {
			return entry.(WorkflowRegistryEntry), true
		}
	}
	return WorkflowRegistryEntry{}, false
}

// objectWorkflowEntry returns the entry of a method registered on the object type objectName under workflowName.
func (c *dbosContext) objectWorkflowEntry(objectName, workflowName string) (WorkflowRegistryEntry, bool) {
	fqn, ok := c.durableObjects.method(objectName, workflowName)
	if !ok {
		return WorkflowRegistryEntry{}, false
	}
	entry, ok := c.workflowRegistry.Load(fqn)
	if !ok {
		return WorkflowRegistryEntry{}, false
	}
	return entry.(WorkflowRegistryEntry), true
}

// checkRunObject checks WithRunObject against the workflow's object type, and returns the object's identity.
func checkRunObject(objectType *durableObjectType, workflowName string, object durableObjectRef) (*models.EnqueueObject, error) {
	if objectType == nil {
		if object != nil {
			return nil, models.NewInvalidOptionError(fmt.Sprintf("WithRunObject: workflow %s is not a durable object's method", workflowName))
		}
		return nil, nil
	}
	if object == nil {
		return nil, models.NewInvalidOptionError(fmt.Sprintf("workflow %s is a method of durable object %s: name the object with WithRunObject", workflowName, objectType.name))
	}
	if reflect.TypeOf(object) != objectType.typ {
		return nil, models.NewInvalidOptionError(fmt.Sprintf("WithRunObject: workflow %s is a method of %s, not of %T", workflowName, objectType.typ, object))
	}
	identity, err := identityOf(object)
	if err != nil {
		return nil, err
	}
	return &identity, nil
}

// checkObjectMethod refuses, where this process registered the workflow, an object's method named without its object and an object whose type has no such method.
func (c *dbosContext) checkObjectMethod(option, workflowName, configName string, object *models.EnqueueObject) error {
	if object != nil {
		if _, ok := c.durableObjects.named(object.Name); ok {
			if _, ok := c.durableObjects.method(object.Name, workflowName); !ok {
				return models.NewInvalidOptionError(fmt.Sprintf("%s: workflow %s is not a method of durable object %s", option, workflowName, object.Name))
			}
		}
		return nil
	}
	lookupName := workflowName
	if configName != "" {
		lookupName = instanceQualifiedName(workflowName, configName)
	}
	if _, ok := c.workflowCustomNametoFQN.Load(lookupName); ok {
		return nil
	}
	if objectName, ok := c.durableObjects.methodOf(workflowName); ok {
		return models.NewInvalidOptionError(fmt.Sprintf("workflow %s is a method of durable object %s: name the object with %s", workflowName, objectName, option))
	}
	return nil
}

type durableObjectRegistrationOptions struct {
	portable bool
}

// DurableObjectRegistrationOption is a functional option for RegisterDurableObject.
type DurableObjectRegistrationOption func(*durableObjectRegistrationOptions)

// WithDurableObjectPortable registers the durable object type in the cross-language
// portable JSON format: its methods' starts by RunWorkflow and NewDebouncer's Debouncer, and its state writes.
func WithDurableObjectPortable() DurableObjectRegistrationOption {
	return func(p *durableObjectRegistrationOptions) {
		p.portable = true
	}
}

// RegisterDurableObject registers the durable object type T under name, before Launch.
// T embeds DurableObject. Ref builds each object of T and then calls init, which may be
// nil, to set its dependencies; an error from init is Ref's error. Register the type's
// workflow methods with RegisterObjectWorkflow after it. With WithDurableObjectPortable,
// RunWorkflow and NewDebouncer's Debouncer start the type's methods in portable JSON, and a state write
// of its objects is stored in it. Panics if name is empty or taken,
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
//	dbos.RegisterDurableObject[Order](ctx, "Order", nil, dbos.WithDurableObjectPortable())
func RegisterDurableObject[T any, PT interface {
	*T
	durableObjectRef
}](ctx Context, name string, init func(*T) error, opts ...DurableObjectRegistrationOption) {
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
	var options durableObjectRegistrationOptions
	for _, opt := range opts {
		opt(&options)
	}
	if err := c.durableObjects.add(&durableObjectType{name: name, typ: typ, build: build, portable: options.portable}); err != nil {
		panic(err)
	}
}

// RegisterObjectWorkflow registers a workflow method of a durable object type, given as
// its method expression, before Launch. Its type is registered with RegisterDurableObject
// first. The method is declared on T itself, with a pointer receiver: to share a method
// promoted from an embedded struct, forward to it from a method of T. A start runs the
// method on one object: pass the method value of that object and WithRunObject. The
// workflow is recorded under the method's name, or the one WithWorkflowName gives, with
// the object's name and ID. Panics if the type is not registered, if fn is not a method
// expression of *T, if the method has a value receiver or is promoted from an embedded
// struct, if the method is already registered, or after Launch.
//
// Example:
//
//	dbos.RegisterObjectWorkflow(ctx, (*Agent).OnMessage)
//	agent, err := dbos.Ref[Agent](ctx, "user-42")
//	handle, err := dbos.RunWorkflow(ctx, agent.OnMessage, "hello", dbos.WithRunObject(agent))
func RegisterObjectWorkflow[T any, P any, R any](ctx Context, fn func(*T, Context, P) (R, error), opts ...WorkflowRegistrationOption) {
	if ctx == nil {
		panic("ctx cannot be nil")
	}
	if fn == nil {
		panic("workflow function cannot be nil")
	}
	c, ok := ctx.(*dbosContext)
	if !ok {
		return
	}
	objectType, ok := c.durableObjects.ofType(reflect.TypeFor[*T]())
	if !ok {
		panic(fmt.Sprintf("%s is not a registered durable object type: call RegisterDurableObject before RegisterObjectWorkflow", reflect.TypeFor[T]()))
	}
	registrationParams := workflowRegistrationOptions{maxRetries: _DEFAULT_MAX_RECOVERY_ATTEMPTS}
	for _, opt := range opts {
		opt(&registrationParams)
	}
	if registrationParams.instance != nil {
		panic("WithInstance cannot be used to register a durable object's method")
	}
	pc := reflect.ValueOf(fn).Pointer()
	function := runtime.FuncForPC(pc)
	fqn := function.Name()
	token := ".(*" + reflect.TypeFor[T]().Name() + ")."
	if i := strings.LastIndex(fqn, token); i < 0 || strings.ContainsAny(fqn[i+len(token):], ".-") {
		panic(fmt.Sprintf("durable object %s: %s is not a method expression of *%s, such as (*%s).Method", objectType.name, fqn, reflect.TypeFor[T](), reflect.TypeFor[T]().Name()))
	}
	// The compiler generates the method expression of a value-receiver method and of a promoted one.
	if file, _ := function.FileLine(pc); file == "<autogenerated>" {
		panic(fmt.Sprintf("durable object %s: %s must be declared on %s with a pointer receiver: a value-receiver method and a method promoted from an embedded struct cannot be a durable object's workflow", objectType.name, fqn, reflect.TypeFor[T]()))
	}
	registerWorkflow(ctx, WorkflowRegistryEntry{
		FQN:         fqn,
		MaxRetries:  registrationParams.maxRetries,
		Name:        registrationParams.name,
		autoUpgrade: registrationParams.autoUpgrade,
		portable:    registrationParams.portable,
		object:      objectType,
		bindObject: func(object durableObjectRef) (typeErasedWorkflowFunc, WorkflowFunc) {
			receiver := any(object).(*T)
			return workflowFuncs(fqn, func(ctx Context, input P) (R, error) { return fn(receiver, ctx, input) })
		},
	})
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

// WithRunObject runs a durable object's workflow method on object, an object Ref returned,
// as RunWorkflow's start or a Debouncer's debounce. The workflow records the object's
// name and ID.
//
// Example:
//
//	handle, err := dbos.RunWorkflow(ctx, agent.OnMessage, "hello", dbos.WithRunObject(agent))
func WithRunObject(object durableObjectRef) WorkflowOption {
	return func(p *workflowOptions) {
		p.runObject = object
	}
}

// WithDebounceObject names the durable object a debounce runs the workflow method on, by
// its type's name and its ID, for a DebouncerClient, which has no object to pass.
//
// Example:
//
//	handle, err := debouncer.Debounce("key", time.Second, "hello", dbos.WithDebounceObject("Agent", "user-42"))
func WithDebounceObject(objectName, objectID string) WorkflowOption {
	return func(p *workflowOptions) {
		p.debounceObject = &models.EnqueueObject{Name: objectName, ID: objectID}
	}
}

// debounceDeduplicationID is the shared form: the workflow name, a dash, and the key when the partition key, the config
// name, and the object are unset; else the workflow name, a dash, and [queue_partition_key, config_name, object_name,
// object_id, key] in compact JSON, unset fields null.
func debounceDeduplicationID(workflowName, key, partitionKey, configName string, object *models.EnqueueObject) string {
	if partitionKey == "" && configName == "" && object == nil {
		return workflowName + "-" + key
	}
	field := func(s string) string {
		if s == "" {
			return "null"
		}
		return jsonString(s)
	}
	var objectName, objectID string
	if object != nil {
		objectName, objectID = object.Name, object.ID
	}
	return workflowName + "-[" + field(partitionKey) + "," + field(configName) + "," + field(objectName) + "," + field(objectID) + "," + jsonString(key) + "]"
}

// jsonString encodes s as JSON.stringify does: no HTML escapes, and U+2028 and U+2029 as they are.
// A byte that is not valid UTF-8 is kept as it is.
func jsonString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 {
				fmt.Fprintf(&b, `\u%04x`, r)
			} else if r == utf8.RuneError {
				_, size := utf8.DecodeRuneInString(s[i:])
				b.WriteString(s[i : i+size])
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}
