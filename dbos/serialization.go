package dbos

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
)

const (
	// nilMarker is a special marker string used to represent nil values in the database.
	nilMarker = "__DBOS_NIL"

	// PortableSerializerName is the serialization format name for cross-language interop.
	PortableSerializerName = "portable_json"
)

// Serializer defines the interface for encoding and decoding workflow data for storage.
// The type parameter T determines what types the serializer handles.
// The built-in JSON serializer uses concrete types (Serializer[P]) for correct struct unmarshaling.
// Custom serializers implement Serializer[any] and must embed type info in payloads (e.g., using a type envelope)
//
// Every implementation must honor this contract:
//
//  1. Decode can be called with a nil *string, even though the serializer's own
//     Encode never produced one: some checkpoints record an error and never write
//     an output, so the stored value is SQL NULL. Decode must tolerate nil input
//     and choose its own nil semantics (typically returning the zero value of T).
//  2. Encode may be called with a nil or zero value, and the nil round-trip must
//     be lossless: Decode(Encode(nil-value)) must yield that nil value back.
//  3. Encode must not return a nil *string. To represent nil data, return a
//     pointer to a sentinel string of the serializer's choosing (e.g. the
//     built-in gob serializer stores "__DBOS_NIL"; the portable JSON serializer
//     stores "null"). The engine never interprets the sentinel: nil detection
//     always goes through the serializer that wrote the row, so no string is
//     reserved across formats.
type Serializer[T any] interface {
	// Name returns the name of the serialization format (e.g., "DBOS_JSON", "DBOS_GOB").
	Name() string
	// Encode serializes a value to a string representation for database storage.
	Encode(data T) (*string, error)
	// Decode deserializes a string from the database back into a value.
	Decode(data *string) (T, error)
}

type jsonSerializer[T any] struct {
	portable bool
}

func newJSONSerializer[T any]() Serializer[T] {
	return &jsonSerializer[T]{portable: false}
}

func newPortableSerializer[T any]() Serializer[T] {
	return &jsonSerializer[T]{portable: true}
}

func (j *jsonSerializer[T]) Name() string {
	if j.portable {
		return PortableSerializerName
	}
	return "DBOS_JSON"
}

func (j *jsonSerializer[T]) Encode(data T) (*string, error) {
	if isNilValue(data) {
		if j.portable {
			s := "null"
			return &s, nil
		}
		marker := string(nilMarker)
		return &marker, nil
	}

	jsonBytes, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("failed to encode data: %w", err)
	}

	if j.portable {
		s := string(jsonBytes)
		return &s, nil
	}
	encodedStr := base64.StdEncoding.EncodeToString(jsonBytes)
	return &encodedStr, nil
}

func (j *jsonSerializer[T]) Decode(data *string) (T, error) {
	if j.portable {
		if data == nil || *data == "null" {
			return getNilOrZeroValue[T](), nil
		}
		var result T
		if err := json.Unmarshal([]byte(*data), &result); err != nil {
			return result, fmt.Errorf("failed to decode portable json data: %w", err)
		}
		return result, nil
	}

	if data == nil || *data == nilMarker {
		return getNilOrZeroValue[T](), nil
	}

	var result T
	dataBytes, err := base64.StdEncoding.DecodeString(*data)
	if err != nil {
		return result, fmt.Errorf("failed to decode base64 data: %w", err)
	}

	if err := json.Unmarshal(dataBytes, &result); err != nil {
		return result, fmt.Errorf("failed to decode json data: %w", err)
	}

	return result, nil
}

// gobSerializer implements Serializer[any] using Go's gob encoding.
// Users must call gob.Register(ConcreteType{}) for each concrete type
// used in workflow inputs, outputs, events, and messages.
type gobSerializer struct{}

// NewGobSerializer returns a new gob-based serializer.
//
// The SDK registers these types with gob; an application must not register them,
// or these names, differently:
//   - *Error as "*dbos.DBOSError"
//   - *PortableWorkflowError as "*dbos.PortableWorkflowError"
//   - *ConductorRequestError as "*dbos.ConductorRequestError"
//   - time.Time as "time.Time"
//   - ScheduledWorkflowInput as "github.com/dbos-inc/dbos-transact-golang/dbos/internal/models.ScheduledWorkflowInput"
//   - WorkflowStatus as "github.com/dbos-inc/dbos-transact-golang/dbos/internal/models.WorkflowStatus"
//   - []WorkflowStatus as "[]models.WorkflowStatus"
//   - *WorkflowSchedule as "*models.WorkflowSchedule"
//   - []WorkflowSchedule as "[]models.WorkflowSchedule"
//   - VersionInfo as "github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb.VersionInfo"
//   - []VersionInfo as "[]sysdb.VersionInfo"
//   - ApplicationRowCounts as "github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb.ApplicationRowCounts"
//   - []WorkflowAggregateRow as "[]sysdb.WorkflowAggregateRow"
//   - []StepAggregateRow as "[]sysdb.StepAggregateRow"
//   - ExternalObjectRef as "github.com/dbos-inc/dbos-transact-golang/dbos.ExternalObjectRef"
//   - map[string]any as "map[string]interface {}"
//   - []any as "[]interface {}"
//   - internal types, under "*sysdb.DebounceResult", "*dbos.plainError" and "dbos.jsonRecord"
//
// It stores an ExternalObjectRef as its JSON, under the record name "ExternalObjectRef".
//
// Plain gob drops a pointer to a zero value: a WorkflowStatus's ConfigName pointing to "" replays as nil,
// and so does a zero in aggregate rows nested in a listed workflow's input or output, where a NULL group fails to encode.
func NewGobSerializer() Serializer[any] {
	return &gobSerializer{}
}

// jsonRecord is how the gob serializer stores one of the SDK's own records: its JSON, under the record's name.
type jsonRecord struct {
	Record string
	JSON   []byte
}

// jsonRecordTypes are the SDK's own records that the gob serializer stores as a jsonRecord, by record name.
var jsonRecordTypes = map[string]reflect.Type{
	"getEventResult":         reflect.TypeFor[*getEventResult](),
	"ExternalObjectRef":      reflect.TypeFor[ExternalObjectRef](),
	"clientHandleRecord":     reflect.TypeFor[clientHandleRecord](),
	"[]clientHandleRecord":   reflect.TypeFor[[]clientHandleRecord](),
	"clientStreamRecord":     reflect.TypeFor[clientStreamRecord](),
	"queueCheckpoint":        reflect.TypeFor[queueCheckpoint](),
	"[]queueCheckpoint":      reflect.TypeFor[[]queueCheckpoint](),
	"[]StepRow":              reflect.TypeFor[[]sysdb.StepRow](),
	"storedWorkflow":         reflect.TypeFor[storedWorkflow](),
	"[]storedWorkflow":       reflect.TypeFor[[]storedWorkflow](),
	"[]WorkflowAggregateRow": reflect.TypeFor[[]WorkflowAggregateRow](),
	"[]StepAggregateRow":     reflect.TypeFor[[]StepAggregateRow](),
	"VersionInfo":            reflect.TypeFor[VersionInfo](),
	"[]VersionInfo":          reflect.TypeFor[[]VersionInfo](),
	"ApplicationRowCounts":   reflect.TypeFor[sysdb.ApplicationRowCounts](),
	"objectStateValues":      reflect.TypeFor[map[string]sysdb.ObjectStateValue](),
}

var jsonRecordNames = func() map[reflect.Type]string {
	names := make(map[reflect.Type]string, len(jsonRecordTypes))
	for name, t := range jsonRecordTypes {
		names[t] = name
	}
	return names
}()

func (g *gobSerializer) Name() string {
	return "DBOS_GOB"
}

func (g *gobSerializer) Encode(data any) (*string, error) {
	if isNilValue(data) {
		marker := string(nilMarker)
		return &marker, nil
	}
	if name, ok := jsonRecordNames[reflect.TypeOf(data)]; ok {
		encoded, err := json.Marshal(data)
		if err != nil {
			return nil, fmt.Errorf("failed to encode %s record: %w", name, err)
		}
		data = jsonRecord{Record: name, JSON: encoded}
	}

	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(&data); err != nil {
		return nil, fmt.Errorf("failed to gob encode data: %w", err)
	}
	encodedStr := base64.StdEncoding.EncodeToString(buf.Bytes())
	return &encodedStr, nil
}

func (g *gobSerializer) Decode(data *string) (any, error) {
	if data == nil || *data == nilMarker {
		return nil, nil
	}

	decodedBytes, err := base64.StdEncoding.DecodeString(*data)
	if err != nil {
		return nil, fmt.Errorf("failed to decode base64 data: %w", err)
	}

	var result any
	dec := gob.NewDecoder(bytes.NewReader(decodedBytes))
	if err := dec.Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to gob decode data: %w", err)
	}
	if record, ok := result.(jsonRecord); ok {
		recordType, known := jsonRecordTypes[record.Record]
		if !known {
			return nil, fmt.Errorf("failed to gob decode data: unknown record %q", record.Record)
		}
		decoded := reflect.New(recordType)
		if err := json.Unmarshal(record.JSON, decoded.Interface()); err != nil {
			return nil, fmt.Errorf("failed to decode %s record: %w", record.Record, err)
		}
		return decoded.Elem().Interface(), nil
	}

	return result, nil
}

// typedCustomSerializerAdapter wraps a user-provided Serializer[any] into Serializer[T],
// handling the type assertion on decode.
type typedCustomSerializerAdapter[T any] struct {
	inner Serializer[any]
}

func (a *typedCustomSerializerAdapter[T]) Name() string {
	return a.inner.Name()
}

func (a *typedCustomSerializerAdapter[T]) Encode(data T) (*string, error) {
	return a.inner.Encode(data)
}

func (a *typedCustomSerializerAdapter[T]) Decode(data *string) (T, error) {
	decoded, err := a.inner.Decode(data)
	if err != nil {
		return *new(T), err
	}
	if decoded == nil {
		return getNilOrZeroValue[T](), nil
	}
	typed, ok := decoded.(T)
	if !ok {
		return *new(T), fmt.Errorf("custom serializer returned %T, expected %T", decoded, *new(T))
	}
	return typed, nil
}

// PortableWorkflowArgs is the cross-language envelope for workflow inputs.
// Use this to pass positional and/or named arguments when enqueuing
// a workflow that will be executed by a DBOS application in another language.
//
// Example:
//
//	args := dbos.PortableWorkflowArgs{
//	    PositionalArgs: []any{"hello", 42},
//	    NamedArgs:      map[string]any{"key": "value"},
//	}
//	handle, err := dbos.Enqueue[any](client, "queue", "pyWorkflow", args)
type PortableWorkflowArgs struct {
	PositionalArgs []any          `json:"positionalArgs"`
	NamedArgs      map[string]any `json:"namedArgs"`
}

// portableArgsRaw is used internally for decoding, where json.RawMessage
// preserves the original JSON for type-safe unmarshaling of individual args.
type portableArgsRaw struct {
	PositionalArgs []json.RawMessage `json:"positionalArgs"`
	NamedArgs      map[string]any    `json:"namedArgs"`
}

// encodePortableArgs wraps a value into the portable args envelope and encodes it as plain JSON.
// If the value is already a PortableWorkflowArgs, it is encoded as-is.
// Otherwise, the value is placed as the single positional arg inside a new envelope.
func encodePortableArgs(data any) (*string, error) {
	var toEncode any
	if _, ok := data.(PortableWorkflowArgs); ok {
		toEncode = data
	} else {
		argBytes, err := json.Marshal(data)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal portable arg: %w", err)
		}
		toEncode = portableArgsRaw{
			PositionalArgs: []json.RawMessage{argBytes},
			NamedArgs:      map[string]any{},
		}
	}
	return newPortableSerializer[any]().Encode(toEncode)
}

// decodePortableArgs unwraps the first positional arg from the portable args envelope into T.
// If T is PortableWorkflowArgs, the full envelope is decoded as-is (no unwrapping).
func decodePortableArgs[T any](data *string) (T, error) {
	if data == nil || *data == "null" {
		return getNilOrZeroValue[T](), nil
	}
	// If T is the envelope type itself, decode the full data directly.
	if reflect.TypeFor[T]() == reflect.TypeFor[PortableWorkflowArgs]() {
		var result T
		if err := json.Unmarshal([]byte(*data), &result); err != nil {
			return *new(T), fmt.Errorf("failed to decode portable args envelope as %T: %w", *new(T), err)
		}
		return result, nil
	}
	var envelope portableArgsRaw
	if err := json.Unmarshal([]byte(*data), &envelope); err != nil {
		return *new(T), fmt.Errorf("failed to unmarshal portable args envelope: %w", err)
	}
	if len(envelope.PositionalArgs) == 0 {
		return getNilOrZeroValue[T](), nil
	}
	var result T
	if err := json.Unmarshal(envelope.PositionalArgs[0], &result); err != nil {
		return *new(T), fmt.Errorf("failed to unmarshal portable arg into %T: %w", *new(T), err)
	}
	return result, nil
}

// resolveEncoder returns the serializer to use for encoding values within a workflow.
// Priority: portable workflow → user custom serializer → default JSON.
func resolveEncoder(ctx context.Context) Serializer[any] {
	if wfState, ok := ctx.Value(workflowStateKey).(*workflowState); ok && wfState != nil && wfState.isPortableWorkflow {
		return newPortableSerializer[any]()
	}
	return nativeEncoder(ctx)
}

// nativeEncoder returns the configured custom serializer, or the default JSON one.
func nativeEncoder(ctx context.Context) Serializer[any] {
	if dc, ok := ctx.(*dbosContext); ok && dc.serializer != nil {
		return dc.serializer
	}
	return newJSONSerializer[any]()
}

// encodeWorkflowInput encodes the input of a workflow being started, enqueued or
// debounced, and returns the serialization format to record with it.
func encodeWorkflowInput(ctx context.Context, input any, portable bool) (*string, string, error) {
	if portable {
		encoded, err := encodePortableArgs(input)
		if err != nil {
			return nil, "", fmt.Errorf("failed to serialize portable workflow input: %w", err)
		}
		return encoded, PortableSerializerName, nil
	}
	ser := nativeEncoder(ctx)
	encoded, err := ser.Encode(input)
	if err != nil {
		return nil, "", fmt.Errorf("failed to serialize workflow input: %w", err)
	}
	return encoded, ser.Name(), nil
}

// resolveDecoder returns a typed serializer for decoding a value based on the stored serialization format.
// Priority: portable_json → user custom serializer → default JSON.
func resolveDecoder[T any](storedSerialization string, customSer Serializer[any]) (Serializer[T], error) {
	if storedSerialization == PortableSerializerName {
		return newPortableSerializer[T](), nil
	}
	if customSer != nil && customSer.Name() == storedSerialization {
		return &typedCustomSerializerAdapter[T]{inner: customSer}, nil
	}
	if storedSerialization == "" || storedSerialization == "DBOS_JSON" {
		return newJSONSerializer[T](), nil
	}
	return nil, fmt.Errorf("unknown serialization format %q", storedSerialization)
}

// decodeListingValue prepares a persisted value for listing/display paths
// (ListWorkflows, GetWorkflowSteps) based on the stored per-row format:
//   - portable rows decode into their generic JSON value
//   - rows matching the configured custom serializer decode with it
//   - gob rows decode with the built-in gob serializer, so they remain
//     readable even from a context that has no custom serializer configured
//   - default JSON rows return their raw JSON text (base64-decoded), leaving
//     any further decoding to the caller
//
// Nil detection is format-aware: each branch applies its own format's nil
// convention (SQL NULL is nil for every format), so no marker string is
// reserved across formats.
//
// If the format is unknown or decoding fails, it returns the raw stored
// string alongside the error.
func decodeListingValue(encoded *string, storedSerialization string, customSer Serializer[any]) (any, error) {
	if encoded == nil {
		return nil, nil
	}
	switch {
	case storedSerialization == PortableSerializerName:
		var decoded any
		if err := json.Unmarshal([]byte(*encoded), &decoded); err != nil {
			return *encoded, err
		}
		return decoded, nil
	case customSer != nil && customSer.Name() == storedSerialization:
		decoded, err := customSer.Decode(encoded)
		if err != nil {
			return *encoded, err
		}
		return decoded, nil
	case storedSerialization == "DBOS_GOB":
		decoded, err := NewGobSerializer().Decode(encoded)
		if err != nil {
			return *encoded, err
		}
		return decoded, nil
	case storedSerialization == "" || storedSerialization == "DBOS_JSON":
		// This is not really a decode: because we don't know the concrete type of the list item being decoded
		// we simply return the raw JSON string and let the user unmarshall themselves.
		if *encoded == nilMarker {
			return nil, nil
		}
		decodedBytes, err := base64.StdEncoding.DecodeString(*encoded)
		if err != nil {
			return *encoded, err
		}
		return string(decodedBytes), nil
	default:
		return *encoded, fmt.Errorf("unknown serialization format %q", storedSerialization)
	}
}

// getCustomSerializerFromCtx extracts the user-provided custom serializer, if set.
// It accepts any context but only real DBOS contexts (a Client or Context,
// both *dbosContext under the hood) carry one; mocks and plain contexts yield nil.
func getCustomSerializerFromCtx(ctx context.Context) Serializer[any] {
	if dc, ok := ctx.(*dbosContext); ok {
		return dc.serializer
	}
	return nil
}

// isNilValue checks if a value is nil (for pointer types, slice, map, etc.).
func isNilValue(v any) bool {
	val := reflect.ValueOf(v)
	if !val.IsValid() {
		return true
	}
	switch val.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
		return val.IsNil()
	}
	return false
}

// getNilOrZeroValue returns nil for pointer types, or zero value for non-pointer types.
func getNilOrZeroValue[T any]() T {
	var result T
	resultType := reflect.TypeOf(result)
	if resultType == nil {
		return result
	}
	// If T is a pointer type, return nil
	if resultType.Kind() == reflect.Pointer {
		return reflect.Zero(resultType).Interface().(T)
	}
	// Otherwise return zero value
	return result
}

// PortableWorkflowError is the cross-language error type for workflows using portable serialization.
// When a workflow using the portable JSON format fails, errors are stored in this structure,
// readable by all DBOS-supported languages.
//
// Raise a PortableWorkflowError to pass structured error info to callers in other languages:
//
//	return nil, &dbos.PortableWorkflowError{Name: "ValidationError", Message: "invalid input", Code: 400}
type PortableWorkflowError struct {
	Name    string `json:"name"`           // Error type/class name
	Message string `json:"message"`        // Human-readable error message
	Code    any    `json:"code,omitempty"` // Optional application-specific error code (number or string)
	Data    any    `json:"data,omitempty"` // Optional structured error details
}

func (e *PortableWorkflowError) Error() string {
	return e.Message
}

// Is lets errors.Is match a portable error against a DBOS error.
// serializeWorkflowError records a DBOS *Error's symbolic
// code (Code.String()) in Name; this compares that to the target sentinel's code,
// so the match survives a portable (cross-language JSON) round trip.
func (e *PortableWorkflowError) Is(target error) bool {
	t, ok := target.(*Error)
	if !ok || t.Code == 0 {
		return false
	}
	return e.Name == t.Code.String()
}

func init() {
	// Register the DBOS error types so they can be gob-encoded with their concrete
	// type preserved on the Go <-> Go error path (see serializeWorkflowError).
	// Error (formerly DBOSError) must keep its original wire name: stored errors
	// were encoded under it, and decode looks types up by name. Do not change this
	// pin — it is what keeps v0-persisted error payloads decodable.
	gob.RegisterName("*dbos.DBOSError", &Error{})
	gob.RegisterName("*dbos.ConductorRequestError", &ConductorRequestError{})
	gob.Register(&PortableWorkflowError{})
	gob.Register(time.Time{})
	// Register the scheduled workflow input so gob-serialized schedule firings
	// round-trip without users having to register it themselves.
	gob.Register(ScheduledWorkflowInput{})
	// Register the bounce step's checkpointed output: it is an internal type users
	// cannot register, and Debounce inside a workflow records it as a step result.
	gob.Register(&sysdb.DebounceResult{})
	// The SDK's own step records, so a workflow with the gob serializer can record and replay them.
	// The names are part of the stored format: exported types keep the name gob.Register gives them.
	// Records in jsonRecordTypes are stored as a jsonRecord.
	gob.RegisterName("*dbos.plainError", &plainError{})
	gob.RegisterName("dbos.jsonRecord", jsonRecord{})
	gob.RegisterName("github.com/dbos-inc/dbos-transact-golang/dbos/internal/models.WorkflowStatus", WorkflowStatus{})
	gob.RegisterName("[]models.WorkflowStatus", []WorkflowStatus{})
	gob.RegisterName("*models.WorkflowSchedule", &WorkflowSchedule{})
	gob.RegisterName("[]models.WorkflowSchedule", []WorkflowSchedule{})
	// Public records also stored as a jsonRecord: registered for a value nested in an interface, and rows stored without one.
	gob.RegisterName("github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb.VersionInfo", VersionInfo{})
	gob.RegisterName("[]sysdb.VersionInfo", []VersionInfo{})
	gob.RegisterName("github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb.ApplicationRowCounts", ApplicationRowCounts{})
	gob.RegisterName("[]sysdb.WorkflowAggregateRow", []WorkflowAggregateRow{})
	gob.RegisterName("[]sysdb.StepAggregateRow", []StepAggregateRow{})
	gob.RegisterName("github.com/dbos-inc/dbos-transact-golang/dbos.ExternalObjectRef", ExternalObjectRef{})
	// Values the SDK decodes from JSON into listings (portable inputs and outputs, attributes).
	gob.RegisterName("map[string]interface {}", map[string]any{})
	gob.RegisterName("[]interface {}", []any{})
}

// portableFromDBOSError projects a DBOS *Error into the cross-language envelope,
// preserving as much as the portable JSON format allows:
//   - Name  = the symbolic code (Code.String()), which
//     (*PortableWorkflowError).Is matches against DBOS sentinels so errors.Is(err,
//     ErrQueueDeduplicated) still holds after a round trip.
//   - Code  = the numeric error code.
//   - Data  = every set context field (workflow/step/queue identifiers, retry
//     counts, wrapped-cause kind), so nothing readable is lost.
func portableFromDBOSError(e *Error) PortableWorkflowError {
	data := map[string]any{}
	putStr := func(k, v string) {
		if v != "" {
			data[k] = v
		}
	}
	putInt := func(k string, v int) {
		if v != 0 {
			data[k] = v
		}
	}
	putStr("workflowID", e.WorkflowID)
	putStr("destinationID", e.DestinationID)
	putStr("stepName", e.StepName)
	putStr("queueName", e.QueueName)
	putStr("deduplicationID", e.DeduplicationID)
	putStr("expectedName", e.ExpectedName)
	putStr("recordedName", e.RecordedName)
	putStr("causeKind", e.CauseKind)
	putInt("stepID", e.StepID)
	putInt("maxRetries", e.MaxRetries)

	pe := PortableWorkflowError{
		Name:    e.Code.String(),
		Message: e.Error(),
		Code:    int(e.Code),
	}
	if len(data) > 0 {
		pe.Data = data
	}
	return pe
}

// serializeWorkflowError encodes an error for DB storage.
//   - Portable workflows use the cross-language JSON envelope
//     ({"name":..., "message":..., ...}), readable by every DBOS language.
//   - All other (Go <-> Go) workflows gob-encode the error so its concrete Go type
//     (e.g. *Error) is preserved and reconstructed as-is on decode. Errors whose type
//     cannot be gob-encoded (e.g. errors.New/fmt.Errorf) fall back to their plain string.
func serializeWorkflowError(logger *slog.Logger, err error, serialization string) string {
	if err == nil {
		return ""
	}
	if serialization != PortableSerializerName {
		// Go <-> Go: gob-encode so the concrete error type (e.g. *Error) is preserved.
		// Types that cannot be gob-encoded (e.g. errors.New/fmt.Errorf) fall back to their string.
		if plain, isPlain := err.(*plainError); isPlain {
			return plain.msg // gob-registered only for records that hold one
		}
		if encoded, gobErr := NewGobSerializer().Encode(err); gobErr == nil && encoded != nil {
			return *encoded
		} else if logger != nil {
			logger.Warn("workflow error type cannot be gob-encoded; persisting its message only: errors.Is/errors.As will not match this error when read back from the database",
				"error_type", fmt.Sprintf("%T", err), "error", err, "encode_error", gobErr)
		}
		return err.Error()
	}
	var errData PortableWorkflowError
	if pe := (*PortableWorkflowError)(nil); errors.As(err, &pe) {
		errData = *pe
	} else if de := (*Error)(nil); errors.As(err, &de) {
		errData = portableFromDBOSError(de)
	} else {
		errData = PortableWorkflowError{
			Name:    "Portable Error",
			Message: err.Error(),
		}
	}
	b, jsonErr := json.Marshal(errData)
	if jsonErr != nil {
		return err.Error() // fallback to plain string
	}
	return string(b)
}

// deserializeWorkflowError decodes an error stored by serializeWorkflowError. The stored
// format is self-describing, so no serialization hint is needed: gob-encoded (Go <-> Go)
// errors are decoded back into their original Go type (e.g. *Error), portable JSON
// envelopes into a *PortableWorkflowError, and anything else (a legacy or fallback plain
// string) into a normal error.
func deserializeWorkflowError(errStr *string) error {
	if errStr == nil || *errStr == "" {
		return nil
	}
	// Go <-> Go errors are gob-encoded; decode preserves their original type (e.g. *Error).
	// A portable JSON envelope or legacy plain string fails base64/gob and falls through below.
	if decoded, gobErr := NewGobSerializer().Decode(errStr); gobErr == nil {
		if e, ok := decoded.(error); ok {
			if de, isDBOS := e.(*Error); isDBOS {
				// wrappedErr is unexported and not gob-encoded; rebuild stdlib
				// causes (context.Canceled/DeadlineExceeded) from CauseKind.
				de.RestoreWrappedCause()
			}
			return e
		}
	}
	var pe PortableWorkflowError
	if err := json.Unmarshal([]byte(*errStr), &pe); err == nil && (pe.Name != "" || pe.Message != "") {
		return &pe
	}
	return &plainError{msg: *errStr}
}

// plainError carries a legacy or fallback stored error string. Unlike errors.New
// (whose message field is unexported and marshals as {}), it stays readable when
// surfaced in JSON, e.g. through WorkflowStatus.
type plainError struct{ msg string }

func (e *plainError) Error() string { return e.msg }

func (e *plainError) GobEncode() ([]byte, error) { return []byte(e.msg), nil }

func (e *plainError) GobDecode(b []byte) error {
	e.msg = string(b)
	return nil
}

func (e *plainError) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Message string `json:"message"`
	}{Message: e.msg})
}
