package dbos

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Global counter for idempotency testing
var idempotencyCounter int64

func simpleWorkflow(dbosCtx Context, input string) (string, error) {
	return input, nil
}

func simpleWorkflowError(dbosCtx Context, input string) (int, error) {
	return 0, fmt.Errorf("failure")
}

func simpleWorkflowWithStep(dbosCtx Context, input string) (string, error) {
	return RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
		return simpleStep(ctx)
	})
}

func slowWorkflow(dbosCtx Context, sleepTime time.Duration) (string, error) {
	Sleep(dbosCtx, sleepTime)
	return "done", nil
}

func simpleStep(_ context.Context) (string, error) {
	return "from step", nil
}

func simpleStepError(_ context.Context) (string, error) {
	return "", fmt.Errorf("step failure")
}

func stepWithSleep(_ context.Context, duration time.Duration) (string, error) {
	time.Sleep(duration)
	return fmt.Sprintf("from step that slept for %s", duration), nil
}

func simpleWorkflowWithStepError(dbosCtx Context, input string) (string, error) {
	return RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
		return simpleStepError(ctx)
	})
}

// idempotencyWorkflow increments a global counter and returns the input
func incrementCounter(_ context.Context, value int64) (int64, error) {
	idempotencyCounter += value
	return idempotencyCounter, nil
}

// Unified struct that demonstrates both pointer and value receiver methods
type workflowStruct struct{}

// Pointer receiver method
func (w *workflowStruct) simpleWorkflow(dbosCtx Context, input string) (string, error) {
	return simpleWorkflow(dbosCtx, input)
}

// Value receiver method on the same struct
func (w workflowStruct) simpleWorkflowValue(dbosCtx Context, input string) (string, error) {
	return input + "-value", nil
}

// interface for workflow methods
type TestWorkflowInterface interface {
	Execute(dbosCtx Context, input string) (string, error)
}

type workflowImplementation struct {
	field string
}

func (w *workflowImplementation) Execute(dbosCtx Context, input string) (string, error) {
	return input + "-" + w.field + "-interface", nil
}

// Generic workflow function
func Identity[T any](dbosCtx Context, in T) (T, error) {
	return in, nil
}

func TestWorkflowsRegistration(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Setup workflows with executor
	RegisterWorkflow(dbosCtx, simpleWorkflow)
	RegisterWorkflow(dbosCtx, simpleWorkflowError)
	RegisterWorkflow(dbosCtx, simpleWorkflowWithStep)
	RegisterWorkflow(dbosCtx, simpleWorkflowWithStepError)
	// struct methods
	s := workflowStruct{}
	RegisterWorkflow(dbosCtx, s.simpleWorkflow)
	RegisterWorkflow(dbosCtx, s.simpleWorkflowValue)
	// interface method workflow
	workflowIface := TestWorkflowInterface(&workflowImplementation{
		field: "example",
	})
	RegisterWorkflow(dbosCtx, workflowIface.Execute)
	// Generic workflow
	RegisterWorkflow(dbosCtx, Identity[int])
	RegisterWorkflow(dbosCtx, Identity[string])
	// Closure with captured state
	prefix := "hello-"
	closureWorkflow := func(dbosCtx Context, in string) (string, error) {
		return prefix + in, nil
	}
	RegisterWorkflow(dbosCtx, closureWorkflow)
	// Anonymous workflow
	anonymousWorkflow := func(dbosCtx Context, in string) (string, error) {
		return "anonymous-" + in, nil
	}
	RegisterWorkflow(dbosCtx, anonymousWorkflow)

	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	type testCase struct {
		name           string
		workflowFunc   func(Context, string, ...WorkflowOption) (any, error)
		input          string
		expectedResult any
		expectError    bool
		expectedError  string
	}

	tests := []testCase{
		{
			name: "SimpleWorkflow",
			workflowFunc: func(dbosCtx Context, input string, opts ...WorkflowOption) (any, error) {
				handle, err := RunWorkflow(dbosCtx, simpleWorkflow, input, opts...)
				if err != nil {
					return nil, err
				}
				result, err := handle.GetResult()
				_, err2 := handle.GetResult()
				if err2 == nil {
					return nil, fmt.Errorf("Second call to GetResult should return an error")
				}
				expectedErrorMsg := "workflow result channel is already closed. Did you call GetResult() twice on the same workflow handle?"
				if err2.Error() != expectedErrorMsg {
					return nil, fmt.Errorf("Unexpected error message: %v, expected: %s", err2, expectedErrorMsg)
				}
				return result, err
			},
			input:          "echo",
			expectedResult: "echo",
			expectError:    false,
		},
		{
			name: "SimpleWorkflowError",
			workflowFunc: func(dbosCtx Context, input string, opts ...WorkflowOption) (any, error) {
				handle, err := RunWorkflow(dbosCtx, simpleWorkflowError, input, opts...)
				if err != nil {
					return nil, err
				}
				return handle.GetResult()
			},
			input:         "echo",
			expectError:   true,
			expectedError: "failure",
		},
		{
			name: "SimpleWorkflowWithStep",
			workflowFunc: func(dbosCtx Context, input string, opts ...WorkflowOption) (any, error) {
				handle, err := RunWorkflow(dbosCtx, simpleWorkflowWithStep, input, opts...)
				if err != nil {
					return nil, err
				}
				return handle.GetResult()
			},
			input:          "echo",
			expectedResult: "from step",
			expectError:    false,
		},
		{
			name: "SimpleWorkflowStruct",
			workflowFunc: func(dbosCtx Context, input string, opts ...WorkflowOption) (any, error) {
				handle, err := RunWorkflow(dbosCtx, s.simpleWorkflow, input, opts...)
				if err != nil {
					return nil, err
				}
				return handle.GetResult()
			},
			input:          "echo",
			expectedResult: "echo",
			expectError:    false,
		},
		{
			name: "ValueReceiverWorkflow",
			workflowFunc: func(dbosCtx Context, input string, opts ...WorkflowOption) (any, error) {
				handle, err := RunWorkflow(dbosCtx, s.simpleWorkflowValue, input, opts...)
				if err != nil {
					return nil, err
				}
				return handle.GetResult()
			},
			input:          "echo",
			expectedResult: "echo-value",
			expectError:    false,
		},
		{
			name: "interfaceMethodWorkflow",
			workflowFunc: func(dbosCtx Context, input string, opts ...WorkflowOption) (any, error) {
				handle, err := RunWorkflow(dbosCtx, workflowIface.Execute, input, opts...)
				if err != nil {
					return nil, err
				}
				return handle.GetResult()
			},
			input:          "echo",
			expectedResult: "echo-example-interface",
			expectError:    false,
		},
		{
			name: "GenericWorkflow",
			workflowFunc: func(dbosCtx Context, input string, opts ...WorkflowOption) (any, error) {
				handle, err := RunWorkflow(dbosCtx, Identity[int], 42, opts...)
				if err != nil {
					return nil, err
				}
				return handle.GetResult()
			},
			input:          "42", // input not used in this case
			expectedResult: 42,
			expectError:    false,
		},
		{
			name: "GenericWorkflowWithString",
			workflowFunc: func(dbosCtx Context, input string, opts ...WorkflowOption) (any, error) {
				handle, err := RunWorkflow(dbosCtx, Identity[string], input, opts...)
				if err != nil {
					return nil, err
				}
				return handle.GetResult()
			},
			input:          "test-generic",
			expectedResult: "test-generic",
			expectError:    false,
		},
		{
			name: "ClosureWithCapturedState",
			workflowFunc: func(dbosCtx Context, input string, opts ...WorkflowOption) (any, error) {
				handle, err := RunWorkflow(dbosCtx, closureWorkflow, input, opts...)
				if err != nil {
					return nil, err
				}
				return handle.GetResult()
			},
			input:          "world",
			expectedResult: "hello-world",
			expectError:    false,
		},
		{
			name: "AnonymousClosure",
			workflowFunc: func(dbosCtx Context, input string, opts ...WorkflowOption) (any, error) {
				handle, err := RunWorkflow(dbosCtx, anonymousWorkflow, input, opts...)
				if err != nil {
					return nil, err
				}
				return handle.GetResult()
			},
			input:          "test",
			expectedResult: "anonymous-test",
			expectError:    false,
		},
		{
			name: "SimpleWorkflowWithStepError",
			workflowFunc: func(dbosCtx Context, input string, opts ...WorkflowOption) (any, error) {
				handle, err := RunWorkflow(dbosCtx, simpleWorkflowWithStepError, input, opts...)
				if err != nil {
					return nil, err
				}
				return handle.GetResult()
			},
			input:         "echo",
			expectError:   true,
			expectedError: "step failure",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result, err := tc.workflowFunc(dbosCtx, tc.input, WithWorkflowID(uuid.NewString()))

			if tc.expectError {
				require.Error(t, err, "expected error but got none")
				if tc.expectedError != "" {
					assert.Equal(t, tc.expectedError, err.Error())
				}
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.expectedResult, result)
			}
		})
	}

	t.Run("DoubleRegistrationWithoutName", func(t *testing.T) {
		// Create a fresh DBOS context for this test
		// Don't reset DB; leak checking is done by the parent test's context
		// (its launched runtime goroutines would trip a per-subtest check).
		freshCtx := setupDBOS(t, setupDBOSOptions{dropDB: false, checkLeaks: false})

		// First registration should work
		RegisterWorkflow(freshCtx, simpleWorkflow)

		// Second registration of the same workflow should panic with ErrorCodeConflictingRegistration
		defer func() {
			r := recover()
			require.NotNil(t, r, "expected panic from double registration but got none")
			dbosErr, ok := r.(*Error)
			require.True(t, ok, "expected panic to be *Error, got %T", r)
			assert.Equal(t, ErrorCodeConflictingRegistration, dbosErr.Code)
		}()
		RegisterWorkflow(freshCtx, simpleWorkflow)
	})

	t.Run("DoubleRegistrationWithCustomName", func(t *testing.T) {
		// Create a fresh DBOS context for this test
		// Don't reset DB; leak checking is done by the parent test's context
		// (its launched runtime goroutines would trip a per-subtest check).
		freshCtx := setupDBOS(t, setupDBOSOptions{dropDB: false, checkLeaks: false})

		// First registration with custom name should work
		RegisterWorkflow(freshCtx, simpleWorkflow, WithWorkflowName("custom-workflow"))

		// Second registration with same custom name should panic with ErrorCodeConflictingRegistration
		defer func() {
			r := recover()
			require.NotNil(t, r, "expected panic from double registration with custom name but got none")
			dbosErr, ok := r.(*Error)
			require.True(t, ok, "expected panic to be *Error, got %T", r)
			assert.Equal(t, ErrorCodeConflictingRegistration, dbosErr.Code)
		}()
		RegisterWorkflow(freshCtx, simpleWorkflow, WithWorkflowName("custom-workflow"))
	})

	t.Run("DifferentWorkflowsSameCustomName", func(t *testing.T) {
		// Create a fresh DBOS context for this test
		// Don't reset DB; leak checking is done by the parent test's context
		// (its launched runtime goroutines would trip a per-subtest check).
		freshCtx := setupDBOS(t, setupDBOSOptions{dropDB: false, checkLeaks: false})

		// First registration with custom name should work
		RegisterWorkflow(freshCtx, simpleWorkflow, WithWorkflowName("same-name"))

		// Second registration of different workflow with same custom name should panic with ErrorCodeConflictingRegistration
		defer func() {
			r := recover()
			require.NotNil(t, r, "expected panic from registering different workflows with same custom name but got none")
			dbosErr, ok := r.(*Error)
			require.True(t, ok, "expected panic to be *Error, got %T", r)
			assert.Equal(t, ErrorCodeConflictingRegistration, dbosErr.Code)
		}()
		RegisterWorkflow(freshCtx, simpleWorkflowError, WithWorkflowName("same-name"))
	})

	t.Run("SameWorkflowDifferentCustomNames", func(t *testing.T) {
		// Create a fresh DBOS context for this test
		// Don't reset DB; leak checking is done by the parent test's context
		// (its launched runtime goroutines would trip a per-subtest check).
		freshCtx := setupDBOS(t, setupDBOSOptions{dropDB: false, checkLeaks: false})

		// First registration with a custom name should work
		RegisterWorkflow(freshCtx, simpleWorkflow, WithWorkflowName("name-a"))

		// Registering the SAME function under a DIFFERENT custom name should panic with
		// ErrorCodeConflictingRegistration: the registry is keyed on the function's FQN
		// (runtime.FuncForPC), which is identical for the same function value, so the FQN
		// collision is detected before the second custom name is ever stored.
		defer func() {
			r := recover()
			require.NotNil(t, r, "expected panic from registering the same function under a different custom name but got none")
			dbosErr, ok := r.(*Error)
			require.True(t, ok, "expected panic to be *Error, got %T", r)
			assert.Equal(t, ErrorCodeConflictingRegistration, dbosErr.Code)
		}()
		RegisterWorkflow(freshCtx, simpleWorkflow, WithWorkflowName("name-b"))
	})

	t.Run("RegisterAfterLaunchPanics", func(t *testing.T) {
		// Create a fresh DBOS context for this test
		// Don't reset DB; leak checking is done by the parent test's context
		// (its launched runtime goroutines would trip a per-subtest check).
		freshCtx := setupDBOS(t, setupDBOSOptions{dropDB: false, checkLeaks: false})

		// Launch DBOS context
		err := Launch(freshCtx)
		require.NoError(t, err)
		defer Shutdown(freshCtx, 10*time.Second)

		// Attempting to register after launch should panic
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic from registration after launch but got none")
			}
		}()
		RegisterWorkflow(freshCtx, simpleWorkflow)
	})
}

// The types and factories below each produce TWO workflow function values that
// share a fully-qualified name (FQN) under resolveWorkflowFunctionName, even
// though each carries different captured state. The FQN is derived from the
// entry program counter via runtime.FuncForPC; the receiver/closure data is
// lost. These are the five FQN-collision cases from the issue.

// Case 1: value-receiver method values -> "...fqnCollidingValueHolder.Run-fm".
type fqnCollidingValueHolder struct {
	label string
}

func (h fqnCollidingValueHolder) Run(ctx Context, input string) (string, error) {
	return h.label, nil
}

// Case 2: pointer-receiver method values -> "...(*fqnCollidingPtrHolder).Run-fm".
type fqnCollidingPtrHolder struct {
	label string
}

func (h *fqnCollidingPtrHolder) Run(ctx Context, input string) (string, error) {
	return h.label, nil
}

// Case 3: interface method values -> "...fqnCollidingSpeaker.Run-fm" (named for
// the interface method, independent of the concrete type behind it).
type fqnCollidingSpeaker interface {
	Run(ctx Context, input string) (string, error)
}

// Case 4: closures from a single literal evaluated multiple times (loop) ->
// "...fqnCollidingLoopClosures.func1".
func fqnCollidingLoopClosures(labels ...string) []Workflow[string, string] {
	fns := make([]Workflow[string, string], 0, len(labels))
	for _, label := range labels {
		fns = append(fns, func(ctx Context, input string) (string, error) {
			return label, nil
		})
	}
	return fns
}

// Case 5: factory closures. The factory is kept un-inlined so every call shares
// "...fqnCollidingFactory.func1". Without go:noinline the compiler may inline the
// factory per call site, yielding distinct func1/func2 names (no collision).
//
//go:noinline
func fqnCollidingFactory(label string) Workflow[string, string] {
	return func(ctx Context, input string) (string, error) {
		return label, nil
	}
}

// TestRunWorkflowProvidedVsRegisteredDivergence reproduces the bug where
// RunWorkflow directly executes the *provided* function value, while queue and
// recovery execution run the *registered* function looked up by FQN. When two
// distinct function values share an FQN, the same workflow ID produces different
// results depending on the execution path (direct vs recovery), causing
// nondeterminism. Each subtest exercises one FQN-collision case from the issue.
func TestRunWorkflowProvidedVsRegisteredDivergence(t *testing.T) {
	loopClosures := fqnCollidingLoopClosures("registered", "provided")

	cases := []struct {
		name         string
		registeredWf Workflow[string, string]
		providedWf   Workflow[string, string]
	}{
		{
			name:         "value receiver method values",
			registeredWf: fqnCollidingValueHolder{label: "registered"}.Run,
			providedWf:   fqnCollidingValueHolder{label: "provided"}.Run,
		},
		{
			name:         "pointer receiver method values",
			registeredWf: (&fqnCollidingPtrHolder{label: "registered"}).Run,
			providedWf:   (&fqnCollidingPtrHolder{label: "provided"}).Run,
		},
		{
			name:         "interface method values",
			registeredWf: fqnCollidingSpeaker(fqnCollidingValueHolder{label: "registered"}).Run,
			providedWf:   fqnCollidingSpeaker(fqnCollidingValueHolder{label: "provided"}).Run,
		},
		{
			name:         "loop closures from one literal",
			registeredWf: loopClosures[0],
			providedWf:   loopClosures[1],
		},
		{
			name:         "factory closures (not inlined)",
			registeredWf: fqnCollidingFactory("registered"),
			providedWf:   fqnCollidingFactory("provided"),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Precondition: the two values must share an FQN, otherwise the
			// registry entry for registeredWf would not be the one resolved for
			// providedWf and the bug would not be exercised.
			require.Equal(t,
				resolveWorkflowFunctionName(tc.registeredWf),
				resolveWorkflowFunctionName(tc.providedWf),
				"the two function values must share an FQN to exercise the bug")

			dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

			RegisterWorkflow(dbosCtx, tc.registeredWf)
			require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

			workflowID := uuid.NewString()

			// Direct execution path: RunWorkflow runs the provided fn.
			handle, err := RunWorkflow(dbosCtx, tc.providedWf, "input", WithWorkflowID(workflowID))
			require.NoError(t, err, "failed to run workflow")
			result1, err := handle.GetResult()
			require.NoError(t, err, "failed to get result from direct execution")

			// Recovery path: resolves the function from the registry by FQN and
			// runs the registered wrapped function.
			setWorkflowStatusPending(t, dbosCtx, workflowID)
			recoveredHandles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
			require.NoError(t, err, "failed to recover pending workflows")
			require.Len(t, recoveredHandles, 1, "expected 1 recovered handle")
			require.Equal(t, workflowID, recoveredHandles[0].GetWorkflowID())
			result2, err := recoveredHandles[0].GetResult()
			require.NoError(t, err, "failed to get result from recovered execution")

			// Invariant: the same workflow ID must produce the same result
			// regardless of execution path. Under the bug, direct execution runs
			// the provided body ("provided") while recovery runs the registered
			// body ("registered") -> nondeterminism. After the fix, both run the
			// registered body.
			require.Equal(t, result1, result2,
				"recovery returned a different result than direct execution for the same workflow ID (nondeterminism): direct=%q recovered=%q",
				result1, result2)
		})
	}
}

// configuredNotifier is a workflow holder whose method is registered once per instance
// via WithInstance, distinguishing receivers that would otherwise share an FQN.
type configuredNotifier struct {
	channel string
}

func (n *configuredNotifier) ConfigName() string { return n.channel }

func (n *configuredNotifier) Send(ctx Context, msg string) (string, error) {
	return n.channel + ": " + msg, nil
}

// TestConfiguredInstanceWorkflows verifies that two instances of the same workflow method,
// registered with WithInstance and run with WithRunInstance, each execute on their own
// receiver -- on the direct path and on recovery -- and that running without
// WithRunInstance fails loudly instead of silently using another instance.
func TestConfiguredInstanceWorkflows(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	slack := &configuredNotifier{channel: "slack"}
	email := &configuredNotifier{channel: "email"}

	RegisterWorkflow(dbosCtx, slack.Send, WithInstance(slack))
	RegisterWorkflow(dbosCtx, email.Send, WithInstance(email))
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	for _, inst := range []*configuredNotifier{slack, email} {
		workflowID := uuid.NewString()

		handle, err := RunWorkflow(dbosCtx, inst.Send, "hi", WithWorkflowID(workflowID), WithRunInstance(inst))
		require.NoError(t, err, "failed to run workflow on instance %q", inst.channel)
		direct, err := handle.GetResult()
		require.NoError(t, err, "failed to get direct result for instance %q", inst.channel)
		require.Equal(t, inst.channel+": hi", direct, "direct execution ran the wrong instance")

		// The record stores the unqualified workflow name plus the instance class and config names
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get status for instance %q", inst.channel)
		require.Equal(t, resolveWorkflowFunctionName(inst.Send), status.Name)
		require.Equal(t, "configuredNotifier", status.ClassName)
		require.NotNil(t, status.ConfigName, "config name not recorded")
		require.Equal(t, inst.channel, *status.ConfigName)

		setWorkflowStatusPending(t, dbosCtx, workflowID)
		recovered, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "failed to recover pending workflows")
		require.Len(t, recovered, 1, "expected 1 recovered handle")
		require.Equal(t, workflowID, recovered[0].GetWorkflowID())
		recResult, err := recovered[0].GetResult()
		require.NoError(t, err, "failed to get recovered result for instance %q", inst.channel)
		require.Equal(t, direct, recResult, "recovery ran a different instance than direct execution")
	}

	// Without WithRunInstance the bare (colliding) FQN was never registered: fail loudly
	// rather than silently running some other instance.
	_, err := RunWorkflow(dbosCtx, slack.Send, "hi")
	require.Error(t, err, "running an instance method without WithRunInstance should fail")
}

// notifier is implemented by configuredNotifier and loudNotifier. Method values taken
// through an interface share a single FQN across all implementations and instances.
type notifier interface {
	ConfiguredInstance
	Send(ctx Context, msg string) (string, error)
}

type loudNotifier struct {
	channel string
}

func (n *loudNotifier) ConfigName() string { return n.channel }

func (n *loudNotifier) Send(ctx Context, msg string) (string, error) {
	return strings.ToUpper(n.channel + ": " + msg), nil
}

// TestConfiguredInstanceInterfaceWorkflows verifies WithInstance disambiguates method values
// taken through an interface: two different implementations behind the same interface FQN each
// run on their own concrete receiver, on the direct path and on recovery.
func TestConfiguredInstanceInterfaceWorkflows(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	var quiet notifier = &configuredNotifier{channel: "quiet"}
	var loud notifier = &loudNotifier{channel: "loud"}
	require.Equal(t, resolveWorkflowFunctionName(quiet.Send), resolveWorkflowFunctionName(loud.Send),
		"precondition: interface method values should share an FQN across implementations")

	RegisterWorkflow(dbosCtx, quiet.Send, WithInstance(quiet))
	RegisterWorkflow(dbosCtx, loud.Send, WithInstance(loud))
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	for _, tc := range []struct {
		inst      notifier
		expected  string
		className string
	}{
		{quiet, "quiet: hi", "configuredNotifier"},
		{loud, "LOUD: HI", "loudNotifier"},
	} {
		workflowID := uuid.NewString()

		handle, err := RunWorkflow(dbosCtx, tc.inst.Send, "hi", WithWorkflowID(workflowID), WithRunInstance(tc.inst))
		require.NoError(t, err, "failed to run workflow on instance %q", tc.inst.ConfigName())
		direct, err := handle.GetResult()
		require.NoError(t, err, "failed to get direct result for instance %q", tc.inst.ConfigName())
		require.Equal(t, tc.expected, direct, "direct execution ran the wrong implementation or instance")

		// The recorded class name is the concrete implementation, not the interface
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get status for instance %q", tc.inst.ConfigName())
		require.Equal(t, tc.className, status.ClassName)
		require.NotNil(t, status.ConfigName, "config name not recorded")
		require.Equal(t, tc.inst.ConfigName(), *status.ConfigName)

		setWorkflowStatusPending(t, dbosCtx, workflowID)
		recovered, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "failed to recover pending workflows")
		require.Len(t, recovered, 1, "expected 1 recovered handle")
		recResult, err := recovered[0].GetResult()
		require.NoError(t, err, "failed to get recovered result for instance %q", tc.inst.ConfigName())
		require.Equal(t, direct, recResult, "recovery ran a different implementation than direct execution")
	}
}

func stepWithinAStep(ctx context.Context) (string, error) {
	return simpleStep(ctx)
}

func stepWithinAStepWorkflow(dbosCtx Context, input string) (string, error) {
	return RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
		return stepWithinAStep(ctx)
	})
}

// Global counter for retry testing
var stepRetryAttemptCount int

// errStepRetrySentinel is wrapped by every failing attempt so the test can prove
// the underlying errors remain reachable through the ErrorCodeMaxStepRetriesExceeded wrapper
// via errors.Is (i.e. the wrappedErr/Unwrap chain, not just the formatted message).
var errStepRetrySentinel = errors.New("step retry sentinel")

func stepRetryAlwaysFailsStep(_ context.Context) (string, error) {
	stepRetryAttemptCount++
	return "", fmt.Errorf("always fails - attempt %d: %w", stepRetryAttemptCount, errStepRetrySentinel)
}

var stepIdempotencyCounter int

// --- retry predicate test helpers ---

var retryPredicateAttemptCount int

// retryPredicateWorkflow: stops on "permanent" errors, retries transient ones.
func retryPredicateWorkflow(ctx Context, _ string) (string, error) {
	return RunAsStep(ctx, func(_ context.Context) (string, error) {
		retryPredicateAttemptCount++
		if retryPredicateAttemptCount == 2 {
			return "", fmt.Errorf("permanent failure")
		}
		return "", fmt.Errorf("transient failure")
	},
		WithStepMaxRetries(5),
		WithStepBaseInterval(1*time.Millisecond),
		WithStepRetryPredicate(func(err error) bool {
			return !strings.Contains(err.Error(), "permanent")
		}),
	)
}

func stepIdempotencyTest(_ context.Context) (string, error) {
	stepIdempotencyCounter++
	return "", nil
}

func stepRetryWorkflow(dbosCtx Context, input string) (string, error) {
	RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
		return stepIdempotencyTest(ctx)
	})

	return RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
		return stepRetryAlwaysFailsStep(ctx)
	}, WithStepMaxRetries(5), WithStepBaseInterval(1*time.Millisecond), WithStepMaxInterval(10*time.Millisecond))
}

func step1(_ context.Context) (string, error) {
	return "", nil
}

func testStepWf1(dbosCtx Context, input string) (string, error) {
	return RunAsStep(dbosCtx, step1)
}

func step2(_ context.Context) (string, error) {
	return "", nil
}

func testStepWf2(dbosCtx Context, input string) (string, error) {
	return RunAsStep(dbosCtx, step2)
}

// genericStep is a generic step function that processes a value of any type
func genericStep[T any](_ context.Context, value T) (T, error) {
	return value, nil
}

// genericStepWorkflow uses a generic step function with both string and int types
func genericStepWorkflow(dbosCtx Context, input string) (string, error) {
	// Use the generic step with a string type
	result1, err := RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
		return genericStep(ctx, input+"-processed")
	})
	if err != nil {
		return "", err
	}

	// Use the generic step with an int type
	result2, err := RunAsStep(dbosCtx, func(ctx context.Context) (int, error) {
		return genericStep(ctx, 21)
	})
	if err != nil {
		return "", err
	}

	// Combine results
	return fmt.Sprintf("%s-%d", result1, result2*2), nil
}

// --- One-shot fault injection used by the step-ID-drift regression test ---
//
// faultPool wraps a Pool and, exactly once, makes the operation_outputs read
// inside checkOperationExecution fail with a retryable ("conn closed") error for
// a single target workflow. That forces retryWithResult to re-run the DB-layer
// closure.

type errRow struct{ err error }

func (r errRow) Scan(...any) error { return r.err }

type faultTx struct {
	Tx
	p *faultPool
}

func (t *faultTx) QueryRow(ctx context.Context, query string, args ...any) Row {
	target, _ := t.p.target.Load().(string)
	if target != "" && strings.Contains(query, "operation_outputs") &&
		len(args) > 0 && args[0] == any(target) &&
		t.p.fired.CompareAndSwap(false, true) {
		return errRow{errors.New("conn closed")} // retryable per postgresDialect.IsRetryable
	}
	return t.Tx.QueryRow(ctx, query, args...)
}

// faultPool is installed over sysDB.Pool() before Launch — while no goroutine
// reads the field — and stays for the whole test, so arming it later doesn't
// race pool readers such as the queue runner. Disarmed (empty target) it is a
// transparent pass-through.
type faultPool struct {
	Pool
	target atomic.Value // string: workflow ID whose operation_outputs read should fault; "" disarms
	fired  atomic.Bool  // ensures the fault triggers at most once per arm
}

func (p *faultPool) arm(workflowID string) {
	p.fired.Store(false)
	p.target.Store(workflowID)
}

func (p *faultPool) BeginTx(ctx context.Context, opts TxOptions) (Tx, error) {
	tx, err := p.Pool.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &faultTx{Tx: tx, p: p}, nil
}

// sleepStepIDDriftWorkflow does a single durable Sleep, which records exactly one
// step (DBOS.sleep) at function_id 0.
func sleepStepIDDriftWorkflow(ctx Context, _ string) (string, error) {
	if _, err := Sleep(ctx, time.Millisecond); err != nil {
		return "", err
	}
	return "ok", nil
}

// cancelFaultPool wraps a Pool and, once armed for a workflow, makes the next
// UPDATE that durably cancels that workflow fail with a retryable ("conn closed")
// error. Postgres and SQLite run the cancel in a transaction, through its Query, as
// it wakes the cancelled workflows' result waiters; CockroachDB runs it as a single
// data-modifying CTE through the pool's Query. Both are intercepted. The
// match is on the target's ID so the periodic timeout monitor, which also sets
// CANCELLED, cannot consume the fault. Disarmed (the default) it is a transparent
// pass-through.
type cancelFaultPool struct {
	Pool
	target atomic.Value // string: workflow ID whose cancel should fault; "" disarms
	fired  atomic.Bool
}

func (p *cancelFaultPool) arm(workflowID string) {
	p.fired.Store(false)
	p.target.Store(workflowID)
}

func (p *cancelFaultPool) isCancelUpdate(query string, args []any) bool {
	target, _ := p.target.Load().(string)
	return target != "" && strings.Contains(query, "workflow_status") && strings.Contains(query, "UPDATE") &&
		len(args) > 1 && args[0] == any(WorkflowStatusCancelled) && strings.Contains(fmt.Sprint(args[1]), target)
}

func (p *cancelFaultPool) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	if p.isCancelUpdate(query, args) && p.fired.CompareAndSwap(false, true) {
		return nil, errors.New("conn closed") // retryable per postgresDialect.IsRetryable
	}
	return p.Pool.Query(ctx, query, args...)
}

func (p *cancelFaultPool) BeginTx(ctx context.Context, opts TxOptions) (Tx, error) {
	tx, err := p.Pool.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &cancelFaultTx{Tx: tx, p: p}, nil
}

type cancelFaultTx struct {
	Tx
	p *cancelFaultPool
}

func (t *cancelFaultTx) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	if t.p.isCancelUpdate(query, args) && t.p.fired.CompareAndSwap(false, true) {
		return nil, errors.New("conn closed")
	}
	return t.Tx.Query(ctx, query, args...)
}

// childListHookPool runs the stored hook once, after the rows of the next query that
// lists workflows by parent are closed, on the pool or in a transaction it began.
type childListHookPool struct {
	Pool
	hook atomic.Pointer[func()]
}

func (p *childListHookPool) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	rows, err := p.Pool.Query(ctx, query, args...)
	return p.hooked(query, rows, err)
}

func (p *childListHookPool) BeginTx(ctx context.Context, opts TxOptions) (Tx, error) {
	tx, err := p.Pool.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &childListHookTx{Tx: tx, p: p}, nil
}

type childListHookTx struct {
	Tx
	p *childListHookPool
}

func (t *childListHookTx) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	rows, err := t.Tx.Query(ctx, query, args...)
	return t.p.hooked(query, rows, err)
}

func (p *childListHookPool) hooked(query string, rows Rows, err error) (Rows, error) {
	if err != nil || !strings.Contains(query, "parent_workflow_id IN") && !strings.Contains(query, "parent_workflow_id = ANY") {
		return rows, err
	}
	if hook := p.hook.Swap(nil); hook != nil {
		return &afterCloseRows{Rows: rows, afterClose: *hook}, nil
	}
	return rows, nil
}

type afterCloseRows struct {
	Rows
	afterClose func()
	once       sync.Once
}

func (r *afterCloseRows) Close() error {
	err := r.Rows.Close()
	r.once.Do(r.afterClose)
	return err
}

func insertPendingWorkflow(sysDB *sysdb.SysDB, tx Tx, id, parentID string) error {
	_, err := sysDB.InsertWorkflowStatus(context.Background(), sysdb.InsertWorkflowStatusDBInput{
		Status: models.WorkflowStatus{ID: id, Name: "tree", Status: WorkflowStatusPending, ParentWorkflowID: parentID, CreatedAt: time.Now(), UpdatedAt: time.Now()},
		Tx:     tx,
	})
	return err
}

// insertOwnedWorkflow commits a pending workflow and returns its owner token.
func insertOwnedWorkflow(t *testing.T, sysDB *sysdb.SysDB, id string) string {
	t.Helper()
	ctx := context.Background()
	tx, err := sysDB.Pool().BeginTx(ctx, sysdb.TxOptions{})
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	require.NoError(t, insertPendingWorkflow(sysDB, tx, id, ""))
	require.NoError(t, tx.Commit(ctx))
	return setWorkflowOwner(t, sysDB, id)
}

// startChildWorkflow starts a child the way its parent does: the child row and the
// parent's owner check commit in one transaction.
func startChildWorkflow(sysDB *sysdb.SysDB, parentID, parentXID, childID string) error {
	ctx := context.Background()
	tx, err := sysDB.Pool().BeginTx(ctx, sysdb.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := insertPendingWorkflow(sysDB, tx, childID, parentID); err != nil {
		return err
	}
	if err := sysDB.RecordChildWorkflow(ctx, sysdb.RecordChildWorkflowDBInput{
		ParentWorkflowID: parentID, ParentOwnerXID: parentXID, ChildWorkflowID: childID, StepName: "child", StartedAt: time.Now(), Tx: tx,
	}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Transaction-level conflicts inside a transactional step. The step function fails
// with a conflict that only a fresh transaction can clear; the step must run again in a
// new transaction and record the eventual success, never the conflict.
const (
	txnConflictProbeTable      = "txn_conflict_probe"
	txnConflictConcurrentWrite = "concurrent-update" // 40001 from a committed concurrent update
	txnConflictDeadlock        = "deadlock"          // 40P01 from a lock cycle with another session
)

var (
	txnConflictAttempts    atomic.Int32
	txnConflictPool        Pool       // a second connection to the system database, set by the sub-suite
	txnConflictPartnerDone chan error // the deadlock partner's outcome, set by the first attempt
)

// txnConflictWorkflow runs one transactional step. Input is "<iso>|<mode>": iso is the
// IsoLevel's integer value; mode is one of the txnConflict* conflicts to provoke on the
// first attempt. The second attempt writes +10 to the step's rows; the other session
// writes +1, so every row ends at 11 once both have committed exactly once.
func txnConflictWorkflow(ctx Context, input string) (string, error) {
	isoStr, mode, _ := strings.Cut(input, "|")
	iso, err := strconv.Atoi(isoStr)
	if err != nil {
		return "", err
	}
	wfID, err := GetWorkflowID(ctx)
	if err != nil {
		return "", err
	}
	rowA, rowB := wfID+"-a", wfID+"-b"
	return runAsTxn(ctx, func(c context.Context, tx Tx) (string, error) {
		attempt := txnConflictAttempts.Add(1)
		switch mode {
		case txnConflictConcurrentWrite:
			// Take this transaction's snapshot of the row, then let another connection
			// commit a write to it. Under REPEATABLE READ and SERIALIZABLE the update
			// below then fails with 40001, which no savepoint rollback can clear.
			var v int
			if err := tx.QueryRow(c, `SELECT v FROM `+txnConflictProbeTable+` WHERE k = $1`, rowA).Scan(&v); err != nil {
				return "", err
			}
			if attempt == 1 {
				if _, err := txnConflictPool.Exec(c, `UPDATE `+txnConflictProbeTable+` SET v = v + 1 WHERE k = $1`, rowA); err != nil {
					return "", err
				}
			}
			if _, err := tx.Exec(c, `UPDATE `+txnConflictProbeTable+` SET v = v + 10 WHERE k = $1`, rowA); err != nil {
				return "", err
			}
			return "ok", nil
		case txnConflictDeadlock:
			if attempt == 1 {
				return "", txnConflictProvokeDeadlock(c, tx, rowA, rowB)
			}
			if _, err := tx.Exec(c, `UPDATE `+txnConflictProbeTable+` SET v = v + 10 WHERE k IN ($1, $2)`, rowA, rowB); err != nil {
				return "", err
			}
			return "ok", nil
		default:
			return "", fmt.Errorf("unknown conflict mode %q", mode)
		}
	}, WithTxIsolation(IsoLevel(iso)))
}

// txnConflictProvokeDeadlock drives tx into a genuine deadlock with a partner session
// and returns the 40P01 Postgres raises in tx. Postgres aborts the session whose own
// deadlock check finds the cycle, and a session checks once, deadlock_timeout after it
// starts waiting. So the partner is made to wait first: its check finds no cycle and it
// keeps waiting. tx then closes the cycle, and its check is the one that fires.
//
// Afterwards tx holds nothing, the partner commits its +1 to both rows once tx rolls
// back, and its outcome is left in txnConflictPartnerDone.
func txnConflictProvokeDeadlock(c context.Context, tx Tx, rowA, rowB string) error {
	// deadlock_timeout can only be lowered by a superuser; otherwise live with the default.
	deadlockTimeout := time.Second
	var superuser string
	if err := tx.QueryRow(c, `SELECT current_setting('is_superuser')`).Scan(&superuser); err != nil {
		return err
	}
	if superuser == "on" {
		deadlockTimeout = 100 * time.Millisecond
		if _, err := tx.Exec(c, `SET LOCAL deadlock_timeout = '100ms'`); err != nil {
			return err
		}
	}
	// tx locks A.
	if _, err := tx.Exec(c, `UPDATE `+txnConflictProbeTable+` SET v = v + 10 WHERE k = $1`, rowA); err != nil {
		return err
	}

	// The partner locks B, then waits for A. Its own context: the step's ends with the attempt.
	bg := context.Background()
	partner, err := txnConflictPool.BeginTx(bg, TxOptions{})
	if err != nil {
		return err
	}
	var partnerPID int
	if err := partner.QueryRow(bg, `SELECT pg_backend_pid()`).Scan(&partnerPID); err != nil {
		return errors.Join(err, partner.Rollback(bg))
	}
	if superuser == "on" {
		if _, err := partner.Exec(bg, `SET LOCAL deadlock_timeout = '100ms'`); err != nil {
			return errors.Join(err, partner.Rollback(bg))
		}
	}
	if _, err := partner.Exec(bg, `UPDATE `+txnConflictProbeTable+` SET v = v + 1 WHERE k = $1`, rowB); err != nil {
		return errors.Join(err, partner.Rollback(bg))
	}
	done := make(chan error, 1)
	txnConflictPartnerDone = done
	go func() {
		if _, err := partner.Exec(bg, `UPDATE `+txnConflictProbeTable+` SET v = v + 1 WHERE k = $1`, rowA); err != nil {
			done <- errors.Join(err, partner.Rollback(bg))
			return
		}
		done <- partner.Commit(bg)
	}()

	// Wait until the partner is blocked on A, then let its one deadlock check come and go.
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiting bool
		if err := txnConflictPool.QueryRow(c, `SELECT COALESCE(wait_event_type = 'Lock', false) FROM pg_stat_activity WHERE pid = $1`, partnerPID).Scan(&waiting); err != nil {
			return err
		}
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			return errors.New("the deadlock partner never blocked on row A")
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(2 * deadlockTimeout)

	// Close the cycle: tx waits for B, its check finds the cycle, and Postgres aborts tx.
	if _, err := tx.Exec(c, `UPDATE `+txnConflictProbeTable+` SET v = v + 10 WHERE k = $1`, rowB); err != nil {
		return err
	}
	return errors.New("expected a deadlock, but the update on row B went through")
}

func TestSteps(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Create workflows with executor
	RegisterWorkflow(dbosCtx, stepWithinAStepWorkflow)
	RegisterWorkflow(dbosCtx, stepRetryWorkflow)
	RegisterWorkflow(dbosCtx, testStepWf1)
	RegisterWorkflow(dbosCtx, testStepWf2)
	RegisterWorkflow(dbosCtx, genericStepWorkflow)
	RegisterWorkflow(dbosCtx, retryPredicateWorkflow)
	// Create a workflow that uses custom step names
	customNameWorkflow := func(dbosCtx Context, input string) (string, error) {
		// Run a step with a custom name
		result1, err := RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
			return "custom-step-1-result", nil
		}, WithStepName("MyCustomStep1"))
		if err != nil {
			return "", err
		}

		// Run another step with a different custom name
		result2, err := RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
			return "custom-step-2-result", nil
		}, WithStepName("MyCustomStep2"))
		if err != nil {
			return "", err
		}

		return result1 + "-" + result2, nil
	}

	RegisterWorkflow(dbosCtx, customNameWorkflow)

	// Fixtures for GetResultWithinStepIsNotACheckpoint: getResultTargetWf is the
	// workflow whose result is awaited from inside a step body; awaitInStepWf does
	// the awaiting and then runs an ordinary sibling step after it.
	getResultTargetWf := func(_ Context, input string) (string, error) {
		return input + "-done", nil
	}
	RegisterWorkflow(dbosCtx, getResultTargetWf)

	awaitInStepWf := func(ctx Context, targetID string) (string, error) {
		awaited, err := RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
			// A step body only receives a context.Context; reaching a DBOS
			// operation from there means asserting it back to dbos.Context,
			// which hands RetrieveWorkflow the step-scoped workflow state.
			dbosStepCtx, ok := stepCtx.(Context)
			if !ok {
				return "", fmt.Errorf("expected step context to be a dbos.Context, got %T", stepCtx)
			}
			handle, err := RetrieveWorkflow[string](dbosStepCtx, targetID)
			if err != nil {
				return "", fmt.Errorf("failed to retrieve target workflow: %w", err)
			}
			return handle.GetResult()
		}, WithStepName("awaitInStep"))
		if err != nil {
			return "", fmt.Errorf("awaitInStep failed: %w", err)
		}

		sibling, err := RunAsStep(ctx, func(_ context.Context) (string, error) {
			return "sibling", nil
		}, WithStepName("siblingStep"))
		if err != nil {
			return "", fmt.Errorf("siblingStep failed: %w", err)
		}
		return awaited + "/" + sibling, nil
	}
	RegisterWorkflow(dbosCtx, awaitInStepWf)

	// A schedule the within-step tests can read and update. PauseSchedule and
	// ResumeSchedule read it before writing, and GetSchedule needs a real target, so
	// it must exist before either test runs. The cron is a once-a-year date so the
	// scheduler never fires it during the test.
	const scheduleForStepTests = "sched-in-step"

	// Fixture for OpsRejectedWithinStep: invokes one rejected operation from inside
	// a step body and reports the error it gets back, so the step itself succeeds
	// and the assertions can read the message.
	type opInStepInput struct {
		Op       string
		TargetID string
	}
	opInStepWf := func(ctx Context, input opInStepInput) (string, error) {
		return RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
			dbosStepCtx, ok := stepCtx.(Context)
			if !ok {
				return "", fmt.Errorf("expected step context to be a dbos.Context, got %T", stepCtx)
			}
			var err error
			switch input.Op {
			case "closeStream":
				err = CloseStream(dbosStepCtx, "stream-key")
			case "cancelWorkflow":
				err = CancelWorkflow(dbosStepCtx, input.TargetID)
			case "cancelWorkflows":
				err = CancelWorkflows(dbosStepCtx, []string{input.TargetID})
			case "setWorkflowAttributes":
				err = SetWorkflowAttributes(dbosStepCtx, input.TargetID, map[string]any{"k": "v"})
			case "setWorkflowDelay":
				err = SetWorkflowDelay(dbosStepCtx, input.TargetID, WithDelayDuration(time.Second))
			case "deleteWorkflow":
				err = DeleteWorkflow(dbosStepCtx, input.TargetID)
			case "deleteWorkflows":
				err = DeleteWorkflows(dbosStepCtx, []string{input.TargetID})
			case "resumeWorkflow":
				_, err = ResumeWorkflow[string](dbosStepCtx, input.TargetID)
			case "forkWorkflow":
				_, err = ForkWorkflow[string](dbosStepCtx, ForkWorkflowInput{OriginalWorkflowID: input.TargetID})
			case "createSchedule":
				err = CreateSchedule(dbosStepCtx, ScheduleSpec{
					ScheduleName: scheduleForStepTests,
					Schedule:     "*/1 * * * * *",
					WorkflowName: "some-workflow",
				})
			case "pauseSchedule":
				err = PauseSchedule(dbosStepCtx, scheduleForStepTests)
			case "resumeSchedule":
				err = ResumeSchedule(dbosStepCtx, scheduleForStepTests)
			case "deleteSchedule":
				err = DeleteSchedule(dbosStepCtx, scheduleForStepTests)
			case "go":
				_, err = Go(dbosStepCtx, func(context.Context) (string, error) {
					return "nested", nil
				})
			default:
				return "", fmt.Errorf("unknown op %q", input.Op)
			}
			if err != nil {
				return err.Error(), nil
			}
			return "unexpected: no error", nil
		}, WithStepName("opInStep"))
	}
	RegisterWorkflow(dbosCtx, opInStepWf)

	// Fixture for ReadOnlyOpsAllowedWithinStep: calls every read-only system-database
	// operation from inside a step body. All go through RunAsStep, so nesting them is
	// a plain function call.
	readsInStepWf := func(ctx Context, _ string) (string, error) {
		return RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
			dbosStepCtx, ok := stepCtx.(Context)
			if !ok {
				return "", fmt.Errorf("expected step context to be a dbos.Context, got %T", stepCtx)
			}
			wfID, err := GetWorkflowID(dbosStepCtx)
			if err != nil {
				return "", err
			}
			if _, err := ListWorkflows(dbosStepCtx, WithFilterWorkflowIDs(wfID)); err != nil {
				return "", fmt.Errorf("listWorkflows: %w", err)
			}
			if _, err := GetWorkflowSteps(dbosStepCtx, wfID); err != nil {
				return "", fmt.Errorf("getWorkflowSteps: %w", err)
			}
			if _, err := RetrieveWorkflow[string](dbosStepCtx, wfID); err != nil {
				return "", fmt.Errorf("retrieveWorkflow: %w", err)
			}
			if _, err := GetWorkflowAggregates(dbosStepCtx, GetWorkflowAggregatesInput{
				GroupByStatus: true,
				SelectCount:   true,
			}); err != nil {
				return "", fmt.Errorf("getWorkflowAggregates: %w", err)
			}
			if _, err := GetStepAggregates(dbosStepCtx, GetStepAggregatesInput{
				GroupByFunctionName: true,
				SelectCount:         true,
			}); err != nil {
				return "", fmt.Errorf("getStepAggregates: %w", err)
			}
			if _, err := ListSchedules(dbosStepCtx); err != nil {
				return "", fmt.Errorf("listSchedules: %w", err)
			}
			if _, err := GetSchedule(dbosStepCtx, scheduleForStepTests); err != nil {
				return "", fmt.Errorf("getSchedule: %w", err)
			}
			if err := WriteStream(dbosStepCtx, "stream-from-step", "v"); err != nil {
				return "", fmt.Errorf("writeStream: %w", err)
			}
			if err := SetEvent(dbosStepCtx, "event-from-step", "v"); err != nil {
				return "", fmt.Errorf("setEvent: %w", err)
			}
			return "reads-ok", nil
		}, WithStepName("readsInStep"))
	}
	RegisterWorkflow(dbosCtx, readsInStepWf)

	// A workflow that mistakenly runs its step with the outer executor context
	// (captured from the closure) instead of the workflow context it is handed.
	wrongCtxWorkflow := func(_ Context, input string) (string, error) {
		return RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
			return simpleStep(ctx)
		})
	}
	RegisterWorkflow(dbosCtx, wrongCtxWorkflow, WithWorkflowName("wrongCtxWorkflow"))

	// Single-step workflow for the RecordOperationResultIdempotency subtest.
	recordOpResultWf := func(ctx Context, _ string) (string, error) {
		return RunAsStep(ctx, func(_ context.Context) (string, error) {
			return "step-output", nil
		})
	}
	RegisterWorkflow(dbosCtx, recordOpResultWf, WithWorkflowName("recordOpResultWf"))

	// Define user-defined types for testing serialization
	type StepInput struct {
		Name      string            `json:"name"`
		Count     int               `json:"count"`
		Active    bool              `json:"active"`
		Metadata  map[string]string `json:"metadata"`
		CreatedAt time.Time         `json:"created_at"`
	}

	type StepOutput struct {
		ProcessedName string    `json:"processed_name"`
		TotalCount    int       `json:"total_count"`
		Success       bool      `json:"success"`
		ProcessedAt   time.Time `json:"processed_at"`
		Details       []string  `json:"details"`
	}

	// Create a step function that accepts StepInput and returns StepOutput
	processUserObjectStep := func(_ context.Context, input StepInput) (StepOutput, error) {
		// Process the input and create output
		output := StepOutput{
			ProcessedName: fmt.Sprintf("Processed_%s", input.Name),
			TotalCount:    input.Count * 2,
			Success:       input.Active,
			ProcessedAt:   time.Now(),
			Details:       []string{"step1", "step2", "step3"},
		}

		// Verify input was correctly deserialized
		if input.Metadata == nil {
			return StepOutput{}, fmt.Errorf("metadata map was not properly deserialized")
		}

		return output, nil
	}

	// Create a workflow that uses the step with user-defined objects
	userObjectWorkflow := func(dbosCtx Context, workflowInput string) (string, error) {
		// Create input for the step
		stepInput := StepInput{
			Name:   workflowInput,
			Count:  42,
			Active: true,
			Metadata: map[string]string{
				"key1": "value1",
				"key2": "value2",
			},
			CreatedAt: time.Now(),
		}

		// Run the step with user-defined input and output
		output, err := RunAsStep(dbosCtx, func(ctx context.Context) (StepOutput, error) {
			return processUserObjectStep(ctx, stepInput)
		})
		if err != nil {
			return "", fmt.Errorf("step failed: %w", err)
		}

		// Verify the output was correctly returned
		if output.ProcessedName == "" {
			return "", fmt.Errorf("output ProcessedName is empty")
		}
		if output.TotalCount != 84 {
			return "", fmt.Errorf("expected TotalCount to be 84, got %d", output.TotalCount)
		}
		if len(output.Details) != 3 {
			return "", fmt.Errorf("expected 3 details, got %d", len(output.Details))
		}

		return "", nil
	}
	// Register the workflow
	RegisterWorkflow(dbosCtx, userObjectWorkflow)

	RegisterWorkflow(dbosCtx, sleepStepIDDriftWorkflow)

	var interruptedStepAttempts atomic.Int64
	interruptedStepStarted := NewEvent()
	interruptibleStepWorkflow := func(ctx Context, _ string) (string, error) {
		return RunAsStep(ctx, func(ctx context.Context) (string, error) {
			if interruptedStepAttempts.Add(1) == 1 {
				interruptedStepStarted.Set()
				<-ctx.Done()
				return "", ctx.Err()
			}
			return "completed", nil
		})
	}
	RegisterWorkflow(dbosCtx, interruptibleStepWorkflow)

	// Child that accepts preemption: the first attempt blocks until cancelled,
	// later attempts complete.
	var awaitedChildExecutions atomic.Int64
	awaitedChildStarted := NewEvent()
	awaitedChildWorkflow := func(ctx Context, _ string) (string, error) {
		if awaitedChildExecutions.Add(1) == 1 {
			awaitedChildStarted.Set()
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "child-result", nil
	}
	RegisterWorkflow(dbosCtx, awaitedChildWorkflow)

	awaitingParentWorkflow := func(ctx Context, _ string) (string, error) {
		childHandle, err := RunWorkflow(ctx, awaitedChildWorkflow, "")
		if err != nil {
			return "", err
		}
		return childHandle.GetResult()
	}
	RegisterWorkflow(dbosCtx, awaitingParentWorkflow)

	// Child that ignores cancellation and completes once released.
	var stubbornChildExecutions atomic.Int64
	stubbornChildStarted := NewEvent()
	stubbornChildRelease := make(chan struct{})
	stubbornChildWorkflow := func(ctx Context, _ string) (string, error) {
		stubbornChildExecutions.Add(1)
		stubbornChildStarted.Set()
		<-stubbornChildRelease
		return "child-result", nil
	}
	RegisterWorkflow(dbosCtx, stubbornChildWorkflow)

	stubbornParentWorkflow := func(ctx Context, _ string) (string, error) {
		childHandle, err := RunWorkflow(ctx, stubbornChildWorkflow, "")
		if err != nil {
			return "", err
		}
		res, err := childHandle.GetResult()
		if err != nil {
			return "", err
		}
		return RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
			if stepCtx.Err() != nil {
				return "", stepCtx.Err()
			}
			return res + "-done", nil
		})
	}
	RegisterWorkflow(dbosCtx, stubbornParentWorkflow)

	// Child cancelled via the API while the parent stays healthy: blocks until
	// released, then observes its cancellation at the next step boundary.
	var apiCancelledChildID string
	apiCancelChildStarted := NewEvent()
	apiCancelChildRelease := make(chan struct{})
	apiCancelChildWorkflow := func(ctx Context, _ string) (string, error) {
		id, err := GetWorkflowID(ctx)
		if err != nil {
			return "", err
		}
		apiCancelledChildID = id
		apiCancelChildStarted.Set()
		<-apiCancelChildRelease
		return RunAsStep(ctx, func(context.Context) (string, error) {
			return "child-result", nil
		})
	}
	RegisterWorkflow(dbosCtx, apiCancelChildWorkflow)

	apiCancelParentWorkflow := func(ctx Context, _ string) (string, error) {
		childHandle, err := RunWorkflow(ctx, apiCancelChildWorkflow, "")
		if err != nil {
			return "", err
		}
		return childHandle.GetResult()
	}
	RegisterWorkflow(dbosCtx, apiCancelParentWorkflow)

	// Two executions block in this step until released together; the first is
	// the original dispatch, the second the one a resume dequeues. Used by
	// StaleRunContextCancelDoesNotTouchTheRow.
	var resumeCancelExecs atomic.Int64
	resumeCancelFirstStarted := NewEvent()
	resumeCancelSecondStarted := NewEvent()
	resumeCancelRelease := make(chan struct{})
	resumeCancelWorkflow := func(ctx Context, _ string) (string, error) {
		return RunAsStep(ctx, func(context.Context) (string, error) {
			if resumeCancelExecs.Add(1) == 1 {
				resumeCancelFirstStarted.Set()
			} else {
				resumeCancelSecondStarted.Set()
			}
			<-resumeCancelRelease
			return "ok", nil
		})
	}
	RegisterWorkflow(dbosCtx, resumeCancelWorkflow, WithWorkflowName("resume-cancel-workflow"))

	// A step that writes an event and a stream once released, keeping each
	// write's error. Used by StaleStepWritesAreRefused.
	staleWritesStarted := NewEvent()
	staleWritesRelease := make(chan struct{})
	var staleSetEventErr, staleWriteStreamErr error
	staleWritesWorkflow := func(ctx Context, _ string) (string, error) {
		return RunAsStep(ctx, func(ctx context.Context) (string, error) {
			staleWritesStarted.Set()
			<-staleWritesRelease
			staleSetEventErr = SetEvent(ctx.(Context), "key", "stale")
			staleWriteStreamErr = WriteStream(ctx.(Context), "key", "stale")
			return "done", nil
		})
	}
	RegisterWorkflow(dbosCtx, staleWritesWorkflow)
	RegisterWorkflow(dbosCtx, stepTimingParentWorkflow)
	RegisterWorkflow(dbosCtx, stepTimingChildWorkflow)
	RegisterWorkflow(dbosCtx, txnConflictWorkflow)

	// Installed before Launch so no goroutine reads sysDB.Pool() concurrently
	// with the swap; armed on demand by StepIDNotReallocatedOnDBRetry.
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
	stepsFaultPool := &faultPool{Pool: sysDB.Pool()}
	sysDB.SetPool(stepsFaultPool)

	err := Launch(dbosCtx)
	require.NoError(t, err, "failed to launch DBOS")

	// Once-a-year cron, so the scheduler never fires it while the tests run.
	require.NoError(t, CreateSchedule(dbosCtx, ScheduleSpec{
		ScheduleName: scheduleForStepTests,
		Schedule:     "0 0 0 1 1 *",
		WorkflowName: "some-workflow",
	}), "failed to create the schedule the within-step tests read")

	t.Run("StepsMustRunInsideWorkflows", func(t *testing.T) {
		// Attempt to run a step outside of a workflow context
		_, err := RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
			return simpleStep(ctx)
		})
		require.Error(t, err, "expected error when running step outside of workflow context, but got none")

		// Check the error type
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)

		require.Equal(t, ErrorCodeStepExecution, dbosErr.Code, "expected error code to be ErrorCodeStepExecution, got %v", dbosErr.Code)

		// Test the specific message from the 3rd argument
		expectedMessagePart := "workflow state not found in context: are you running this step within a workflow?"
		require.Contains(t, err.Error(), expectedMessagePart, "expected error message to contain %q, but got %q", expectedMessagePart, err.Error())
	})

	t.Run("WorkflowCallsStepWithWrongContext", func(t *testing.T) {
		// The workflow runs its step with the outer executor context, which carries no
		// workflow state, so the step must fail with a clear ErrorCodeStepExecution.
		handle, err := RunWorkflow(dbosCtx, wrongCtxWorkflow, "echo")
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.Error(t, err)
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		require.Equal(t, ErrorCodeStepExecution, dbosErr.Code)
		require.ErrorContains(t, err, "workflow state not found in context")
	})

	t.Run("GuardRejectsNonStepContext", func(t *testing.T) {
		// checkStepContext is the last-line guard ensuring the step body only ever runs
		// with the DBOS-provided step context (isWithinStep == true).

		// A plain workflow context (isWithinStep == false) is not a valid step context.
		wfCtx := WithValue(dbosCtx, workflowStateKey, &workflowState{workflowID: "wf-1"})
		err := checkStepContext(wfCtx, "wf-1", "myStep")
		require.Error(t, err)
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		require.Equal(t, ErrorCodeStepExecution, dbosErr.Code)
		require.ErrorContains(t, err, "step must use the context.Context received from its dbos.Func closure")

		// A context with no workflow state at all is also rejected.
		err = checkStepContext(dbosCtx, "wf-1", "myStep")
		require.Error(t, err)
		require.ErrorContains(t, err, "step must use the context.Context received from its dbos.Func closure")

		// A proper step context passes.
		stepCtx := WithValue(dbosCtx, workflowStateKey, &workflowState{workflowID: "wf-1", isWithinStep: true})
		require.NoError(t, checkStepContext(stepCtx, "wf-1", "myStep"))
	})

	t.Run("StepWithinAStepAreJustFunctions", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, stepWithinAStepWorkflow, "test")
		require.NoError(t, err, "failed to run step within a step")
		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from step within a step")
		assert.Equal(t, "from step", result)

		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to list steps")
		require.Len(t, steps, 1, "expected 1 step, got %d", len(steps))
	})

	// Awaiting a workflow handle from inside a step body is rejected, like Send,
	// Recv and Debounce are.
	//
	// Spawning a child from within a step is blocked, but RetrieveWorkflow is
	// allowed -- RunAsStep passes straight through when isWithinStep -- and the
	// polling handle it returns is bound to the context it was called with. Called
	// with the step context, that handle's workflow state is the *step's* own
	// state, whose stepID is the enclosing step's function_id, not the workflow's
	// step counter. Checkpointing DBOS.getResult at stepID+1 from there would
	// collide twice over:
	//
	//   - nextStepID() mutates the step's own stepID in place from N to N+1, and
	//     RunAsStep reads it only after the body returns, so the enclosing step
	//     would checkpoint itself at N+1, on top of the DBOS.getResult row.
	//   - N+1 is also the ID the next sibling step of the workflow claims.
	//
	// Rejecting the await keeps both IDs intact, so the workflow fails with a clear
	// ErrorCodeStepExecution instead of an ErrorCodeUnexpectedStep determinism
	// error from the collision.
	t.Run("GetResultWithinStepIsRejected", func(t *testing.T) {
		targetHandle, err := RunWorkflow(dbosCtx, getResultTargetWf, "target")
		require.NoError(t, err, "failed to start target workflow")
		targetResult, err := targetHandle.GetResult()
		require.NoError(t, err, "failed to get target workflow result")
		require.Equal(t, "target-done", targetResult)

		handle, err := RunWorkflow(dbosCtx, awaitInStepWf, targetHandle.GetWorkflowID())
		require.NoError(t, err, "failed to start awaiting workflow")
		_, err = handle.GetResult()
		require.Error(t, err, "expected awaiting a handle inside a step to be rejected")

		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		require.Equal(t, ErrorCodeStepExecution, dbosErr.Code)
		require.ErrorContains(t, err, "cannot call GetResult within a step")

		// The guard fires before any checkpoint, so the only recorded step is the
		// enclosing one, still at function_id 0 and carrying the error. Nothing was
		// written at function_id 1: no DBOS.getResult row, and the sibling step is
		// never reached because the workflow fails first.
		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 1, "expected exactly 1 recorded step, got %+v", steps)
		require.Equal(t, 0, steps[0].StepID)
		require.Equal(t, "awaitInStep", steps[0].StepName)
		require.NotNil(t, steps[0].Error, "expected the enclosing step to record the guard error")
	})

	// Operations that are allowed inside a step body: every read (they go through
	// RunAsStep) plus WriteStream and SetEvent (dedicated from-step paths). Nesting
	// one is a plain function call: it runs, records no checkpoint of its own, and
	// consumes no step ID -- exactly like a step within a step.
	t.Run("ReadOnlyOpsAllowedWithinStep", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, readsInStepWf, "")
		require.NoError(t, err, "failed to start workflow")
		result, err := handle.GetResult()
		require.NoError(t, err, "read-only operations must be callable from inside a step")
		require.Equal(t, "reads-ok", result)

		// Only the enclosing step is recorded: the nested reads checkpointed nothing.
		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 1, "expected exactly 1 recorded step, got %+v", steps)
		require.Equal(t, 0, steps[0].StepID)
		require.Equal(t, "readsInStep", steps[0].StepName)
	})

	// Operations that are refused inside a step body rather than passing through
	// like the reads above. Writes to the system database go through runAsTxn,
	// which rejects them; Go is rejected because the workflow state it would
	// allocate a step ID from is the enclosing step's own, so nextStepID() would
	// shift that step's function_id from N to N+1 -- away from the N its
	// CheckOperationExecution looked up, and onto the ID its next sibling claims.
	// Either way the operation records nothing and consumes no step ID.
	t.Run("OpsRejectedWithinStep", func(t *testing.T) {
		forkTarget, err := RunWorkflow(dbosCtx, getResultTargetWf, "fork-target")
		require.NoError(t, err, "failed to start fork target workflow")
		_, err = forkTarget.GetResult()
		require.NoError(t, err, "failed to complete fork target workflow")

		// opName is the name the rejection message reports: the internal step name
		// for the runAsTxn ops, the exported API name for Go.
		for _, tc := range []struct{ op, opName string }{
			{"closeStream", "DBOS.closeStream"},
			{"cancelWorkflow", "DBOS.cancelWorkflow"},
			{"cancelWorkflows", "DBOS.cancelWorkflows"},
			{"setWorkflowAttributes", "DBOS.updateWorkflowAttributes"},
			{"setWorkflowDelay", "DBOS.setWorkflowDelay"},
			{"deleteWorkflow", "DBOS.deleteWorkflow"},
			{"deleteWorkflows", "DBOS.deleteWorkflows"},
			{"resumeWorkflow", "DBOS.resumeWorkflow"},
			{"forkWorkflow", "DBOS.forkWorkflow"},
			{"createSchedule", "DBOS.createSchedule"},
			{"pauseSchedule", "DBOS.pauseSchedule"},
			{"resumeSchedule", "DBOS.resumeSchedule"},
			{"deleteSchedule", "DBOS.deleteSchedule"},
			{"go", "Go"},
		} {
			t.Run(tc.op, func(t *testing.T) {
				handle, err := RunWorkflow(dbosCtx, opInStepWf, opInStepInput{
					Op:       tc.op,
					TargetID: forkTarget.GetWorkflowID(),
				})
				require.NoError(t, err, "failed to start workflow")
				result, err := handle.GetResult()
				require.NoError(t, err, "the enclosing step reports the error, so the workflow succeeds")
				require.Contains(t, result, fmt.Sprintf("cannot call %s within a step", tc.opName),
					"expected %s to be rejected inside a step", tc.op)

				// The rejection is the enclosing step's only outcome: the operation
				// itself never got a checkpoint, and consumed no step ID. For Go this
				// is also what proves the enclosing step still checkpoints at its own
				// function_id 0 rather than the 1 an allocation would have shifted it to.
				steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
				require.NoError(t, err, "failed to get workflow steps")
				require.Len(t, steps, 1, "expected exactly 1 recorded step, got %+v", steps)
				require.Equal(t, 0, steps[0].StepID)
				require.Equal(t, "opInStep", steps[0].StepName)
			})
		}
	})

	t.Run("StepRetryWithExponentialBackoff", func(t *testing.T) {
		// Reset the global counters before test
		stepRetryAttemptCount = 0
		stepIdempotencyCounter = 0

		// Execute the workflow
		handle, err := RunWorkflow(dbosCtx, stepRetryWorkflow, "test")
		require.NoError(t, err, "failed to start retry workflow")

		_, err = handle.GetResult()
		require.Error(t, err, "expected error from failing workflow but got none")

		// Verify the step was called exactly 6 times (max attempts + 1 initial attempt)
		assert.Equal(t, 6, stepRetryAttemptCount, "expected 6 attempts")

		// Verify the error is a ErrorCodeMaxStepRetriesExceeded error
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)

		assert.Equal(t, ErrorCodeMaxStepRetriesExceeded, dbosErr.Code, "expected error code to be ErrorCodeMaxStepRetriesExceeded")

		// Verify the error contains the step name and max retries
		expectedErrorMessage := "has exceeded its maximum of 5 retries"
		assert.Contains(t, dbosErr.Message, expectedErrorMessage, "expected error message to contain expected text")

		// Verify each error message is present in the joined error
		for i := 1; i <= 5; i++ {
			expectedMsg := fmt.Sprintf("always fails - attempt %d", i)
			assert.Contains(t, dbosErr.Error(), expectedMsg, "expected joined error to contain expected message")
		}

		// Verify the wrapping contract itself (not just the formatted message):
		// the error must match the ErrorCodeMaxStepRetriesExceeded code via errors.Is, and
		// the underlying step errors must remain reachable through Unwrap. This
		// last check fails if models.NewMaxStepRetriesExceededError stops setting wrappedErr.
		assert.True(t, errors.Is(err, ErrMaxStepRetriesExceeded), "expected errors.Is to match ErrorCodeMaxStepRetriesExceeded code")
		assert.True(t, errors.Is(err, errStepRetrySentinel), "expected underlying step error to be reachable via errors.Is (Unwrap chain)")

		// Verify that the failed step was still recorded in the database
		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")

		require.Len(t, steps, 2, "expected 2 recorded steps")

		// Verify the second step has the error
		step := steps[1]
		require.NotNil(t, step.Error, "expected error in recorded step, got none")

		assert.Equal(t, dbosErr.Error(), step.Error.Error(), "expected recorded step error to match joined error")

		// Verify the idempotency step was executed only once
		assert.Equal(t, 1, stepIdempotencyCounter, "expected idempotency step to be executed only once")
	})

	t.Run("RetryPredicateStopsOnNonRetryableError", func(t *testing.T) {
		retryPredicateAttemptCount = 0
		handle, err := RunWorkflow(dbosCtx, retryPredicateWorkflow, "")
		require.NoError(t, err)

		_, err = handle.GetResult()
		require.Error(t, err, "expected error from non-retryable failure")
		// attempt 1 = transient (retried), attempt 2 = permanent (predicate returns false - stop)
		assert.Equal(t, 2, retryPredicateAttemptCount, "expected exactly 2 attempts before predicate stopped retrying")
		assert.Contains(t, err.Error(), "permanent failure")
	})

	t.Run("checkStepName", func(t *testing.T) {
		// Run first workflow with custom step name
		handle1, err := RunWorkflow(dbosCtx, testStepWf1, "test-input-1")
		require.NoError(t, err, "failed to run testStepWf1")
		_, err = handle1.GetResult()
		require.NoError(t, err, "failed to get result from testStepWf1")

		// Run second workflow with custom step name
		handle2, err := RunWorkflow(dbosCtx, testStepWf2, "test-input-2")
		require.NoError(t, err, "failed to run testStepWf2")
		_, err = handle2.GetResult()
		require.NoError(t, err, "failed to get result from testStepWf2")

		// Get workflow steps for first workflow and check step name
		steps1, err := GetWorkflowSteps(dbosCtx, handle1.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps for testStepWf1")
		require.Len(t, steps1, 1, "expected 1 step in testStepWf1")
		s1 := steps1[0]
		expectedStepName1 := runtime.FuncForPC(reflect.ValueOf(step1).Pointer()).Name()
		assert.Equal(t, expectedStepName1, s1.StepName, "expected step name to match runtime function name")

		// Get workflow steps for second workflow and check step name
		steps2, err := GetWorkflowSteps(dbosCtx, handle2.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps for testStepWf2")
		require.Len(t, steps2, 1, "expected 1 step in testStepWf2")
		s2 := steps2[0]
		expectedStepName2 := runtime.FuncForPC(reflect.ValueOf(step2).Pointer()).Name()
		assert.Equal(t, expectedStepName2, s2.StepName, "expected step name to match runtime function name")
	})

	t.Run("customStepNames", func(t *testing.T) {

		// Execute the workflow
		handle, err := RunWorkflow(dbosCtx, customNameWorkflow, "test-input")
		require.NoError(t, err, "failed to run workflow with custom step names")

		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from workflow with custom step names")
		assert.Equal(t, "custom-step-1-result-custom-step-2-result", result)

		// Verify the custom step names were recorded
		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 2, "expected 2 steps")

		// Check that the first step has the custom name
		assert.Equal(t, "MyCustomStep1", steps[0].StepName, "expected first step to have custom name")
		assert.Equal(t, 0, steps[0].StepID)

		// Check that the second step has the custom name
		assert.Equal(t, "MyCustomStep2", steps[1].StepName, "expected second step to have custom name")
		assert.Equal(t, 1, steps[1].StepID)
	})

	t.Run("stepsOutputEncoding", func(t *testing.T) {
		// Execute the workflow
		handle, err := RunWorkflow(dbosCtx, userObjectWorkflow, "TestObject")
		require.NoError(t, err, "failed to run workflow with user-defined objects")

		// Get the result
		_, err = handle.GetResult()
		require.NoError(t, err, "failed to get result from workflow")

		// Verify the step was recorded
		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 1, "expected 1 step")

		// Verify step output was properly serialized and stored
		step := steps[0]
		require.NotNil(t, step.Output, "step output should not be nil")
		assert.Nil(t, step.Error)

		// Listing paths return default-JSON rows as raw JSON strings
		var storedOutput StepOutput
		err = json.Unmarshal([]byte(step.Output.(string)), &storedOutput)
		require.NoError(t, err, "failed to decode step output to StepOutput")

		// Verify all fields were correctly serialized and deserialized
		assert.Equal(t, "Processed_TestObject", storedOutput.ProcessedName, "ProcessedName not correctly serialized")
		assert.Equal(t, 84, storedOutput.TotalCount, "TotalCount not correctly serialized")
		assert.True(t, storedOutput.Success, "Success flag not correctly serialized")
		assert.Len(t, storedOutput.Details, 3, "Details array length incorrect")
		assert.Equal(t, []string{"step1", "step2", "step3"}, storedOutput.Details, "Details array not correctly serialized")
		assert.False(t, storedOutput.ProcessedAt.IsZero(), "ProcessedAt timestamp should not be zero")
	})

	t.Run("genericStepFunction", func(t *testing.T) {
		// Execute the workflow that uses generic step with both string and int
		handle, err := RunWorkflow(dbosCtx, genericStepWorkflow, "test-input")
		require.NoError(t, err, "failed to run workflow with generic step function")

		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from workflow with generic step function")
		assert.Equal(t, "test-input-processed-42", result, "expected combined result from both generic steps")

		// Verify both steps were recorded
		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 2, "expected 2 steps (one for string, one for int)")
		assert.NotEmpty(t, steps[0].StepName, "first step name should not be empty")
		assert.NotEmpty(t, steps[1].StepName, "second step name should not be empty")
	})

	t.Run("StepIDNotReallocatedOnDBRetry", func(t *testing.T) {
		wfID := "step-id-drift-test"

		stepsFaultPool.arm(wfID)
		defer stepsFaultPool.arm("")

		handle, err := RunWorkflow(dbosCtx, sleepStepIDDriftWorkflow, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "ok", result)
		require.True(t, stepsFaultPool.fired.Load(), "fault injection never triggered; the test did not exercise a retry")

		steps, err := GetWorkflowSteps(dbosCtx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1, "expected exactly one recorded step (DBOS.sleep)")
		require.Equal(t, "DBOS.sleep", steps[0].StepName)
		require.Equal(t, 0, steps[0].StepID,
			"step ID was reallocated by the DB-layer retry: nextStepID() must be called outside the retried closure")
	})

	t.Run("CancelledStepNotCheckpointed", func(t *testing.T) {
		// A step interrupted by workflow cancellation must not checkpoint its
		// cancellation error, so resume re-executes it instead of replaying the error.
		cancelCtx, cancelFunc := WithTimeout(dbosCtx, 5*time.Hour)
		defer cancelFunc()
		handle, err := RunWorkflow(cancelCtx, interruptibleStepWorkflow, "")
		require.NoError(t, err, "failed to start workflow")

		interruptedStepStarted.Wait()
		cancelFunc()

		_, err = handle.GetResult()
		require.Error(t, err, "expected error from cancelled workflow")
		require.True(t, errors.Is(err, context.Canceled), "expected context.Canceled, got: %v", err)

		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			require.NoError(t, err, "failed to get workflow status")
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 100*time.Millisecond, "workflow did not reach cancelled status in time")

		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 0, "step interrupted by cancellation must not be recorded")

		resumedHandle, err := ResumeWorkflow[string](dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to resume workflow")
		result, err := resumedHandle.GetResult()
		require.NoError(t, err, "resumed workflow should complete successfully")
		require.Equal(t, "completed", result)
		require.EqualValues(t, 2, interruptedStepAttempts.Load(), "expected the step to re-execute on resume")

		steps, err = GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps after resume")
		require.Len(t, steps, 1, "expected the re-executed step to be recorded")
	})

	t.Run("CancelledParentCancelsChild", func(t *testing.T) {
		// Cancelling the parent durably cancels the child too: a cancelled run
		// never writes its outcome, even if its function ignores cancellation and
		// returns successfully. A cancelled parent never checkpoints the await:
		// it reports its own cancellation, and only a later resume observes (and
		// then checkpoints) the child's settled cancellation.
		cancelCtx, cancelFunc := WithCancel(dbosCtx)
		defer cancelFunc()
		handle, err := RunWorkflow(cancelCtx, stubbornParentWorkflow, "")
		require.NoError(t, err, "failed to start parent workflow")

		stubbornChildStarted.Wait()
		cancelFunc()
		close(stubbornChildRelease)

		_, err = handle.GetResult()
		require.Error(t, err, "expected error from cancelled parent")
		require.True(t, errors.Is(err, context.Canceled), "expected context.Canceled, got: %v", err)

		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			require.NoError(t, err, "failed to get workflow status")
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 100*time.Millisecond, "parent did not reach cancelled status in time")

		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 1, "only the child spawn must be recorded, not the interrupted await")
		childID := steps[0].ChildWorkflowID
		require.NotEmpty(t, childID, "expected the recorded step to be the child spawn")

		childHandle, err := RetrieveWorkflow[string](dbosCtx, childID)
		require.NoError(t, err, "failed to retrieve child workflow")
		childStatus, err := childHandle.GetStatus()
		require.NoError(t, err, "failed to get child workflow status")
		require.Equal(t, WorkflowStatusCancelled, childStatus.Status, "child cannot outlive the parent's cancellation")

		// Resuming the parent re-executes the await against the child's settled
		// CANCELLED row: the parent is no longer cancelled, so the child's
		// cancellation is now checkpointed as the await's terminal outcome.
		resumedHandle, err := ResumeWorkflow[string](dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to resume parent workflow")
		_, err = resumedHandle.GetResult()
		require.Error(t, err, "resumed parent must observe the child's cancellation")
		require.True(t, errors.Is(err, ErrAwaitedWorkflowCancelled), "expected ErrorCodeAwaitedWorkflowCancelled on resume, got: %v", err)
		require.EqualValues(t, 1, stubbornChildExecutions.Load(), "child must not re-execute on parent resume")

		steps, err = GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps after resume")
		require.Len(t, steps, 2, "the re-executed await checkpoints the child's cancellation")
		require.Equal(t, "DBOS.getResult", steps[1].StepName)
		require.NotNil(t, steps[1].Error, "the child's cancellation must be checkpointed")

		status, err := resumedHandle.GetStatus()
		require.NoError(t, err, "failed to get resumed workflow status")
		require.Equal(t, WorkflowStatusError, status.Status, "the child cancellation observed on resume is a terminal error outcome")
	})

	t.Run("PreemptedChildCancellationNotCheckpointed", func(t *testing.T) {
		// Parent cancelled while awaiting a child that accepts preemption: the
		// child's cancellation error passes through getResult and must not be
		// checkpointed, so the parent resumes at the await. After resuming the
		// child, resuming the parent re-awaits and gets the child's real outcome.
		cancelCtx, cancelFunc := WithCancel(dbosCtx)
		defer cancelFunc()
		handle, err := RunWorkflow(cancelCtx, awaitingParentWorkflow, "")
		require.NoError(t, err, "failed to start parent workflow")

		awaitedChildStarted.Wait()
		cancelFunc()

		_, err = handle.GetResult()
		require.Error(t, err, "expected error from cancelled parent")
		require.True(t, errors.Is(err, context.Canceled), "expected context.Canceled, got: %v", err)

		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			require.NoError(t, err, "failed to get workflow status")
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 100*time.Millisecond, "parent did not reach cancelled status in time")

		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 1, "only the child spawn must be recorded, not the preempted await")
		childID := steps[0].ChildWorkflowID
		require.NotEmpty(t, childID, "expected the recorded step to be the child spawn")

		childHandle, err := RetrieveWorkflow[string](dbosCtx, childID)
		require.NoError(t, err, "failed to retrieve child workflow")
		require.Eventually(t, func() bool {
			status, err := childHandle.GetStatus()
			require.NoError(t, err, "failed to get child workflow status")
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 100*time.Millisecond, "child did not reach cancelled status in time")

		// Resume the child, then the parent: the re-executed await must return
		// the child's real outcome.
		resumedChild, err := ResumeWorkflow[string](dbosCtx, childID)
		require.NoError(t, err, "failed to resume child workflow")
		childResult, err := resumedChild.GetResult()
		require.NoError(t, err, "resumed child should complete")
		require.Equal(t, "child-result", childResult)

		resumedHandle, err := ResumeWorkflow[string](dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to resume parent workflow")
		result, err := resumedHandle.GetResult()
		require.NoError(t, err, "resumed parent should complete with the child's outcome")
		require.Equal(t, "child-result", result)
		require.EqualValues(t, 2, awaitedChildExecutions.Load(), "child executes once per attempt, never replays past outcomes")

		steps, err = GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps after resume")
		require.Len(t, steps, 2, "expected spawn and the re-executed getResult after resume")
		require.Equal(t, "DBOS.getResult", steps[1].StepName)
		require.Nil(t, steps[1].Error)
	})

	t.Run("CancelledChildOutcomeCheckpointed", func(t *testing.T) {
		// The child is cancelled via the API while the parent stays healthy: the
		// child's cancellation is a terminal outcome for the parent, recorded
		// durably by getResult so replay is deterministic (like the other SDKs).
		handle, err := RunWorkflow(dbosCtx, apiCancelParentWorkflow, "")
		require.NoError(t, err, "failed to start parent workflow")

		apiCancelChildStarted.Wait()
		require.NoError(t, CancelWorkflow(dbosCtx, apiCancelledChildID), "failed to cancel child workflow")
		close(apiCancelChildRelease)

		_, err = handle.GetResult()
		require.Error(t, err, "expected error from parent awaiting a cancelled child")
		require.True(t, errors.Is(err, ErrAwaitedWorkflowCancelled), "expected ErrorCodeAwaitedWorkflowCancelled error, got: %v", err)

		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get parent workflow status")
		require.Equal(t, WorkflowStatusError, status.Status, "healthy parent observing a cancelled child ends in ERROR")

		childHandle, err := RetrieveWorkflow[string](dbosCtx, apiCancelledChildID)
		require.NoError(t, err, "failed to retrieve child workflow")
		childStatus, err := childHandle.GetStatus()
		require.NoError(t, err, "failed to get child workflow status")
		require.Equal(t, WorkflowStatusCancelled, childStatus.Status, "expected child workflow to be cancelled")

		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 2, "expected the child spawn and the recorded getResult")
		require.Equal(t, "DBOS.getResult", steps[1].StepName)
		require.Error(t, steps[1].Error, "the child's cancellation must be durably recorded")
		require.True(t, errors.Is(steps[1].Error, ErrAwaitedWorkflowCancelled), "expected recorded ErrorCodeAwaitedWorkflowCancelled error, got: %v", steps[1].Error)
	})

	t.Run("StaleRunContextCancelDoesNotTouchTheRow", func(t *testing.T) {
		// A runs under a cancellable context and blocks in its step. The workflow
		// is cancelled through the API, then resumed; the resume is dequeued into a
		// new execution B. Only then is A's dispatch context cancelled (the routine
		// `defer cancelFunc()` pattern): its still-armed durable cancel must not
		// touch the row B owns, and A's late checkpoint must be refused.
		wfID := uuid.NewString()

		cancelCtx, cancelFunc := WithCancel(dbosCtx)
		defer cancelFunc()
		handleA, err := RunWorkflow(cancelCtx, resumeCancelWorkflow, "", WithWorkflowID(wfID))
		require.NoError(t, err, "failed to start workflow")
		resumeCancelFirstStarted.Wait()
		ownerA, err := sysDB.GetWorkflowOwner(context.Background(), wfID)
		require.NoError(t, err)
		require.NotNil(t, ownerA)

		require.NoError(t, CancelWorkflow(dbosCtx, wfID))
		status, err := handleA.GetStatus()
		require.NoError(t, err)
		require.Equal(t, WorkflowStatusCancelled, status.Status)
		owner, err := sysDB.GetWorkflowOwner(context.Background(), wfID)
		require.NoError(t, err)
		require.Nil(t, owner, "cancel must clear the ownership token")

		handleB, err := ResumeWorkflow[string](dbosCtx, wfID)
		require.NoError(t, err, "failed to resume workflow")
		resumeCancelSecondStarted.Wait()
		ownerB, err := sysDB.GetWorkflowOwner(context.Background(), wfID)
		require.NoError(t, err)
		require.NotNil(t, ownerB, "dequeue must claim the resumed workflow")
		require.NotEqual(t, *ownerA, *ownerB, "the resumed execution must carry a fresh token")

		cancelFunc()
		// Poll synchronously: the row must stay PENDING under B's token.
		for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
			status, err := handleB.GetStatus()
			require.NoError(t, err, "failed to get workflow status")
			require.Equal(t, WorkflowStatusPending, status.Status,
				"cancelling the stale execution's context must not durably cancel the resumed workflow")
			owner, err := sysDB.GetWorkflowOwner(context.Background(), wfID)
			require.NoError(t, err)
			require.Equal(t, ownerB, owner, "the stale execution's cancel hook must not touch ownership")
			time.Sleep(100 * time.Millisecond)
		}

		close(resumeCancelRelease)
		result, err := handleB.GetResult()
		require.NoError(t, err, "the resumed execution should complete")
		require.Equal(t, "ok", result)
		result, err = handleA.GetResult()
		require.NoError(t, err, "the stale execution must adopt the resumed outcome")
		require.Equal(t, "ok", result)
		require.EqualValues(t, 2, resumeCancelExecs.Load(), "both executions must have run the step body")
		steps, err := GetWorkflowSteps(dbosCtx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1, "only the resumed execution's checkpoint may land")
		status, err = handleB.GetStatus()
		require.NoError(t, err)
		require.Equal(t, WorkflowStatusSuccess, status.Status)
	})

	t.Run("StaleStepWritesAreRefused", func(t *testing.T) {
		// A step of an execution that lost ownership cannot set events or write
		// streams, and its checkpoint is refused: the execution parks.
		handle, err := RunWorkflow(dbosCtx, staleWritesWorkflow, "")
		require.NoError(t, err, "failed to start workflow")
		wfID := handle.GetWorkflowID()
		staleWritesStarted.Wait()

		// The cancel ends this execution's ownership; the step body is still running.
		require.NoError(t, CancelWorkflow(dbosCtx, wfID))
		close(staleWritesRelease)
		require.Eventually(t, func() bool {
			return len(dbosCtx.(*dbosContext).activeExecutionsOf(wfID)) == 0
		}, 10*time.Second, 10*time.Millisecond, "the stale execution never parked")

		require.ErrorIs(t, staleSetEventErr, ErrConflictingWorkflowID)
		require.ErrorIs(t, staleWriteStreamErr, ErrConflictingWorkflowID)
		countRows := func(table string) int {
			q := sysDB.RenderSQL(`SELECT COUNT(*) FROM %s`+table+` WHERE workflow_uuid = $1`, sysDB.Dialect().SchemaPrefix(sysDB.Schema()))
			var n int
			require.NoError(t, sysDB.Pool().QueryRow(context.Background(), q, wfID).Scan(&n))
			return n
		}
		require.Equal(t, 0, countRows("workflow_events"))
		require.Equal(t, 0, countRows("streams"))
		require.Equal(t, 0, countRows("operation_outputs"))

		_, err = handle.GetResult()
		require.ErrorIs(t, err, ErrWorkflowCancelled)
	})

	t.Run("StaleTokenRefusedAtEveryDurableWrite", func(t *testing.T) {
		ctx := context.Background()
		countRows := func(table, wfID string) int {
			q := sysDB.RenderSQL(`SELECT COUNT(*) FROM %s`+table+` WHERE workflow_uuid = $1`, sysDB.Dialect().SchemaPrefix(sysDB.Schema()))
			var n int
			require.NoError(t, sysDB.Pool().QueryRow(ctx, q, wfID).Scan(&n))
			return n
		}
		rowState := func(wfID string) (WorkflowStatusType, *string) {
			q := sysDB.RenderSQL(`SELECT status, owner_xid FROM %sworkflow_status WHERE workflow_uuid = $1`, sysDB.Dialect().SchemaPrefix(sysDB.Schema()))
			var status WorkflowStatusType
			var owner *string
			require.NoError(t, sysDB.Pool().QueryRow(ctx, q, wfID).Scan(&status, &owner))
			return status, owner
		}
		// newPendingRow inserts a PENDING row and returns its ID and live token.
		newPendingRow := func() (string, string) {
			wfID := uuid.NewString()
			tx, err := sysDB.Pool().BeginTx(ctx, sysdb.TxOptions{})
			require.NoError(t, err)
			_, err = sysDB.InsertWorkflowStatus(ctx, sysdb.InsertWorkflowStatusDBInput{
				Status: models.WorkflowStatus{ID: wfID, Name: "fenced", Status: WorkflowStatusPending, CreatedAt: time.Now(), UpdatedAt: time.Now()},
				Tx:     tx,
			})
			require.NoError(t, err)
			require.NoError(t, tx.Commit(ctx))
			return wfID, setWorkflowOwner(t, sysDB, wfID)
		}
		stale := uuid.NewString()

		wfID, live := newPendingRow()
		val := "v"
		writes := []struct {
			name  string
			table string
			write func(ownerXID string) error
		}{
			{"SetEvent", "workflow_events", func(ownerXID string) error {
				return sysDB.SetEvent(ctx, sysdb.WorkflowSetEventInput{Key: "k", Message: &val, Serialization: "json", WorkflowID: wfID, StepID: 0, OwnerXID: ownerXID})
			}},
			{"WriteStream", "streams", func(ownerXID string) error {
				return sysDB.WriteStream(ctx, sysdb.WriteStreamDBInput{Key: "s", Value: &val, Serialization: "json", WorkflowID: wfID, StepID: 1, OwnerXID: ownerXID})
			}},
			{"Patch", "operation_outputs", func(ownerXID string) error {
				_, err := sysDB.Patch(ctx, sysdb.PatchDBInput{WorkflowID: wfID, StepID: 2, PatchName: "DBOS.patch-p", OwnerXID: ownerXID})
				return err
			}},
		}
		for _, w := range writes {
			require.ErrorIs(t, w.write(stale), ErrConflictingWorkflowID, "%s under a stale token", w.name)
			require.Equal(t, 0, countRows(w.table, wfID), "%s under a stale token must not land", w.name)
			require.NoError(t, w.write(live), "%s under the live token", w.name)
			require.Equal(t, 1, countRows(w.table, wfID), "%s under the live token must land", w.name)
		}
		// An existing patch marker is read, not written: no owner check.
		patched, err := sysDB.Patch(ctx, sysdb.PatchDBInput{WorkflowID: wfID, StepID: 2, PatchName: "DBOS.patch-p", OwnerXID: stale})
		require.NoError(t, err)
		require.True(t, patched)

		// A stale durable cancel is a no-op; the row stays with its owner.
		found, err := sysDB.CancelWorkflows(ctx, sysdb.CancelWorkflowsDBInput{WorkflowIDs: []string{wfID}, OwnerXID: stale})
		require.NoError(t, err)
		require.Equal(t, []string{wfID}, found)
		status, owner := rowState(wfID)
		require.Equal(t, WorkflowStatusPending, status)
		require.NotNil(t, owner)
		require.Equal(t, live, *owner)

		// A stale outcome write does not land; the live one does and releases ownership.
		ok, err := sysDB.UpdateWorkflowOutcome(ctx, sysdb.UpdateWorkflowOutcomeDBInput{WorkflowID: wfID, Status: WorkflowStatusSuccess, OwnerXID: stale})
		require.NoError(t, err)
		require.False(t, ok)
		status, owner = rowState(wfID)
		require.Equal(t, WorkflowStatusPending, status)
		require.Equal(t, live, *owner)
		ok, err = sysDB.UpdateWorkflowOutcome(ctx, sysdb.UpdateWorkflowOutcomeDBInput{WorkflowID: wfID, Status: WorkflowStatusSuccess, OwnerXID: live})
		require.NoError(t, err)
		require.True(t, ok)
		status, owner = rowState(wfID)
		require.Equal(t, WorkflowStatusSuccess, status)
		require.Nil(t, owner)

		// A live durable cancel lands and releases ownership.
		wfID, live = newPendingRow()
		_, err = sysDB.CancelWorkflows(ctx, sysdb.CancelWorkflowsDBInput{WorkflowIDs: []string{wfID}, OwnerXID: live})
		require.NoError(t, err)
		status, owner = rowState(wfID)
		require.Equal(t, WorkflowStatusCancelled, status)
		require.Nil(t, owner)
	})

	t.Run("OwnerCheckBlocksHandOffUntilCommit", func(t *testing.T) {
		// A hand-off waits for an open ownership check's transaction, so it cannot
		// land between the check and the write it guards.
		if useSqliteBackend() {
			t.Skip("sqlite serializes writers; the row lock is a postgres mechanism")
		}
		ctx := context.Background()
		wfID := uuid.NewString()
		tx, err := sysDB.Pool().BeginTx(ctx, sysdb.TxOptions{})
		require.NoError(t, err)
		_, err = sysDB.InsertWorkflowStatus(ctx, sysdb.InsertWorkflowStatusDBInput{
			Status: models.WorkflowStatus{ID: wfID, Name: "fenced", Status: WorkflowStatusPending, CreatedAt: time.Now(), UpdatedAt: time.Now()},
			Tx:     tx,
		})
		require.NoError(t, err)
		require.NoError(t, tx.Commit(ctx))
		live := setWorkflowOwner(t, sysDB, wfID)

		tx, err = sysDB.Pool().BeginTx(ctx, sysdb.TxOptions{})
		require.NoError(t, err)
		defer tx.Rollback(ctx)
		require.NoError(t, sysDB.RecordOperationResult(ctx, sysdb.RecordOperationResultDBInput{
			WorkflowID: wfID, StepID: 0, StepName: "held", StartedAt: time.Now(), CompletedAt: time.Now(), Serialization: "json", OwnerXID: live, Tx: tx,
		}))

		handedOff := make(chan error, 1)
		go func() {
			_, err := sysDB.CancelWorkflows(ctx, sysdb.CancelWorkflowsDBInput{WorkflowIDs: []string{wfID}})
			handedOff <- err
		}()
		select {
		case err := <-handedOff:
			t.Fatalf("the hand-off landed while the ownership check was still open (err: %v)", err)
		case <-time.After(500 * time.Millisecond):
		}

		require.NoError(t, tx.Commit(ctx))
		select {
		case err := <-handedOff:
			require.NoError(t, err)
		case <-time.After(30 * time.Second):
			t.Fatal("the hand-off did not land after the check committed")
		}
		owner, err := sysDB.GetWorkflowOwner(ctx, wfID)
		require.NoError(t, err)
		require.Nil(t, owner)
	})

	t.Run("RecordOperationResultIdempotency", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, recordOpResultWf, "")
		require.NoError(t, err, "failed to start workflow")
		res, err := handle.GetResult()
		require.NoError(t, err, "failed to get workflow result")
		require.Equal(t, "step-output", res)

		wfID := handle.GetWorkflowID()
		sysDB, ok := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		require.True(t, ok, "expected sysDB instance")
		ctx := context.Background()

		// Read the step-0 checkpoint exactly as recorded, so the test can replay a
		// byte-identical write (the lost-commit-ack retry) without depending on
		// name-resolution or serialization details.
		var recordedName string
		var recordedOutput *string
		var recordedSerialization *string
		var recordedStartedAtMs, recordedCompletedAtMs int64
		q := sysDB.RenderSQL(`SELECT function_name, output, serialization, started_at_epoch_ms, completed_at_epoch_ms
			FROM %soperation_outputs WHERE workflow_uuid = $1 AND function_id = 0`, sysDB.Dialect().SchemaPrefix(sysDB.Schema()))
		require.NoError(t, sysDB.Pool().QueryRow(ctx, q, wfID).Scan(
			&recordedName, &recordedOutput, &recordedSerialization, &recordedStartedAtMs, &recordedCompletedAtMs))
		require.NotNil(t, recordedOutput)
		require.NotNil(t, recordedSerialization)

		// The workflow is finished, so give it an owner again for the checks below.
		ownerXID := setWorkflowOwner(t, sysDB, wfID)

		t.Run("IdenticalRetrySucceeds", func(t *testing.T) {
			// Same content and timestamps as the recorded row: this is our own write
			// re-run after a lost commit ack, and must be a no-op success.
			err := sysDB.RecordOperationResult(ctx, sysdb.RecordOperationResultDBInput{
				WorkflowID:    wfID,
				StepID:        0,
				StepName:      recordedName,
				Output:        recordedOutput,
				StartedAt:     time.UnixMilli(recordedStartedAtMs),
				CompletedAt:   time.UnixMilli(recordedCompletedAtMs),
				Serialization: *recordedSerialization,
				OwnerXID:      ownerXID,
			})
			require.NoError(t, err, "replaying our own committed write must succeed")
		})

		t.Run("DifferentWriteIsNondeterminism", func(t *testing.T) {
			// Same step, different content/timestamps, under the owning token: the
			// fence rules out a concurrent execution, so this run recorded the step twice.
			differentPayload := "different-payload"
			err := sysDB.RecordOperationResult(ctx, sysdb.RecordOperationResultDBInput{
				WorkflowID:    wfID,
				StepID:        0,
				StepName:      recordedName,
				Output:        &differentPayload,
				StartedAt:     time.Now(),
				CompletedAt:   time.Now(),
				Serialization: *recordedSerialization,
				OwnerXID:      ownerXID,
			})
			require.Error(t, err, "a different write at a recorded step must be a non-determinism error")
			var dbosErr *Error
			require.ErrorAs(t, err, &dbosErr)
			require.Equal(t, ErrorCodeStepNondeterminism, dbosErr.Code)
			require.Equal(t, 0, dbosErr.StepID)
		})

		t.Run("FreshRecordSucceeds", func(t *testing.T) {
			payload := "fresh-payload"
			err := sysDB.RecordOperationResult(ctx, sysdb.RecordOperationResultDBInput{
				WorkflowID:    wfID,
				StepID:        99,
				StepName:      "someStep",
				Output:        &payload,
				StartedAt:     time.Now(),
				CompletedAt:   time.Now(),
				Serialization: "json",
				OwnerXID:      ownerXID,
			})
			require.NoError(t, err)
		})

		t.Run("StaleOwnerIsConflict", func(t *testing.T) {
			payload := "stale-payload"
			err := sysDB.RecordOperationResult(ctx, sysdb.RecordOperationResultDBInput{
				WorkflowID:    wfID,
				StepID:        100,
				StepName:      "someStep",
				Output:        &payload,
				StartedAt:     time.Now(),
				CompletedAt:   time.Now(),
				Serialization: "json",
				OwnerXID:      uuid.NewString(),
			})
			var dbosErr *Error
			require.ErrorAs(t, err, &dbosErr)
			require.Equal(t, ErrorCodeConflictingID, dbosErr.Code)
		})

		t.Run("MismatchedNameIsNonDeterminismError", func(t *testing.T) {
			err := sysDB.RecordOperationResult(ctx, sysdb.RecordOperationResultDBInput{
				WorkflowID:    wfID,
				StepID:        0,
				StepName:      recordedName + "-different",
				StartedAt:     time.Now(),
				CompletedAt:   time.Now(),
				Serialization: "json",
				OwnerXID:      ownerXID,
			})
			require.Error(t, err, "a different step name at a recorded step must be a non-determinism error")
			var dbosErr *Error
			require.ErrorAs(t, err, &dbosErr)
			require.Equal(t, ErrorCodeUnexpectedStep, dbosErr.Code)
			require.Equal(t, recordedName+"-different", dbosErr.ExpectedName)
			require.Equal(t, recordedName, dbosErr.RecordedName)
		})
	})

	t.Run("StepOptionsRetryIntervalDefaults", func(t *testing.T) {
		tests := []struct {
			name         string
			baseInterval time.Duration
			maxInterval  time.Duration
			wantBase     time.Duration
			wantMax      time.Duration
			wantWarning  bool
		}{
			{
				name:     "both implicit",
				wantBase: _DEFAULT_STEP_BASE_INTERVAL,
				wantMax:  _DEFAULT_STEP_MAX_INTERVAL,
			},
			{
				name:         "explicit base below implicit max",
				baseInterval: time.Second,
				wantBase:     time.Second,
				wantMax:      _DEFAULT_STEP_MAX_INTERVAL,
			},
			{
				name:         "explicit base equals implicit max",
				baseInterval: _DEFAULT_STEP_MAX_INTERVAL,
				wantBase:     _DEFAULT_STEP_MAX_INTERVAL,
				wantMax:      _DEFAULT_STEP_MAX_INTERVAL,
			},
			{
				name:         "explicit base exceeds implicit max",
				baseInterval: 2 * _DEFAULT_STEP_MAX_INTERVAL,
				wantBase:     2 * _DEFAULT_STEP_MAX_INTERVAL,
				wantMax:      2 * _DEFAULT_STEP_MAX_INTERVAL,
				wantWarning:  true,
			},
			{
				name:        "implicit base and explicit max",
				maxInterval: time.Second,
				wantBase:    _DEFAULT_STEP_BASE_INTERVAL,
				wantMax:     time.Second,
			},
			{
				name:         "explicit max below explicit base remains explicit",
				baseInterval: 2 * time.Second,
				maxInterval:  time.Second,
				wantBase:     2 * time.Second,
				wantMax:      time.Second,
			},
			{
				name:         "explicit max above explicit base",
				baseInterval: 2 * _DEFAULT_STEP_MAX_INTERVAL,
				maxInterval:  3 * _DEFAULT_STEP_MAX_INTERVAL,
				wantBase:     2 * _DEFAULT_STEP_MAX_INTERVAL,
				wantMax:      3 * _DEFAULT_STEP_MAX_INTERVAL,
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				var logOutput bytes.Buffer
				logger := slog.New(slog.NewTextHandler(&logOutput, nil))
				opts := stepOptions{
					baseInterval: tt.baseInterval,
					maxInterval:  tt.maxInterval,
				}

				opts.setDefaults(logger)

				require.Equal(t, tt.wantBase, opts.baseInterval)
				require.Equal(t, tt.wantMax, opts.maxInterval)
				require.Equal(t, tt.wantWarning, strings.Contains(logOutput.String(), "increasing max interval"))
			})
		}
	})

	// Verifies the timing checkpoints hoisted to callers: the child-spawn row
	// records the launch time only, DBOS.getResult spans the await (not just
	// the checkpoint write), and DBOS.sleep projects its wake time as the
	// completion so the recorded duration is the sleep itself.
	t.Run("StepTimingRecords", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, stepTimingParentWorkflow, "")
		require.NoError(t, err, "failed to run parent workflow")
		_, err = handle.GetResult()
		require.NoError(t, err, "failed to get parent workflow result")

		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 3, "expected child spawn, getResult, and sleep steps")

		// Child spawn: records the launch time only, no completion.
		spawn := steps[0]
		require.NotEmpty(t, spawn.ChildWorkflowID, "expected step 0 to be the child spawn")
		require.False(t, spawn.StartedAt.IsZero(), "expected child spawn StartedAt to be set")
		require.True(t, spawn.CompletedAt.IsZero(), "the child spawn row must not record a completion time")

		// getResult: the span covers the await of the child's result.
		getResult := steps[1]
		require.Equal(t, "DBOS.getResult", getResult.StepName)
		require.GreaterOrEqual(t, getResult.CompletedAt.Sub(getResult.StartedAt), 100*time.Millisecond,
			"expected the getResult span to cover the await of the child, not just the checkpoint write")

		// sleep: the wake time is projected as the completion.
		sleep := steps[2]
		require.Equal(t, "DBOS.sleep", sleep.StepName)
		require.GreaterOrEqual(t, sleep.CompletedAt.Sub(sleep.StartedAt), 400*time.Millisecond,
			"expected the sleep span to be the sleep duration, not the checkpoint write")
	})

	// A transactional step whose function fails with a transaction-level conflict
	// (serialization failure, deadlock) cannot be retried inside the same transaction:
	// the conflict has to restart it. The step must run again in a fresh transaction
	// and checkpoint the success, not freeze the conflict as its permanent outcome.
	// Both conflicts are the real thing, raised by Postgres against a second session.
	t.Run("TxnStepConflictRetries", func(t *testing.T) {
		skipIfSqlite(t, "transaction-level conflicts are a Postgres concern")
		txnConflictPool = stepsFaultPool
		_, err := txnConflictPool.Exec(dbosCtx, `CREATE TABLE IF NOT EXISTS `+txnConflictProbeTable+` (k TEXT PRIMARY KEY, v INT NOT NULL)`)
		require.NoError(t, err)

		levels := []struct {
			name string
			iso  IsoLevel
		}{
			{"ReadCommitted", IsoLevelReadCommitted},
			{"RepeatableRead", IsoLevelRepeatableRead},
			{"Serializable", IsoLevelSerializable},
		}
		modes := []struct {
			name string
			mode string
		}{
			{"SerializationFailure", txnConflictConcurrentWrite},
			{"Deadlock", txnConflictDeadlock},
		}
		for _, level := range levels {
			for _, mode := range modes {
				if mode.mode == txnConflictConcurrentWrite && level.iso == IsoLevelReadCommitted {
					continue // READ COMMITTED sees the committed update and never conflicts
				}
				t.Run(level.name+"/"+mode.name, func(t *testing.T) {
					if mode.mode == txnConflictDeadlock {
						skipIfCockroach(t, "CockroachDB has no deadlock_timeout and reports lock cycles as 40001 restarts")
					}
					wfID := "txn-conflict-" + strings.ToLower(level.name+"-"+mode.name)
					rowA, rowB := wfID+"-a", wfID+"-b"
					_, err := txnConflictPool.Exec(dbosCtx, `INSERT INTO `+txnConflictProbeTable+` (k, v) VALUES ($1, 0), ($2, 0) ON CONFLICT (k) DO UPDATE SET v = 0`, rowA, rowB)
					require.NoError(t, err)
					txnConflictAttempts.Store(0)
					txnConflictPartnerDone = nil

					input := strconv.Itoa(int(level.iso)) + "|" + mode.mode
					handle, err := RunWorkflow(dbosCtx, txnConflictWorkflow, input, WithWorkflowID(wfID))
					require.NoError(t, err)
					result, err := handle.GetResult()
					require.NoError(t, err, "a transaction conflict must restart the step, not fail it")
					require.Equal(t, "ok", result)
					attempts := txnConflictAttempts.Load()
					require.GreaterOrEqual(t, attempts, int32(2), "the step must run again after the conflict")
					maxAttempts := int32(2)
					if mode.mode == txnConflictDeadlock && level.iso != IsoLevelReadCommitted {
						// The retry can start before the partner commits: its update then
						// conflicts with that commit and the step runs a third time.
						maxAttempts = 3
					}
					require.LessOrEqual(t, attempts, maxAttempts, "the step ran more often than its conflicts explain")

					steps, err := GetWorkflowSteps(dbosCtx, wfID)
					require.NoError(t, err)
					require.Len(t, steps, 1, "expected exactly one checkpoint for the step")
					require.NoError(t, steps[0].Error, "the conflict must not be recorded as the step's outcome")

					// The other session's +1 and the second attempt's +10 landed; the first attempt's +10 rolled back.
					rows := []string{rowA}
					if mode.mode == txnConflictDeadlock {
						rows = append(rows, rowB)
						require.NotNil(t, txnConflictPartnerDone, "the first attempt never started its deadlock partner")
						select {
						case perr := <-txnConflictPartnerDone:
							require.NoError(t, perr, "the deadlock partner must commit once the step's transaction rolls back")
						case <-time.After(10 * time.Second):
							t.Fatal("the deadlock partner never finished")
						}
					}
					for _, row := range rows {
						var v int
						require.NoError(t, txnConflictPool.QueryRow(dbosCtx, `SELECT v FROM `+txnConflictProbeTable+` WHERE k = $1`, row).Scan(&v))
						require.Equal(t, 11, v, "row %s", row)
					}
				})
			}
		}
	})
}

func stepReturningStepID(ctx context.Context) (int, error) {
	stepID, err := GetStepID(ctx.(Context))
	if err != nil {
		return -1, err
	}
	return stepID, nil
}

func TestGoRunningStepsInsideGoRoutines(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	t.Run("Go must run steps inside a workflow", func(t *testing.T) {
		_, err := Go(dbosCtx, func(ctx context.Context) (string, error) {
			return stepWithSleep(ctx, 1*time.Second)
		})
		require.Error(t, err, "expected error when running step outside of workflow context, but got none")

		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeStepExecution, dbosErr.Code)
		expectedMessagePart := "workflow state not found in context: are you running this step within a workflow?"
		require.Contains(t, err.Error(), expectedMessagePart, "expected error message to contain %q, but got %q", expectedMessagePart, err.Error())
	})

	goErrWorkflow := func(dbosCtx Context, input string) (string, error) {
		result, _ := Go(dbosCtx, func(ctx context.Context) (string, error) {
			return "", fmt.Errorf("step error")
		})

		resultChan := <-result
		return resultChan.Result, resultChan.Err
	}
	RegisterWorkflow(dbosCtx, goErrWorkflow)

	const numSteps = 100
	resultChans := make([]<-chan StepOutcome[int], 0)
	results := make([]StepOutcome[int], 0)
	goManyStepsWorkflow := func(dbosCtx Context, input string) (string, error) {
		for range numSteps {
			resultChan, err := Go(dbosCtx, func(ctx context.Context) (int, error) {
				return stepReturningStepID(ctx)
			})

			if err != nil {
				return "", err
			}
			resultChans = append(resultChans, resultChan)
		}
		// A step still checkpointing once the workflow has returned is refused by the ownership fence.
		for _, resultChan := range resultChans {
			results = append(results, <-resultChan)
		}

		return "", nil
	}
	RegisterWorkflow(dbosCtx, goManyStepsWorkflow)

	goIdempotencyWorkflow := func(dbosCtx Context, input string) (string, error) {
		channels := make([]<-chan StepOutcome[string], 0, 10)
		for i := range 10 {
			ch, err := Go(dbosCtx, func(ctx context.Context) (string, error) {
				return stepWithSleep(ctx, 1*time.Second)
			}, WithStepName(fmt.Sprintf("goStep-%d", i)))
			if err != nil {
				return "", err
			}
			channels = append(channels, ch)
		}
		for _, ch := range channels {
			outcome := <-ch
			if outcome.Err != nil {
				return "", outcome.Err
			}
		}
		return "ok", nil
	}
	RegisterWorkflow(dbosCtx, goIdempotencyWorkflow)

	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	t.Run("Go must return step error correctly", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, goErrWorkflow, "test-input")
		require.NoError(t, err, "failed to run go workflow")
		_, err = handle.GetResult()
		require.Error(t, err, "expected error when running step, but got none")
		require.Equal(t, "step error", err.Error())
	})

	t.Run("Go must execute 100 steps simultaneously then return the stepIDs in the correct sequence", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, goManyStepsWorkflow, "test-input")
		require.NoError(t, err, "failed to run go workflow")
		_, err = handle.GetResult()
		require.NoError(t, err, "failed to get result from go workflow")
		assert.Equal(t, numSteps, len(results), "expected %d results, got %d", numSteps, len(results))
		for i, res := range results {
			assert.Equal(t, i, res.Result, "expected step ID to be %d, got %d", i, res.Result)
			assert.NoError(t, res.Err, "expected no error, got %v", res.Err)

			res2, ok := <-resultChans[i]
			assert.False(t, ok, "channel should be closed after receiving result")
			assert.Equal(t, StepOutcome[int]{}, res2, "closed channel should return zero value")
		}
	})

	t.Run("Go idempotency", func(t *testing.T) {
		workflowID := uuid.NewString()
		handle1, err := RunWorkflow(dbosCtx, goIdempotencyWorkflow, "test-input", WithWorkflowID(workflowID))
		require.NoError(t, err, "failed to run go workflow")
		result1, err := handle1.GetResult()
		require.NoError(t, err, "failed to get result from first run")

		setWorkflowStatusPending(t, dbosCtx, workflowID)

		// Restart the workflow from scratch with the same ID; expect a normal handle and same result
		handles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "failed to recover pending workflows")
		require.Len(t, handles, 1, "expected 1 recovered handle")
		require.Equal(t, workflowID, handles[0].GetWorkflowID(), "expected recovered handle to have the same ID as the original workflow")
		handle2 := handles[0]
		result2, err := handle2.GetResult()
		require.NoError(t, err, "failed to get result from second run")
		require.Equal(t, result1, result2, "both runs should return the same result")
	})
}

func TestSelect(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	selectWorkflow := func(dbosCtx Context, input string) (string, error) {
		return Select(dbosCtx, []<-chan StepOutcome[string]{})
	}
	RegisterWorkflow(dbosCtx, selectWorkflow)

	selectBlockStartEvent := NewEvent()
	selectBlockEvent := NewEvent()
	selectGoStepStarted := NewEvent()
	selectCancelWorkflow := func(dbosCtx Context, input string) (string, error) {
		ch1, err := Go(dbosCtx, func(ctx context.Context) (string, error) {
			// Signal the step body has started (its checkpoint lookup passed), so
			// the test can cancel without racing the durable cancel against it.
			selectGoStepStarted.Set()
			selectBlockEvent.Wait()
			return "result", nil
		})
		if err != nil {
			return "", err
		}

		selectBlockStartEvent.Set()
		// Select will block waiting for the channel, but context cancellation should interrupt it
		return Select(dbosCtx, []<-chan StepOutcome[string]{ch1})
	}
	RegisterWorkflow(dbosCtx, selectCancelWorkflow)

	selectIdempotencyWorkflow := func(dbosCtx Context, input string) (string, error) {
		ch1, err := Go(dbosCtx, func(ctx context.Context) (string, error) {
			return "result1", nil
		})
		if err != nil {
			return "", err
		}
		ch2, err := Go(dbosCtx, func(ctx context.Context) (string, error) {
			return "result2", nil
		})
		if err != nil {
			return "", err
		}
		selectedResult, err := Select(dbosCtx, []<-chan StepOutcome[string]{ch1, ch2})
		if err != nil {
			return "", err
		}
		return selectedResult, nil
	}
	RegisterWorkflow(dbosCtx, selectIdempotencyWorkflow)

	dbosCtx.Launch()

	t.Run("Select must run inside a workflow", func(t *testing.T) {
		ch1, _ := Go(dbosCtx, func(ctx context.Context) (string, error) {
			return "result1", nil
		})
		channels := []<-chan StepOutcome[string]{ch1}
		_, err := Select(dbosCtx, channels)
		require.Error(t, err, "expected error when running Select outside of workflow context, but got none")

		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeStepExecution, dbosErr.Code)
		expectedMessagePart := "workflow state not found in context: are you running this step within a workflow?"
		require.Contains(t, err.Error(), expectedMessagePart, "expected error message to contain %q, but got %q", expectedMessagePart, err.Error())
	})

	t.Run("Select with empty channels slice", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, selectWorkflow, "test-input")
		require.NoError(t, err, "failed to run select workflow")
		result, err := handle.GetResult()
		require.NoError(t, err, "expected no error for empty channels")
		// Should return zero value string
		assert.Equal(t, "", result)

		// Verify DBOS.select step is present (empty channels don't create a step, so no steps expected)
		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 0, "expected no steps for empty channels slice")
	})

	t.Run("Select with context cancellation", func(t *testing.T) {
		// Create a cancellable context
		cancelCtx, cancelFunc := WithCancelCause(dbosCtx)
		defer cancelFunc(nil)

		// Run the workflow with the cancellable context
		handle, err := RunWorkflow(cancelCtx, selectCancelWorkflow, "test-input")
		require.NoError(t, err, "failed to run select workflow")

		// Wait for the workflow to reach the Select call (step has started and set the event)
		selectBlockStartEvent.Wait()
		selectBlockStartEvent.Clear()
		// Wait for the Go step body to start: the test cancels while it runs, and
		// its outcome — delivered after the cancel — must be discarded, not
		// checkpointed. Cancelling earlier would race the durable cancel against
		// the step's checkpoint lookup, which can refuse to start the step at all
		// (a valid outcome, but not the path this test pins).
		selectGoStepStarted.Wait()
		selectGoStepStarted.Clear()

		// Cancel the context manually
		cancelFunc(nil)

		// Verify that Select returns with a cancellation error
		result, err := handle.GetResult()
		require.Error(t, err, "expected error from cancelled workflow")
		assert.Equal(t, "", result, "expected zero value string when cancelled")

		assert.True(t, errors.Is(err, context.Canceled), "expected context.Canceled, got: %v", err)

		// Set the event to unblock the goroutine (cleanup)
		selectBlockEvent.Set()

		// Verify the durable cancel landed in the DB
		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			require.NoError(t, err, "failed to get workflow status")
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 100*time.Millisecond, "workflow did not reach cancelled status in time")

		// The cancelled workflow must not checkpoint any step: neither the
		// interrupted Select nor the Go step unblocked above, whose outcome is
		// discarded at the checkpoint site because the workflow context is
		// cancelled. On resume, both would replay.
		require.Never(t, func() bool {
			steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
			return err == nil && len(steps) > 0
		}, 2*time.Second, 100*time.Millisecond, "no step may be checkpointed after the workflow is cancelled")
	})

	t.Run("Select idempotency", func(t *testing.T) {
		workflowID := uuid.NewString()
		handle1, err := RunWorkflow(dbosCtx, selectIdempotencyWorkflow, "test-input", WithWorkflowID(workflowID))
		require.NoError(t, err, "failed to run select workflow")
		result1, err := handle1.GetResult()
		require.NoError(t, err, "failed to get result from first run")

		// Restart with the same ID ten times; each time recover via recoverPendingWorkflows and expect same result
		for i := range 10 {
			setWorkflowStatusPending(t, dbosCtx, workflowID)
			handles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
			require.NoError(t, err, "failed to recover pending workflows (iteration %d)", i+1)
			require.Len(t, handles, 1, "expected 1 recovered handle (iteration %d)", i+1)
			handle2 := handles[0]
			require.Equal(t, workflowID, handle2.GetWorkflowID(), "expected recovered handle to have the same ID as the original workflow")
			result2, err := handle2.GetResult()
			require.NoError(t, err, "failed to get result from run (iteration %d)", i+1)
			require.Equal(t, result1, result2, "run (iteration %d) should return the same result", i+1)
		}

		// Verify steps after execution: the selected Go step and the Select step. Either
		// Go step can win; the loser may still be checkpointing when the workflow
		// returns, in which case the ownership fence refuses its row.
		steps, err := GetWorkflowSteps(dbosCtx, workflowID)
		require.NoError(t, err, "failed to get workflow steps")
		byID := make(map[int]StepInfo, len(steps))
		for _, step := range steps {
			byID[step.StepID] = step
		}
		winner := map[string]int{"result1": 0, "result2": 1}[result1]
		require.Contains(t, byID, winner, "selected Go step should be checkpointed")
		require.Contains(t, byID, 2, "Select step should be checkpointed")
		assert.Equal(t, "DBOS.select", byID[2].StepName, "step 2 should be DBOS.select")
		for _, stepID := range []int{winner, 2} {
			var output string
			err = json.Unmarshal([]byte(byID[stepID].Output.(string)), &output)
			require.NoError(t, err, "failed to decode step %d output", stepID)
			assert.Equal(t, result1, output, "step %d output should match the workflow result", stepID)
		}
	})
}

func TestChildWorkflow(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	type Inheritance struct {
		ParentID string
		Index    int
	}

	// Create child workflows with executor
	childWf := func(ctx Context, input Inheritance) (string, error) {
		workflowID, err := GetWorkflowID(ctx)
		if err != nil {
			return "", fmt.Errorf("failed to get workflow ID: %w", err)
		}
		expectedCurrentID := fmt.Sprintf("%s-0", input.ParentID)
		if workflowID != expectedCurrentID {
			return "", fmt.Errorf("expected childWf workflow ID to be %s, got %s", expectedCurrentID, workflowID)
		}
		// Steps of a child workflow start with an incremented step ID, because the first step ID is allocated to the child workflow
		return RunAsStep(ctx, func(ctx context.Context) (string, error) {
			return simpleStep(ctx)
		})
	}
	RegisterWorkflow(dbosCtx, childWf)
	RegisterWorkflow(dbosCtx, payloadTestWorkflow)

	parentWf := func(ctx Context, input Inheritance) (string, error) {
		workflowID, err := GetWorkflowID(ctx)
		if err != nil {
			return "", fmt.Errorf("failed to get workflow ID: %w", err)
		}

		childHandle, err := RunWorkflow(ctx, childWf, Inheritance{ParentID: workflowID})
		if err != nil {
			return "", fmt.Errorf("failed to run child workflow: %w", err)
		}

		// Check this wf ID is built correctly
		expectedParentID := fmt.Sprintf("%s-%d", input.ParentID, input.Index)
		if workflowID != expectedParentID {
			return "", fmt.Errorf("expected parentWf workflow ID to be %s, got %s", expectedParentID, workflowID)
		}
		res, err := childHandle.GetResult()
		if err != nil {
			return "", fmt.Errorf("failed to get result from child workflow: %w", err)
		}

		// Check the steps from this workflow
		steps, err := GetWorkflowSteps(ctx, workflowID)
		if err != nil {
			return "", fmt.Errorf("failed to get workflow steps: %w", err)
		}
		if len(steps) != 2 {
			return "", fmt.Errorf("expected 2 recorded steps, got %d", len(steps))
		}
		// Verify the first step is the child workflow
		if steps[0].StepID != 0 {
			return "", fmt.Errorf("expected first step ID to be 0, got %d", steps[0].StepID)
		}
		if steps[0].StepName != runtime.FuncForPC(reflect.ValueOf(childWf).Pointer()).Name() {
			return "", fmt.Errorf("expected first step to be child workflow, got %s", steps[0].StepName)
		}
		if steps[0].Output != nil {
			return "", fmt.Errorf("expected first step output to be nil, got %s", steps[0].Output)
		}
		if steps[1].Error != nil {
			return "", fmt.Errorf("expected second step error to be nil, got %s", steps[1].Error)
		}
		if steps[0].ChildWorkflowID != childHandle.GetWorkflowID() {
			return "", fmt.Errorf("expected first step child workflow ID to be %s, got %s", childHandle.GetWorkflowID(), steps[0].ChildWorkflowID)
		}

		// The second step is the result from the child workflow
		if steps[1].StepID != 1 {
			return "", fmt.Errorf("expected second step ID to be 1, got %d", steps[1].StepID)
		}
		if steps[1].StepName != "DBOS.getResult" {
			return "", fmt.Errorf("expected second step name to be getResult, got %s", steps[1].StepName)
		}
		var stepOutput string
		err = json.Unmarshal([]byte(steps[1].Output.(string)), &stepOutput)
		if err != nil {
			return "", fmt.Errorf("failed to unmarshal step output: %w", err)
		}
		if stepOutput != "from step" {
			return "", fmt.Errorf("expected second step output to be 'from step', got %s", steps[1].Output)
		}
		if steps[1].Error != nil {
			return "", fmt.Errorf("expected second step error to be nil, got %s", steps[1].Error)
		}
		if steps[1].ChildWorkflowID != childHandle.GetWorkflowID() {
			return "", fmt.Errorf("expected second step child workflow ID to be %s, got %s", childHandle.GetWorkflowID(), steps[1].ChildWorkflowID)
		}

		return res, nil
	}
	RegisterWorkflow(dbosCtx, parentWf)

	grandParentWf := func(ctx Context, r int) (string, error) {
		workflowID, err := GetWorkflowID(ctx)
		if err != nil {
			return "", fmt.Errorf("failed to get workflow ID: %w", err)
		}

		// 2 steps per loop: spawn child and get result
		for i := range r {
			expectedStepID := (2 * i)
			parentHandle, err := RunWorkflow(ctx, parentWf, Inheritance{ParentID: workflowID, Index: expectedStepID})
			if err != nil {
				return "", fmt.Errorf("failed to run parent workflow: %w", err)
			}

			// Verify parent (this workflow's child) ID follows the pattern: parentID-functionID
			parentWorkflowID := parentHandle.GetWorkflowID()

			expectedParentID := fmt.Sprintf("%s-%d", workflowID, expectedStepID)
			if parentWorkflowID != expectedParentID {
				return "", fmt.Errorf("expected parent workflow ID to be %s, got %s", expectedParentID, parentWorkflowID)
			}

			result, err := parentHandle.GetResult()
			if err != nil {
				return "", fmt.Errorf("failed to get result from parent workflow: %w", err)
			}
			if result != "from step" {
				return "", fmt.Errorf("expected result from parent workflow to be 'from step', got %s", result)
			}

		}
		// Check the steps from this workflow
		steps, err := GetWorkflowSteps(ctx, workflowID)
		if err != nil {
			return "", fmt.Errorf("failed to get workflow steps: %w", err)
		}
		if len(steps) != r*2 {
			return "", fmt.Errorf("expected 2 recorded steps, got %d", len(steps))
		}

		// We do expect the steps to be returned in the order of execution, which seems to be the case even without an ORDER BY function_id ASC clause in the SQL query
		for i := 0; i < r; i += 2 {
			expectedStepID := i
			expectedChildID := fmt.Sprintf("%s-%d", workflowID, i)
			childWfStep := steps[i]
			getResultStep := steps[i+1]

			if childWfStep.StepID != expectedStepID {
				return "", fmt.Errorf("expected child wf step ID to be %d, got %d", expectedStepID, childWfStep.StepID)
			}
			if getResultStep.StepID != expectedStepID+1 {
				return "", fmt.Errorf("expected get result step ID to be %d, got %d", expectedStepID+1, getResultStep.StepID)
			}
			expectedName := runtime.FuncForPC(reflect.ValueOf(parentWf).Pointer()).Name()
			if childWfStep.StepName != expectedName {
				return "", fmt.Errorf("expected child wf step name to be %s, got %s", expectedName, childWfStep.StepName)
			}
			expectedName = "DBOS.getResult"
			if getResultStep.StepName != expectedName {
				return "", fmt.Errorf("expected get result step name to be %s, got %s", expectedName, getResultStep.StepName)
			}

			if childWfStep.Output != nil {
				return "", fmt.Errorf("expected child wf step output to be nil, got %s", childWfStep.Output)
			}
			var stepOutput string
			err = json.Unmarshal([]byte(getResultStep.Output.(string)), &stepOutput)
			if err != nil {
				return "", fmt.Errorf("failed to unmarshal step output: %w", err)
			}
			if stepOutput != "from step" {
				return "", fmt.Errorf("expected get result step output to be 'from step', got %s", getResultStep.Output)
			}

			if childWfStep.Error != nil {
				return "", fmt.Errorf("expected child wf step error to be nil, got %s", childWfStep.Error)
			}
			if getResultStep.Error != nil {
				return "", fmt.Errorf("expected get result step error to be nil, got %s", getResultStep.Error)
			}
			if childWfStep.ChildWorkflowID != expectedChildID {
				return "", fmt.Errorf("expected step child workflow ID to be %s, got %s", expectedChildID, childWfStep.ChildWorkflowID)
			}
			if getResultStep.ChildWorkflowID != expectedChildID {
				return "", fmt.Errorf("expected step child workflow ID to be %s, got %s", expectedChildID, getResultStep.ChildWorkflowID)
			}
		}

		return "", nil
	}
	RegisterWorkflow(dbosCtx, grandParentWf)

	// Register workflows needed for ChildWorkflowWithCustomID test
	simpleChildWf := func(dbosCtx Context, input string) (string, error) {
		return RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
			return simpleStep(ctx)
		})
	}
	RegisterWorkflow(dbosCtx, simpleChildWf)

	// Register workflows needed for RecoveredChildWorkflowPollingHandle test
	var pollingHandleCompleteEvent *Event
	pollingHandleChildWf := func(dbosCtx Context, input string) (string, error) {
		// Wait if event is set
		if pollingHandleCompleteEvent != nil {
			pollingHandleCompleteEvent.Wait()
		}
		return input + "-result", nil
	}
	RegisterWorkflow(dbosCtx, pollingHandleChildWf)

	var pollingCounter int
	var pollingHandleStartEvent *Event
	pollingHandleParentWf := func(ctx Context, input string) (string, error) {
		pollingCounter++

		// Run child workflow with a known ID
		childHandle, err := RunWorkflow(ctx, pollingHandleChildWf, "child-input", WithWorkflowID("known-child-workflow-id"))
		if err != nil {
			return "", fmt.Errorf("failed to run child workflow: %w", err)
		}

		switch pollingCounter {
		case 1:
			// First handle will be a direct handle
			_, ok := childHandle.(*workflowHandle[string])
			if !ok {
				return "", fmt.Errorf("expected child handle to be of type workflowDirectHandle, got %T", childHandle)
			}
			// Signal the child workflow is started
			if pollingHandleStartEvent != nil {
				pollingHandleStartEvent.Set()
			}

			result, err := childHandle.GetResult()
			if err != nil {
				return "", fmt.Errorf("failed to get result from child workflow: %w", err)
			}
			return result, nil
		case 2:
			// Second handle will be a polling handle
			_, ok := childHandle.(*workflowPollingHandle[string])
			if !ok {
				return "", fmt.Errorf("expected recovered child handle to be of type workflowPollingHandle, got %T", childHandle)
			}
			return childHandle.GetResult()
		}
		return "", nil
	}
	RegisterWorkflow(dbosCtx, pollingHandleParentWf)

	// Register workflows needed for ChildWorkflowCannotBeSpawnedFromStep test
	childWfForStepTest := func(dbosCtx Context, input string) (string, error) {
		return "child-result", nil
	}
	RegisterWorkflow(dbosCtx, childWfForStepTest)

	parentWfForStepTest := func(ctx Context, input string) (string, error) {
		return RunAsStep(ctx, func(context context.Context) (string, error) {
			dbosCtx := context.(Context)
			_, err := RunWorkflow(dbosCtx, childWfForStepTest, input)
			if err != nil {
				return "", err
			}
			return "should-not-reach", nil
		})
	}
	RegisterWorkflow(dbosCtx, parentWfForStepTest)
	// Simple parent that starts one child with a custom workflow ID
	simpleParentWf := func(ctx Context, customChildID string) (string, error) {
		childHandle, err := RunWorkflow(ctx, simpleChildWf, "test-child-input", WithWorkflowID(customChildID))
		if err != nil {
			return "", fmt.Errorf("failed to run child workflow: %w", err)
		}

		result, err := childHandle.GetResult()
		if err != nil {
			return "", fmt.Errorf("failed to get result from child workflow: %w", err)
		}

		return result, nil
	}

	RegisterWorkflow(dbosCtx, simpleParentWf)

	// Workflows for deletion tests
	deleteBlockEvent := NewEvent()
	deleteBlockingWf := func(ctx Context, _ string) (string, error) {
		deleteBlockEvent.Wait()
		return "done", nil
	}
	RegisterWorkflow(dbosCtx, deleteBlockingWf)

	// Leaf workflow for delete topology tests
	deleteLeafWf := func(ctx Context, input string) (string, error) {
		return "leaf:" + input, nil
	}
	RegisterWorkflow(dbosCtx, deleteLeafWf)

	// Mid-layer workflow: spawns 2 leaves
	deleteMidWf := func(ctx Context, input string) (string, error) {
		for i := 0; i < 2; i++ {
			childID := fmt.Sprintf("%s-leaf-%d", input, i)
			h, err := RunWorkflow(ctx, deleteLeafWf, input, WithWorkflowID(childID))
			if err != nil {
				return "", err
			}
			if _, err := h.GetResult(); err != nil {
				return "", err
			}
		}
		return "mid:" + input, nil
	}
	RegisterWorkflow(dbosCtx, deleteMidWf)

	// Root workflow: spawns 2 mid-layer children
	deleteRootWf := func(ctx Context, input string) (string, error) {
		for i := 0; i < 2; i++ {
			childID := fmt.Sprintf("%s-mid-%d", input, i)
			h, err := RunWorkflow(ctx, deleteMidWf, childID, WithWorkflowID(childID))
			if err != nil {
				return "", err
			}
			if _, err := h.GetResult(); err != nil {
				return "", err
			}
		}
		return "root:" + input, nil
	}
	RegisterWorkflow(dbosCtx, deleteRootWf)

	// Workflow for cascade data deletion test
	deleteCascadeWf := func(ctx Context, _ string) (string, error) {
		if err := SetEvent(ctx, "cascade-key", "cascade-value"); err != nil {
			return "", err
		}
		if err := WriteStream(ctx, "cascade-stream", "stream-data"); err != nil {
			return "", err
		}
		if err := CloseStream(ctx, "cascade-stream"); err != nil {
			return "", err
		}
		// Recv the notification so it's recorded as a step
		_, err := Recv[string](ctx, "test-topic", 10*time.Second)
		if err != nil {
			return "", err
		}
		return "done", nil
	}
	RegisterWorkflow(dbosCtx, deleteCascadeWf)

	// A parent that starts its child only once released, so ownership can be
	// taken away first. Used by StaleParentCannotStartChild.
	var staleChildRuns atomic.Int64
	staleChildWf := func(ctx Context, _ string) (string, error) {
		staleChildRuns.Add(1)
		return "child", nil
	}
	RegisterWorkflow(dbosCtx, staleChildWf)
	staleParentStarted := NewEvent()
	staleParentRelease := make(chan struct{})
	staleParentWf := func(ctx Context, childID string) (string, error) {
		staleParentStarted.Set()
		<-staleParentRelease
		h, err := RunWorkflow(ctx, staleChildWf, "", WithWorkflowID(childID))
		if err != nil {
			return "", err
		}
		return h.GetResult()
	}
	RegisterWorkflow(dbosCtx, staleParentWf)

	t.Cleanup(func() { deleteBlockEvent.Set() })

	// Launch the context once for all subtests
	err := Launch(dbosCtx)
	require.NoError(t, err, "failed to launch DBOS")

	t.Run("ChildWorkflowIDGeneration", func(t *testing.T) {
		r := 3
		h, err := RunWorkflow(dbosCtx, grandParentWf, r)
		require.NoError(t, err, "failed to execute grand parent workflow")
		_, err = h.GetResult()
		require.NoError(t, err, "failed to get result from grand parent workflow")

		// Verify ParentWorkflowID along the chain: grandparent -> parent -> child
		grandParentID := h.GetWorkflowID()
		grandParentStatus, err := h.GetStatus()
		require.NoError(t, err, "failed to get grandparent workflow status")
		require.Empty(t, grandParentStatus.ParentWorkflowID, "top-level grandparent should have no ParentWorkflowID")

		parentID := fmt.Sprintf("%s-0", grandParentID)
		parentHandle, err := RetrieveWorkflow[string](dbosCtx, parentID)
		require.NoError(t, err, "failed to retrieve parent workflow")
		parentStatus, err := parentHandle.GetStatus()
		require.NoError(t, err, "failed to get parent workflow status")
		require.Equal(t, grandParentID, parentStatus.ParentWorkflowID, "parent workflow ParentWorkflowID should be grandparent's ID")

		childID := fmt.Sprintf("%s-0", parentID)
		childHandle, err := RetrieveWorkflow[string](dbosCtx, childID)
		require.NoError(t, err, "failed to retrieve child workflow")
		childStatus, err := childHandle.GetStatus()
		require.NoError(t, err, "failed to get child workflow status")
		require.Equal(t, parentID, childStatus.ParentWorkflowID, "child workflow ParentWorkflowID should be parent's ID")

		// CompletedAt is populated once these workflows reach a terminal state.
		require.False(t, grandParentStatus.CompletedAt.IsZero(), "completed grandparent should have CompletedAt set")
		require.False(t, childStatus.CompletedAt.IsZero(), "completed child should have CompletedAt set")

		// WithFilterHasParent filters on the presence of a parent workflow.
		withParent, err := ListWorkflows(dbosCtx, WithFilterHasParent(true))
		require.NoError(t, err)
		hasParentIDs := make(map[string]bool)
		for _, wf := range withParent {
			require.NotEmpty(t, wf.ParentWorkflowID, "WithFilterHasParent(true) must only return workflows with a parent")
			hasParentIDs[wf.ID] = true
		}
		assert.True(t, hasParentIDs[parentID], "parent workflow should be returned by WithFilterHasParent(true)")
		assert.True(t, hasParentIDs[childID], "child workflow should be returned by WithFilterHasParent(true)")
		assert.False(t, hasParentIDs[grandParentID], "top-level grandparent must not be returned by WithFilterHasParent(true)")

		withoutParent, err := ListWorkflows(dbosCtx, WithFilterHasParent(false))
		require.NoError(t, err)
		noParentIDs := make(map[string]bool)
		for _, wf := range withoutParent {
			require.Empty(t, wf.ParentWorkflowID, "WithFilterHasParent(false) must only return workflows without a parent")
			noParentIDs[wf.ID] = true
		}
		assert.True(t, noParentIDs[grandParentID], "grandparent should be returned by WithFilterHasParent(false)")
		assert.False(t, noParentIDs[childID], "child workflow must be excluded by WithFilterHasParent(false)")
	})

	t.Run("ChildWorkflowWithCustomID", func(t *testing.T) {
		customChildID := uuid.NewString()

		parentHandle, err := RunWorkflow(dbosCtx, simpleParentWf, customChildID)
		require.NoError(t, err, "failed to start parent workflow")

		result, err := parentHandle.GetResult()
		require.NoError(t, err, "failed to get result from parent workflow")
		require.Equal(t, "from step", result)

		// Verify the child workflow was recorded as step 0
		steps, err := GetWorkflowSteps(dbosCtx, parentHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 2, "expected 2 recorded steps, got %d", len(steps))

		// Verify first step is the child workflow with stepID=0
		require.Equal(t, 0, steps[0].StepID)
		require.Equal(t, runtime.FuncForPC(reflect.ValueOf(simpleChildWf).Pointer()).Name(), steps[0].StepName)
		require.Equal(t, customChildID, steps[0].ChildWorkflowID)

		// Verify second step is the getResult call with stepID=1
		require.Equal(t, 1, steps[1].StepID)
		require.Equal(t, "DBOS.getResult", steps[1].StepName)
		require.Equal(t, customChildID, steps[1].ChildWorkflowID)

		// Verify ParentWorkflowID: parent has none, child has parent's ID
		parentStatus, err := parentHandle.GetStatus()
		require.NoError(t, err, "failed to get parent workflow status")
		require.Empty(t, parentStatus.ParentWorkflowID, "top-level parent workflow should have no ParentWorkflowID")

		childHandle, err := RetrieveWorkflow[string](dbosCtx, customChildID)
		require.NoError(t, err, "failed to retrieve child workflow")
		childStatus, err := childHandle.GetStatus()
		require.NoError(t, err, "failed to get child workflow status")
		require.Equal(t, parentHandle.GetWorkflowID(), childStatus.ParentWorkflowID, "child workflow ParentWorkflowID should be parent's workflow ID")
	})

	t.Run("RecoveredChildWorkflowPollingHandle", func(t *testing.T) {
		// Reset counter and set up events for this test
		pollingCounter = 0
		pollingHandleStartEvent = NewEvent()
		pollingHandleCompleteEvent = NewEvent()
		knownChildID := "known-child-workflow-id"
		knownParentID := "known-parent-workflow-id"

		// Execute parent workflow - it will block after starting the child
		parentHandle, err := RunWorkflow(dbosCtx, pollingHandleParentWf, "parent-input", WithWorkflowID(knownParentID))
		require.NoError(t, err, "failed to start parent workflow")

		// Wait for the workflows to start
		pollingHandleStartEvent.Wait()

		// Recover pending workflows - this should give us both parent and child handles
		recoveredHandles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "failed to recover pending workflows")

		// Should have recovered both parent and child workflows
		require.Len(t, recoveredHandles, 2, "expected 2 recovered handles (parent and child), got %d", len(recoveredHandles))

		// Find the child handle and verify it's a polling handle with the correct ID
		var childRecoveredHandle WorkflowHandle[any]
		for _, handle := range recoveredHandles {
			if handle.GetWorkflowID() == knownChildID {
				childRecoveredHandle = handle
				break
			}
		}

		require.NotNil(t, childRecoveredHandle, "failed to find recovered child workflow handle with ID %s", knownChildID)

		// Complete both workflows
		pollingHandleCompleteEvent.Set()
		result, err := parentHandle.GetResult()
		require.NoError(t, err, "failed to get result from original parent workflow")
		require.Equal(t, "child-input-result", result)
		childResult, err := childRecoveredHandle.GetResult()
		require.NoError(t, err, "failed to get result from recovered child handle")
		require.Equal(t, result, childResult)
	})

	t.Run("ChildWorkflowCannotBeSpawnedFromStep", func(t *testing.T) {
		// Execute the workflow - should fail when step tries to spawn child workflow
		handle, err := RunWorkflow(dbosCtx, parentWfForStepTest, "test-input")
		require.NoError(t, err, "failed to start parent workflow")

		// Expect the workflow to fail
		_, err = handle.GetResult()
		require.Error(t, err, "expected error when spawning child workflow from step, but got none")

		// Check the error type and message
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeStepExecution, dbosErr.Code, "expected error code to be ErrorCodeStepExecution, got %v", dbosErr.Code)

		expectedMessagePart := "cannot spawn child workflow from within a step"
		require.Contains(t, err.Error(), expectedMessagePart, "expected error message to contain %q, but got %q", expectedMessagePart, err.Error())
	})

	t.Run("StaleParentCannotStartChild", func(t *testing.T) {
		// A parent that lost ownership is refused at the child's insert: no child
		// row, no child run, no parent step. The parent parks.
		childID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, staleParentWf, childID)
		require.NoError(t, err, "failed to start parent workflow")
		wfID := handle.GetWorkflowID()
		staleParentStarted.Wait()

		// The cancel ends this execution's ownership; the parent body is still running.
		require.NoError(t, CancelWorkflow(dbosCtx, wfID))
		close(staleParentRelease)
		require.Eventually(t, func() bool {
			return len(dbosCtx.(*dbosContext).activeExecutionsOf(wfID)) == 0
		}, 10*time.Second, 10*time.Millisecond, "the stale parent never parked")

		require.EqualValues(t, 0, staleChildRuns.Load(), "the child must not run")
		_, err = RetrieveWorkflow[string](dbosCtx, childID)
		require.ErrorIs(t, err, ErrNonExistentWorkflow, "the child row must not exist")
		steps, err := GetWorkflowSteps(dbosCtx, wfID)
		require.NoError(t, err)
		require.Empty(t, steps)

		_, err = handle.GetResult()
		require.ErrorIs(t, err, ErrWorkflowCancelled)
	})

	t.Run("DeleteCompletedWorkflow", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, simpleChildWf, "test-delete")
		require.NoError(t, err)

		result, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "from step", result)

		err = DeleteWorkflows(dbosCtx, []string{handle.GetWorkflowID()})
		require.NoError(t, err)

		// Verify workflow no longer exists
		_, err = RetrieveWorkflow[string](dbosCtx, handle.GetWorkflowID())
		require.Error(t, err)
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		require.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code)
	})

	t.Run("DeletePendingWorkflow", func(t *testing.T) {
		deleteBlockEvent.Clear()
		handle, err := RunWorkflow(dbosCtx, deleteBlockingWf, "pending")
		require.NoError(t, err)

		// Delete succeeds even though workflow is still PENDING
		err = DeleteWorkflows(dbosCtx, []string{handle.GetWorkflowID()})
		require.NoError(t, err)

		// Verify the workflow is gone
		_, err = RetrieveWorkflow[string](dbosCtx, handle.GetWorkflowID())
		require.Error(t, err)
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		require.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code)
	})

	t.Run("DeleteRemovesPayloads", func(t *testing.T) {
		workflowID := runPayloadWorkflow(t, dbosCtx, "deleted")
		require.NoError(t, DeleteWorkflows(dbosCtx, []string{workflowID}))
		inputs, outputs, steps := payloadRowCounts(t, dbosCtx, workflowID)
		assert.Equal(t, 0, inputs+outputs+steps, "payload rows should go with the workflow")
	})

	t.Run("DeleteNonExistentWorkflowIsNoOp", func(t *testing.T) {
		err := DeleteWorkflows(dbosCtx, []string{"non-existent-delete-wf-id"})
		require.NoError(t, err, "expected no error when deleting non-existent workflow")
		require.NoError(t, DeleteWorkflow(dbosCtx, "non-existent-delete-wf-id"), "expected no error when deleting non-existent workflow")
	})

	t.Run("DeleteCascadesRelatedData", func(t *testing.T) {
		wfID := "delete-cascade-test-wf"
		handle, err := RunWorkflow(dbosCtx, deleteCascadeWf, "input", WithWorkflowID(wfID))
		require.NoError(t, err)

		// Send a notification while the workflow is running so it can Recv it
		err = Send(dbosCtx, wfID, "test-notification", "test-topic")
		require.NoError(t, err)

		_, err = handle.GetResult()
		require.NoError(t, err)

		// Send another notification to the completed workflow (unconsumed, stays in table)
		err = Send(dbosCtx, wfID, "extra-notification", "test-topic")
		require.NoError(t, err)

		// Verify events, streams, notifications, and steps exist via direct DB query
		sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		schemaPrefix := sysDB.Dialect().SchemaPrefix(sysDB.Schema())

		var eventCount, streamCount, notifCount, stepCount int
		err = sysDB.Pool().QueryRow(dbosCtx,
			sysDB.RenderSQL(`SELECT COUNT(*) FROM %sworkflow_events WHERE workflow_uuid = $1`, schemaPrefix),
			wfID).Scan(&eventCount)
		require.NoError(t, err)
		require.Greater(t, eventCount, 0, "expected events to exist before deletion")

		err = sysDB.Pool().QueryRow(dbosCtx,
			sysDB.RenderSQL(`SELECT COUNT(*) FROM %sstreams WHERE workflow_uuid = $1`, schemaPrefix),
			wfID).Scan(&streamCount)
		require.NoError(t, err)
		require.Greater(t, streamCount, 0, "expected stream entries to exist before deletion")

		err = sysDB.Pool().QueryRow(dbosCtx,
			sysDB.RenderSQL(`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1`, schemaPrefix),
			wfID).Scan(&notifCount)
		require.NoError(t, err)
		require.Greater(t, notifCount, 0, "expected notifications to exist before deletion")

		steps, err := GetWorkflowSteps(dbosCtx, wfID)
		require.NoError(t, err)
		// At least 4 steps (SetEvent, WriteStream, CloseStream, Recv). Recv may
		// also record an inner DBOS.sleep step when it has to wait for the
		// notification (timing-dependent: more likely on the polling backend),
		// so we just check the floor.
		require.GreaterOrEqual(t, len(steps), 4, "expected at least 4 steps: SetEvent, WriteStream, CloseStream, Recv")

		err = sysDB.Pool().QueryRow(dbosCtx,
			sysDB.RenderSQL(`SELECT COUNT(*) FROM %soperation_outputs WHERE workflow_uuid = $1`, schemaPrefix),
			wfID).Scan(&stepCount)
		require.NoError(t, err)
		require.Greater(t, stepCount, 0, "expected operation_outputs to exist before deletion")

		// Delete the workflow
		err = DeleteWorkflows(dbosCtx, []string{wfID})
		require.NoError(t, err)

		// Verify all related data was cascade-deleted
		err = sysDB.Pool().QueryRow(dbosCtx,
			sysDB.RenderSQL(`SELECT COUNT(*) FROM %sworkflow_events WHERE workflow_uuid = $1`, schemaPrefix),
			wfID).Scan(&eventCount)
		require.NoError(t, err)
		require.Equal(t, 0, eventCount, "expected events to be cascade-deleted")

		err = sysDB.Pool().QueryRow(dbosCtx,
			sysDB.RenderSQL(`SELECT COUNT(*) FROM %sstreams WHERE workflow_uuid = $1`, schemaPrefix),
			wfID).Scan(&streamCount)
		require.NoError(t, err)
		require.Equal(t, 0, streamCount, "expected stream entries to be cascade-deleted")

		err = sysDB.Pool().QueryRow(dbosCtx,
			sysDB.RenderSQL(`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1`, schemaPrefix),
			wfID).Scan(&notifCount)
		require.NoError(t, err)
		require.Equal(t, 0, notifCount, "expected notifications to be cascade-deleted")

		err = sysDB.Pool().QueryRow(dbosCtx,
			sysDB.RenderSQL(`SELECT COUNT(*) FROM %soperation_outputs WHERE workflow_uuid = $1`, schemaPrefix),
			wfID).Scan(&stepCount)
		require.NoError(t, err)
		require.Equal(t, 0, stepCount, "expected operation_outputs to be cascade-deleted")
	})

	t.Run("DeleteWithChildrenThreeLayers", func(t *testing.T) {
		// Topology: root → 2 mid nodes → 4 leaf nodes (2 per mid)
		rootID := "delete-tree-root"
		handle, err := RunWorkflow(dbosCtx, deleteRootWf, rootID, WithWorkflowID(rootID))
		require.NoError(t, err)

		result, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "root:"+rootID, result)

		// Build expected IDs for all 7 workflows
		midIDs := []string{
			rootID + "-mid-0",
			rootID + "-mid-1",
		}
		leafIDs := []string{
			midIDs[0] + "-leaf-0",
			midIDs[0] + "-leaf-1",
			midIDs[1] + "-leaf-0",
			midIDs[1] + "-leaf-1",
		}
		allIDs := append([]string{rootID}, midIDs...)
		allIDs = append(allIDs, leafIDs...)

		// Verify all 7 workflows exist
		for _, id := range allIDs {
			_, err := RetrieveWorkflow[string](dbosCtx, id)
			require.NoError(t, err, "expected workflow %s to exist", id)
		}

		// Delete root with children — should recursively delete all 7
		err = DeleteWorkflows(dbosCtx, []string{rootID}, WithDeleteChildren())
		require.NoError(t, err)

		// Verify all 7 are gone
		for _, id := range allIDs {
			_, err := RetrieveWorkflow[string](dbosCtx, id)
			require.Error(t, err, "expected workflow %s to be deleted", id)
			var dbosErr *Error
			require.ErrorAs(t, err, &dbosErr)
			require.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code)
		}
	})

	t.Run("DeleteMultipleWorkflowsWithChildren", func(t *testing.T) {
		// Create two independent trees, each: root → 2 mid → 4 leaf (7 per tree, 14 total)
		root1 := "delete-multi-root-1"
		root2 := "delete-multi-root-2"

		h1, err := RunWorkflow(dbosCtx, deleteRootWf, root1, WithWorkflowID(root1))
		require.NoError(t, err)
		h2, err := RunWorkflow(dbosCtx, deleteRootWf, root2, WithWorkflowID(root2))
		require.NoError(t, err)
		_, err = h1.GetResult()
		require.NoError(t, err)
		_, err = h2.GetResult()
		require.NoError(t, err)

		// Build all 14 expected IDs
		var allIDs []string
		for _, root := range []string{root1, root2} {
			allIDs = append(allIDs, root)
			for i := range 2 {
				mid := fmt.Sprintf("%s-mid-%d", root, i)
				allIDs = append(allIDs, mid)
				for j := range 2 {
					allIDs = append(allIDs, fmt.Sprintf("%s-leaf-%d", mid, j))
				}
			}
		}
		require.Len(t, allIDs, 14)

		// Verify all 14 exist
		for _, id := range allIDs {
			_, err := RetrieveWorkflow[string](dbosCtx, id)
			require.NoError(t, err, "expected workflow %s to exist", id)
		}

		// Delete both roots with children in a single call
		err = DeleteWorkflows(dbosCtx, []string{root1, root2}, WithDeleteChildren())
		require.NoError(t, err)

		// Verify all 14 are gone
		for _, id := range allIDs {
			_, err := RetrieveWorkflow[string](dbosCtx, id)
			require.Error(t, err, "expected workflow %s to be deleted", id)
			var dbosErr *Error
			require.ErrorAs(t, err, &dbosErr)
			require.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code)
		}
	})
}

func TestDeleteWorkflows(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Installed before Launch so no goroutine reads sysDB.Pool() during the swap.
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
	childListPool := &childListHookPool{Pool: sysDB.Pool()}
	sysDB.SetPool(childListPool)

	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS instance")

	remaining := func(t *testing.T, ids ...string) []string {
		t.Helper()
		left, err := sysDB.ListWorkflows(context.Background(), sysdb.ListWorkflowsDBInput{WorkflowIDs: ids})
		require.NoError(t, err, "failed to list workflows")
		leftIDs := make([]string, 0, len(left))
		for _, w := range left {
			leftIDs = append(leftIDs, w.ID)
		}
		return leftIDs
	}

	t.Run("DeleteWorkflowsRemovesChildStartedDuringDelete", func(t *testing.T) {
		// A child that starts while its parent is deleted with its children must not
		// outlive the parent: the delete reads it, or its start fails the owner check.
		parentID, childID := uuid.NewString(), uuid.NewString()
		parentXID := insertOwnedWorkflow(t, sysDB, parentID)

		// The delete keeps its transaction open while the hook runs, so the start runs
		// beside it. The hook waits until the start ends, or for a while if the start
		// waits on a lock of the delete.
		var startErr error
		var startDone chan struct{}
		hook := func() {
			startDone = make(chan struct{})
			go func() {
				defer close(startDone)
				startErr = startChildWorkflow(sysDB, parentID, parentXID, childID)
			}()
			select {
			case <-startDone:
			case <-time.After(500 * time.Millisecond):
			}
		}
		childListPool.hook.Store(&hook)
		defer childListPool.hook.Store(nil)

		require.NoError(t, DeleteWorkflows(dbosCtx, []string{parentID}, WithDeleteChildren()))
		require.NotNil(t, startDone, "the delete did not list the children")
		select {
		case <-startDone:
		case <-time.After(10 * time.Second):
			t.Fatal("the child start did not end")
		}
		if startErr != nil {
			require.ErrorIs(t, startErr, ErrConflictingWorkflowID, "a child start during the delete fails only the parent's owner check")
		}
		require.Empty(t, remaining(t, parentID, childID), "the delete must leave no workflow of the tree")
	})

	t.Run("DeleteWorkflowsWithChildrenInTransaction", func(t *testing.T) {
		// A delete inside a workflow runs in the workflow's transaction and sees its writes.
		ctx := context.Background()
		parentID, childID := uuid.NewString(), uuid.NewString()
		tx, err := sysDB.Pool().BeginTx(ctx, sysdb.TxOptions{IsoLevel: sysdb.IsoLevelReadCommitted})
		require.NoError(t, err)
		defer tx.Rollback(ctx)
		require.NoError(t, insertPendingWorkflow(sysDB, tx, parentID, ""))
		require.NoError(t, insertPendingWorkflow(sysDB, tx, childID, parentID))

		require.NoError(t, sysDB.DeleteWorkflows(ctx, sysdb.DeleteWorkflowsDBInput{DeleteChildren: true, WorkflowIDs: []string{parentID}, Tx: tx}))
		require.NoError(t, tx.Commit(ctx))
		require.Empty(t, remaining(t, parentID, childID))
	})
}

// TestChildWorkflowDeterminismCheck verifies that checkChildWorkflow detects a
// non-deterministic child invocation: if a child workflow is already recorded at
// a given step ID, re-invoking that step under a different name is rejected with
// an ErrorCodeUnexpectedStep error rather than silently proceeding.
func TestChildWorkflowDeterminismCheck(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	determinismChildWf := func(_ Context, _ string) (string, error) {
		return "child-result", nil
	}
	RegisterWorkflow(dbosCtx, determinismChildWf)

	determinismParentWf := func(ctx Context, _ string) (string, error) {
		childHandle, err := RunWorkflow(ctx, determinismChildWf, "")
		if err != nil {
			return "", err
		}
		return childHandle.GetResult()
	}
	RegisterWorkflow(dbosCtx, determinismParentWf)

	require.NoError(t, Launch(dbosCtx))

	// Run the parent to completion so the child workflow is durably recorded in
	// operation_outputs at step 0.
	parentHandle, err := RunWorkflow(dbosCtx, determinismParentWf, "")
	require.NoError(t, err, "failed to start parent workflow")
	res, err := parentHandle.GetResult()
	require.NoError(t, err, "failed to get parent result")
	require.Equal(t, "child-result", res)

	parentID := parentHandle.GetWorkflowID()
	expectedChildID := fmt.Sprintf("%s-0", parentID)

	sysDB, ok := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
	require.True(t, ok, "expected sysDB instance")
	ctx := context.Background()

	// Read the name recorded for the child workflow at step 0 directly from the
	// table, so the test does not depend on the function-name resolution rules.
	var recordedName string
	nameQuery := sysDB.RenderSQL(`SELECT function_name FROM %soperation_outputs WHERE workflow_uuid = $1 AND function_id = 0`, sysDB.Dialect().SchemaPrefix(sysDB.Schema()))
	require.NoError(t, sysDB.Pool().QueryRow(ctx, nameQuery, parentID).Scan(&recordedName))
	require.NotEmpty(t, recordedName, "child workflow should have a recorded function name")

	// The parent is finished, so give it an owner again for the checks below.
	parentOwnerXID := setWorkflowOwner(t, sysDB, parentID)

	t.Run("MatchingNameReturnsChildID", func(t *testing.T) {
		record, err := sysDB.CheckChildWorkflow(ctx, parentID, 0, recordedName)
		require.NoError(t, err, "matching child workflow name must not error")
		require.NotNil(t, record, "expected a recorded child workflow")
		require.NotNil(t, record.ChildWorkflowID, "expected a recorded child workflow ID")
		require.Equal(t, expectedChildID, *record.ChildWorkflowID)
	})

	t.Run("MismatchedNameIsNonDeterminismError", func(t *testing.T) {
		childID, err := sysDB.CheckChildWorkflow(ctx, parentID, 0, recordedName+"-different")
		require.Error(t, err, "a different child workflow name must be a non-determinism error")
		require.Nil(t, childID, "no child ID should be returned on a determinism error")

		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		require.Equal(t, ErrorCodeUnexpectedStep, dbosErr.Code)
		require.Equal(t, parentID, dbosErr.WorkflowID)
		require.Equal(t, 0, dbosErr.StepID)
		require.Equal(t, recordedName+"-different", dbosErr.ExpectedName)
		require.Equal(t, recordedName, dbosErr.RecordedName)
	})

	t.Run("UnrecordedStepReturnsNil", func(t *testing.T) {
		childID, err := sysDB.CheckChildWorkflow(ctx, parentID, 99, recordedName)
		require.NoError(t, err, "an unrecorded step must not error")
		require.Nil(t, childID, "an unrecorded step must return a nil child ID")
	})

	t.Run("RecordSameChildIsIdempotent", func(t *testing.T) {
		err := sysDB.RecordChildWorkflow(ctx, sysdb.RecordChildWorkflowDBInput{
			ParentWorkflowID: parentID,
			ParentOwnerXID:   parentOwnerXID,
			ChildWorkflowID:  expectedChildID,
			StepID:           0,
			StepName:         recordedName,
		})
		require.NoError(t, err, "re-recording the same child at the same step must succeed")
	})

	t.Run("RecordSameChildInTxDoesNotAbortTx", func(t *testing.T) {
		tx, err := sysDB.Pool().BeginTx(ctx, sysdb.TxOptions{})
		require.NoError(t, err)
		defer tx.Rollback(ctx)
		err = sysDB.RecordChildWorkflow(ctx, sysdb.RecordChildWorkflowDBInput{
			ParentWorkflowID: parentID,
			ParentOwnerXID:   parentOwnerXID,
			ChildWorkflowID:  expectedChildID,
			StepID:           0,
			StepName:         recordedName,
			Tx:               tx,
		})
		require.NoError(t, err, "re-recording the same child within a tx must succeed")
		// The tx must still be usable after the conflict.
		var one int
		require.NoError(t, tx.QueryRow(ctx, "SELECT 1").Scan(&one))
		require.NoError(t, tx.Commit(ctx))
	})

	t.Run("StaleParentIsConflict", func(t *testing.T) {
		err := sysDB.RecordChildWorkflow(ctx, sysdb.RecordChildWorkflowDBInput{
			ParentWorkflowID: parentID,
			ParentOwnerXID:   uuid.NewString(),
			ChildWorkflowID:  expectedChildID,
			StepID:           0,
			StepName:         recordedName,
		})
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		require.Equal(t, ErrorCodeConflictingID, dbosErr.Code)
	})

	t.Run("RecordDifferentChildIsNonDeterminismError", func(t *testing.T) {
		err := sysDB.RecordChildWorkflow(ctx, sysdb.RecordChildWorkflowDBInput{
			ParentWorkflowID: parentID,
			ParentOwnerXID:   parentOwnerXID,
			ChildWorkflowID:  expectedChildID + "-different",
			StepID:           0,
			StepName:         recordedName,
		})
		require.Error(t, err, "a different child at the same step must be a non-determinism error")
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		require.Equal(t, ErrorCodeUnexpectedStep, dbosErr.Code)
		require.Equal(t, parentID, dbosErr.WorkflowID)
		require.Equal(t, 0, dbosErr.StepID)
		require.Equal(t, expectedChildID+"-different", dbosErr.ExpectedName)
		require.Equal(t, expectedChildID, dbosErr.RecordedName)
	})
}

// Idempotency workflows moved to test functions

func idempotencyWorkflow(dbosCtx Context, input string) (string, error) {
	RunAsStep(dbosCtx, func(ctx context.Context) (int64, error) {
		return incrementCounter(ctx, int64(1))
	})
	return input, nil
}

func TestWorkflowIdempotency(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, idempotencyWorkflow)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	t.Run("WorkflowExecutedOnlyOnce", func(t *testing.T) {
		idempotencyCounter = 0

		workflowID := uuid.NewString()
		input := "idempotency-test"

		// Execute the same workflow twice with the same ID
		// First execution
		handle1, err := RunWorkflow(dbosCtx, idempotencyWorkflow, input, WithWorkflowID(workflowID))
		require.NoError(t, err, "failed to execute workflow first time")
		result1, err := handle1.GetResult()
		require.NoError(t, err, "failed to get result from first execution")

		// Second execution with the same workflow ID
		handle2, err := RunWorkflow(dbosCtx, idempotencyWorkflow, input, WithWorkflowID(workflowID))
		require.NoError(t, err, "failed to execute workflow second time")
		result2, err := handle2.GetResult()
		require.NoError(t, err, "failed to get result from second execution")

		require.Equal(t, handle1.GetWorkflowID(), handle2.GetWorkflowID())

		// Verify the second handle is a polling handle
		_, ok := handle2.(*workflowPollingHandle[string])
		require.True(t, ok, "expected handle2 to be of type workflowPollingHandle, got %T", handle2)

		// Verify both executions return the same result
		require.Equal(t, result1, result2)

		// Verify the counter was only incremented once (idempotency)
		require.Equal(t, int64(1), idempotencyCounter, "expected counter to be 1 (workflow executed only once)")
	})
}

func TestWorkflowIDReusePolicy(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	reject := WithWorkflowIDReusePolicy(WorkflowIDReusePolicyReject)
	gate := NewEvent()
	t.Cleanup(gate.Set)

	echo := func(ctx Context, input string) (string, error) {
		return input, nil
	}
	gated := func(ctx Context, input string) (string, error) {
		gate.Wait()
		return input, nil
	}
	other := func(ctx Context, input string) (string, error) {
		return input, nil
	}
	startSameChildTwice := func(ctx Context, childID string) (string, error) {
		handle, err := RunWorkflow(ctx, echo, "first", WithWorkflowID(childID), reject)
		if err != nil {
			return "", err
		}
		if _, err := handle.GetResult(); err != nil {
			return "", err
		}
		if _, err := RunWorkflow(ctx, echo, "second", WithWorkflowID(childID), reject); !errors.Is(err, ErrWorkflowIDInUse) {
			return "", fmt.Errorf("expected ErrWorkflowIDInUse, got %v", err)
		}
		return "rejected", nil
	}
	RegisterWorkflow(dbosCtx, echo)
	RegisterWorkflow(dbosCtx, gated)
	RegisterWorkflow(dbosCtx, other)
	RegisterWorkflow(dbosCtx, startSameChildTwice)
	queue, err := RegisterQueue(dbosCtx, "workflow-id-reuse-queue")
	require.NoError(t, err)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	snapshot := func(t *testing.T, workflowID string) WorkflowStatus {
		workflows, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(workflowID))
		require.NoError(t, err)
		require.Len(t, workflows, 1)
		return workflows[0]
	}

	for _, status := range []WorkflowStatusType{WorkflowStatusPending, WorkflowStatusEnqueued, WorkflowStatusSuccess} {
		t.Run("RejectExisting"+string(status), func(t *testing.T) {
			workflowID := uuid.NewString()
			switch status {
			case WorkflowStatusPending:
				_, err := RunWorkflow(dbosCtx, gated, "original", WithWorkflowID(workflowID))
				require.NoError(t, err)
			case WorkflowStatusEnqueued:
				_, err := RunWorkflow(dbosCtx, echo, "original", WithWorkflowID(workflowID), WithQueue(queue), WithApplicationVersion("no-executor-runs-this"))
				require.NoError(t, err)
			case WorkflowStatusSuccess:
				handle, err := RunWorkflow(dbosCtx, echo, "original", WithWorkflowID(workflowID))
				require.NoError(t, err)
				_, err = handle.GetResult()
				require.NoError(t, err)
			}
			before := snapshot(t, workflowID)
			require.Equal(t, status, before.Status)

			_, err := RunWorkflow(dbosCtx, echo, "new", WithWorkflowID(workflowID), reject)
			require.ErrorIs(t, err, ErrWorkflowIDInUse)
			var dbosErr *Error
			require.ErrorAs(t, err, &dbosErr)
			require.Equal(t, ErrorCodeWorkflowIDInUse, dbosErr.Code)
			require.Equal(t, workflowID, dbosErr.WorkflowID)
			require.Equal(t, before.Name, dbosErr.RecordedName)
			require.Contains(t, dbosErr.Message, string(status))
			require.Equal(t, before, snapshot(t, workflowID), "a rejected start must leave the existing workflow unchanged")
		})
	}

	t.Run("FreshIDRunsThenNameMismatchIsInUse", func(t *testing.T) {
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, echo, "first", WithWorkflowID(workflowID), reject)
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "first", result)

		// A different function on the same ID is rejected as in use, not as an unexpected workflow.
		_, err = RunWorkflow(dbosCtx, other, "new", WithWorkflowID(workflowID), reject)
		require.ErrorIs(t, err, ErrWorkflowIDInUse)
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		require.Equal(t, snapshot(t, workflowID).Name, dbosErr.RecordedName)
	})

	t.Run("RetriedInsertIsNotRejected", func(t *testing.T) {
		sysDB := dbosCtx.(*dbosContext).systemDB
		workflowID := uuid.NewString()
		insert := func(creatorXID *string) error {
			tx, err := sysDB.Pool().BeginTx(dbosCtx, sysdb.TxOptions{})
			require.NoError(t, err)
			defer tx.Rollback(dbosCtx)
			_, err = sysDB.InsertWorkflowStatus(dbosCtx, sysdb.InsertWorkflowStatusDBInput{
				Status:         models.WorkflowStatus{ID: workflowID, Name: "retried", Status: WorkflowStatusPending},
				Tx:             tx,
				CreatorXID:     creatorXID,
				RejectExisting: true,
			})
			if err != nil {
				return err
			}
			return tx.Commit(dbosCtx)
		}
		creatorXID := uuid.NewString()
		require.NoError(t, insert(&creatorXID))
		require.NoError(t, insert(&creatorXID), "an insert retried with its own token must not be rejected")
		require.Error(t, insert(nil), "rejecting requires a creator token")
		require.NoError(t, CancelWorkflow(dbosCtx, workflowID))
	})

	t.Run("SameParentStartsSameChildTwice", func(t *testing.T) {
		childID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, startSameChildTwice, childID)
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "rejected", result)

		// Free the ID: a child start re-executed on replay would now succeed.
		require.NoError(t, DeleteWorkflows(dbosCtx, []string{childID}))
		setWorkflowStatusPending(t, dbosCtx, handle.GetWorkflowID())
		recovered, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err)
		idx := slices.IndexFunc(recovered, func(h WorkflowHandle[any]) bool { return h.GetWorkflowID() == handle.GetWorkflowID() })
		require.NotEqual(t, -1, idx, "the parent should have been recovered")
		replayed, err := recovered[idx].GetResult()
		require.NoError(t, err)
		require.Equal(t, "rejected", replayed, "the replay must return the checkpointed rejection")
	})
}

func TestNoConcurrentWorkflowSameID(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	startedEvent := NewEvent()
	unblockEvent := NewEvent()
	var runCount int64

	blockingWorkflow := func(dbosCtx Context, input string) (string, error) {
		_, err := RunAsStep(dbosCtx, func(ctx context.Context) (int64, error) {
			n := atomic.AddInt64(&runCount, 1)
			startedEvent.Set()
			return n, nil
		})
		if err != nil {
			return "", err
		}
		unblockEvent.Wait()
		return "done", nil
	}
	RegisterWorkflow(dbosCtx, blockingWorkflow)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	workflowID := uuid.NewString()

	handle1, err := RunWorkflow(dbosCtx, blockingWorkflow, "input", WithWorkflowID(workflowID))
	require.NoError(t, err, "failed to start first workflow")

	startedEvent.Wait()

	handle2, err := RunWorkflow(dbosCtx, blockingWorkflow, "input", WithWorkflowID(workflowID))
	require.NoError(t, err, "failed to run second workflow call")
	_, ok := handle2.(*workflowPollingHandle[string])
	require.True(t, ok, "expected second call to return polling handle, got %T", handle2)
	require.Equal(t, handle1.GetWorkflowID(), handle2.GetWorkflowID(), "both handles should refer to the same workflow ID")

	unblockEvent.Set()

	result1, err := handle1.GetResult()
	require.NoError(t, err, "failed to get result from first handle")
	result2, err := handle2.GetResult()
	require.NoError(t, err, "failed to get result from second handle")
	require.Equal(t, result1, result2, "both handles should observe the same result")
	require.Equal(t, "done", result1)

	require.Equal(t, int64(1), atomic.LoadInt64(&runCount), "workflow body should run only once")

	// Check the number of attempts is 1
	status, err := handle1.GetStatus()
	require.NoError(t, err, "failed to get status from first handle")
	require.Equal(t, 1, status.Attempts, "expected number of attempts to be 1")

	// Two dequeue dispatches of the finished workflow: each takes ownership in
	// turn, so the first stops at its outcome write and adopts the second's.
	// Their bodies may overlap, but the step is checkpointed and neither re-runs it.
	setWorkflowStatusPending(t, dbosCtx, workflowID)
	handle3 := startDuplicateExecution(t, dbosCtx, blockingWorkflow, "input", workflowID)
	handle4 := startDuplicateExecution(t, dbosCtx, blockingWorkflow, "input", workflowID)
	result3, err := handle3.GetResult()
	require.NoError(t, err)
	require.Equal(t, "done", result3)
	result4, err := handle4.GetResult()
	require.NoError(t, err)
	require.Equal(t, "done", result4)
	require.Equal(t, int64(1), atomic.LoadInt64(&runCount), "the checkpointed step must not run again")
	status, err = handle1.GetStatus()
	require.NoError(t, err)
	require.Equal(t, WorkflowStatusSuccess, status.Status)
}

func TestWorkflowRecovery(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	var recoveryCounters []int64

	// A child that fails while still returning a value: the parent's getResult
	// checkpoint must carry both so replay matches the live execution.
	var recoveryChildExecutions atomic.Int64
	recoveryChildWorkflow := func(dbosCtx Context, index int) (int64, error) {
		recoveryChildExecutions.Add(1)
		return 42, errors.New("child failure")
	}
	RegisterWorkflow(dbosCtx, recoveryChildWorkflow, WithWorkflowName("recovery-child-workflow"))

	recoveryWorkflow := func(dbosCtx Context, index int) (int64, error) {
		// First step - increments the counter
		_, err := RunAsStep(dbosCtx, func(ctx context.Context) (int64, error) {
			recoveryCounters[index]++
			return recoveryCounters[index], nil
		}, WithStepName("step-one"))
		if err != nil {
			return 0, err
		}

		// Second step
		_, err = RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
			return fmt.Sprintf("completed-%d", index), nil
		}, WithStepName("step-two"))
		if err != nil {
			return 0, err
		}

		childHandle, err := RunWorkflow(dbosCtx, recoveryChildWorkflow, index)
		if err != nil {
			return 0, err
		}
		childRes, childErr := childHandle.GetResult()
		if childErr == nil {
			return 0, errors.New("expected the child failure to be returned")
		}
		if childRes != 42 {
			return 0, fmt.Errorf("child value lost alongside its error: got %d", childRes)
		}

		return recoveryCounters[index], nil
	}

	RegisterWorkflow(dbosCtx, recoveryWorkflow)

	// Two steps: the first blocks until released, so a second execution can be
	// dispatched while the first is still inside it.
	blockingStart := NewEvent()
	blockingEvent := NewEvent()
	var blockedRuns, afterRuns atomic.Int64
	blockingWorkflow := func(dbosCtx Context, input string) (string, error) {
		blocked, err := RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
			blockedRuns.Add(1)
			blockingStart.Set()
			blockingEvent.Wait()
			return input, nil
		}, WithStepName("blocked"))
		if err != nil {
			return "", err
		}
		return RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
			afterRuns.Add(1)
			return blocked + "-after", nil
		}, WithStepName("after"))
	}
	RegisterWorkflow(dbosCtx, blockingWorkflow, WithWorkflowName("blocking-recovery-workflow"))
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)

	err := Launch(dbosCtx)
	require.NoError(t, err, "failed to launch DBOS")

	t.Run("WorkflowRecovery", func(t *testing.T) {
		const numWorkflows = 5

		recoveryCounters = make([]int64, numWorkflows)
		recoveryChildExecutions.Store(0)

		// Start all workflows and let them run to completion
		handles := make([]WorkflowHandle[int64], numWorkflows)
		for i := range numWorkflows {
			handle, err := RunWorkflow(dbosCtx, recoveryWorkflow, i, WithWorkflowID(fmt.Sprintf("recovery-test-%d", i)))
			require.NoError(t, err, "failed to start workflow %d", i)
			handles[i] = handle
		}
		for i := range numWorkflows {
			_, err := handles[i].GetResult()
			require.NoError(t, err, "failed to get result from workflow %d", i)
		}
		require.EqualValues(t, numWorkflows, recoveryChildExecutions.Load(), "each workflow runs its child once")

		// Flip all workflow statuses to PENDING, then recover
		for i := range numWorkflows {
			setWorkflowStatusPending(t, dbosCtx, handles[i].GetWorkflowID())
		}
		recoveredHandles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "failed to recover pending workflows")
		require.Len(t, recoveredHandles, numWorkflows, "expected %d recovered handles, got %d", numWorkflows, len(recoveredHandles))

		recoveredMap := make(map[string]WorkflowHandle[any])
		for _, h := range recoveredHandles {
			recoveredMap[h.GetWorkflowID()] = h
		}

		// 1) Result is as expected (counter value 1 from single execution, replayed
		// idempotently). The recovered run replays the child's checkpointed
		// getResult, which must carry both the child's value and its error.
		for i := range numWorkflows {
			recoveredHandle := recoveredMap[handles[i].GetWorkflowID()]
			require.NotNil(t, recoveredHandle, "workflow %d not found in recovered handles", i)
			result, err := recoveredHandle.GetResult()
			require.NoError(t, err, "failed to get result from recovered workflow %d", i)
			require.Equal(t, float64(1), result.(float64), "workflow %d result should be 1", i)
		}
		require.EqualValues(t, numWorkflows, recoveryChildExecutions.Load(), "children must replay from their checkpoint, not re-execute")

		// 2) Steps are as expected from a single execution (4 steps: step-one, step-two, child spawn, getResult)
		for i := range numWorkflows {
			steps, err := GetWorkflowSteps(dbosCtx, handles[i].GetWorkflowID())
			require.NoError(t, err, "failed to get steps for workflow %d", i)
			require.Len(t, steps, 4, "expected 4 steps for workflow %d", i)
			assert.Equal(t, "step-one", steps[0].StepName, "workflow %d first step name", i)
			assert.Equal(t, 0, steps[0].StepID, "workflow %d first step ID", i)
			assert.NotNil(t, steps[0].Output, "workflow %d first step should have output", i)
			assert.Nil(t, steps[0].Error, "workflow %d first step should not have error", i)
			assert.Equal(t, "step-two", steps[1].StepName, "workflow %d second step name", i)
			assert.Equal(t, 1, steps[1].StepID, "workflow %d second step ID", i)
			assert.NotNil(t, steps[1].Output, "workflow %d second step should have output", i)
			assert.Nil(t, steps[1].Error, "workflow %d second step should not have error", i)
			assert.Equal(t, "recovery-child-workflow", steps[2].StepName, "workflow %d third step name", i)
			assert.Equal(t, 2, steps[2].StepID, "workflow %d third step ID", i)
			assert.NotEmpty(t, steps[2].ChildWorkflowID, "workflow %d third step should record the child spawn", i)
			assert.Equal(t, "DBOS.getResult", steps[3].StepName, "workflow %d fourth step name", i)
			assert.Equal(t, 3, steps[3].StepID, "workflow %d fourth step ID", i)
			assert.NotNil(t, steps[3].Output, "workflow %d getResult must checkpoint the child's value alongside its error", i)
			assert.Error(t, steps[3].Error, "workflow %d getResult must checkpoint the child's error", i)
		}

		// 3) Workflow Attempts counter is 2 (initial run + recovery)
		workflowIDs := make([]string, numWorkflows)
		for i := range numWorkflows {
			workflowIDs[i] = handles[i].GetWorkflowID()
		}
		workflows, err := dbosCtx.(*dbosContext).systemDB.ListWorkflows(dbosCtx, sysdb.ListWorkflowsDBInput{
			WorkflowIDs: workflowIDs,
		})
		require.NoError(t, err, "failed to list workflows")
		require.Len(t, workflows, numWorkflows, "expected %d workflow entries", numWorkflows)
		workflowsByID := make(map[string]struct{ Attempts int }, numWorkflows)
		for _, wf := range workflows {
			workflowsByID[wf.ID] = struct{ Attempts int }{Attempts: wf.Attempts}
		}
		for i := range numWorkflows {
			wf, ok := workflowsByID[handles[i].GetWorkflowID()]
			require.True(t, ok, "workflow %d not found in list result", i)
			require.Equal(t, 2, wf.Attempts, "workflow %d should have 2 attempts after recovery", i)
		}
	})

	// Recovering a running workflow hands it to a new execution, which runs
	// alongside the stale one and finishes; the stale one stops at its next
	// checkpoint and adopts the result.
	t.Run("RecoverWhileRunning", func(t *testing.T) {
		wfID := "recover-while-running"
		handle, err := RunWorkflow(dbosCtx, blockingWorkflow, "hello", WithWorkflowID(wfID))
		require.NoError(t, err, "failed to start blocking workflow")
		blockingStart.Wait()
		firstOwner, err := sysDB.GetWorkflowOwner(context.Background(), wfID)
		require.NoError(t, err)
		require.NotNil(t, firstOwner)

		recoveredHandles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "failed to recover pending workflows")
		var recoveredHandle WorkflowHandle[any]
		for _, h := range recoveredHandles {
			if h.GetWorkflowID() == wfID {
				recoveredHandle = h
			}
		}
		require.NotNil(t, recoveredHandle, "expected a handle for the running workflow")

		// The new owner starts without waiting for the stale execution to let go.
		require.Eventually(t, func() bool {
			owner, err := sysDB.GetWorkflowOwner(context.Background(), wfID)
			return err == nil && owner != nil && *owner != *firstOwner && blockedRuns.Load() == 2
		}, 30*time.Second, 10*time.Millisecond, "the recovery dispatch never took the workflow over")

		blockingEvent.Set()

		result, err := handle.GetResult()
		require.NoError(t, err, "the stale run must adopt the new owner's outcome")
		require.Equal(t, "hello-after", result)
		recoveredResult, err := recoveredHandle.GetResult()
		require.NoError(t, err, "recovered handle should observe the outcome")
		require.Equal(t, "hello-after", recoveredResult)

		// The stale execution's step result was refused, and it never ran past it.
		require.EqualValues(t, 2, blockedRuns.Load())
		require.EqualValues(t, 1, afterRuns.Load())
		steps, err := GetWorkflowSteps(dbosCtx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 2)

		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		require.Equal(t, WorkflowStatusSuccess, status.Status)
	})
}

// A duplicate direct start from another executor must not take over executor_id:
// the row keeps pointing at the executor running the workflow, so that executor's
// recovery still finds it.
func TestDuplicateStartKeepsExecutorID(t *testing.T) {
	const (
		executorA = "executor-a"
		executorB = "executor-b"
		appVer    = "dup-start-v1"
	)

	dbURL := backendDatabaseURL(t)
	if !useSqliteBackend() {
		resetTestDatabase(t, dbURL)
	}

	inStep := NewEvent()
	release := make(chan struct{})
	var execCount atomic.Int64
	blockingWorkflow := func(ctx Context, _ string) (string, error) {
		return RunAsStep(ctx, func(context.Context) (string, error) {
			execCount.Add(1)
			inStep.Set()
			<-release
			return "done", nil
		})
	}

	newExecutor := func(executorID string) Context {
		c, err := NewContext(context.Background(), Config{
			DatabaseURL:        dbURL,
			AppName:            "dup-start-test",
			ApplicationVersion: appVer,
			ExecutorID:         executorID,
		})
		require.NoError(t, err, "failed to create executor %s", executorID)
		RegisterWorkflow(c, blockingWorkflow, WithWorkflowName("dup-start-blocking-workflow"))
		require.NoError(t, Launch(c), "failed to launch executor %s", executorID)
		t.Cleanup(func() { Shutdown(c, 30*time.Second) })
		return c
	}

	ctxA := newExecutor(executorA)
	ctxB := newExecutor(executorB)

	sysDB := ctxA.(*dbosContext).systemDB.(*sysdb.SysDB)
	wfID := uuid.NewString()
	readExecutorID := func() string {
		query := sysDB.Dialect().RewriteQuery(fmt.Sprintf(
			`SELECT executor_id FROM %sworkflow_status WHERE workflow_uuid = $1`,
			sysDB.Dialect().SchemaPrefix(sysDB.Schema())))
		var executorID *string
		require.NoError(t, sysDB.Pool().QueryRow(context.Background(), query, wfID).Scan(&executorID))
		if executorID == nil {
			return ""
		}
		return *executorID
	}

	handleA, err := RunWorkflow(ctxA, blockingWorkflow, "", WithWorkflowID(wfID))
	require.NoError(t, err, "failed to start workflow on executor A")
	inStep.Wait()
	require.Equal(t, executorA, readExecutorID(), "precondition: A owns the workflow after starting it")

	// B's start conflicts and parks; it must leave executor_id alone.
	handleB, err := RunWorkflow(ctxB, blockingWorkflow, "", WithWorkflowID(wfID))
	require.NoError(t, err, "duplicate start on executor B should park, not fail")
	require.Equal(t, executorA, readExecutorID(), "a duplicate start must not re-stamp executor_id")

	// A's recovery (as a restarted A would run it) must still find the workflow.
	recovered, err := recoverPendingWorkflows(ctxA.(*dbosContext), []string{executorA})
	require.NoError(t, err, "failed to recover executor A's workflows")
	require.Len(t, recovered, 1, "recovery keyed on executor A must find the workflow")
	require.Equal(t, wfID, recovered[0].GetWorkflowID())

	// The recovered execution runs the step body again alongside the stale one.
	require.Eventually(t, func() bool { return execCount.Load() == 2 }, 10*time.Second, 50*time.Millisecond,
		"the recovered execution must reach the step body")

	close(release)
	for _, h := range []WorkflowHandle[string]{handleA, handleB} {
		res, err := h.GetResult()
		require.NoError(t, err)
		require.Equal(t, "done", res)
	}
	res, err := recovered[0].GetResult()
	require.NoError(t, err)
	require.Equal(t, "done", res)
}

var (
	maxRecoveryAttempts = 20
	recoveryCount       int64
)

func deadLetterQueueWorkflow(ctx Context, input string) (int, error) {
	recoveryCount++
	wfid, err := GetWorkflowID(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to get workflow ID: %v", err)
	}
	fmt.Printf("Dead letter queue workflow %s started, recovery count: %d\n", wfid, recoveryCount)
	return 0, nil
}

func infiniteDeadLetterQueueWorkflow(ctx Context, input string) (int, error) {
	return 0, nil
}

func poisonedDLQWorkflow(ctx Context, input string) (int, error) {
	return 0, nil
}

func TestWorkflowDeadLetterQueue(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, deadLetterQueueWorkflow, WithMaxRecoveryAttempts(maxRecoveryAttempts))
	RegisterWorkflow(dbosCtx, infiniteDeadLetterQueueWorkflow, WithMaxRecoveryAttempts(-1)) // A negative value means infinite retries
	RegisterWorkflow(dbosCtx, poisonedDLQWorkflow, WithMaxRecoveryAttempts(1))
	dbosCtx.Launch()

	t.Run("DeadLetterQueueBehavior", func(t *testing.T) {
		recoveryCount = 0

		wfID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, deadLetterQueueWorkflow, "test", WithWorkflowID(wfID))
		require.NoError(t, err, "failed to start dead letter queue workflow")
		result1, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from initial run")
		require.Equal(t, int64(1), recoveryCount, "expected recovery count 1 after initial run")

		// Recover the workflow the maximum number of times; each time let it complete then flip to PENDING
		setWorkflowStatusPending(t, dbosCtx, wfID)
		for i := range maxRecoveryAttempts {
			recoveredHandles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
			require.NoError(t, err, "failed to recover pending workflows on attempt %d", i+1)
			require.Len(t, recoveredHandles, 1, "expected 1 recovered handle on attempt %d", i+1)
			require.Equal(t, wfID, recoveredHandles[0].GetWorkflowID(), "expected recovered handle to have the same ID as the original workflow")
			_, err = recoveredHandles[0].GetResult()
			require.NoError(t, err, "failed to get result from recovered handle on attempt %d", i+1)
			expectedCount := int64(i + 2) // +1 for initial execution, +1 for each recovery
			require.Equal(t, expectedCount, recoveryCount, "expected recovery count to be %d, got %d", expectedCount, recoveryCount)
			status, err := recoveredHandles[0].GetStatus()
			require.NoError(t, err, "failed to get status from recovered handle")
			require.Equal(t, int(expectedCount), status.Attempts, "expected number of attempts to be %d, got %d", expectedCount, status.Attempts)
			setWorkflowStatusPending(t, dbosCtx, wfID)
		}

		// Verify an additional attempt dead-letters the workflow.
		// Recovery re-enqueues, so the DLQ transition happens when the queue dequeues the workflow.
		_, err = recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "recovery should not fail on a dead-lettered workflow")

		// Verify workflow status eventually becomes MAX_RECOVERY_ATTEMPTS_EXCEEDED
		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			return err == nil && status.Status == WorkflowStatusMaxRecoveryAttemptsExceeded
		}, 10*time.Second, 100*time.Millisecond, "expected workflow to be dead-lettered")

		// Verify that getResult returns the DLQ error. Need a new handle
		retrievedHandle, err := RetrieveWorkflow[int](dbosCtx, wfID)
		require.NoError(t, err, "failed to retrieve workflow")
		_, err = retrievedHandle.GetResult()
		require.Error(t, err, "expected dead letter queue error but got none")
		expectedDLQMsg := fmt.Sprintf("Workflow %s has been moved to the dead-letter queue after exceeding the maximum of %d retries", wfID, maxRecoveryAttempts)
		require.Contains(t, err.Error(), expectedDLQMsg, "expected error to mention dead-letter queue, got: %v", err)

		// A direct call does not re-run the body: it awaits the row and surfaces its terminal status
		dlqHandle, err := RunWorkflow(dbosCtx, deadLetterQueueWorkflow, "test", WithWorkflowID(wfID))
		require.NoError(t, err, "starting a dead-lettered workflow must return a handle to it")
		_, err = dlqHandle.GetResult()
		require.Error(t, err, "expected dead letter queue error when restarting workflow with same ID but got none")
		require.True(t, errors.Is(err, ErrDeadLetterQueue), "expected error to be ErrorCodeDeadLetterQueue, got %T", err)

		// Now resume the workflow -- this clears the DLQ status
		resumedHandle, err := ResumeWorkflow[int](dbosCtx, wfID)
		require.NoError(t, err, "failed to resume workflow")

		result2, err := resumedHandle.GetResult()
		require.NoError(t, err, "failed to get result from resumed handle")
		require.Equal(t, result1, result2)
		setWorkflowStatusPending(t, dbosCtx, wfID)

		// Recover pending workflows again - should work without error
		handles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.Len(t, handles, 1, "expected 1 recovered handle after resume")
		require.Equal(t, resumedHandle.GetWorkflowID(), handles[0].GetWorkflowID(), "expected recovered handle to have the same ID as the resumed handle")
		require.NoError(t, err, "failed to recover pending workflows after resume")

		result3, err := handles[0].GetResult()
		require.NoError(t, err, "failed to get result from resumed handle")

		require.Equal(t, result1, int(result3.(float64)))

		// Verify workflow status is SUCCESS
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get final workflow status")
		require.Equal(t, WorkflowStatusSuccess, status.Status)

		// Verify that retries of a completed workflow do not raise the DLQ exception
		for i := 0; i < maxRecoveryAttempts*2; i++ {
			_, err = RunWorkflow(dbosCtx, deadLetterQueueWorkflow, "test", WithWorkflowID(wfID))
			require.NoError(t, err, "unexpected error when retrying completed workflow")
		}
	})

	t.Run("InfiniteRetriesWorkflow", func(t *testing.T) {
		// Verify that a workflow with MaxRetries=-1 (infinite retries) can be recovered many times without hitting DLQ
		wfID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, infiniteDeadLetterQueueWorkflow, "test", WithWorkflowID(wfID))
		require.NoError(t, err, "failed to start infinite dead letter queue workflow")
		result1, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from initial run")
		require.Equal(t, 0, result1)

		// Recover the workflow many times; each time let it complete then flip to PENDING (should never hit DLQ)
		const infiniteRetryIterations = 10
		for i := range infiniteRetryIterations {
			setWorkflowStatusPending(t, dbosCtx, wfID)
			recoveredHandles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
			require.NoError(t, err, "failed to recover pending workflows on attempt %d", i+1)
			require.Len(t, recoveredHandles, 1, "expected 1 recovered handle on attempt %d", i+1)
			resultAny, err := recoveredHandles[0].GetResult()
			require.NoError(t, err, "failed to get result from recovered handle on attempt %d", i+1)
			jsonBytes, err := json.Marshal(resultAny)
			require.NoError(t, err, "failed to marshal result to JSON")
			var result int
			err = json.Unmarshal(jsonBytes, &result)
			require.NoError(t, err, "failed to decode result to int")
			require.Equal(t, 0, result, "expected result 0 on attempt %d", i+1)
		}
	})

	t.Run("DeadLetterDoesNotAbortRecovery", func(t *testing.T) {
		// One poisoned (max attempts already reached) and one healthy pending workflow:
		// recovery re-enqueues both; the poisoned one is dead-lettered at dequeue
		// while the healthy one still recovers to completion.
		poisonedID := uuid.NewString()
		poisonedHandle, err := RunWorkflow(dbosCtx, poisonedDLQWorkflow, "test", WithWorkflowID(poisonedID))
		require.NoError(t, err, "failed to start poisoned workflow")
		_, err = poisonedHandle.GetResult()
		require.NoError(t, err, "failed to get result from poisoned workflow initial run")

		// Exhaust the single allowed recovery attempt
		setWorkflowStatusPending(t, dbosCtx, poisonedID)
		primed, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "failed priming recovery of poisoned workflow")
		require.Len(t, primed, 1)
		_, err = primed[0].GetResult()
		require.NoError(t, err, "failed to get result from primed recovery")

		healthyID := uuid.NewString()
		healthyHandle, err := RunWorkflow(dbosCtx, infiniteDeadLetterQueueWorkflow, "test", WithWorkflowID(healthyID))
		require.NoError(t, err, "failed to start healthy workflow")
		_, err = healthyHandle.GetResult()
		require.NoError(t, err, "failed to get result from healthy workflow initial run")

		setWorkflowStatusPending(t, dbosCtx, poisonedID)
		setWorkflowStatusPending(t, dbosCtx, healthyID)

		handles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "dead-lettered workflow must not abort recovery")
		require.Len(t, handles, 2, "expected both pending workflows to be re-enqueued")
		var healthyRecovered WorkflowHandle[any]
		for _, h := range handles {
			if h.GetWorkflowID() == healthyID {
				healthyRecovered = h
			}
		}
		require.NotNil(t, healthyRecovered, "expected a handle for the healthy workflow")
		_, err = healthyRecovered.GetResult()
		require.NoError(t, err, "failed to get result from recovered healthy workflow")

		require.Eventually(t, func() bool {
			status, err := poisonedHandle.GetStatus()
			return err == nil && status.Status == WorkflowStatusMaxRecoveryAttemptsExceeded
		}, 10*time.Second, 100*time.Millisecond, "expected poisoned workflow to be dead-lettered")
	})
}

func TestCancelWorkflows(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Workflows for the CancelWorkflowsWithChildren subtest, registered before
	// Launch; the subtest itself runs after Launch (see below).
	var (
		parentWorkflowID     = uuid.NewString()
		childWorkflowID      = uuid.NewString()
		grandChildWorkflowID = uuid.NewString()

		IDs = []string{parentWorkflowID, childWorkflowID, grandChildWorkflowID}

		mainEvents     = make(map[string]*Event)
		workflowEvents = make(map[string]*Event)
	)

	for i := range IDs {
		mainEvents[IDs[i]] = NewEvent()
		workflowEvents[IDs[i]] = NewEvent()
	}

	grandChildWorkflow := func(ctx Context, _ string) (string, error) {
		workflowID, err := GetWorkflowID(ctx)
		require.NoError(t, err, "failed to get workflow ID")

		require.Equal(t, grandChildWorkflowID, workflowID)

		mainEvents[workflowID].Set()
		workflowEvents[workflowID].Wait()
		return simpleStep(ctx)
	}
	RegisterWorkflow(dbosCtx, grandChildWorkflow)

	childWorkflow := func(ctx Context, _ string) (string, error) {
		workflowID, err := GetWorkflowID(ctx)
		require.NoError(t, err, "failed to get workflow ID")

		require.Equal(t, childWorkflowID, workflowID)

		RunWorkflow(ctx, grandChildWorkflow, "test-grand-child-in", WithWorkflowID(grandChildWorkflowID))

		mainEvents[workflowID].Set()
		workflowEvents[workflowID].Wait()

		return simpleStep(ctx)
	}
	RegisterWorkflow(dbosCtx, childWorkflow)

	parentWorkflow := func(ctx Context, _ string) (string, error) {
		workflowID, err := GetWorkflowID(ctx)
		require.NoError(t, err, "failed to get workflow ID")

		require.Equal(t, parentWorkflowID, workflowID)

		RunWorkflow(ctx, childWorkflow, "test-child-input", WithWorkflowID(childWorkflowID))

		mainEvents[workflowID].Set()
		workflowEvents[workflowID].Wait()

		return simpleStep(ctx)
	}
	RegisterWorkflow(dbosCtx, parentWorkflow)

	cancelWorkflowsWithChildren := func(t *testing.T) {
		sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)

		_, err := RunWorkflow(dbosCtx, parentWorkflow, "test-input", WithWorkflowID(parentWorkflowID))
		require.NoError(t, err, "failed to start parent workflow")

		// wait until whole tree is running and blocked
		for id := range mainEvents {
			mainEvents[id].Wait()
		}

		workflowStatuses, err := sysDB.GetWorkflowChildren(dbosCtx, sysdb.GetWorkflowChildrenDBInput{WorkflowID: parentWorkflowID})
		require.NoError(t, err, "failed to get workflow children")
		require.Equal(t, len(workflowStatuses), 2, "expected %d children got %d", 2, len(workflowStatuses))

		require.Equal(t, IDs[1:], []string{workflowStatuses[0].ID, workflowStatuses[1].ID}, "children mismatch")

		// cancel workflow without cancelling the child workflows
		require.NoError(t, CancelWorkflow(dbosCtx, parentWorkflowID), "failed to cancel workflow") // first cancel without children
		allStatuses, err := dbosCtx.ListWorkflows(dbosCtx,
			WithFilterWorkflowIDs(IDs...),
			WithFilterLoadInput(false),
			WithFilterLoadOutput(false),
		)
		require.NoError(t, err, "failed to list workflow statuses")
		require.Len(t, allStatuses, 3, "expected 3 workflow statuses")

		statusByID := make(map[string]WorkflowStatusType, len(allStatuses))
		for _, s := range allStatuses {
			statusByID[s.ID] = s.Status
		}

		assert.Equal(t, WorkflowStatusCancelled, statusByID[parentWorkflowID], "parent should be CANCELLED")
		assert.Equal(t, WorkflowStatusPending, statusByID[childWorkflowID], "child should be PENDING")
		assert.Equal(t, WorkflowStatusPending, statusByID[grandChildWorkflowID], "grandchild should be PENDING")

		// now cancel workflow with children
		require.NoError(t, CancelWorkflow(dbosCtx, parentWorkflowID, WithCancelChildren()), "failed to cancel workflow") // first cancel without children
		allStatuses, err = dbosCtx.ListWorkflows(dbosCtx,
			WithFilterWorkflowIDs(IDs...),
			WithFilterLoadInput(false),
			WithFilterLoadOutput(false),
		)
		require.NoError(t, err, "failed to list workflow statuses")
		require.Len(t, allStatuses, 3, "expected 3 workflow statuses")

		statusByID = make(map[string]WorkflowStatusType, len(allStatuses))
		for _, s := range allStatuses {
			statusByID[s.ID] = s.Status
		}

		assert.Equal(t, WorkflowStatusCancelled, statusByID[parentWorkflowID], "parent should be CANCELLED")
		assert.Equal(t, WorkflowStatusCancelled, statusByID[childWorkflowID], "child should be CANCELLED")
		assert.Equal(t, WorkflowStatusCancelled, statusByID[grandChildWorkflowID], "grandchild should be CANCELLED")

		// release the workflows
		for _, event := range workflowEvents {
			event.Set()
		}
		assert.Equal(t, queueEntriesAreCleanedUp(dbosCtx), true)
	}

	blockEvent := NewEvent()
	blockingWorkflow := func(ctx Context, input string) (string, error) {
		blockEvent.Wait()
		return input, nil
	}
	RegisterWorkflow(dbosCtx, blockingWorkflow)

	var noDeadlineCancelAttempts atomic.Int64
	noDeadlineCancelStarted := NewEvent()
	noDeadlineCancelWorkflow := func(ctx Context, _ string) (string, error) {
		if noDeadlineCancelAttempts.Add(1) == 1 {
			noDeadlineCancelStarted.Set()
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "completed", nil
	}
	RegisterWorkflow(dbosCtx, noDeadlineCancelWorkflow)

	var finalStepCancelAttempts atomic.Int64
	finalStepCancelStarted := NewEvent()
	finalStepCancelRelease := make(chan struct{})
	finalStepCancelWorkflow := func(ctx Context, _ string) (string, error) {
		return RunAsStep(ctx, func(context.Context) (string, error) {
			if finalStepCancelAttempts.Add(1) == 1 {
				finalStepCancelStarted.Set()
				<-finalStepCancelRelease
			}
			return "completed", nil
		}, WithStepName("final"))
	}
	RegisterWorkflow(dbosCtx, finalStepCancelWorkflow)

	// Ignores its cancellation entirely and returns a successful result.
	var swallowCancelAttempts atomic.Int64
	swallowCancelStarted := NewEvent()
	swallowCancelRelease := make(chan struct{})
	swallowCancelWorkflow := func(ctx Context, _ string) (string, error) {
		if swallowCancelAttempts.Add(1) == 1 {
			swallowCancelStarted.Set()
			<-swallowCancelRelease
		}
		return "swallowed", nil
	}
	RegisterWorkflow(dbosCtx, swallowCancelWorkflow)

	// Installed before Launch so no goroutine reads sysDB.Pool() during the swap;
	// its hook is set by CancelWorkflowsRefusesChildStartDuringCancel only.
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
	childListPool := &childListHookPool{Pool: sysDB.Pool()}
	sysDB.SetPool(childListPool)

	err := Launch(dbosCtx)
	require.NoError(t, err, "failed to launch DBOS instance")

	t.Run("CancelWorkflowsWithChildren", cancelWorkflowsWithChildren)

	statusesOf := func(t *testing.T, ids ...string) map[string]WorkflowStatusType {
		t.Helper()
		statuses, err := sysDB.ListWorkflows(context.Background(), sysdb.ListWorkflowsDBInput{WorkflowIDs: ids})
		require.NoError(t, err, "failed to list workflows")
		byID := make(map[string]WorkflowStatusType, len(statuses))
		for _, s := range statuses {
			byID[s.ID] = s.Status
		}
		return byID
	}

	t.Run("CancelWorkflowsRefusesChildStartDuringCancel", func(t *testing.T) {
		// A child that starts while its parent is cancelled with its children must not
		// stay pending: once the cancel lists the children, the start fails its owner check.
		parentID, childID := uuid.NewString(), uuid.NewString()
		parentXID := insertOwnedWorkflow(t, sysDB, parentID)

		hookRan := false
		var startErr error
		hook := func() {
			hookRan = true
			startErr = startChildWorkflow(sysDB, parentID, parentXID, childID)
		}
		childListPool.hook.Store(&hook)
		defer childListPool.hook.Store(nil)

		require.NoError(t, CancelWorkflow(dbosCtx, parentID, WithCancelChildren()))
		require.True(t, hookRan, "the cancel did not list the children")
		require.ErrorIs(t, startErr, ErrConflictingWorkflowID, "the child start during the cancel must fail the parent's owner check")
		require.Equal(t, map[string]WorkflowStatusType{parentID: WorkflowStatusCancelled}, statusesOf(t, parentID, childID))
	})

	t.Run("CancelWorkflowsWithChildrenInTransaction", func(t *testing.T) {
		// A cancel inside a workflow runs in the workflow's transaction and sees its writes.
		ctx := context.Background()
		parentID, childID := uuid.NewString(), uuid.NewString()
		tx, err := sysDB.Pool().BeginTx(ctx, sysdb.TxOptions{IsoLevel: sysdb.IsoLevelReadCommitted})
		require.NoError(t, err)
		defer tx.Rollback(ctx)
		require.NoError(t, insertPendingWorkflow(sysDB, tx, parentID, ""))
		require.NoError(t, insertPendingWorkflow(sysDB, tx, childID, parentID))

		found, err := sysDB.CancelWorkflows(ctx, sysdb.CancelWorkflowsDBInput{CancelChildren: true, WorkflowIDs: []string{parentID}, Tx: tx})
		require.NoError(t, err)
		require.Equal(t, []string{parentID}, found, "the cancel returns the given IDs that exist")
		require.NoError(t, tx.Commit(ctx))
		require.Equal(t, map[string]WorkflowStatusType{parentID: WorkflowStatusCancelled, childID: WorkflowStatusCancelled}, statusesOf(t, parentID, childID))
	})

	startBlockedWorkflows := func(t *testing.T, n int, prefix string) []string {
		t.Helper()
		ids := make([]string, n)
		for i := range ids {
			h, err := RunWorkflow(dbosCtx, blockingWorkflow, fmt.Sprintf("%s-%d", prefix, i))
			require.NoError(t, err, "failed to start workflow %d", i)
			ids[i] = h.GetWorkflowID()
		}
		return ids
	}

	t.Run("CancelWorkflowsBatch", func(t *testing.T) {
		blockEvent.Clear()
		defer blockEvent.Set()
		ids := startBlockedWorkflows(t, 3, "cancel-batch")

		require.NoError(t, CancelWorkflows(dbosCtx, ids), "failed to cancel workflows batch")

		for _, id := range ids {
			handle, err := RetrieveWorkflow[string](dbosCtx, id)
			require.NoError(t, err, "failed to retrieve workflow %s", id)
			status, err := handle.GetStatus()
			require.NoError(t, err, "failed to get status for workflow %s", id)
			assert.Equal(t, WorkflowStatusCancelled, status.Status, "workflow %s should be CANCELLED", id)
		}
	})

	t.Run("CancelWorkflowsSkipsMissingIDs", func(t *testing.T) {
		blockEvent.Clear()
		defer blockEvent.Set()
		ids := startBlockedWorkflows(t, 1, "cancel-mixed")

		missingID := "missing-" + uuid.NewString()
		require.NoError(t, CancelWorkflows(dbosCtx, []string{missingID, ids[0]}),
			"CancelWorkflows should not error on missing IDs")

		handle, err := RetrieveWorkflow[string](dbosCtx, ids[0])
		require.NoError(t, err, "failed to retrieve workflow")
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get status")
		assert.Equal(t, WorkflowStatusCancelled, status.Status)
	})

	t.Run("CancelWorkflowsLeavesTerminalUntouched", func(t *testing.T) {
		blockEvent.Set()
		h, err := RunWorkflow(dbosCtx, blockingWorkflow, "cancel-terminal")
		require.NoError(t, err, "failed to start workflow")
		_, err = h.GetResult()
		require.NoError(t, err, "workflow should complete successfully")

		require.NoError(t, CancelWorkflows(dbosCtx, []string{h.GetWorkflowID()}),
			"CancelWorkflows should succeed on already-completed workflow")

		status, err := h.GetStatus()
		require.NoError(t, err, "failed to get status")
		assert.Equal(t, WorkflowStatusSuccess, status.Status, "completed workflow should remain SUCCESS")
	})

	t.Run("CancelWorkflowsEmpty", func(t *testing.T) {
		require.NoError(t, CancelWorkflows(dbosCtx, nil),
			"CancelWorkflows with nil slice should be a no-op")
		require.NoError(t, CancelWorkflows(dbosCtx, []string{}),
			"CancelWorkflows with empty slice should be a no-op")
	})

	t.Run("CancelWorkflowsNilContext", func(t *testing.T) {
		require.Error(t, CancelWorkflows(nil, []string{"id"}),
			"CancelWorkflows should error on nil context")
	})

	t.Run("CancelledDuringFinalStepDoesNotComplete", func(t *testing.T) {
		// A workflow API-cancelled while finishing its last work must end as
		// CANCELLED, not complete: the refused outcome write sends the run to await
		// the recorded outcome, which is the cancellation, so its own handle reports
		// the workflow's cancellation and the workflow stays resumable (same
		// semantics as the Python/TS/Java SDKs).
		handle, err := RunWorkflow(dbosCtx, finalStepCancelWorkflow, "")
		require.NoError(t, err, "failed to start workflow")
		wfID := handle.GetWorkflowID()
		finalStepCancelStarted.Wait()

		sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		require.NoError(t, CancelWorkflow(dbosCtx, wfID), "failed to cancel workflow")
		owner, err := sysDB.GetWorkflowOwner(context.Background(), wfID)
		require.NoError(t, err)
		require.Nil(t, owner, "cancelling releases ownership")
		close(finalStepCancelRelease)

		_, err = handle.GetResult()
		require.Error(t, err, "a cancelled workflow must not complete")
		require.True(t, errors.Is(err, ErrWorkflowCancelled), "expected ErrorCodeWorkflowCancelled error, got: %v", err)

		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		require.Equal(t, WorkflowStatusCancelled, status.Status, "the durable status must remain CANCELLED")
		require.Nil(t, status.Output, "the refused outcome must not record an output")
		steps, err := GetWorkflowSteps(dbosCtx, wfID)
		require.NoError(t, err)
		require.Empty(t, steps, "the step that finished after the cancel must not be checkpointed")

		resumedHandle, err := ResumeWorkflow[string](dbosCtx, wfID)
		require.NoError(t, err, "failed to resume workflow")
		result, err := resumedHandle.GetResult()
		require.NoError(t, err, "resumed workflow should complete successfully")
		require.Equal(t, "completed", result)
		require.EqualValues(t, 2, finalStepCancelAttempts.Load(), "the resume re-runs the step")
		steps, err = GetWorkflowSteps(dbosCtx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
	})

	t.Run("CancelWithoutDeadlineIsResumable", func(t *testing.T) {
		// A workflow interrupted by plain context cancellation (no deadline, so no
		// AfterFunc cancels it in the DB) must be marked CANCELLED, not ERROR, so
		// it can be resumed.
		cancelCtx, cancelFunc := WithCancel(dbosCtx)
		defer cancelFunc()
		handle, err := RunWorkflow(cancelCtx, noDeadlineCancelWorkflow, "")
		require.NoError(t, err, "failed to start workflow")

		noDeadlineCancelStarted.Wait()
		cancelFunc()

		_, err = handle.GetResult()
		require.Error(t, err, "expected error from cancelled workflow")
		require.True(t, errors.Is(err, context.Canceled), "expected context.Canceled, got: %v", err)

		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		require.Equal(t, WorkflowStatusCancelled, status.Status, "expected workflow status to be WorkflowStatusCancelled")

		resumedHandle, err := ResumeWorkflow[string](dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to resume workflow")
		result, err := resumedHandle.GetResult()
		require.NoError(t, err, "resumed workflow should complete successfully")
		require.Equal(t, "completed", result)
		require.EqualValues(t, 2, noDeadlineCancelAttempts.Load(), "expected the workflow to re-execute on resume")
	})

	t.Run("SwallowedCancellationIsNotSuccess", func(t *testing.T) {
		// A workflow that ignores its cancellation and returns (result, nil) must
		// not report success on the in-process handle: the run lost outcome
		// ownership, so GetResult reports the cancellation.
		cancelCtx, cancelFunc := WithCancel(dbosCtx)
		defer cancelFunc()
		handle, err := RunWorkflow(cancelCtx, swallowCancelWorkflow, "")
		require.NoError(t, err, "failed to start workflow")

		swallowCancelStarted.Wait()
		cancelFunc()

		// Wait for the durable cancel before releasing the workflow, so its
		// normal return deterministically lands after the cancellation.
		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			require.NoError(t, err, "failed to get workflow status")
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 10*time.Millisecond, "workflow did not reach cancelled status in time")
		close(swallowCancelRelease)

		result, err := handle.GetResult()
		require.Error(t, err, "a cancelled workflow must not report success")
		require.True(t, errors.Is(err, context.Canceled), "expected context.Canceled, got: %v", err)
		require.Equal(t, "", result, "no output may be reported for a cancelled workflow")

		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		require.Equal(t, WorkflowStatusCancelled, status.Status)
		require.Nil(t, status.Output, "the swallowed result must not be recorded")

		// Plain cancel remains resumable; re-execution completes normally.
		resumedHandle, err := ResumeWorkflow[string](dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to resume workflow")
		result, err = resumedHandle.GetResult()
		require.NoError(t, err, "resumed workflow should complete successfully")
		require.Equal(t, "swallowed", result)
		require.EqualValues(t, 2, swallowCancelAttempts.Load(), "expected the workflow to re-execute on resume")
	})
}

// A run may record its outcome only while its workflow_status row is still
// PENDING: that row is what says "this run is what the workflow is doing". Every
// other status means the run lost ownership (a concurrent resume re-enqueued it,
// a recovery raced it, it was cancelled or dead-lettered) and the recorded
// outcome, not the one the run computed, is the workflow's outcome.
func TestWorkflowOutcomeIsOwnedByThePendingRow(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Each run blocks until the subtest has rewritten its row, then returns a
	// result the subtest can tell apart from anything recorded out-of-band.
	type runControl struct {
		started *Event
		release chan struct{}
	}
	var controls sync.Map
	blockedWorkflow := func(ctx Context, id string) (string, error) {
		v, ok := controls.Load(id)
		if !ok {
			return "", fmt.Errorf("no control registered for workflow %s", id)
		}
		ctrl := v.(*runControl)
		ctrl.started.Set()
		<-ctrl.release
		return "own-result", nil
	}
	RegisterWorkflow(dbosCtx, blockedWorkflow)

	// Stands in for a run that observes its own cancellation mid-flight: the
	// cancellation is returned only after the subtest has rewritten the row.
	selfCancellingWorkflow := func(ctx Context, id string) (string, error) {
		v, ok := controls.Load(id)
		if !ok {
			return "", fmt.Errorf("no control registered for workflow %s", id)
		}
		ctrl := v.(*runControl)
		ctrl.started.Set()
		<-ctrl.release
		return "", models.NewWorkflowCancelledError(id, nil)
	}
	RegisterWorkflow(dbosCtx, selfCancellingWorkflow)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	sysDB, ok := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
	require.True(t, ok, "expected systemDB to be *sysdb.SysDB")
	schemaPrefix := sysDB.Dialect().SchemaPrefix(sysDB.Schema())

	// startBlockedRun starts a run of the given workflow and returns once it is
	// blocked inside the workflow function, with its row PENDING.
	startBlockedRun := func(t *testing.T, workflow func(Context, string) (string, error)) (WorkflowHandle[string], *runControl) {
		t.Helper()
		id := "outcome-ownership-" + uuid.NewString()
		ctrl := &runControl{started: NewEvent(), release: make(chan struct{})}
		controls.Store(id, ctrl)
		handle, err := RunWorkflow(dbosCtx, workflow, id, WithWorkflowID(id))
		require.NoError(t, err, "failed to start workflow")
		ctrl.started.Wait()
		return handle, ctrl
	}

	// encodeOutput mirrors the default (non-portable) workflow serializer.
	encodeOutput := func(t *testing.T, value string) *string {
		t.Helper()
		jsonBytes, err := json.Marshal(value)
		require.NoError(t, err, "failed to encode output")
		encoded := base64.StdEncoding.EncodeToString(jsonBytes)
		return &encoded
	}

	// rewriteRow takes the row away from the blocked run, standing in for the
	// concurrent resume/recovery/cancel that would do it in production.
	rewriteRow := func(t *testing.T, workflowID string, status WorkflowStatusType, output *string, errStr string) {
		t.Helper()
		// The outcome first: a parked run polling between the two writes must not see a
		// terminal status whose outcome is not there yet.
		q := sysDB.RenderSQL(`INSERT INTO %sworkflow_output (workflow_uuid, output, error) VALUES ($1, $2, $3)
			ON CONFLICT (workflow_uuid) DO UPDATE SET output = EXCLUDED.output, error = EXCLUDED.error`, schemaPrefix)
		_, err := sysDB.Pool().Exec(context.Background(), q, workflowID, output, errStr)
		require.NoError(t, err, "failed to rewrite workflow outcome")
		q = sysDB.RenderSQL(`UPDATE %sworkflow_status SET status = $1 WHERE workflow_uuid = $2`, schemaPrefix)
		_, err = sysDB.Pool().Exec(context.Background(), q, status, workflowID)
		require.NoError(t, err, "failed to rewrite workflow row")
	}

	t.Run("RecordedSuccessSupersedesTheRunResult", func(t *testing.T) {
		handle, ctrl := startBlockedRun(t, blockedWorkflow)
		rewriteRow(t, handle.GetWorkflowID(), WorkflowStatusSuccess, encodeOutput(t, "recorded-elsewhere"), "")
		close(ctrl.release)

		result, err := handle.GetResult()
		require.NoError(t, err, "the recorded success must be adopted")
		require.Equal(t, "recorded-elsewhere", result, "the run must report the recorded output, not its own")

		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		require.Equal(t, WorkflowStatusSuccess, status.Status)
		require.Equal(t, `"recorded-elsewhere"`, status.Output, "the recorded output must not be overwritten")
	})

	t.Run("RecordedErrorSupersedesTheRunResult", func(t *testing.T) {
		handle, ctrl := startBlockedRun(t, blockedWorkflow)
		rewriteRow(t, handle.GetWorkflowID(), WorkflowStatusError, nil, "recorded failure")
		close(ctrl.release)

		result, err := handle.GetResult()
		require.Error(t, err, "the recorded error must be adopted")
		require.Contains(t, err.Error(), "recorded failure")
		require.Equal(t, "", result, "no output may be reported for a recorded failure")

		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		require.Equal(t, WorkflowStatusError, status.Status)
	})

	t.Run("NonTerminalRowParksTheRunUntilAnOutcomeIsRecorded", func(t *testing.T) {
		handle, ctrl := startBlockedRun(t, blockedWorkflow)
		// ENQUEUED with no queue name: nothing dequeues it, so the run stays parked
		// until this subtest records the outcome itself.
		rewriteRow(t, handle.GetWorkflowID(), WorkflowStatusEnqueued, nil, "")
		close(ctrl.release)

		type outcome struct {
			result string
			err    error
		}
		done := make(chan outcome, 1)
		go func() {
			result, err := handle.GetResult()
			done <- outcome{result: result, err: err}
		}()

		// The run leaves the active set immediately before it tries to record its
		// outcome. Waiting for that makes the check below assert that the run parked,
		// rather than merely that it had not gotten around to the write yet.
		require.Eventually(t, func() bool {
			return len(dbosCtx.(*dbosContext).activeExecutionsOf(handle.GetWorkflowID())) == 0
		}, 30*time.Second, 10*time.Millisecond, "the run never reached its outcome write")

		select {
		case got := <-done:
			t.Fatalf("the run must wait for the owning execution, got result %q (err: %v)", got.result, got.err)
		case <-time.After(2 * time.Second):
		}

		rewriteRow(t, handle.GetWorkflowID(), WorkflowStatusSuccess, encodeOutput(t, "recorded-by-owner"), "")

		select {
		case got := <-done:
			require.NoError(t, got.err, "the parked run must adopt the recorded outcome")
			require.Equal(t, "recorded-by-owner", got.result, "the run must report the recorded output, not its own")
		case <-time.After(30 * time.Second):
			t.Fatal("the parked run did not pick up the recorded outcome in time")
		}
	})

	t.Run("DeadLetteredRowFailsTheRun", func(t *testing.T) {
		handle, ctrl := startBlockedRun(t, blockedWorkflow)
		rewriteRow(t, handle.GetWorkflowID(), WorkflowStatusMaxRecoveryAttemptsExceeded, nil, "")
		// A workflow is dead-lettered by the attempt that pushes recovery_attempts
		// past maxRetries+1, so a dead-lettered row carries maxRetries+2 attempts.
		// The retry budget is recovered from the row the same way AwaitWorkflowResult
		// does it, by subtracting those two.
		const maxRetries = 3
		attemptsQuery := sysDB.RenderSQL(`UPDATE %sworkflow_status SET recovery_attempts = $1 WHERE workflow_uuid = $2`, schemaPrefix)
		_, err := sysDB.Pool().Exec(context.Background(), attemptsQuery, maxRetries+2, handle.GetWorkflowID())
		require.NoError(t, err, "failed to set recovery attempts")
		close(ctrl.release)

		result, err := handle.GetResult()
		require.Error(t, err, "a dead-lettered workflow must not report a completion")
		require.True(t, errors.Is(err, ErrDeadLetterQueue), "expected ErrorCodeDeadLetterQueue error, got: %v", err)
		require.Equal(t, "", result, "no output may be reported for a dead-lettered workflow")

		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr), "expected a *dbos.Error")
		require.Equal(t, maxRetries, dbosErr.MaxRetries, "the error must report the exhausted retry budget")

		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		require.Equal(t, WorkflowStatusMaxRecoveryAttemptsExceeded, status.Status)
		require.Nil(t, status.Output, "the refused outcome must not record an output")
	})

	t.Run("DeletedRowFailsTheRunWithNonExistentWorkflow", func(t *testing.T) {
		handle, ctrl := startBlockedRun(t, blockedWorkflow)
		q := sysDB.RenderSQL(`DELETE FROM %sworkflow_status WHERE workflow_uuid = $1`, schemaPrefix)
		_, err := sysDB.Pool().Exec(context.Background(), q, handle.GetWorkflowID())
		require.NoError(t, err, "failed to delete workflow row")
		close(ctrl.release)

		result, err := handle.GetResult()
		require.Error(t, err, "a run whose row vanished must not report a completion")
		require.True(t, errors.Is(err, ErrNonExistentWorkflow), "expected ErrorCodeNonExistentWorkflow error, got: %v", err)
		require.Equal(t, "", result, "no output may be reported for a deleted workflow")
	})

	t.Run("CancelledRunAdoptsARecordedOutcome", func(t *testing.T) {
		// A run that observes its own cancellation adopts the recorded outcome
		// rather than trusting its local view: here a concurrent "resume" already
		// rewrote the row to SUCCESS, so the handle reports that outcome instead
		// of a cancellation that is no longer the workflow's state.
		handle, ctrl := startBlockedRun(t, selfCancellingWorkflow)
		rewriteRow(t, handle.GetWorkflowID(), WorkflowStatusSuccess, encodeOutput(t, "recorded-after-cancel"), "")
		close(ctrl.release)

		result, err := handle.GetResult()
		require.NoError(t, err, "the run must adopt the recorded outcome, not report its cancellation")
		require.Equal(t, "recorded-after-cancel", result, "the run must report the recorded output, not its own")
	})

	t.Run("CancelledRunStillReportsCancellationForACancelledRow", func(t *testing.T) {
		handle, ctrl := startBlockedRun(t, selfCancellingWorkflow)
		rewriteRow(t, handle.GetWorkflowID(), WorkflowStatusCancelled, nil, "")
		close(ctrl.release)

		result, err := handle.GetResult()
		require.Error(t, err, "a genuinely cancelled workflow must still report its cancellation")
		require.True(t, errors.Is(err, ErrWorkflowCancelled), "expected cancellation error, got: %v", err)
		require.Equal(t, "", result, "no output may be reported for a cancelled workflow")

		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		require.Equal(t, WorkflowStatusCancelled, status.Status)
	})

	t.Run("StaleOwnerCannotWriteOutcome", func(t *testing.T) {
		// Only the ownership token changes: the row stays PENDING, so the run's
		// refused outcome write is attributable to the fence alone.
		handle, ctrl := startBlockedRun(t, blockedWorkflow)
		wfID := handle.GetWorkflowID()
		newOwner := setWorkflowOwner(t, sysDB, wfID)
		close(ctrl.release)

		type outcome struct {
			result string
			err    error
		}
		done := make(chan outcome, 1)
		go func() {
			result, err := handle.GetResult()
			done <- outcome{result: result, err: err}
		}()
		require.Eventually(t, func() bool {
			return len(dbosCtx.(*dbosContext).activeExecutionsOf(wfID)) == 0
		}, 30*time.Second, 10*time.Millisecond, "the run never reached its outcome write")
		select {
		case got := <-done:
			t.Fatalf("the stale run must park, got result %q (err: %v)", got.result, got.err)
		case <-time.After(2 * time.Second):
		}
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		require.Equal(t, WorkflowStatusPending, status.Status, "the refused outcome must not change the status")
		require.Nil(t, status.Output, "the refused outcome must not record an output")

		landed, err := sysDB.UpdateWorkflowOutcome(context.Background(), sysdb.UpdateWorkflowOutcomeDBInput{
			WorkflowID: wfID, Status: WorkflowStatusSuccess, Output: encodeOutput(t, "recorded-by-owner"), OwnerXID: newOwner,
		})
		require.NoError(t, err)
		require.True(t, landed, "the owner's outcome write must land")
		select {
		case got := <-done:
			require.NoError(t, got.err, "the parked run must adopt the recorded outcome")
			require.Equal(t, "recorded-by-owner", got.result)
		case <-time.After(30 * time.Second):
			t.Fatal("the parked run did not pick up the recorded outcome in time")
		}
		owner, err := sysDB.GetWorkflowOwner(context.Background(), wfID)
		require.NoError(t, err)
		require.Nil(t, owner, "the outcome write releases ownership")
	})
}

func TestResumeWorkflows(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	databaseURL := backendDatabaseURL(t)

	resumeBatchQueue, err := RegisterQueue(dbosCtx, "resume-batch-target-queue",
		WithQueueBasePollingInterval(50*time.Millisecond))
	require.NoError(t, err, "failed to register queue")

	blockEvent := NewEvent()
	blockingWorkflow := func(ctx Context, input string) (string, error) {
		blockEvent.Wait()
		return input, nil
	}
	RegisterWorkflow(dbosCtx, blockingWorkflow)

	// Two steps: the first blocks until released, so a resume can dispatch a
	// second execution while the first is still inside it.
	handoffStart := NewEvent()
	handoffRelease := NewEvent()
	var handoffBlockedRuns, handoffAfterRuns atomic.Int64
	handoffWorkflow := func(ctx Context, input string) (string, error) {
		blocked, err := RunAsStep(ctx, func(context.Context) (string, error) {
			handoffBlockedRuns.Add(1)
			handoffStart.Set()
			handoffRelease.Wait()
			return input, nil
		}, WithStepName("blocked"))
		if err != nil {
			return "", err
		}
		return RunAsStep(ctx, func(context.Context) (string, error) {
			handoffAfterRuns.Add(1)
			return blocked + "-after", nil
		}, WithStepName("after"))
	}
	RegisterWorkflow(dbosCtx, handoffWorkflow)
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)

	// Queues for the queue-keeping subtests: a busy queue, a busy partition, and a
	// partitioned queue whose workflows are cancelled before their delay ends.
	ownQueue, err := RegisterQueue(dbosCtx, "resume-own-queue",
		WithGlobalConcurrency(1), WithQueueBasePollingInterval(50*time.Millisecond))
	require.NoError(t, err, "failed to register queue")
	ownPartitionedQueue, err := RegisterQueue(dbosCtx, "resume-own-partitioned-queue",
		WithPartitionConcurrency(1), WithQueueBasePollingInterval(50*time.Millisecond))
	require.NoError(t, err, "failed to register queue")
	keepQueue, err := RegisterQueue(dbosCtx, "resume-keep-queue",
		WithPartitionConcurrency(2), WithQueueBasePollingInterval(50*time.Millisecond))
	require.NoError(t, err, "failed to register queue")
	otherQueue, err := RegisterQueue(dbosCtx, "resume-other-queue",
		WithQueueBasePollingInterval(50*time.Millisecond))
	require.NoError(t, err, "failed to register queue")

	stuckStarted := NewEvent()
	stuckRelease := NewEvent()
	stuckWorkflow := func(ctx Context, _ string) (string, error) {
		stuckStarted.Set()
		stuckRelease.Wait()
		return "stuck", nil
	}
	RegisterWorkflow(dbosCtx, stuckWorkflow)
	echoWorkflow := func(ctx Context, x int) (int, error) {
		return x, nil
	}
	RegisterWorkflow(dbosCtx, echoWorkflow)
	delayedChildParent := func(ctx Context, _ string) (string, error) {
		child, err := RunWorkflow(ctx, echoWorkflow, 0, WithQueue(keepQueue),
			WithQueuePartitionKey("p0"), WithPriority(3), WithDelay(time.Hour))
		if err != nil {
			return "", err
		}
		return child.GetWorkflowID(), nil
	}
	RegisterWorkflow(dbosCtx, delayedChildParent)

	err = Launch(dbosCtx)
	require.NoError(t, err, "failed to launch DBOS instance")

	queueColumns := func(t *testing.T, workflowID string) [3]any {
		t.Helper()
		workflows, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(workflowID))
		require.NoError(t, err)
		require.Len(t, workflows, 1)
		return [3]any{workflows[0].QueueName, workflows[0].QueuePartitionKey, workflows[0].Priority}
	}
	requireStatus := func(t *testing.T, workflowID string, status WorkflowStatusType) {
		t.Helper()
		workflows, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(workflowID))
		require.NoError(t, err)
		require.Len(t, workflows, 1)
		require.Equal(t, status, workflows[0].Status, workflowID)
	}
	// Delayed workflows on the partitioned queue, cancelled before they run.
	cancelledOnKeepQueue := func(t *testing.T, n int) []string {
		t.Helper()
		ids := make([]string, n)
		for i := range ids {
			h, err := RunWorkflow(dbosCtx, echoWorkflow, i, WithQueue(keepQueue),
				WithQueuePartitionKey("p0"), WithPriority(3), WithDelay(time.Hour))
			require.NoError(t, err)
			ids[i] = h.GetWorkflowID()
			requireStatus(t, ids[i], WorkflowStatusDelayed)
		}
		require.NoError(t, CancelWorkflows(dbosCtx, ids))
		for _, id := range ids {
			requireStatus(t, id, WorkflowStatusCancelled)
		}
		return ids
	}
	// startStuck runs stuckWorkflow and waits until it holds its queue's (or partition's) only slot.
	startStuck := func(t *testing.T, opts ...WorkflowOption) WorkflowHandle[string] {
		t.Helper()
		stuckStarted.Clear()
		stuckRelease.Clear()
		h, err := RunWorkflow(dbosCtx, stuckWorkflow, "", opts...)
		require.NoError(t, err)
		stuckStarted.Wait()
		requireStatus(t, h.GetWorkflowID(), WorkflowStatusPending)
		return h
	}

	cancelledIDs := func(t *testing.T, n int, prefix string) []string {
		t.Helper()
		ids := make([]string, n)
		for i := range ids {
			h, err := RunWorkflow(dbosCtx, blockingWorkflow, fmt.Sprintf("%s-%d", prefix, i))
			require.NoError(t, err, "failed to start workflow %d", i)
			ids[i] = h.GetWorkflowID()
			require.NoError(t, CancelWorkflow(dbosCtx, ids[i]), "failed to cancel workflow %d", i)
		}
		return ids
	}

	t.Run("ResumeWorkflowsBatchOnInternalQueue", func(t *testing.T) {
		blockEvent.Clear()
		ids := cancelledIDs(t, 3, "resume-batch")
		blockEvent.Set()

		handles, err := ResumeWorkflows[string](dbosCtx, ids)
		require.NoError(t, err, "failed to resume workflows batch")
		require.Len(t, handles, len(ids), "expected one handle per resumed workflow")

		expectedIDs := make(map[string]struct{}, len(ids))
		for _, id := range ids {
			expectedIDs[id] = struct{}{}
		}
		for _, h := range handles {
			_, ok := expectedIDs[h.GetWorkflowID()]
			require.True(t, ok, "unexpected workflow ID %s in resumed handles", h.GetWorkflowID())

			_, err := h.GetResult()
			require.NoError(t, err, "failed to get result for resumed workflow %s", h.GetWorkflowID())

			status, err := h.GetStatus()
			require.NoError(t, err, "failed to get status for resumed workflow %s", h.GetWorkflowID())
			assert.Equal(t, models.InternalQueueName, status.QueueName, "batch resume should default to the internal queue")
		}
	})

	t.Run("ResumeWorkflowsBatchToCustomQueue", func(t *testing.T) {
		blockEvent.Clear()
		ids := cancelledIDs(t, 3, "resume-batch-queue")
		blockEvent.Set()

		handles, err := ResumeWorkflows[string](dbosCtx, ids, WithResumeQueue(resumeBatchQueue.GetName()))
		require.NoError(t, err, "failed to resume workflows batch to custom queue")
		require.Len(t, handles, len(ids), "expected one handle per resumed workflow")

		expectedIDs := make(map[string]struct{}, len(ids))
		for _, id := range ids {
			expectedIDs[id] = struct{}{}
		}
		for _, h := range handles {
			_, ok := expectedIDs[h.GetWorkflowID()]
			require.True(t, ok, "unexpected workflow ID %s in resumed handles", h.GetWorkflowID())

			_, err := h.GetResult()
			require.NoError(t, err, "failed to get result for resumed workflow %s", h.GetWorkflowID())

			status, err := h.GetStatus()
			require.NoError(t, err, "failed to get status for resumed workflow %s", h.GetWorkflowID())
			assert.Equal(t, resumeBatchQueue.GetName(), status.QueueName, "batch-resumed workflow should be attributed to the custom queue")
		}
	})

	t.Run("ResumeWorkflowsSkipsMissingIDs", func(t *testing.T) {
		blockEvent.Clear()
		ids := cancelledIDs(t, 1, "resume-mixed")
		blockEvent.Set()

		missingID := "missing-" + uuid.NewString()
		handles, err := ResumeWorkflows[string](dbosCtx, []string{missingID, ids[0]})
		require.NoError(t, err, "ResumeWorkflows should not error on missing IDs")
		require.Len(t, handles, 1, "only the existing workflow should produce a handle")
		assert.Equal(t, ids[0], handles[0].GetWorkflowID())

		_, err = handles[0].GetResult()
		require.NoError(t, err, "failed to get result from resumed workflow")
	})

	t.Run("ResumeWorkflowSingularPreservesNonExistentError", func(t *testing.T) {
		missingID := "missing-" + uuid.NewString()
		_, err := ResumeWorkflow[string](dbosCtx, missingID)
		require.Error(t, err, "expected error resuming non-existent workflow")
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr, "expected *Error, got %T", err)
		assert.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code)
		assert.Equal(t, missingID, dbosErr.WorkflowID)
	})

	t.Run("ResumeWhileRunningHandsOff", func(t *testing.T) {
		// Resuming a running workflow hands it to a new execution, which runs
		// alongside the stale one and finishes; the stale one stops at its next
		// checkpoint and adopts the result.
		handle, err := RunWorkflow(dbosCtx, handoffWorkflow, "hello")
		require.NoError(t, err, "failed to start workflow")
		wfID := handle.GetWorkflowID()
		handoffStart.Wait()
		firstOwner, err := sysDB.GetWorkflowOwner(context.Background(), wfID)
		require.NoError(t, err)
		require.NotNil(t, firstOwner)

		resumedHandle, err := ResumeWorkflow[string](dbosCtx, wfID)
		require.NoError(t, err, "failed to resume workflow")

		// The dequeue claim installs a new owner, which starts without waiting
		// for the stale execution to let go.
		require.Eventually(t, func() bool {
			owner, err := sysDB.GetWorkflowOwner(context.Background(), wfID)
			return err == nil && owner != nil && *owner != *firstOwner && handoffBlockedRuns.Load() == 2
		}, 30*time.Second, 10*time.Millisecond, "the resumed dispatch never took the workflow over")

		handoffRelease.Set()

		result, err := handle.GetResult()
		require.NoError(t, err, "the stale run must adopt the new owner's outcome")
		require.Equal(t, "hello-after", result)
		resumedResult, err := resumedHandle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "hello-after", resumedResult)

		// The stale execution's step result was refused, and it never ran past it.
		require.EqualValues(t, 2, handoffBlockedRuns.Load())
		require.EqualValues(t, 1, handoffAfterRuns.Load())
		steps, err := GetWorkflowSteps(dbosCtx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 2)
	})

	t.Run("ResumeQueuedKeepsItsQueue", func(t *testing.T) {
		blocked := startStuck(t, WithQueue(ownQueue))
		defer stuckRelease.Set()
		regular1, err := RunWorkflow(dbosCtx, echoWorkflow, 1, WithQueue(ownQueue))
		require.NoError(t, err)
		regular2, err := RunWorkflow(dbosCtx, echoWorkflow, 2, WithQueue(ownQueue))
		require.NoError(t, err)
		requireStatus(t, regular1.GetWorkflowID(), WorkflowStatusEnqueued)
		requireStatus(t, regular2.GetWorkflowID(), WorkflowStatusEnqueued)

		// Resuming without a queue leaves the workflow waiting on its own queue.
		_, err = ResumeWorkflow[int](dbosCtx, regular1.GetWorkflowID())
		require.NoError(t, err)
		requireStatus(t, regular1.GetWorkflowID(), WorkflowStatusEnqueued)
		require.Equal(t, ownQueue.GetName(), queueColumns(t, regular1.GetWorkflowID())[0])

		// Resuming onto the internal queue starts it immediately, bypassing its queue.
		_, err = ResumeWorkflow[int](dbosCtx, regular1.GetWorkflowID(), WithResumeQueue(models.InternalQueueName))
		require.NoError(t, err)
		result, err := regular1.GetResult(WithHandleTimeout(30 * time.Second))
		require.NoError(t, err)
		require.Equal(t, 1, result)
		requireStatus(t, blocked.GetWorkflowID(), WorkflowStatusPending)

		// The blocked workflow completes, and so does the second regular workflow.
		stuckRelease.Set()
		_, err = blocked.GetResult()
		require.NoError(t, err)
		result, err = regular2.GetResult(WithHandleTimeout(30 * time.Second))
		require.NoError(t, err)
		require.Equal(t, 2, result)
	})

	t.Run("ResumeQueuedPartitionedMovesPartition", func(t *testing.T) {
		blocked := startStuck(t, WithQueue(ownPartitionedQueue), WithQueuePartitionKey("key"))
		defer stuckRelease.Set()
		regular1, err := RunWorkflow(dbosCtx, echoWorkflow, 1, WithQueue(ownPartitionedQueue), WithQueuePartitionKey("key"))
		require.NoError(t, err)
		regular2, err := RunWorkflow(dbosCtx, echoWorkflow, 2, WithQueue(ownPartitionedQueue), WithQueuePartitionKey("key"))
		require.NoError(t, err)
		requireStatus(t, regular1.GetWorkflowID(), WorkflowStatusEnqueued)
		requireStatus(t, regular2.GetWorkflowID(), WorkflowStatusEnqueued)

		// Resuming without a queue leaves the workflow waiting on its own queue.
		_, err = ResumeWorkflow[int](dbosCtx, regular1.GetWorkflowID())
		require.NoError(t, err)
		requireStatus(t, regular1.GetWorkflowID(), WorkflowStatusEnqueued)
		require.Equal(t, [3]any{ownPartitionedQueue.GetName(), "key", 0}, queueColumns(t, regular1.GetWorkflowID()))

		// Resuming onto the internal queue starts it immediately, bypassing its queue.
		_, err = ResumeWorkflow[int](dbosCtx, regular1.GetWorkflowID(), WithResumeQueue(models.InternalQueueName))
		require.NoError(t, err)
		result, err := regular1.GetResult(WithHandleTimeout(30 * time.Second))
		require.NoError(t, err)
		require.Equal(t, 1, result)

		// A new partition key alone moves it out of the busy partition, still on its queue.
		_, err = ResumeWorkflow[int](dbosCtx, regular2.GetWorkflowID(), WithResumeQueuePartitionKey("other"))
		require.NoError(t, err)
		require.Equal(t, [3]any{ownPartitionedQueue.GetName(), "other", 0}, queueColumns(t, regular2.GetWorkflowID()))
		result, err = regular2.GetResult(WithHandleTimeout(30 * time.Second))
		require.NoError(t, err)
		require.Equal(t, 2, result)
		requireStatus(t, blocked.GetWorkflowID(), WorkflowStatusPending)

		stuckRelease.Set()
		_, err = blocked.GetResult()
		require.NoError(t, err)
	})

	t.Run("ManagementKeepsQueue", func(t *testing.T) {
		client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: databaseURL})
		require.NoError(t, err)
		t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })

		// Cancelling children keeps their queue, partition key, and priority.
		parent, err := RunWorkflow(dbosCtx, delayedChildParent, "")
		require.NoError(t, err)
		childID, err := parent.GetResult()
		require.NoError(t, err)
		require.NoError(t, CancelWorkflow(dbosCtx, parent.GetWorkflowID(), WithCancelChildren()))
		requireStatus(t, childID, WorkflowStatusCancelled)
		require.Equal(t, [3]any{keepQueue.GetName(), "p0", 3}, queueColumns(t, childID))

		// A plain resume puts it back where it was.
		handle, err := ResumeWorkflow[int](dbosCtx, childID)
		require.NoError(t, err)
		require.Equal(t, [3]any{keepQueue.GetName(), "p0", 3}, queueColumns(t, childID))
		result, err := handle.GetResult(WithHandleTimeout(30 * time.Second))
		require.NoError(t, err)
		require.Equal(t, 0, result)

		// Each resume variant changes only the partition key. Columns are checked before
		// each result, so a regression fails instead of hanging on a stuck partition.
		each := func(ctx Client) func([]string, string) ([]WorkflowHandle[int], error) {
			return func(ids []string, key string) ([]WorkflowHandle[int], error) {
				handles := make([]WorkflowHandle[int], 0, len(ids))
				for _, id := range ids {
					h, err := ResumeWorkflow[int](ctx, id, WithResumeQueuePartitionKey(key))
					if err != nil {
						return nil, err
					}
					handles = append(handles, h)
				}
				return handles, nil
			}
		}
		bulk := func(ctx Client) func([]string, string) ([]WorkflowHandle[int], error) {
			return func(ids []string, key string) ([]WorkflowHandle[int], error) {
				return ResumeWorkflows[int](ctx, ids, WithResumeQueuePartitionKey(key))
			}
		}
		variants := []func([]string, string) ([]WorkflowHandle[int], error){
			each(client), bulk(client), each(dbosCtx), bulk(dbosCtx),
		}
		for n, resume := range variants {
			ids := cancelledOnKeepQueue(t, 2)
			key := fmt.Sprintf("k%d", n)
			handles, err := resume(ids, key)
			require.NoError(t, err)
			require.Len(t, handles, len(ids))
			for _, id := range ids {
				require.Equal(t, [3]any{keepQueue.GetName(), key, 3}, queueColumns(t, id), "variant %d", n)
			}
			for i, id := range ids {
				h, err := RetrieveWorkflow[int](dbosCtx, id)
				require.NoError(t, err)
				result, err := h.GetResult(WithHandleTimeout(30 * time.Second))
				require.NoError(t, err)
				require.Equal(t, i, result)
			}
		}

		// A queue name changes only the queue; naming its own partitioned queue keeps the key.
		for _, queue := range []Queue{keepQueue, otherQueue} {
			ids := cancelledOnKeepQueue(t, 1)
			handle, err := ResumeWorkflow[int](dbosCtx, ids[0], WithResumeQueue(queue.GetName()))
			require.NoError(t, err)
			require.Equal(t, [3]any{queue.GetName(), "p0", 3}, queueColumns(t, ids[0]))
			result, err := handle.GetResult(WithHandleTimeout(30 * time.Second))
			require.NoError(t, err)
			require.Equal(t, 0, result)
		}

		// Forks inherit queue, key, and priority; a key or a queue overrides only itself.
		forkCases := []struct {
			queueName, key string
			expected       [3]any
		}{
			{"", "", [3]any{keepQueue.GetName(), "p0", 3}},
			{"", "f", [3]any{keepQueue.GetName(), "f", 3}},
			{otherQueue.GetName(), "", [3]any{otherQueue.GetName(), "p0", 3}},
		}
		for _, c := range forkCases {
			forked, err := ForkWorkflow[int](dbosCtx, ForkWorkflowInput{
				OriginalWorkflowID: childID, QueueName: c.queueName, QueuePartitionKey: c.key,
			})
			require.NoError(t, err)
			require.Equal(t, c.expected, queueColumns(t, forked.GetWorkflowID()))
			result, err := forked.GetResult(WithHandleTimeout(30 * time.Second))
			require.NoError(t, err)
			require.Equal(t, 0, result)
		}

		// In one bulk call, each fork takes its own original's queue, key, and priority.
		direct, err := RunWorkflow(dbosCtx, echoWorkflow, 1)
		require.NoError(t, err)
		_, err = direct.GetResult()
		require.NoError(t, err)
		forkedOther, err := RunWorkflow(dbosCtx, echoWorkflow, 2, WithQueue(otherQueue), WithPriority(5))
		require.NoError(t, err)
		_, err = forkedOther.GetResult(WithHandleTimeout(30 * time.Second))
		require.NoError(t, err)
		originals := []string{childID, direct.GetWorkflowID(), forkedOther.GetWorkflowID()}
		forks, err := ForkWorkflows[int](dbosCtx, ForkWorkflowsInput{Workflows: []ForkWorkflowSpec{
			{OriginalWorkflowID: originals[0]}, {OriginalWorkflowID: originals[1]}, {OriginalWorkflowID: originals[2]},
		}})
		require.NoError(t, err)
		require.Len(t, forks, len(originals))
		bulkExpected := [][3]any{
			{keepQueue.GetName(), "p0", 3},
			{models.InternalQueueName, "", 0},
			{otherQueue.GetName(), "", 5},
		}
		for i, f := range forks {
			require.Equal(t, bulkExpected[i], queueColumns(t, f.GetWorkflowID()), "fork of %s", originals[i])
		}
		for i, f := range forks {
			result, err := f.GetResult(WithHandleTimeout(30 * time.Second))
			require.NoError(t, err)
			require.Equal(t, []int{0, 1, 2}[i], result)
		}

		// A queue and a key given together both change.
		ids := cancelledOnKeepQueue(t, 1)
		handle, err = ResumeWorkflow[int](dbosCtx, ids[0], WithResumeQueue(ownPartitionedQueue.GetName()), WithResumeQueuePartitionKey("both"))
		require.NoError(t, err)
		require.Equal(t, [3]any{ownPartitionedQueue.GetName(), "both", 3}, queueColumns(t, ids[0]))
		result, err = handle.GetResult(WithHandleTimeout(30 * time.Second))
		require.NoError(t, err)
		require.Equal(t, 0, result)

		// The timeout sweep's cancel keeps the queue too. The background sweep may get there first.
		timedOut, err := RunWorkflow(dbosCtx, echoWorkflow, 0, WithQueue(keepQueue),
			WithQueuePartitionKey("p0"), WithPriority(3), WithDelay(time.Hour))
		require.NoError(t, err)
		expire := sysDB.Dialect().RewriteQuery(fmt.Sprintf(`UPDATE %sworkflow_status SET workflow_deadline_epoch_ms = 1 WHERE workflow_uuid = $1`,
			sysDB.Dialect().SchemaPrefix(sysDB.Schema())))
		_, err = sysDB.Pool().Exec(context.Background(), expire, timedOut.GetWorkflowID())
		require.NoError(t, err)
		_, err = sysDB.CancelTimedOutWorkflows(context.Background(), sysdb.CancelTimedOutWorkflowsDBInput{Limit: 100})
		require.NoError(t, err)
		requireStatus(t, timedOut.GetWorkflowID(), WorkflowStatusCancelled)
		require.Equal(t, [3]any{keepQueue.GetName(), "p0", 3}, queueColumns(t, timedOut.GetWorkflowID()))
		handle, err = ResumeWorkflow[int](dbosCtx, timedOut.GetWorkflowID())
		require.NoError(t, err)
		require.Equal(t, [3]any{keepQueue.GetName(), "p0", 3}, queueColumns(t, timedOut.GetWorkflowID()))
		result, err = handle.GetResult(WithHandleTimeout(30 * time.Second))
		require.NoError(t, err)
		require.Equal(t, 0, result)

		require.True(t, queueEntriesAreCleanedUp(dbosCtx), "expected queue entries to be cleaned up")
	})
}

var (
	receiveIdempotencyStartEvent = NewEvent()
	sendRecvSyncEvent            = NewEvent() // Event to synchronize send/recv in tests
	numConcurrentRecvWfs         = 5
	concurrentRecvReadyEvents    = make([]*Event, numConcurrentRecvWfs)
	concurrentRecvStartEvent     = NewEvent()
)

type sendWorkflowInput struct {
	DestinationID string
	Topic         string
}

func sendWorkflow(ctx Context, input sendWorkflowInput) (string, error) {
	err := Send(ctx, input.DestinationID, "message1", input.Topic)
	if err != nil {
		return "", err
	}
	err = Send(ctx, input.DestinationID, "message2", input.Topic)
	if err != nil {
		return "", err
	}
	err = Send(ctx, input.DestinationID, "message3", input.Topic)
	if err != nil {
		return "", err
	}
	return "", nil
}

func receiveWorkflow(ctx Context, input struct {
	Topic   string
	Timeout time.Duration
}) (string, error) {
	logger := ctx.(*dbosContext).logger
	// Wait for the test to signal it's ready
	sendRecvSyncEvent.Wait()

	msg1, err := Recv[string](ctx, input.Topic, input.Timeout)
	if err != nil {
		logger.Error("failed to receive first message", "error", err)
		return "", err
	}
	msg2, err := Recv[string](ctx, input.Topic, input.Timeout)
	if err != nil {
		logger.Error("failed to receive second message", "error", err, "msg1", msg1)
		return "", err
	}
	msg3, err := Recv[string](ctx, input.Topic, input.Timeout)
	if err != nil {
		logger.Error("failed to receive third message", "error", err, "msg1", msg1, "msg2", msg2)
		return "", err
	}
	return msg1 + "-" + msg2 + "-" + msg3, nil
}

func receiveWorkflowCoordinated(ctx Context, input struct {
	Topic string
	i     int
}) (string, error) {
	// Signal that this workflow has started and is ready
	concurrentRecvReadyEvents[input.i].Set()

	// Wait for the coordination event before starting to receive
	concurrentRecvStartEvent.Wait()

	// Do a single Recv call with timeout
	msg, err := Recv[string](ctx, input.Topic, 3*time.Second)
	if err != nil {
		return "", err
	}
	return msg, nil
}

func sendStructWorkflow(ctx Context, input sendWorkflowInput) (string, error) {
	testStruct := sendRecvType{Value: "test-struct-value"}
	err := Send(ctx, input.DestinationID, testStruct, input.Topic)
	return "", err
}

func receiveStructWorkflow(ctx Context, topic string) (sendRecvType, error) {
	// Wait for the test to signal it's ready
	sendRecvSyncEvent.Wait()
	return Recv[sendRecvType](ctx, topic, 3*time.Second)
}

func sendIdempotencyWorkflow(ctx Context, input sendWorkflowInput) (string, error) {
	err := Send(ctx, input.DestinationID, "m1", input.Topic)
	if err != nil {
		return "", err
	}
	return "idempotent-send-completed", nil
}

func receiveIdempotencyWorkflow(ctx Context, topic string) (string, error) {
	// Wait for the test to signal it's ready
	sendRecvSyncEvent.Wait()
	msg, err := Recv[string](ctx, topic, 60*time.Minute) // Should not timeout
	if err != nil {
		// Unlock the test in this case
		receiveIdempotencyStartEvent.Set()
		return "", err
	}
	return msg, nil
}

func stepThatCallsSend(ctx context.Context, input sendWorkflowInput) (string, error) {
	err := Send(ctx.(Context), input.DestinationID, "message-from-step", input.Topic)
	if err != nil {
		return "", err
	}
	return "send-completed", nil
}

func workflowThatCallsSendInStep(ctx Context, input sendWorkflowInput) (string, error) {
	return RunAsStep(ctx, func(context context.Context) (string, error) {
		return stepThatCallsSend(context, input)
	})
}

type sendRecvType struct {
	Value string
}

func recvContextCancelWorkflow(ctx Context, topic string) (string, error) {
	// Try to receive with a 5 second timeout, but context will cancel before that
	msg, err := Recv[string](ctx, topic, 5*time.Second)
	if err != nil {
		return "", err
	}
	return msg, nil
}

func TestSendRecv(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Register all send/recv workflows with executor
	RegisterWorkflow(dbosCtx, sendWorkflow)
	RegisterWorkflow(dbosCtx, receiveWorkflow)
	RegisterWorkflow(dbosCtx, receiveWorkflowCoordinated)
	RegisterWorkflow(dbosCtx, sendStructWorkflow)
	RegisterWorkflow(dbosCtx, receiveStructWorkflow)
	RegisterWorkflow(dbosCtx, sendIdempotencyWorkflow)
	RegisterWorkflow(dbosCtx, receiveIdempotencyWorkflow)
	RegisterWorkflow(dbosCtx, workflowThatCallsSendInStep)
	RegisterWorkflow(dbosCtx, recvContextCancelWorkflow)
	RegisterWorkflow(dbosCtx, receiveOneShortWorkflow)

	Launch(dbosCtx)

	t.Run("SendRecvSuccess", func(t *testing.T) {
		// Clear the sync event before starting
		sendRecvSyncEvent.Clear()

		// Start the receive workflow - it will wait for sendRecvSyncEvent before calling Recv
		receiveHandle, err := RunWorkflow(dbosCtx, receiveWorkflow, struct {
			Topic   string
			Timeout time.Duration
		}{
			Topic:   "test-topic",
			Timeout: 30 * time.Second,
		})
		require.NoError(t, err, "failed to start receive workflow")

		// Send messages to the receive workflow
		sendHandle, err := RunWorkflow(dbosCtx, sendWorkflow, sendWorkflowInput{
			DestinationID: receiveHandle.GetWorkflowID(),
			Topic:         "test-topic",
		})
		require.NoError(t, err, "failed to send message")

		// Wait for send workflow to complete
		_, err = sendHandle.GetResult()
		require.NoError(t, err, "failed to get result from send workflow")

		// Now that the send workflow has completed, signal the receive workflow to proceed
		sendRecvSyncEvent.Set()

		// Wait for receive workflow to complete
		result, err := receiveHandle.GetResult()
		require.NoError(t, err, "failed to get result from receive workflow")
		require.Equal(t, "message1-message2-message3", result)

		// Verify step counting for send workflow (sendWorkflow calls Send 3 times)
		sendSteps, err := GetWorkflowSteps(dbosCtx, sendHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps for send workflow")
		require.Len(t, sendSteps, 3, "expected 3 steps in send workflow (3 Send calls), got %d", len(sendSteps))
		for i, step := range sendSteps {
			require.Equal(t, i, step.StepID, "expected step %d to have correct StepID", i)
			require.Equal(t, "DBOS.send", step.StepName, "expected step %d to have StepName 'DBOS.send'", i)
			require.False(t, step.StartedAt.IsZero(), "expected step %d to have StartedAt set", i)
			require.False(t, step.CompletedAt.IsZero(), "expected step %d to have CompletedAt set", i)
			require.True(t, step.CompletedAt.After(step.StartedAt) || step.CompletedAt.Equal(step.StartedAt),
				"expected step %d CompletedAt to be after or equal to StartedAt", i)
		}

		// Verify step counting for receive workflow (receiveWorkflow calls Recv 3 times)
		receiveSteps, err := GetWorkflowSteps(dbosCtx, receiveHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps for receive workflow")
		require.Len(t, receiveSteps, 3, "expected 3 steps in receive workflow (3 Recv calls), got %d", len(receiveSteps))
		require.Equal(t, "DBOS.recv", receiveSteps[0].StepName, "expected step 0 to have StepName 'DBOS.recv'")
		require.Equal(t, "DBOS.recv", receiveSteps[1].StepName, "expected step 1 to have StepName 'DBOS.recv'")
		require.Equal(t, "DBOS.recv", receiveSteps[2].StepName, "expected step 2 to have StepName 'DBOS.recv'")
		for i, step := range receiveSteps {
			require.False(t, step.StartedAt.IsZero(), "expected recv step %d to have StartedAt set", i)
			require.False(t, step.CompletedAt.IsZero(), "expected recv step %d to have CompletedAt set", i)
			require.True(t, step.CompletedAt.After(step.StartedAt) || step.CompletedAt.Equal(step.StartedAt),
				"expected recv step %d CompletedAt to be after or equal to StartedAt", i)
		}
	})

	t.Run("SendRecvNullTopic", func(t *testing.T) {
		h, err := RunWorkflow(dbosCtx, receiveOneShortWorkflow, "")
		require.NoError(t, err)

		require.NoError(t, Send(dbosCtx, h.GetWorkflowID(), "no-topic", ""))

		got, err := h.GetResult()
		require.NoError(t, err)
		require.Equal(t, "no-topic", got)
	})

	t.Run("SendRecvCustomStruct", func(t *testing.T) {
		// Clear the sync event before starting
		sendRecvSyncEvent.Clear()

		// Start the receive workflow - it will wait for sendRecvSyncEvent before calling Recv
		receiveHandle, err := RunWorkflow(dbosCtx, receiveStructWorkflow, "struct-topic")
		require.NoError(t, err, "failed to start receive workflow")

		// Send the struct to the receive workflow
		sendHandle, err := RunWorkflow(dbosCtx, sendStructWorkflow, sendWorkflowInput{
			DestinationID: receiveHandle.GetWorkflowID(),
			Topic:         "struct-topic",
		})
		require.NoError(t, err, "failed to send struct")

		// Wait for send workflow to complete
		_, err = sendHandle.GetResult()
		require.NoError(t, err, "failed to get result from send workflow")

		// Now that the send workflow has completed, signal the receive workflow to proceed
		sendRecvSyncEvent.Set()

		// Wait for receive workflow to complete
		result, err := receiveHandle.GetResult()
		require.NoError(t, err, "failed to get result from receive workflow")

		// Verify the struct was received correctly
		require.Equal(t, "test-struct-value", result.Value)

		// Verify step counting for sendStructWorkflow (calls Send 1 time)
		sendSteps, err := GetWorkflowSteps(dbosCtx, sendHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps for send struct workflow")
		require.Len(t, sendSteps, 1, "expected 1 step in send struct workflow (1 Send call), got %d", len(sendSteps))
		require.Equal(t, 0, sendSteps[0].StepID)
		require.Equal(t, "DBOS.send", sendSteps[0].StepName)
		require.False(t, sendSteps[0].StartedAt.IsZero(), "expected send step to have StartedAt set")
		require.False(t, sendSteps[0].CompletedAt.IsZero(), "expected send step to have CompletedAt set")
		require.True(t, sendSteps[0].CompletedAt.After(sendSteps[0].StartedAt) || sendSteps[0].CompletedAt.Equal(sendSteps[0].StartedAt),
			"expected send step CompletedAt to be after or equal to StartedAt")

		// Verify step counting for receiveStructWorkflow (calls Recv 1 time)
		receiveSteps, err := GetWorkflowSteps(dbosCtx, receiveHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps for receive struct workflow")
		require.Len(t, receiveSteps, 1, "expected 1 step in receive struct workflow (1 Recv call), got %d", len(receiveSteps))
		require.Equal(t, 0, receiveSteps[0].StepID)
		require.Equal(t, "DBOS.recv", receiveSteps[0].StepName)
		require.False(t, receiveSteps[0].StartedAt.IsZero(), "expected recv step to have StartedAt set")
		require.False(t, receiveSteps[0].CompletedAt.IsZero(), "expected recv step to have CompletedAt set")
		require.True(t, receiveSteps[0].CompletedAt.After(receiveSteps[0].StartedAt) || receiveSteps[0].CompletedAt.Equal(receiveSteps[0].StartedAt),
			"expected recv step CompletedAt to be after or equal to StartedAt")
	})

	t.Run("SendToNonExistentUUID", func(t *testing.T) {
		// Generate a non-existent UUID
		destUUID := uuid.NewString()

		// Send to non-existent UUID should fail
		handle, err := RunWorkflow(dbosCtx, sendWorkflow, sendWorkflowInput{
			DestinationID: destUUID,
			Topic:         "testtopic",
		})
		require.NoError(t, err, "failed to start send workflow")

		_, err = handle.GetResult()
		require.Error(t, err, "expected error when sending to non-existent UUID but got none")
		require.True(t, errors.Is(err, ErrNonExistentWorkflow), "expected error to be ErrorCodeNonExistentWorkflow, got %T", err)

		expectedErrorMsg := fmt.Sprintf("one of the workflows %s does not exist", destUUID)
		require.Contains(t, err.Error(), expectedErrorMsg)
	})

	t.Run("RecvTimeout", func(t *testing.T) {
		// Set the event so the receive workflow can proceed immediately
		sendRecvSyncEvent.Set()

		// Create a receive workflow that tries to receive a message but no send happens
		receiveHandle, err := RunWorkflow(dbosCtx, receiveWorkflow, struct {
			Topic   string
			Timeout time.Duration
		}{
			Topic:   "timeout-test-topic",
			Timeout: 2 * time.Second,
		})
		require.NoError(t, err, "failed to start receive workflow")
		_, err = receiveHandle.GetResult()
		require.Error(t, err, "expected timeout error")

		// Check that the error is a ErrorCodeTimeout
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeTimeout, dbosErr.Code, "expected ErrorCodeTimeout code")
		require.Contains(t, err.Error(), "DBOS.recv timed out", "error message should contain 'Operation timed out'")

		// Check that only two steps were recorded (the recv that timed out and the sleep that timed out)
		steps, err := GetWorkflowSteps(dbosCtx, receiveHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 2, "expected 2 steps in receive workflow (recv that timed out and sleep that timed out), got %d", len(steps))
		// First step should be recv
		require.Equal(t, "DBOS.recv", steps[0].StepName, "expected step 0 to have StepName 'DBOS.recv'")
		require.NotNil(t, steps[0].Error, "expected step 0 to have an error")
		require.Contains(t, steps[0].Error.Error(), "DBOS.recv timed out", "expected step 0 to contain 'DBOS.recv timed out' in error message")
		// Second step should be sleep
		require.Equal(t, "DBOS.sleep", steps[1].StepName, "expected step 1 to have StepName 'DBOS.sleep'")
		// The step starts before it reads the clock, so a deadline rounded up is past the start plus the timeout.
		assert.Greater(t, sleepStepDeadlineMs(t, steps[1]), steps[1].StartedAt.UnixMilli()+(2*time.Second).Milliseconds(),
			"the recorded deadline is rounded up")
	})

	t.Run("RecvForkReplay", func(t *testing.T) {
		sendRecvSyncEvent.Clear()

		receiveHandle, err := RunWorkflow(dbosCtx, receiveIdempotencyWorkflow, "fork-replay-topic")
		require.NoError(t, err, "failed to start receive workflow")

		// Send the message before Recv runs so it is already pending (no sleep step recorded)
		err = Send(dbosCtx, receiveHandle.GetWorkflowID(), "fork-me", "fork-replay-topic")
		require.NoError(t, err, "failed to send message")
		sendRecvSyncEvent.Set()

		result, err := receiveHandle.GetResult()
		require.NoError(t, err, "failed to get result from receive workflow")
		require.Equal(t, "fork-me", result)

		originalSteps, err := GetWorkflowSteps(dbosCtx, receiveHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, originalSteps, 1, "expected only the recv step when the message was already pending")

		// Fork past the recv step: its checkpoint is copied and the recv must replay from it,
		// without waiting (the recv timeout is 60 minutes) and without recording new steps.
		start := time.Now()
		forkedHandle, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: receiveHandle.GetWorkflowID(), StartStep: 2})
		require.NoError(t, err, "failed to fork receive workflow")
		forkedResult, err := forkedHandle.GetResult()
		require.NoError(t, err, "failed to get result from forked receive workflow")
		require.Equal(t, "fork-me", forkedResult, "forked recv should replay the checkpointed message")
		require.Less(t, time.Since(start), 30*time.Second, "forked recv replay should not wait on the recv timeout")

		forkedSteps, err := GetWorkflowSteps(dbosCtx, forkedHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get forked workflow steps")
		require.Len(t, forkedSteps, 1, "recv replay must not record extra steps")
		require.Equal(t, "DBOS.recv", forkedSteps[0].StepName)
	})

	t.Run("RecvTimeoutForkReplay", func(t *testing.T) {
		sendRecvSyncEvent.Set()

		receiveHandle, err := RunWorkflow(dbosCtx, receiveWorkflow, struct {
			Topic   string
			Timeout time.Duration
		}{
			Topic:   "timeout-fork-topic",
			Timeout: 1 * time.Second,
		})
		require.NoError(t, err, "failed to start receive workflow")
		_, err = receiveHandle.GetResult()
		require.Error(t, err, "expected timeout error")

		// Fork past the recv step: the checkpointed timeout error must round-trip through
		// the recorded errStr with its concrete type and code preserved.
		forkedHandle, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: receiveHandle.GetWorkflowID(), StartStep: 2})
		require.NoError(t, err, "failed to fork receive workflow")
		_, err = forkedHandle.GetResult()
		require.Error(t, err, "expected replayed timeout error")
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeTimeout, dbosErr.Code, "expected ErrorCodeTimeout code")
		require.Contains(t, err.Error(), "DBOS.recv timed out")
	})

	t.Run("RecvMustRunInsideWorkflows", func(t *testing.T) {
		// Attempt to run Recv outside of a workflow context
		_, err := Recv[string](dbosCtx, "test-topic", 1*time.Second)
		require.Error(t, err, "expected error when running Recv outside of workflow context, but got none")

		// Check the error type
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeStepExecution, dbosErr.Code)

		// Test the specific message from the error
		expectedMessagePart := "workflow state not found in context: are you running this step within a workflow?"
		require.Contains(t, err.Error(), expectedMessagePart)
	})

	t.Run("SendOutsideWorkflow", func(t *testing.T) {
		// Clear the sync event before starting
		sendRecvSyncEvent.Clear()

		// Start a receive workflow - it will wait for sendRecvSyncEvent before calling Recv
		receiveHandle, err := RunWorkflow(dbosCtx, receiveWorkflow, struct {
			Topic   string
			Timeout time.Duration
		}{
			Topic:   "outside-workflow-topic",
			Timeout: 30 * time.Second, // This should not timeout
		})
		require.NoError(t, err, "failed to start receive workflow")

		// Send messages from outside a workflow context
		for i := range 3 {
			err = Send(dbosCtx, receiveHandle.GetWorkflowID(), fmt.Sprintf("message%d", i+1), "outside-workflow-topic")
			require.NoError(t, err, "failed to send message%d from outside workflow", i+1)
		}

		// Now that all messages have been sent, signal the receive workflow to proceed
		sendRecvSyncEvent.Set()

		// Verify the receive workflow gets all messages
		result, err := receiveHandle.GetResult()
		require.NoError(t, err, "failed to get result from receive workflow")
		assert.Equal(t, "message1-message2-message3", result, "expected correct result from receive workflow")

		// Verify step counting for receive workflow (calls Recv 3 times, no sleep steps)
		receiveSteps, err := GetWorkflowSteps(dbosCtx, receiveHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps for receive workflow")
		require.Len(t, receiveSteps, 3, "expected 3 steps in receive workflow (3 Recv calls), got %d", len(receiveSteps))
		for i, step := range receiveSteps {
			// Step IDs are incremented twice (1 for possible sleep, 1 for the recv)
			require.Equal(t, i*2, step.StepID, "expected step %d to have correct StepID", i)
			require.Equal(t, "DBOS.recv", step.StepName, "expected step %d to have StepName 'DBOS.recv'", i)
			require.False(t, step.StartedAt.IsZero(), "expected recv step %d to have StartedAt set", i)
			require.False(t, step.CompletedAt.IsZero(), "expected recv step %d to have CompletedAt set", i)
			require.True(t, step.CompletedAt.After(step.StartedAt) || step.CompletedAt.Equal(step.StartedAt),
				"expected recv step %d CompletedAt to be after or equal to StartedAt", i)
		}
	})

	t.Run("SendRecvIdempotency", func(t *testing.T) {
		// Clear the sync events before starting
		sendRecvSyncEvent.Clear()

		// Start the receive workflow - it will wait for sendRecvSyncEvent before calling Recv
		receiveHandle, err := RunWorkflow(dbosCtx, receiveIdempotencyWorkflow, "idempotency-topic")
		require.NoError(t, err, "failed to start receive idempotency workflow")

		// Send the message to the receive workflow
		sendHandle, err := RunWorkflow(dbosCtx, sendIdempotencyWorkflow, sendWorkflowInput{
			DestinationID: receiveHandle.GetWorkflowID(),
			Topic:         "idempotency-topic",
		})
		require.NoError(t, err, "failed to send idempotency message")

		// Wait for the send step to complete (the workflow itself is still waiting on sendIdempotencyEvent)
		require.Eventually(t, func() bool {
			steps, err := GetWorkflowSteps(dbosCtx, sendHandle.GetWorkflowID())
			return err == nil && len(steps) > 0 && !steps[0].CompletedAt.IsZero()
		}, 5*time.Second, 10*time.Millisecond, "send step should complete")

		// Now that the send step has completed, signal the receive workflow to proceed
		sendRecvSyncEvent.Set()

		// Wait for the receive workflow to complete
		result, err := receiveHandle.GetResult()
		require.NoError(t, err, "failed to get result from receive workflow")
		require.Equal(t, "m1", result, "expected result to be 'm1'")

		// Now get the result from the send workflow
		result2, err := sendHandle.GetResult()
		require.NoError(t, err, "failed to get result from send idempotency workflow")
		assert.Equal(t, "idempotent-send-completed", result2, "expected result to be 'idempotent-send-completed'")

		// Now reset both workflows
		setWorkflowStatusPending(t, dbosCtx, sendHandle.GetWorkflowID())
		setWorkflowStatusPending(t, dbosCtx, receiveHandle.GetWorkflowID())

		// Attempt recovering both workflows. There should be only 1 and 1 steps recorded for send and receive, respectively, after recovery.
		recoveredHandles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "failed to recover pending workflows")
		require.Len(t, recoveredHandles, 2, "expected 2 recovered handles, got %d", len(recoveredHandles))

		// Find the recovered handle for the send workflow (iterate and check IDs)
		sendRecoveredHandle := WorkflowHandle[any](nil)
		receiveRecoveredHandle := WorkflowHandle[any](nil)
		for _, handle := range recoveredHandles {
			if handle.GetWorkflowID() == sendHandle.GetWorkflowID() {
				sendRecoveredHandle = handle
			}
			if handle.GetWorkflowID() == receiveHandle.GetWorkflowID() {
				receiveRecoveredHandle = handle
			}
		}
		require.NotNil(t, sendRecoveredHandle, "failed to find recovered handle for send workflow")
		require.NotNil(t, receiveRecoveredHandle, "failed to find recovered handle for receive workflow")

		steps, err := GetWorkflowSteps(dbosCtx, sendHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 1, "expected 1 step in send idempotency workflow, got %d", len(steps))
		assert.Equal(t, 0, steps[0].StepID, "expected send idempotency step to have StepID 0")
		assert.Equal(t, "DBOS.send", steps[0].StepName, "expected send idempotency step to have StepName 'DBOS.send'")
		require.False(t, steps[0].StartedAt.IsZero(), "expected send step to have StartedAt set")
		require.False(t, steps[0].CompletedAt.IsZero(), "expected send step to have CompletedAt set")
		require.True(t, steps[0].CompletedAt.After(steps[0].StartedAt) || steps[0].CompletedAt.Equal(steps[0].StartedAt),
			"expected send step CompletedAt to be after or equal to StartedAt")

		steps, err = GetWorkflowSteps(dbosCtx, receiveHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get steps for receive idempotency workflow")
		require.Len(t, steps, 1, "expected 1 step in receive idempotency workflow (1 Recv call), got %d", len(steps))
		assert.Equal(t, 0, steps[0].StepID, "expected receive idempotency step to have StepID 0")
		assert.Equal(t, "DBOS.recv", steps[0].StepName, "expected receive idempotency step to have StepName 'DBOS.recv'")
		require.False(t, steps[0].StartedAt.IsZero(), "expected recv step to have StartedAt set")
		require.False(t, steps[0].CompletedAt.IsZero(), "expected recv step to have CompletedAt set")
		require.True(t, steps[0].CompletedAt.After(steps[0].StartedAt) || steps[0].CompletedAt.Equal(steps[0].StartedAt),
			"expected recv step CompletedAt to be after or equal to StartedAt")

		// Unblock the workflows to complete
		result3, err := receiveRecoveredHandle.GetResult()
		require.NoError(t, err, "failed to get result from receive idempotency workflow")
		assert.Equal(t, "m1", result3, "expected result to be 'm1'")

		result4, err := sendRecoveredHandle.GetResult()
		require.NoError(t, err, "failed to get result from send idempotency workflow")
		assert.Equal(t, "idempotent-send-completed", result4, "expected result to be 'idempotent-send-completed'")
	})

	t.Run("SendCannotBeCalledWithinStep", func(t *testing.T) {
		// Set the event so the receive workflow can proceed immediately
		sendRecvSyncEvent.Set()

		// Start a receive workflow to have a valid destination
		receiveHandle, err := RunWorkflow(dbosCtx, receiveWorkflow, struct {
			Topic   string
			Timeout time.Duration
		}{
			Topic:   "send-within-step-topic",
			Timeout: 500 * time.Millisecond,
		})
		require.NoError(t, err, "failed to start receive workflow")

		// Execute the workflow that tries to call Send within a step
		handle, err := RunWorkflow(dbosCtx, workflowThatCallsSendInStep, sendWorkflowInput{
			DestinationID: receiveHandle.GetWorkflowID(),
			Topic:         "send-within-step-topic",
		})
		require.NoError(t, err, "failed to start workflow")

		// Expect the workflow to fail with the specific error
		_, err = handle.GetResult()
		require.Error(t, err, "expected error when calling Send within a step, but got none")

		// Check the error type
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeStepExecution, dbosErr.Code)

		// Test the specific message from the error
		expectedMessagePart := "cannot call Send within a step"
		require.Contains(t, err.Error(), expectedMessagePart, "expected error message to contain expected text")

		// Wait for the receive workflow to time out
		_, err = receiveHandle.GetResult()
		require.Error(t, err, "expected timout error when getting result from receive workflow, but got none")
		require.Contains(t, err.Error(), "DBOS.recv timed out", "expected error message to contain 'DBOS.recv timed out'")
	})

	t.Run("RecvContextCancellation", func(t *testing.T) {
		// Create a context with a shorter timeout than the Recv timeout (1s < 5s)
		timeoutCtx, cancel := WithTimeout(dbosCtx, 1*time.Second)
		defer cancel()

		// Start the workflow with the timeout context
		handle, err := RunWorkflow(timeoutCtx, recvContextCancelWorkflow, "context-cancel-topic")
		require.NoError(t, err, "failed to start recv context cancel workflow")

		// Get the result - should fail with context deadline exceeded
		result, err := handle.GetResult()
		require.Error(t, err, "expected error from context cancellation")
		require.True(t, errors.Is(err, context.DeadlineExceeded), "expected context.DeadlineExceeded error, got: %v", err)
		require.Equal(t, "", result, "expected empty result when context cancelled")

		// Verify the workflow status is cancelled
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		require.Equal(t, WorkflowStatusCancelled, status.Status, "expected workflow status to be WorkflowStatusCancelled")
	})

	// A send makes a SUSPENDED receiver of its topic due (delay_until_epoch_ms = 0) and
	// leaves receivers of other topics and suspended sleeps alone, whether it is sent
	// from outside a workflow, from a workflow, or in bulk.
	t.Run("SendWakesSuspendedReceivers", func(t *testing.T) {
		far := time.Now().Add(time.Hour).UnixMilli()
		topic, other := "wake-topic", "other-topic"
		waiting := insertSuspendedWorkflow(t, dbosCtx, &topic, far, nil)
		onOtherTopic := insertSuspendedWorkflow(t, dbosCtx, &other, far, nil)
		sleeping := insertSuspendedWorkflow(t, dbosCtx, nil, far, nil)
		require.NoError(t, Send(dbosCtx, waiting, "wake", topic))
		assert.Zero(t, wakeTimeOf(t, dbosCtx, waiting), "the receiver of the topic is due")
		assert.Equal(t, far, wakeTimeOf(t, dbosCtx, onOtherTopic), "a receiver of another topic is not")
		assert.Equal(t, far, wakeTimeOf(t, dbosCtx, sleeping), "a suspended sleep is not")

		require.NoError(t, Send(dbosCtx, sleeping, "wake", topic))
		assert.Equal(t, far, wakeTimeOf(t, dbosCtx, sleeping), "a message to a suspended sleep does not wake it")

		fromWorkflow := insertSuspendedWorkflow(t, dbosCtx, &topic, far, nil)
		handle, err := RunWorkflow(dbosCtx, sendWorkflow, sendWorkflowInput{DestinationID: fromWorkflow, Topic: topic})
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		assert.Zero(t, wakeTimeOf(t, dbosCtx, fromWorkflow), "a send from a workflow wakes too")

		// The bulk match is destinations x topics: onOtherTopic is woken by a batch that
		// sends it on topic and sends someone else on its topic. A spurious wake re-parks.
		bulkWaiting := insertSuspendedWorkflow(t, dbosCtx, &other, far, nil)
		require.NoError(t, SendBulk(dbosCtx, []SendMessage{
			{DestinationID: bulkWaiting, Message: "wake", Topic: other},
			{DestinationID: onOtherTopic, Message: "wake", Topic: topic},
		}))
		assert.Zero(t, wakeTimeOf(t, dbosCtx, bulkWaiting))
		assert.Zero(t, wakeTimeOf(t, dbosCtx, onOtherTopic))
		assert.Equal(t, far, wakeTimeOf(t, dbosCtx, sleeping))
	})
	// Cancelling, resuming and timing out a SUSPENDED workflow each clear its suspend_key,
	// so a later send on that topic no longer matches the row.
	t.Run("LeavingSuspendedClearsSuspendKey", func(t *testing.T) {
		sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		row := func(workflowID string) (status WorkflowStatusType, suspendKey *string) {
			require.NoError(t, sysDB.Pool().QueryRow(context.Background(), sysDB.RenderSQL(
				`SELECT status, suspend_key FROM %sworkflow_status WHERE workflow_uuid = $1`, sysDB.Dialect().SchemaPrefix(sysDB.Schema())), workflowID).Scan(&status, &suspendKey))
			return status, suspendKey
		}
		far := time.Now().Add(time.Hour).UnixMilli()
		topic := "approve"

		cancelled := insertSuspendedWorkflow(t, dbosCtx, &topic, far, nil)
		require.NoError(t, CancelWorkflow(dbosCtx, cancelled))
		status, suspendKey := row(cancelled)
		assert.Equal(t, WorkflowStatusCancelled, status)
		assert.Nil(t, suspendKey)

		resumed := insertSuspendedWorkflow(t, dbosCtx, &topic, far, nil)
		_, err := ResumeWorkflow[any](dbosCtx, resumed)
		require.NoError(t, err)
		_, suspendKey = row(resumed)
		assert.Nil(t, suspendKey)
		require.NoError(t, CancelWorkflow(dbosCtx, resumed))

		deadline := int64(1)
		timedOut := insertSuspendedWorkflow(t, dbosCtx, &topic, far, &deadline)
		require.Eventually(t, func() bool {
			status, suspendKey := row(timedOut)
			return status == WorkflowStatusCancelled && suspendKey == nil
		}, 10*time.Second, 50*time.Millisecond)
	})
}

// TestRecvStepConflict verifies that two executions of the same workflow can wait
// in recv at once: after a claim rotates the ownership token, the stale run and the
// live run both wake on the message, and only the live run's consume+checkpoint
// lands. The stale run parks on the conflict and both converge on the message.
func TestRecvStepConflict(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)

	recvConflictWorkflow := func(ctx Context, topic string) (string, error) {
		return Recv[string](ctx, topic, 60*time.Second)
	}
	RegisterWorkflow(dbosCtx, recvConflictWorkflow)
	require.NoError(t, Launch(dbosCtx))

	topic := "recv-step-conflict-topic"
	workflowID := uuid.NewString()
	payload := fmt.Sprintf("%s::%s", workflowID, topic)

	handleA, err := RunWorkflow(dbosCtx, recvConflictWorkflow, topic, WithWorkflowID(workflowID))
	require.NoError(t, err, "failed to start recv workflow")
	// Registered and past its deadline checkpoint: a resume that rotates the token before that
	// checkpoint fails it on the conflict, and the original stops waiting.
	require.Eventually(t, func() bool {
		steps, err := GetWorkflowSteps(dbosCtx, workflowID)
		return err == nil && len(steps) > 0 && sysDB.RecvNotifier.WaiterCount(payload) == 1
	}, 5*time.Second, 10*time.Millisecond, "the original execution never registered as receiver")

	// Cancel then resume: the resumed execution registers alongside the now-stale original.
	require.NoError(t, CancelWorkflow(dbosCtx, workflowID))
	handleB, err := ResumeWorkflow[string](dbosCtx, workflowID)
	require.NoError(t, err, "failed to resume recv workflow")
	require.Eventually(t, func() bool {
		return sysDB.RecvNotifier.WaiterCount(payload) == 2
	}, 5*time.Second, 10*time.Millisecond, "the duplicate never registered as receiver")

	require.NoError(t, Send(dbosCtx, workflowID, "delivered", topic), "failed to send message")

	gotB, err := handleB.GetResult()
	require.NoError(t, err, "the live execution must receive the message")
	require.Equal(t, "delivered", gotB)
	gotA, err := handleA.GetResult()
	require.NoError(t, err, "the stale execution must converge on the result, not fail")
	require.Equal(t, "delivered", gotA)

	query := sysDB.Dialect().RewriteQuery(fmt.Sprintf(`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1 AND consumed = true`,
		sysDB.Dialect().SchemaPrefix(sysDB.Schema())))
	var consumed int
	require.NoError(t, sysDB.Pool().QueryRow(context.Background(), query, workflowID).Scan(&consumed))
	require.Equal(t, 1, consumed, "the message must be consumed exactly once")
}

// A stale execution must not act on the owner's recv checkpoint. While the original
// execution waits in Recv, ownership moves to another execution, which consumes the
// message and checkpoints the recv step. The original then wakes, finds the checkpoint,
// and must get a conflict rather than the owner's message, which would let it run on
// past the recv concurrently with the owner until its next checkpoint is refused.
func TestRecvStaleExecutionRefusesOwnerCheckpoint(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)

	recvErrs := make(chan error, 1)
	recvStaleWorkflow := func(ctx Context, topic string) (string, error) {
		msg, err := Recv[string](ctx, topic, 60*time.Second)
		recvErrs <- err
		return msg, err
	}
	RegisterWorkflow(dbosCtx, recvStaleWorkflow)
	require.NoError(t, Launch(dbosCtx))

	topic := "recv-stale-checkpoint-topic"
	workflowID := uuid.NewString()
	payload := fmt.Sprintf("%s::%s", workflowID, topic)
	ctx := context.Background()

	handle, err := RunWorkflow(dbosCtx, recvStaleWorkflow, topic, WithWorkflowID(workflowID))
	require.NoError(t, err, "failed to start recv workflow")
	require.Eventually(t, func() bool {
		return sysDB.RecvNotifier.WaiterCount(payload) == 1
	}, 5*time.Second, 10*time.Millisecond, "the execution never registered as receiver")

	// Hand the workflow over: the waiting execution is stale from here on. The new owner
	// consumes a message and checkpoints the recv (step 0; the timeout sleep is step 1).
	live := setWorkflowOwner(t, sysDB, workflowID)
	ownerMessage := `"owner-message"`
	require.NoError(t, sysDB.RecordOperationResult(ctx, sysdb.RecordOperationResultDBInput{
		WorkflowID: workflowID, StepID: 0, StepName: "DBOS.recv", Output: &ownerMessage, Serialization: "DBOS_JSON",
		StartedAt: time.Now(), CompletedAt: time.Now(), OwnerXID: live,
	}))

	// Wake the stale waiter: it finds the owner's checkpoint where it would have consumed.
	require.NoError(t, Send(dbosCtx, workflowID, "late", topic), "failed to send message")
	select {
	case err := <-recvErrs:
		require.ErrorIs(t, err, ErrConflictingWorkflowID, "the stale execution must not be handed the owner's message")
	case <-time.After(10 * time.Second):
		t.Fatal("the stale execution never returned from Recv")
	}

	// The stale execution parks without touching the message or the row.
	require.Eventually(t, func() bool {
		return len(dbosCtx.(*dbosContext).activeExecutionsOf(workflowID)) == 0
	}, 10*time.Second, 10*time.Millisecond, "the stale execution never parked")
	query := sysDB.Dialect().RewriteQuery(fmt.Sprintf(`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1 AND consumed = true`,
		sysDB.Dialect().SchemaPrefix(sysDB.Schema())))
	var consumed int
	require.NoError(t, sysDB.Pool().QueryRow(ctx, query, workflowID).Scan(&consumed))
	require.Equal(t, 0, consumed, "the stale execution must not consume the message")
	status, err := handle.GetStatus()
	require.NoError(t, err)
	require.Equal(t, WorkflowStatusPending, status.Status, "the stale execution's failure must not become the outcome")
	owner, err := sysDB.GetWorkflowOwner(ctx, workflowID)
	require.NoError(t, err)
	require.NotNil(t, owner)
	require.Equal(t, live, *owner)

	// The owner completes the workflow; the stale execution's handle adopts that outcome.
	ownerResult, err := resolveEncoder(dbosCtx).Encode("owner-done")
	require.NoError(t, err)
	ok, err := sysDB.UpdateWorkflowOutcome(ctx, sysdb.UpdateWorkflowOutcomeDBInput{WorkflowID: workflowID, Status: WorkflowStatusSuccess, Output: ownerResult, OwnerXID: live})
	require.NoError(t, err)
	require.True(t, ok)
	result, err := handle.GetResult()
	require.NoError(t, err, "the stale execution must adopt the owner's outcome")
	require.Equal(t, "owner-done", result)
}

// Same as TestRecvStaleExecutionRefusesOwnerCheckpoint, for GetEvent: a stale execution
// waiting for an event wakes to find the owner's getEvent checkpoint and must get a
// conflict rather than replay it.
func TestGetEventStaleExecutionRefusesOwnerCheckpoint(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)

	key := "stale-checkpoint-key"
	release := make(chan struct{})
	setterWorkflow := func(ctx Context, _ string) (string, error) {
		<-release
		return "set", SetEvent(ctx, key, "owner-event")
	}
	getEventErrs := make(chan error, 1)
	getterWorkflow := func(ctx Context, target string) (string, error) {
		value, err := GetEvent[string](ctx, target, key, 60*time.Second)
		getEventErrs <- err
		return value, err
	}
	RegisterWorkflow(dbosCtx, setterWorkflow)
	RegisterWorkflow(dbosCtx, getterWorkflow)
	require.NoError(t, Launch(dbosCtx))
	ctx := context.Background()

	setter, err := RunWorkflow(dbosCtx, setterWorkflow, "")
	require.NoError(t, err, "failed to start setter workflow")
	targetID := setter.GetWorkflowID()
	payload := fmt.Sprintf("%s::%s", targetID, key)

	workflowID := uuid.NewString()
	handle, err := RunWorkflow(dbosCtx, getterWorkflow, targetID, WithWorkflowID(workflowID))
	require.NoError(t, err, "failed to start getter workflow")
	require.Eventually(t, func() bool {
		return sysDB.EventNotifier.WaiterCount(payload) == 1
	}, 5*time.Second, 10*time.Millisecond, "the execution never registered as event waiter")

	// Hand the getter over: the waiting execution is stale from here on. The new owner
	// reads the event and checkpoints the getEvent (step 0; the timeout sleep is step 1).
	live := setWorkflowOwner(t, sysDB, workflowID)
	ownerValue := `"owner-event"`
	require.NoError(t, sysDB.RecordOperationResult(ctx, sysdb.RecordOperationResultDBInput{
		WorkflowID: workflowID, StepID: 0, StepName: "DBOS.getEvent", Output: &ownerValue, Serialization: "DBOS_JSON",
		StartedAt: time.Now(), CompletedAt: time.Now(), OwnerXID: live,
	}))

	// Set the event, waking the stale waiter: it finds the owner's checkpoint where it would have read.
	close(release)
	_, err = setter.GetResult()
	require.NoError(t, err)
	select {
	case err := <-getEventErrs:
		require.ErrorIs(t, err, ErrConflictingWorkflowID, "the stale execution must not be handed the owner's event value")
	case <-time.After(10 * time.Second):
		t.Fatal("the stale execution never returned from GetEvent")
	}

	// The stale execution parks without touching the row.
	require.Eventually(t, func() bool {
		return len(dbosCtx.(*dbosContext).activeExecutionsOf(workflowID)) == 0
	}, 10*time.Second, 10*time.Millisecond, "the stale execution never parked")
	status, err := handle.GetStatus()
	require.NoError(t, err)
	require.Equal(t, WorkflowStatusPending, status.Status, "the stale execution's failure must not become the outcome")
	owner, err := sysDB.GetWorkflowOwner(ctx, workflowID)
	require.NoError(t, err)
	require.NotNil(t, owner)
	require.Equal(t, live, *owner)

	// The owner completes the workflow; the stale execution's handle adopts that outcome.
	ownerResult, err := resolveEncoder(dbosCtx).Encode("owner-done")
	require.NoError(t, err)
	ok, err := sysDB.UpdateWorkflowOutcome(ctx, sysdb.UpdateWorkflowOutcomeDBInput{WorkflowID: workflowID, Status: WorkflowStatusSuccess, Output: ownerResult, OwnerXID: live})
	require.NoError(t, err)
	require.True(t, ok)
	result, err := handle.GetResult()
	require.NoError(t, err, "the stale execution must adopt the owner's outcome")
	require.Equal(t, "owner-done", result)
}

// receiveTwiceShortWorkflow receives one message (blocking up to 30s), then attempts a
// second Recv with a short timeout. The second slot is "<timeout>" when no further message
// arrives, letting a test observe whether a duplicate Send was deduplicated.
func receiveTwiceShortWorkflow(ctx Context, topic string) (string, error) {
	first, err := Recv[string](ctx, topic, 30*time.Second)
	if err != nil {
		return "", err
	}
	second, err := Recv[string](ctx, topic, 2*time.Second)
	if err != nil {
		if errors.Is(err, ErrTimeout) {
			second = "<timeout>"
		} else {
			return "", err
		}
	}
	return first + "|" + second, nil
}

// receiveOneShortWorkflow receives a single message with a short timeout, returning
// "<timeout>" if none arrives so a test can observe a silently dropped Send.
func receiveOneShortWorkflow(ctx Context, topic string) (string, error) {
	msg, err := Recv[string](ctx, topic, 3*time.Second)
	if err != nil {
		if errors.Is(err, ErrTimeout) {
			return "<timeout>", nil
		}
		return "", err
	}
	return msg, nil
}

func TestSendIdempotencyKey(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, receiveTwiceShortWorkflow)
	RegisterWorkflow(dbosCtx, receiveOneShortWorkflow)
	Launch(dbosCtx)

	t.Run("DuplicateKeyDeliversOnce", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, receiveTwiceShortWorkflow, "idem-dup-topic")
		require.NoError(t, err, "failed to start receive workflow")

		// Two sends with the SAME idempotency key from outside a workflow: the second
		// must be deduplicated rather than delivered as a separate message.
		err = Send(dbosCtx, handle.GetWorkflowID(), "only-once", "idem-dup-topic", WithIdempotencyKey("dup-key"))
		require.NoError(t, err, "first send failed")
		err = Send(dbosCtx, handle.GetWorkflowID(), "only-once", "idem-dup-topic", WithIdempotencyKey("dup-key"))
		require.NoError(t, err, "duplicate send with same key must not error")

		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from receive workflow")
		require.Equal(t, "only-once|<timeout>", result, "second Recv should time out: the duplicate send must be deduplicated")
	})

	t.Run("DistinctKeysDeliverEach", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, receiveTwiceShortWorkflow, "idem-distinct-topic")
		require.NoError(t, err, "failed to start receive workflow")

		err = Send(dbosCtx, handle.GetWorkflowID(), "msg-a", "idem-distinct-topic", WithIdempotencyKey("key-a"))
		require.NoError(t, err, "send with key-a failed")
		err = Send(dbosCtx, handle.GetWorkflowID(), "msg-b", "idem-distinct-topic", WithIdempotencyKey("key-b"))
		require.NoError(t, err, "send with key-b failed")

		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from receive workflow")
		// Distinct keys both deliver; ordering between same-millisecond inserts is not guaranteed.
		require.NotContains(t, result, "<timeout>", "both distinct-key messages should be delivered")
		require.Contains(t, result, "msg-a")
		require.Contains(t, result, "msg-b")
	})

	t.Run("SameKeyDistinctDestinationsDeliverEach", func(t *testing.T) {
		// The idempotency key is scoped per destination (message_uuid is key::destinationID):
		// the same key sent to two different workflows must deliver to both.
		handleA, err := RunWorkflow(dbosCtx, receiveOneShortWorkflow, "idem-cross-dest-topic")
		require.NoError(t, err, "failed to start first receive workflow")
		handleB, err := RunWorkflow(dbosCtx, receiveOneShortWorkflow, "idem-cross-dest-topic")
		require.NoError(t, err, "failed to start second receive workflow")

		err = Send(dbosCtx, handleA.GetWorkflowID(), "to-a", "idem-cross-dest-topic", WithIdempotencyKey("cross-dest-key"))
		require.NoError(t, err, "send to first destination failed")
		err = Send(dbosCtx, handleB.GetWorkflowID(), "to-b", "idem-cross-dest-topic", WithIdempotencyKey("cross-dest-key"))
		require.NoError(t, err, "send to second destination failed")

		resultA, err := handleA.GetResult()
		require.NoError(t, err, "failed to get result from first receive workflow")
		require.Equal(t, "to-a", resultA)
		resultB, err := handleB.GetResult()
		require.NoError(t, err, "failed to get result from second receive workflow")
		require.Equal(t, "to-b", resultB, "same key to a different destination must still deliver")
	})
}

type sendBulkWorkflowInput struct {
	DestinationID string
	Topic         string
	Messages      []string
}

func sendBulkMessages(input sendBulkWorkflowInput) []SendMessage {
	msgs := make([]SendMessage, len(input.Messages))
	for i, m := range input.Messages {
		msgs[i] = SendMessage{
			DestinationID: input.DestinationID,
			Message:       m,
			Topic:         input.Topic,
		}
	}
	return msgs
}

func sendBulkWorkflow(ctx Context, input sendBulkWorkflowInput) (string, error) {
	if err := SendBulk(ctx, sendBulkMessages(input)); err != nil {
		return "", err
	}
	return "sent", nil
}

func sendBulkInStepWorkflow(ctx Context, input sendBulkWorkflowInput) (string, error) {
	return RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
		return "", SendBulk(stepCtx.(Context), sendBulkMessages(input))
	})
}

func TestSendBulk(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, sendBulkWorkflow)
	RegisterWorkflow(dbosCtx, sendBulkInStepWorkflow)
	RegisterWorkflow(dbosCtx, receiveOneShortWorkflow)
	RegisterWorkflow(dbosCtx, receiveTwiceShortWorkflow)
	Launch(dbosCtx)

	t.Run("MultiDestination", func(t *testing.T) {
		a, err := RunWorkflow(dbosCtx, receiveOneShortWorkflow, "bulk-multi-a")
		require.NoError(t, err)
		b, err := RunWorkflow(dbosCtx, receiveOneShortWorkflow, "bulk-multi-b")
		require.NoError(t, err)

		require.NoError(t, SendBulk(dbosCtx, []SendMessage{
			{DestinationID: a.GetWorkflowID(), Message: "to-a", Topic: "bulk-multi-a"},
			{DestinationID: b.GetWorkflowID(), Message: "to-b", Topic: "bulk-multi-b"},
		}))

		gotA, err := a.GetResult()
		require.NoError(t, err)
		require.Equal(t, "to-a", gotA)
		gotB, err := b.GetResult()
		require.NoError(t, err)
		require.Equal(t, "to-b", gotB)
	})

	t.Run("SameDestinationBothDelivered", func(t *testing.T) {
		h, err := RunWorkflow(dbosCtx, receiveTwiceShortWorkflow, "bulk-fifo")
		require.NoError(t, err)

		require.NoError(t, SendBulk(dbosCtx, []SendMessage{
			{DestinationID: h.GetWorkflowID(), Message: "a", Topic: "bulk-fifo"},
			{DestinationID: h.GetWorkflowID(), Message: "b", Topic: "bulk-fifo"},
		}))

		got, err := h.GetResult()
		require.NoError(t, err)
		require.Contains(t, []string{"a|b", "b|a"}, got)
	})

	t.Run("MissingDestinationIsAtomic", func(t *testing.T) {
		h, err := RunWorkflow(dbosCtx, receiveOneShortWorkflow, "bulk-atomic")
		require.NoError(t, err)

		other, err := RunWorkflow(dbosCtx, receiveOneShortWorkflow, "bulk-atomic-other")
		require.NoError(t, err)

		err = SendBulk(dbosCtx, []SendMessage{
			{DestinationID: h.GetWorkflowID(), Message: "should-rollback", Topic: "bulk-atomic"},
			{DestinationID: other.GetWorkflowID(), Message: "should-rollback", Topic: "bulk-atomic-other"},
			{DestinationID: "does-not-exist", Message: "x", Topic: "bulk-atomic"},
		})
		require.ErrorIs(t, err, ErrNonExistentWorkflow)
		require.Contains(t, err.Error(), "does-not-exist")

		got, err := h.GetResult()
		require.NoError(t, err)
		require.Equal(t, "<timeout>", got, "valid destination must also roll back")
	})

	t.Run("MultiChunkSucceeds", func(t *testing.T) {
		h, err := RunWorkflow(dbosCtx, receiveTwiceShortWorkflow, "bulk-multichunk")
		require.NoError(t, err)

		msgs := make([]SendMessage, 6000)
		for i := range msgs {
			msgs[i] = SendMessage{DestinationID: h.GetWorkflowID(), Message: "m", Topic: "bulk-multichunk"}
		}
		require.NoError(t, SendBulk(dbosCtx, msgs))

		got, err := h.GetResult()
		require.NoError(t, err)
		require.Equal(t, "m|m", got)

		rows := listNotifications(t, dbosCtx, h.GetWorkflowID())
		require.Len(t, rows, 6000)
	})

	t.Run("MultiChunkFailureIsAtomic", func(t *testing.T) {
		h, err := RunWorkflow(dbosCtx, receiveOneShortWorkflow, "bulk-multichunk-atomic")
		require.NoError(t, err)

		msgs := make([]SendMessage, 6000)
		for i := range msgs {
			msgs[i] = SendMessage{DestinationID: h.GetWorkflowID(), Message: "should-rollback", Topic: "bulk-multichunk-atomic"}
		}
		msgs[len(msgs)-1].DestinationID = "does-not-exist"
		err = SendBulk(dbosCtx, msgs)
		require.ErrorIs(t, err, ErrNonExistentWorkflow)

		rows := listNotifications(t, dbosCtx, h.GetWorkflowID())
		require.Empty(t, rows, "first chunk must roll back when a later chunk fails")

		got, err := h.GetResult()
		require.NoError(t, err)
		require.Equal(t, "<timeout>", got, "valid destination must also roll back")
	})

	t.Run("DuplicateIdempotencyKeyRejected", func(t *testing.T) {
		err := SendBulk(dbosCtx, []SendMessage{
			{DestinationID: "dest", Message: "a", Topic: "t", IdempotencyKey: "dup"},
			{DestinationID: "dest", Message: "b", Topic: "t", IdempotencyKey: "dup"},
		})
		require.ErrorIs(t, err, ErrInvalidOption)
		require.Contains(t, err.Error(), "duplicate idempotency keys")
	})

	t.Run("SameKeyTwoDestsRejected", func(t *testing.T) {
		err := SendBulk(dbosCtx, []SendMessage{
			{DestinationID: "dest-a", Message: "a", Topic: "t", IdempotencyKey: "shared"},
			{DestinationID: "dest-b", Message: "b", Topic: "t", IdempotencyKey: "shared"},
		})
		require.ErrorIs(t, err, ErrInvalidOption)
		require.Contains(t, err.Error(), "duplicate idempotency keys")
	})

	t.Run("EmptySlice", func(t *testing.T) {
		require.NoError(t, SendBulk(dbosCtx, nil))
		require.NoError(t, SendBulk(dbosCtx, []SendMessage{}))

		h, err := RunWorkflow(dbosCtx, sendBulkWorkflow, sendBulkWorkflowInput{})
		require.NoError(t, err)
		got, err := h.GetResult()
		require.NoError(t, err)
		require.Equal(t, "sent", got)
		steps, err := GetWorkflowSteps(dbosCtx, h.GetWorkflowID())
		require.NoError(t, err)
		require.Len(t, steps, 1)
		require.Equal(t, "DBOS.sendBulk", steps[0].StepName)
	})

	t.Run("RecordsOneStep", func(t *testing.T) {
		h, err := RunWorkflow(dbosCtx, receiveOneShortWorkflow, "bulk-step")
		require.NoError(t, err)

		sendH, err := RunWorkflow(dbosCtx, sendBulkWorkflow, sendBulkWorkflowInput{
			DestinationID: h.GetWorkflowID(),
			Topic:         "bulk-step",
			Messages:      []string{"1", "2", "3"},
		})
		require.NoError(t, err)
		got, err := sendH.GetResult()
		require.NoError(t, err)
		require.Equal(t, "sent", got)

		steps, err := GetWorkflowSteps(dbosCtx, sendH.GetWorkflowID())
		require.NoError(t, err)
		require.Len(t, steps, 1, "expected one DBOS.sendBulk step for the whole batch")
		require.Equal(t, "DBOS.sendBulk", steps[0].StepName)

		gotRecv, err := h.GetResult()
		require.NoError(t, err)
		require.Contains(t, []string{"1", "2", "3"}, gotRecv)
	})

	t.Run("CannotCallFromStep", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, sendBulkInStepWorkflow, sendBulkWorkflowInput{
			DestinationID: "unused",
			Topic:         "bulk-in-step",
			Messages:      []string{"x"},
		})
		require.NoError(t, err)

		_, err = handle.GetResult()
		require.Error(t, err)
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected *Error, got %T", err)
		require.Equal(t, ErrorCodeStepExecution, dbosErr.Code)
		require.Contains(t, err.Error(), "cannot call SendBulk within a step")
	})

	t.Run("RejectsWithIdempotencyKeyOption", func(t *testing.T) {
		err := SendBulk(dbosCtx, []SendMessage{
			{DestinationID: "dest", Message: "m", Topic: "t"},
		}, WithIdempotencyKey("k"))
		require.ErrorIs(t, err, ErrInvalidOption)
		require.Contains(t, err.Error(), "WithIdempotencyKey is per-message; set SendMessage.IdempotencyKey when using SendBulk")
	})

	t.Run("RejectsTooManyMessages", func(t *testing.T) {
		msgs := make([]SendMessage, MaxSendBulkMessages+1)
		for i := range msgs {
			msgs[i] = SendMessage{DestinationID: "does-not-exist", Message: "m", Topic: "t"}
		}
		err := SendBulk(dbosCtx, msgs)
		require.ErrorIs(t, err, ErrInvalidOption)
		require.Contains(t, err.Error(), fmt.Sprintf("SendBulk accepts at most %d messages", MaxSendBulkMessages))
	})

	t.Run("ReplayDoesNotResend", func(t *testing.T) {
		h, err := RunWorkflow(dbosCtx, receiveTwiceShortWorkflow, "bulk-replay")
		require.NoError(t, err)

		sendH, err := RunWorkflow(dbosCtx, sendBulkWorkflow, sendBulkWorkflowInput{
			DestinationID: h.GetWorkflowID(),
			Topic:         "bulk-replay",
			Messages:      []string{"a", "b"},
		})
		require.NoError(t, err)
		_, err = sendH.GetResult()
		require.NoError(t, err)

		before := listNotifications(t, dbosCtx, h.GetWorkflowID())
		require.Len(t, before, 2)

		setWorkflowStatusPending(t, dbosCtx, sendH.GetWorkflowID())
		recovered, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err)
		var recoveredSend WorkflowHandle[any]
		for _, handle := range recovered {
			if handle.GetWorkflowID() == sendH.GetWorkflowID() {
				recoveredSend = handle
				break
			}
		}
		require.NotNil(t, recoveredSend, "expected recovered send workflow")
		_, err = recoveredSend.GetResult()
		require.NoError(t, err)

		after := listNotifications(t, dbosCtx, h.GetWorkflowID())
		require.Len(t, after, 2, "recovery must not insert the batch again")

		got, err := h.GetResult()
		require.NoError(t, err)
		require.Contains(t, []string{"a|b", "b|a"}, got)
	})
}

// notificationPayloads returns the decoded string messages sent to workflowID.
func notificationPayloads(t *testing.T, ctx Context, workflowID string) []string {
	t.Helper()
	rows := listNotifications(t, ctx, workflowID)
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		raw, err := base64.StdEncoding.DecodeString(row.Message)
		require.NoError(t, err)
		var msg string
		require.NoError(t, json.Unmarshal(raw, &msg))
		out = append(out, msg)
	}
	return out
}

// TestSendToForks verifies WithSendToForks on Send and SendBulk delivers each message
// to the destination and every workflow recursively forked from it, and only
// that subtree.
func TestSendToForks(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	forkable := func(ctx Context, _ string) (string, error) {
		return "ok", nil
	}
	sendToForksWorkflow := func(ctx Context, destinationID string) (string, error) {
		if err := Send(ctx, destinationID, "once", "send-forks-recovery", WithSendToForks()); err != nil {
			return "", err
		}
		return "sent", nil
	}
	sendBulkToForksWorkflow := func(ctx Context, destinations []string) (string, error) {
		messages := make([]SendMessage, len(destinations))
		for i, id := range destinations {
			messages[i] = SendMessage{DestinationID: id, Message: "bulk-" + id, Topic: "send-forks-bulk-wf"}
		}
		if err := SendBulk(ctx, messages, WithSendToForks()); err != nil {
			return "", err
		}
		return "sent", nil
	}
	RegisterWorkflow(dbosCtx, forkable)
	RegisterWorkflow(dbosCtx, sendToForksWorkflow, WithWorkflowName("send-to-forks-workflow"))
	RegisterWorkflow(dbosCtx, sendBulkToForksWorkflow, WithWorkflowName("send-bulk-to-forks-workflow"))
	require.NoError(t, Launch(dbosCtx))

	runRoot := func(t *testing.T) string {
		t.Helper()
		h, err := RunWorkflow(dbosCtx, forkable, "")
		require.NoError(t, err)
		_, err = h.GetResult()
		require.NoError(t, err)
		return h.GetWorkflowID()
	}
	forkFrom := func(t *testing.T, id string) string {
		t.Helper()
		h, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: id})
		require.NoError(t, err)
		_, err = h.GetResult()
		require.NoError(t, err)
		status, err := h.GetStatus()
		require.NoError(t, err)
		require.Equal(t, id, status.ForkedFrom)
		return h.GetWorkflowID()
	}

	// root, its fork, and a fork of that fork.
	type forkTree struct {
		root, fork, forkFork string
	}
	grow := func(t *testing.T) forkTree {
		t.Helper()
		root := runRoot(t)
		f := forkFrom(t, root)
		return forkTree{root: root, fork: f, forkFork: forkFrom(t, f)}
	}
	assertMessages := func(t *testing.T, id string, want ...string) {
		t.Helper()
		require.ElementsMatch(t, want, notificationPayloads(t, dbosCtx, id))
	}
	assertOneMessageUUID := func(t *testing.T, key, id string) {
		t.Helper()
		n := rawQueryInt(t, dbosCtx, `SELECT COUNT(*) FROM %snotifications WHERE message_uuid = $1`, key+"::"+id)
		require.Equal(t, 1, n, "idempotency key should address %s once", id)
	}

	t.Run("Send", func(t *testing.T) {
		a := grow(t)
		// An unrelated workflow and its fork must not receive the message.
		c := runRoot(t)
		cFork := forkFrom(t, c)

		key := "send-fork-key"
		require.NoError(t, Send(dbosCtx, a.root, "to-a", "send-forks", WithSendToForks(), WithIdempotencyKey(key)))

		assertMessages(t, a.root, "to-a")
		assertMessages(t, a.fork, "to-a")
		assertMessages(t, a.forkFork, "to-a")
		assertMessages(t, c)
		assertMessages(t, cFork)
		for _, id := range []string{a.root, a.fork, a.forkFork} {
			assertOneMessageUUID(t, key, id)
		}

		// The same key is one message per recipient, including the forks.
		require.NoError(t, Send(dbosCtx, a.root, "again", "send-forks", WithSendToForks(), WithIdempotencyKey(key)))
		assertMessages(t, a.root, "to-a")
		assertMessages(t, a.fork, "to-a")
		assertMessages(t, a.forkFork, "to-a")
	})

	t.Run("SendSkipsForksWithoutOption", func(t *testing.T) {
		d := grow(t)
		require.NoError(t, Send(dbosCtx, d.root, "only-root", "send-noforks"))
		assertMessages(t, d.root, "only-root")
		assertMessages(t, d.fork)
		assertMessages(t, d.forkFork)
	})

	t.Run("SendBulk", func(t *testing.T) {
		a := grow(t)
		b := runRoot(t)
		bFork := forkFrom(t, b)
		c := runRoot(t)
		cFork := forkFrom(t, c)

		key := "bulk-fork-key"
		require.NoError(t, SendBulk(dbosCtx, []SendMessage{
			{DestinationID: a.root, Message: "to-a", Topic: "bulk-forks", IdempotencyKey: key},
			{DestinationID: b, Message: "to-b", Topic: "bulk-forks"},
		}, WithSendToForks()))

		// Each destination reaches only its own fork subtree.
		assertMessages(t, a.root, "to-a")
		assertMessages(t, a.fork, "to-a")
		assertMessages(t, a.forkFork, "to-a")
		assertMessages(t, b, "to-b")
		assertMessages(t, bFork, "to-b")
		assertMessages(t, c)
		assertMessages(t, cFork)
		for _, id := range []string{a.root, a.fork, a.forkFork} {
			assertOneMessageUUID(t, key, id)
		}

		before := rawQueryInt(t, dbosCtx, `SELECT COUNT(*) FROM %snotifications`)
		require.NoError(t, SendBulk(dbosCtx, []SendMessage{
			{DestinationID: a.root, Message: "x", Topic: "bulk-forks", IdempotencyKey: key},
		}, WithSendToForks()))
		after := rawQueryInt(t, dbosCtx, `SELECT COUNT(*) FROM %snotifications`)
		require.Equal(t, before, after, "resending with the same key must not insert again")
		assertMessages(t, a.root, "to-a")
		assertMessages(t, a.forkFork, "to-a")
	})

	t.Run("RecoveryDoesNotResend", func(t *testing.T) {
		a := grow(t)
		sendH, err := RunWorkflow(dbosCtx, sendToForksWorkflow, a.root)
		require.NoError(t, err)
		got, err := sendH.GetResult()
		require.NoError(t, err)
		require.Equal(t, "sent", got)

		assertMessages(t, a.root, "once")
		assertMessages(t, a.fork, "once")
		assertMessages(t, a.forkFork, "once")

		setWorkflowStatusPending(t, dbosCtx, sendH.GetWorkflowID())
		recovered, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err)
		var recoveredSend WorkflowHandle[any]
		for _, handle := range recovered {
			if handle.GetWorkflowID() == sendH.GetWorkflowID() {
				recoveredSend = handle
				break
			}
		}
		require.NotNil(t, recoveredSend, "expected recovered send workflow")
		_, err = recoveredSend.GetResult()
		require.NoError(t, err)

		assertMessages(t, a.root, "once")
		assertMessages(t, a.fork, "once")
		assertMessages(t, a.forkFork, "once")
	})

	t.Run("SendBulkWithinWorkflow", func(t *testing.T) {
		a := grow(t)
		b := runRoot(t)
		bFork := forkFrom(t, b)
		c := runRoot(t)
		cFork := forkFrom(t, c)

		h, err := RunWorkflow(dbosCtx, sendBulkToForksWorkflow, []string{a.root, b})
		require.NoError(t, err)
		got, err := h.GetResult()
		require.NoError(t, err)
		require.Equal(t, "sent", got)

		assertMessages(t, a.root, "bulk-"+a.root)
		assertMessages(t, a.fork, "bulk-"+a.root)
		assertMessages(t, a.forkFork, "bulk-"+a.root)
		assertMessages(t, b, "bulk-"+b)
		assertMessages(t, bFork, "bulk-"+b)
		assertMessages(t, c)
		assertMessages(t, cFork)

		// The whole batch, fan-out included, is one recorded step.
		steps, err := GetWorkflowSteps(dbosCtx, h.GetWorkflowID())
		require.NoError(t, err)
		require.Len(t, steps, 1)
		require.Equal(t, sendBulkStepName, steps[0].StepName)
	})

	t.Run("SendTransactionRollsBack", func(t *testing.T) {
		a := grow(t)
		sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		tx, err := sysDB.Pool().BeginTx(context.Background(), TxOptions{})
		require.NoError(t, err)
		defer tx.Rollback(context.Background())

		require.NoError(t, Send(dbosCtx, a.root, "rolled-back", "send-forks-tx", WithSendToForks(), WithSendTransaction(tx)))

		// The destination and its forks are written on the caller's transaction.
		q := sysDB.Dialect().RewriteQuery(fmt.Sprintf(
			`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid IN ($1, $2, $3)`,
			sysDB.Dialect().SchemaPrefix(sysDB.Schema())))
		var n int
		require.NoError(t, tx.QueryRow(context.Background(), q, a.root, a.fork, a.forkFork).Scan(&n))
		require.Equal(t, 3, n, "send transaction should see one row per recipient")

		require.NoError(t, tx.Rollback(context.Background()))
		assertMessages(t, a.root)
		assertMessages(t, a.fork)
		assertMessages(t, a.forkFork)
	})

	t.Run("ForkCycle", func(t *testing.T) {
		// Fork a -> b, delete a, then fork b back as a: a.forked_from = b and
		// b.forked_from = a. The lookup must terminate and reach both.
		a := runRoot(t)
		b := forkFrom(t, a)
		require.NoError(t, DeleteWorkflows(dbosCtx, []string{a}))
		h, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: b, ForkedWorkflowID: a})
		require.NoError(t, err)
		_, err = h.GetResult()
		require.NoError(t, err)
		status, err := h.GetStatus()
		require.NoError(t, err)
		require.Equal(t, b, status.ForkedFrom)

		done := make(chan error, 1)
		go func() { done <- Send(dbosCtx, a, "cycle", "send-forks-cycle", WithSendToForks()) }()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(30 * time.Second):
			t.Fatal("send to a fork cycle did not return")
		}
		assertMessages(t, a, "cycle")
		assertMessages(t, b, "cycle")
	})
}

var (
	setEventStart                 = NewEvent()
	setSecondEventSignal          = NewEvent()
	setThirdEventSignal           = NewEvent()
	getEventWorkflowStartedSignal = NewEvent()
	firstEventSetSignal           = NewEvent()
	secondEventSetSignal          = NewEvent()
	thirdEventSetSignal           = NewEvent()
)

type setEventWorkflowInput struct {
	Key     string
	Message string
}

func setEventWorkflow(ctx Context, input setEventWorkflowInput) (string, error) {
	err := SetEvent(ctx, input.Key, input.Message)
	if err != nil {
		return "", err
	}
	setEventStart.Set()
	return "event-set", nil
}

type getEventWorkflowInput struct {
	TargetWorkflowID string
	Key              string
}

func getEventWorkflow(ctx Context, input getEventWorkflowInput) (string, error) {
	getEventWorkflowStartedSignal.Set()
	result, err := GetEvent[string](ctx, input.TargetWorkflowID, input.Key, 3*time.Second)
	if err != nil {
		return "", err
	}
	return result, nil
}

func setTwoEventsWorkflow(ctx Context, input setEventWorkflowInput) (string, error) {
	// Set the first event
	err := SetEvent(ctx, "event", "first-event-message")
	if err != nil {
		return "", err
	}
	firstEventSetSignal.Set()

	// Wait for external signal before setting the second event
	setSecondEventSignal.Wait()

	// Set the second event
	err = SetEvent(ctx, "event", "second-event-message")
	if err != nil {
		return "", err
	}
	secondEventSetSignal.Set()

	setThirdEventSignal.Wait()

	// Set the third event
	err = SetEvent(ctx, "anotherevent", "third-event-message")
	if err != nil {
		return "", err
	}
	thirdEventSetSignal.Set()

	return "two-events-set", nil
}

func setEventIdempotencyWorkflow(ctx Context, input setEventWorkflowInput) (string, error) {
	err := SetEvent(ctx, input.Key, input.Message)
	if err != nil {
		return "", err
	}
	return "idempotent-set-completed", nil
}

func getEventIdempotencyWorkflow(ctx Context, input setEventWorkflowInput) (string, error) {
	result, err := GetEvent[string](ctx, input.Key, input.Message, 3*time.Second)
	if err != nil {
		return "", err
	}
	return result, nil
}

func getEventForkReplayWorkflow(ctx Context, input getEventWorkflowInput) (string, error) {
	return GetEvent[string](ctx, input.TargetWorkflowID, input.Key, 60*time.Minute)
}

// setManyEventsWorkflow sets one event per (key, value) pair, so a single
// workflow ID can back concurrent getters spread across several keys.
type setManyEventsInput struct {
	Values map[string]string
}

func setManyEventsWorkflow(ctx Context, input setManyEventsInput) (string, error) {
	for key, value := range input.Values {
		if err := SetEvent(ctx, key, value); err != nil {
			return "", err
		}
	}
	return "many-events-set", nil
}

func TestSetGetEvent(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Register all set/get event workflows with executor
	RegisterWorkflow(dbosCtx, setEventWorkflow)
	RegisterWorkflow(dbosCtx, getEventWorkflow)
	RegisterWorkflow(dbosCtx, setTwoEventsWorkflow)
	RegisterWorkflow(dbosCtx, setEventIdempotencyWorkflow)
	RegisterWorkflow(dbosCtx, getEventIdempotencyWorkflow)
	RegisterWorkflow(dbosCtx, getEventForkReplayWorkflow)
	RegisterWorkflow(dbosCtx, setManyEventsWorkflow)

	Launch(dbosCtx)

	t.Run("SetGetEventFromWorkflow", func(t *testing.T) {
		// Clear all signal events before starting
		setSecondEventSignal.Clear()
		setThirdEventSignal.Clear()
		firstEventSetSignal.Clear()
		secondEventSetSignal.Clear()
		thirdEventSetSignal.Clear()

		setWorkflowID := uuid.NewString()

		// Start the workflow that sets events first
		setHandle, err := RunWorkflow(dbosCtx, setTwoEventsWorkflow, setEventWorkflowInput{
			Key:     setWorkflowID,
			Message: "unused",
		}, WithWorkflowID(setWorkflowID))
		require.NoError(t, err, "failed to start set two events workflow")

		// Define test cases for the three events
		testCases := []struct {
			name           string
			key            string
			expectedValue  string
			setEventSignal *Event
			eventSetSignal *Event
		}{
			{
				name:           "first",
				key:            "event",
				expectedValue:  "first-event-message",
				setEventSignal: nil, // First event is set immediately
				eventSetSignal: firstEventSetSignal,
			},
			{
				name:           "second",
				key:            "event",
				expectedValue:  "second-event-message",
				setEventSignal: setSecondEventSignal,
				eventSetSignal: secondEventSetSignal,
			},
			{
				name:           "third",
				key:            "anotherevent",
				expectedValue:  "third-event-message",
				setEventSignal: setThirdEventSignal,
				eventSetSignal: thirdEventSetSignal,
			},
		}

		var getEventHandles []WorkflowHandle[string]

		// Loop through test cases
		for _, tc := range testCases {
			// If this event requires a signal to be set, signal the set workflow
			if tc.setEventSignal != nil {
				tc.setEventSignal.Set()
			}

			// Wait for the event to be set by the set workflow
			tc.eventSetSignal.Wait()

			// Now start the get event workflow - the event is already set, so sleep will not happen
			getEventHandle, err := RunWorkflow(dbosCtx, getEventWorkflow, getEventWorkflowInput{
				TargetWorkflowID: setWorkflowID,
				Key:              tc.key,
			})
			require.NoError(t, err, "failed to start get %s event workflow", tc.name)
			getEventHandles = append(getEventHandles, getEventHandle)

			// Verify we can get the event
			message, err := getEventHandle.GetResult()
			require.NoError(t, err, "failed to get result from %s event workflow", tc.name)
			assert.Equal(t, tc.expectedValue, message, "expected %s message to be '%s'", tc.name, tc.expectedValue)
		}

		// Wait for the set workflow to complete
		result, err := setHandle.GetResult()
		require.NoError(t, err, "failed to get result from set two events workflow")
		assert.Equal(t, "two-events-set", result, "expected result to be 'two-events-set'")

		// Verify step counting for setTwoEventsWorkflow (calls SetEvent 3 times)
		setSteps, err := GetWorkflowSteps(dbosCtx, setHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps for set two events workflow")
		require.Len(t, setSteps, 3, "expected 3 steps in set two events workflow (3 SetEvent calls), got %d", len(setSteps))
		for i, step := range setSteps {
			assert.Equal(t, i, step.StepID, "expected step %d to have StepID %d", i, i)
			assert.Equal(t, "DBOS.setEvent", step.StepName, "expected step %d to have StepName 'DBOS.setEvent'", i)
			require.False(t, step.StartedAt.IsZero(), "expected setEvent step %d to have StartedAt set", i)
			require.False(t, step.CompletedAt.IsZero(), "expected setEvent step %d to have CompletedAt set", i)
			require.True(t, step.CompletedAt.After(step.StartedAt) || step.CompletedAt.Equal(step.StartedAt),
				"expected setEvent step %d CompletedAt to be after or equal to StartedAt", i)
		}

		// Verify step counting for all get event workflows (all should have only 1 step, no sleep)
		for i, getEventHandle := range getEventHandles {
			steps, err := GetWorkflowSteps(dbosCtx, getEventHandle.GetWorkflowID())
			require.NoError(t, err, "failed to get workflow steps for get event workflow %d", i)
			require.Len(t, steps, 1, "expected 1 step in get event workflow %d (getEvent only, no sleep), got %d", i, len(steps))
			assert.Equal(t, 0, steps[0].StepID, "expected step to have StepID 0")
			assert.Equal(t, "DBOS.getEvent", steps[0].StepName, "expected step to have StepName 'DBOS.getEvent'")
			require.False(t, steps[0].StartedAt.IsZero(), "expected getEvent step to have StartedAt set")
			require.False(t, steps[0].CompletedAt.IsZero(), "expected getEvent step to have CompletedAt set")
			require.True(t, steps[0].CompletedAt.After(steps[0].StartedAt) || steps[0].CompletedAt.Equal(steps[0].StartedAt),
				"expected getEvent step CompletedAt to be after or equal to StartedAt")
		}
	})

	t.Run("GetEventFromOutsideWorkflow", func(t *testing.T) {
		// Start a workflow that sets an event
		setHandle, err := RunWorkflow(dbosCtx, setEventWorkflow, setEventWorkflowInput{
			Key:     "test-key",
			Message: "test-message",
		})
		if err != nil {
			t.Fatalf("failed to start set event workflow: %v", err)
		}

		// Wait for the event to be set
		_, err = setHandle.GetResult()
		if err != nil {
			t.Fatalf("failed to get result from set event workflow: %v", err)
		}

		// Start a workflow that gets the event from outside the original workflow
		message, err := GetEvent[string](dbosCtx, setHandle.GetWorkflowID(), "test-key", 3*time.Second)
		if err != nil {
			t.Fatalf("failed to get event from outside workflow: %v", err)
		}
		if message != "test-message" {
			t.Fatalf("expected received message to be 'test-message', got '%s'", message)
		}

		// Verify step counting for setEventWorkflow (calls SetEvent 1 time)
		setSteps, err := GetWorkflowSteps(dbosCtx, setHandle.GetWorkflowID())
		if err != nil {
			t.Fatalf("failed to get workflow steps for set event workflow: %v", err)
		}
		require.Len(t, setSteps, 1, "expected 1 step in set event workflow (1 SetEvent call), got %d", len(setSteps))
		if setSteps[0].StepID != 0 {
			t.Fatalf("expected step to have StepID 0, got %d", setSteps[0].StepID)
		}
		if setSteps[0].StepName != "DBOS.setEvent" {
			t.Fatalf("expected step to have StepName 'DBOS.setEvent', got '%s'", setSteps[0].StepName)
		}
		require.False(t, setSteps[0].StartedAt.IsZero(), "expected setEvent step to have StartedAt set")
		require.False(t, setSteps[0].CompletedAt.IsZero(), "expected setEvent step to have CompletedAt set")
		require.True(t, setSteps[0].CompletedAt.After(setSteps[0].StartedAt) || setSteps[0].CompletedAt.Equal(setSteps[0].StartedAt),
			"expected setEvent step CompletedAt to be after or equal to StartedAt")
	})

	t.Run("GetEventTimeout", func(t *testing.T) {
		// Try to get an event from a non-existent workflow
		nonExistentID := uuid.NewString()
		_, err := GetEvent[string](dbosCtx, nonExistentID, "test-key", 3*time.Second)
		require.Error(t, err, "expected timeout error when getting event from non-existent workflow, but got none")

		// Check that the error is a ErrorCodeTimeout
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeTimeout, dbosErr.Code, "expected ErrorCodeTimeout code")
		require.Contains(t, err.Error(), "no event found for key 'test-key' within 3s", "expected error message to contain 'no event found for key 'test-key' within 3s'")

		// Try to get an event from an existing workflow but with a key that doesn't exist
		setHandle, err := RunWorkflow(dbosCtx, setEventWorkflow, setEventWorkflowInput{
			Key:     "test-key",
			Message: "test-message",
		})
		require.NoError(t, err, "failed to set event")
		_, err = setHandle.GetResult()
		require.NoError(t, err, "failed to get result from set event workflow")
		_, err = GetEvent[string](dbosCtx, setHandle.GetWorkflowID(), "non-existent-key", 3*time.Second)
		require.Error(t, err, "expected timeout error when getting event with non-existent key, but got none")
		require.Contains(t, err.Error(), "no event found for key 'non-existent-key' within 3s", "expected error message to contain 'no event found for key 'non-existent-key' within 3s'")

		// Check that the error is a ErrorCodeTimeout
		dbosErr, ok = err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeTimeout, dbosErr.Code, "expected ErrorCodeTimeout code")
		require.Contains(t, err.Error(), "no event found for key 'non-existent-key' within 3s", "expected error message to contain 'no event found for key 'non-existent-key' within 3s'")
	})

	t.Run("GetEventTimeoutInWorkflow", func(t *testing.T) {
		// GetEvent waits and times out inside a workflow: the timeout error is
		// checkpointed on the getEvent step and a sleep step records the deadline.
		getHandle, err := RunWorkflow(dbosCtx, getEventWorkflow, getEventWorkflowInput{
			TargetWorkflowID: uuid.NewString(),
			Key:              "no-such-key",
		})
		require.NoError(t, err, "failed to start get event workflow")
		_, err = getHandle.GetResult()
		require.Error(t, err, "expected timeout error")
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeTimeout, dbosErr.Code, "expected ErrorCodeTimeout code")
		require.Contains(t, err.Error(), "no event found for key 'no-such-key'")

		steps, err := GetWorkflowSteps(dbosCtx, getHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 2, "expected 2 steps (getEvent that timed out and its sleep), got %d", len(steps))
		require.Equal(t, "DBOS.getEvent", steps[0].StepName, "expected step 0 to have StepName 'DBOS.getEvent'")
		require.NotNil(t, steps[0].Error, "expected getEvent step to record the timeout error")
		require.Contains(t, steps[0].Error.Error(), "no event found for key 'no-such-key'")
		require.Equal(t, "DBOS.sleep", steps[1].StepName, "expected step 1 to have StepName 'DBOS.sleep'")
		// The step starts before it reads the clock, so a deadline rounded up is past the start plus the timeout.
		assert.Greater(t, sleepStepDeadlineMs(t, steps[1]), steps[1].StartedAt.UnixMilli()+(3*time.Second).Milliseconds(),
			"the recorded deadline is rounded up")

		// Fork past both steps: the checkpointed timeout error must round-trip through
		// the recorded errStr with its concrete type and code preserved.
		forkedHandle, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: getHandle.GetWorkflowID(), StartStep: 2})
		require.NoError(t, err, "failed to fork get event workflow")
		_, err = forkedHandle.GetResult()
		require.Error(t, err, "expected replayed timeout error")
		dbosErr, ok = err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeTimeout, dbosErr.Code, "expected ErrorCodeTimeout code")
		require.Contains(t, err.Error(), "no event found for key 'no-such-key'")
	})

	t.Run("GetEventForkReplay", func(t *testing.T) {
		setHandle, err := RunWorkflow(dbosCtx, setEventWorkflow, setEventWorkflowInput{
			Key:     "fork-replay-key",
			Message: "fork-me",
		})
		require.NoError(t, err, "failed to start set event workflow")
		_, err = setHandle.GetResult()
		require.NoError(t, err, "failed to get result from set event workflow")

		getHandle, err := RunWorkflow(dbosCtx, getEventForkReplayWorkflow, getEventWorkflowInput{
			TargetWorkflowID: setHandle.GetWorkflowID(),
			Key:              "fork-replay-key",
		})
		require.NoError(t, err, "failed to start get event workflow")
		result, err := getHandle.GetResult()
		require.NoError(t, err, "failed to get result from get event workflow")
		require.Equal(t, "fork-me", result)

		originalSteps, err := GetWorkflowSteps(dbosCtx, getHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, originalSteps, 1, "expected only the getEvent step when the event was already set")

		// Fork past the getEvent step: its checkpoint is copied and the getEvent must replay
		// from it, without waiting (the timeout is 60 minutes) and without recording new steps.
		start := time.Now()
		forkedHandle, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: getHandle.GetWorkflowID(), StartStep: 2})
		require.NoError(t, err, "failed to fork get event workflow")
		forkedResult, err := forkedHandle.GetResult()
		require.NoError(t, err, "failed to get result from forked get event workflow")
		require.Equal(t, "fork-me", forkedResult, "forked getEvent should replay the checkpointed value")
		require.Less(t, time.Since(start), 30*time.Second, "forked getEvent replay should not wait on the timeout")

		forkedSteps, err := GetWorkflowSteps(dbosCtx, forkedHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get forked workflow steps")
		require.Len(t, forkedSteps, 1, "getEvent replay must not record extra steps")
		require.Equal(t, "DBOS.getEvent", forkedSteps[0].StepName)
	})

	t.Run("SetGetEventMustRunInsideWorkflows", func(t *testing.T) {
		// Attempt to run SetEvent outside of a workflow context
		err := SetEvent(dbosCtx, "test-key", "test-message")
		require.Error(t, err, "expected error when running SetEvent outside of workflow context, but got none")

		// Check the error type
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeStepExecution, dbosErr.Code)

		// Test the specific message from the error
		expectedMessagePart := "workflow state not found in context: are you running this step within a workflow?"
		require.Contains(t, err.Error(), expectedMessagePart)
	})

	t.Run("SetGetEventIdempotency", func(t *testing.T) {

		// Run set event workflow to completion first
		setHandle, err := RunWorkflow(dbosCtx, setEventIdempotencyWorkflow, setEventWorkflowInput{
			Key:     "idempotency-key",
			Message: "idempotency-message",
		})
		if err != nil {
			t.Fatalf("failed to start set event idempotency workflow: %v", err)
		}
		setResult, err := setHandle.GetResult()
		if err != nil {
			t.Fatalf("failed to get result from set event idempotency workflow: %v", err)
		}
		require.Equal(t, "idempotent-set-completed", setResult, "set workflow result")

		// Now start get event workflow (event is already set) and run to completion
		getHandle, err := RunWorkflow(dbosCtx, getEventIdempotencyWorkflow, setEventWorkflowInput{
			Key:     setHandle.GetWorkflowID(),
			Message: "idempotency-key",
		})
		if err != nil {
			t.Fatalf("failed to start get event idempotency workflow: %v", err)
		}
		getResult, err := getHandle.GetResult()
		if err != nil {
			t.Fatalf("failed to get result from get event idempotency workflow: %v", err)
		}
		require.Equal(t, "idempotency-message", getResult, "get workflow result (event content)")

		// Flip both workflow statuses to PENDING, then recover
		setWorkflowStatusPending(t, dbosCtx, setHandle.GetWorkflowID())
		setWorkflowStatusPending(t, dbosCtx, getHandle.GetWorkflowID())

		// Attempt recovering both workflows. Each should have exactly 1 step.
		recoveredHandles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "failed to recover pending workflows")
		require.Len(t, recoveredHandles, 2, "expected 2 recovered handles, got %d", len(recoveredHandles))

		// Verify step counts (1 step each: setEvent / getEvent)
		setSteps, err := GetWorkflowSteps(dbosCtx, setHandle.GetWorkflowID())
		require.NoError(t, err, "get steps for set event idempotency workflow")
		require.Len(t, setSteps, 1, "expected 1 step in set event idempotency workflow")
		require.Equal(t, 0, setSteps[0].StepID, "set step StepID")
		require.Equal(t, "DBOS.setEvent", setSteps[0].StepName, "set step StepName")
		require.False(t, setSteps[0].StartedAt.IsZero(), "setEvent step StartedAt set")
		require.False(t, setSteps[0].CompletedAt.IsZero(), "setEvent step CompletedAt set")

		getSteps, err := GetWorkflowSteps(dbosCtx, getHandle.GetWorkflowID())
		require.NoError(t, err, "get steps for get event idempotency workflow")
		require.Len(t, getSteps, 1, "expected 1 step in get event idempotency workflow")
		require.Equal(t, 0, getSteps[0].StepID, "get step StepID")
		require.Equal(t, "DBOS.getEvent", getSteps[0].StepName, "get step StepName")
		require.False(t, getSteps[0].StartedAt.IsZero(), "getEvent step StartedAt set")
		require.False(t, getSteps[0].CompletedAt.IsZero(), "getEvent step CompletedAt set")

		// Recovered handles must return the same results
		for _, recoveredHandle := range recoveredHandles {
			if recoveredHandle.GetWorkflowID() == setHandle.GetWorkflowID() {
				recoveredSetResult, err := recoveredHandle.GetResult()
				require.NoError(t, err, "recovered set workflow GetResult")
				require.Equal(t, "idempotent-set-completed", recoveredSetResult, "recovered set result")
			}
			if recoveredHandle.GetWorkflowID() == getHandle.GetWorkflowID() {
				recoveredGetResult, err := recoveredHandle.GetResult()
				require.NoError(t, err, "recovered get workflow GetResult")
				require.Equal(t, "idempotency-message", recoveredGetResult, "recovered get result (event content)")
			}
		}
	})

	t.Run("ConcurrentGetEvent", func(t *testing.T) {
		// Spread more getters than keys: several getters register on each key
		// (within-key concurrency) while distinct keys are independent (across-key
		// concurrency). Getters start before the events are set so they block rather
		// than taking the already-set fast path.
		setWorkflowID := uuid.NewString()
		const numKeys = 3
		const numGoroutines = 12 // > numKeys, so multiple getters land on each key
		keyFor := func(i int) string { return fmt.Sprintf("concurrent-event-key-%d", i%numKeys) }
		valueFor := func(key string) string { return "value-for-" + key }

		values := make(map[string]string, numKeys)
		for k := range numKeys {
			key := fmt.Sprintf("concurrent-event-key-%d", k)
			values[key] = valueFor(key)
		}

		var wg sync.WaitGroup
		errs := make(chan error, numGoroutines)
		wg.Add(numGoroutines)
		for i := range numGoroutines {
			go func(i int) {
				defer wg.Done()
				key := keyFor(i)
				res, err := GetEvent[string](dbosCtx, setWorkflowID, key, 30*time.Second)
				if err != nil {
					errs <- fmt.Errorf("goroutine %d (key %s): %w", i, key, err)
					return
				}
				if want := valueFor(key); res != want {
					errs <- fmt.Errorf("goroutine %d (key %s): expected %q, got %q", i, key, want, res)
				}
			}(i)
		}

		// Wait until every key has a registered waiter before setting the events.
		sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		require.Eventually(t, func() bool {
			for k := range numKeys {
				payload := fmt.Sprintf("%s::%s", setWorkflowID, fmt.Sprintf("concurrent-event-key-%d", k))
				if !sysDB.EventNotifier.Has(payload) {
					return false
				}
			}
			return true
		}, 5*time.Second, 10*time.Millisecond, "not all keys registered event waiters")

		setHandle, err := RunWorkflow(dbosCtx, setManyEventsWorkflow, setManyEventsInput{Values: values}, WithWorkflowID(setWorkflowID))
		require.NoError(t, err, "failed to start set-many-events workflow")
		_, err = setHandle.GetResult()
		require.NoError(t, err, "failed to get result from set-many-events workflow")

		wg.Wait()
		close(errs)
		for err := range errs {
			require.FailNow(t, "goroutine error", err)
		}
	})

	t.Run("GetEventMixedTimeoutAndDelivery", func(t *testing.T) {
		// On a single key, some waiters time out before the event is set and others
		// block long enough to receive it. A departing waiter must not disturb the
		// survivors: they must still receive the value once it is set, not return a
		// premature nil. (Regression test for the per-waiter notify fix.)
		setWorkflowID := uuid.NewString()
		key := "mixed-timeout-key"
		const numLong = 3
		const numShort = 3

		var longWg, shortWg sync.WaitGroup
		longErrs := make(chan error, numLong)
		shortErrs := make(chan error, numShort)

		// Long waiters register first.
		longWg.Add(numLong)
		for i := range numLong {
			go func(i int) {
				defer longWg.Done()
				res, err := GetEvent[string](dbosCtx, setWorkflowID, key, 30*time.Second)
				if err != nil {
					longErrs <- fmt.Errorf("long waiter %d: %w", i, err)
					return
				}
				if res != "mixed-value" {
					longErrs <- fmt.Errorf("long waiter %d: expected %q, got %q", i, "mixed-value", res)
				}
			}(i)
		}

		sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		payload := fmt.Sprintf("%s::%s", setWorkflowID, key)
		require.Eventually(t, func() bool {
			return sysDB.EventNotifier.Has(payload)
		}, 5*time.Second, 10*time.Millisecond, "long waiters never registered")

		// Short waiters register on the same key, then time out and leave.
		shortWg.Add(numShort)
		for i := range numShort {
			go func(i int) {
				defer shortWg.Done()
				_, err := GetEvent[string](dbosCtx, setWorkflowID, key, 300*time.Millisecond)
				if err == nil {
					shortErrs <- fmt.Errorf("short waiter %d: expected a timeout", i)
					return
				}
				dbosErr, ok := err.(*Error)
				if !ok || dbosErr.Code != ErrorCodeTimeout {
					shortErrs <- fmt.Errorf("short waiter %d: expected ErrorCodeTimeout, got %v", i, err)
				}
			}(i)
		}

		// Let the short waiters time out and leave before setting the event.
		shortWg.Wait()
		close(shortErrs)
		for err := range shortErrs {
			require.FailNow(t, "short waiter error", err)
		}

		setHandle, err := RunWorkflow(dbosCtx, setEventWorkflow, setEventWorkflowInput{
			Key:     key,
			Message: "mixed-value",
		}, WithWorkflowID(setWorkflowID))
		require.NoError(t, err, "failed to start set event workflow")
		_, err = setHandle.GetResult()
		require.NoError(t, err, "failed to get result from set event workflow")

		longWg.Wait()
		close(longErrs)
		for err := range longErrs {
			require.FailNow(t, "long waiter error", err)
		}
	})

	t.Run("GetEventSiblingCancellationDoesNotWakeOthers", func(t *testing.T) {
		// A sibling whose context is cancelled mid-wait must not wake the others into
		// returning early: the survivor still receives the value once it is set.
		setWorkflowID := uuid.NewString()
		key := "cancel-sibling-key"

		var survivorWg sync.WaitGroup
		survivorErr := make(chan error, 1)
		survivorWg.Add(1)
		go func() {
			defer survivorWg.Done()
			res, err := GetEvent[string](dbosCtx, setWorkflowID, key, 30*time.Second)
			if err != nil {
				survivorErr <- fmt.Errorf("survivor: %w", err)
				return
			}
			if res != "survivor-value" {
				survivorErr <- fmt.Errorf("survivor: expected %q, got %q", "survivor-value", res)
			}
		}()

		sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		payload := fmt.Sprintf("%s::%s", setWorkflowID, key)
		require.Eventually(t, func() bool {
			return sysDB.EventNotifier.Has(payload)
		}, 5*time.Second, 10*time.Millisecond, "survivor never registered")

		// A sibling on the same key that gets cancelled while waiting.
		cancelCtx, cancel := WithCancel(dbosCtx)
		siblingDone := make(chan struct{})
		go func() {
			defer close(siblingDone)
			_, _ = GetEvent[string](cancelCtx, setWorkflowID, key, 30*time.Second)
		}()
		// Wait until the sibling has actually registered, then cancel it.
		require.Eventually(t, func() bool {
			return sysDB.EventNotifier.WaiterCount(payload) == 2
		}, 5*time.Second, 10*time.Millisecond, "sibling never registered")
		cancel()
		<-siblingDone

		// The survivor must still be waiting; setting the event delivers it.
		setHandle, err := RunWorkflow(dbosCtx, setEventWorkflow, setEventWorkflowInput{
			Key:     key,
			Message: "survivor-value",
		}, WithWorkflowID(setWorkflowID))
		require.NoError(t, err, "failed to start set event workflow")
		_, err = setHandle.GetResult()
		require.NoError(t, err, "failed to get result from set event workflow")

		survivorWg.Wait()
		close(survivorErr)
		for err := range survivorErr {
			require.FailNow(t, "survivor error", err)
		}
	})
}

// Test workflows and steps for parameter mismatch validation
func conflictWorkflowA(dbosCtx Context, input string) (string, error) {
	return RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
		return conflictStepA(ctx)
	})
}

func conflictWorkflowB(dbosCtx Context, input string) (string, error) {
	return RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
		return conflictStepB(ctx)
	})
}

func conflictStepA(_ context.Context) (string, error) {
	return "step-a-result", nil
}

func conflictStepB(_ context.Context) (string, error) {
	return "step-b-result", nil
}

func workflowWithMultipleSteps(dbosCtx Context, input string) (string, error) {
	// First step
	result1, err := RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
		return conflictStepA(ctx)
	})
	if err != nil {
		return "", err
	}

	// Second step - this is where we'll test step name conflicts
	result2, err := RunAsStep(dbosCtx, func(ctx context.Context) (string, error) {
		return conflictStepB(ctx)
	})
	if err != nil {
		return "", err
	}

	return result1 + "-" + result2, nil
}

func TestWorkflowExecutionMismatch(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Register workflows for testing
	RegisterWorkflow(dbosCtx, conflictWorkflowA)
	RegisterWorkflow(dbosCtx, conflictWorkflowB)
	RegisterWorkflow(dbosCtx, workflowWithMultipleSteps)
	slack := &configuredNotifier{channel: "slack"}
	email := &configuredNotifier{channel: "email"}
	RegisterWorkflow(dbosCtx, slack.Send, WithInstance(slack))
	RegisterWorkflow(dbosCtx, email.Send, WithInstance(email))
	queue, err := RegisterQueue(dbosCtx, "execution-mismatch-queue")
	require.NoError(t, err)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	t.Run("WorkflowNameConflict", func(t *testing.T) {
		workflowID := uuid.NewString()

		// First, run conflictWorkflowA with a specific workflow ID
		handle, err := RunWorkflow(dbosCtx, conflictWorkflowA, "test-input", WithWorkflowID(workflowID))
		require.NoError(t, err, "failed to start first workflow")

		// Get the result to ensure it completes
		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from first workflow")
		require.Equal(t, "step-a-result", result)

		// Now try to run conflictWorkflowB with the same workflow ID
		// This should return a ErrorCodeUnexpectedWorkflow
		_, err = RunWorkflow(dbosCtx, conflictWorkflowB, "test-input", WithWorkflowID(workflowID))
		require.Error(t, err, "expected ErrorCodeUnexpectedWorkflow when running different workflow with same ID, but got none")

		// Check that it's the correct error type
		require.True(t, errors.Is(err, ErrUnexpectedWorkflow), "expected error to be ErrorCodeUnexpectedWorkflow, got %T", err)

		// Check that the error message contains the workflow names
		expectedMsgPart := "Workflow already exists with a different name"
		require.Contains(t, err.Error(), expectedMsgPart)
	})

	t.Run("ClassNameConflict", func(t *testing.T) {
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, slack.Send, "hi", WithWorkflowID(workflowID), WithRunInstance(slack))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		status, err := handle.GetStatus()
		require.NoError(t, err)
		require.NotEmpty(t, status.ClassName)

		_, err = Enqueue[string](dbosCtx, queue.GetName(), status.Name, "hi",
			WithEnqueueWorkflowID(workflowID), WithEnqueueClassName("OtherClass"), WithEnqueueConfigName("slack"))
		require.ErrorIs(t, err, ErrUnexpectedWorkflow)
		require.Contains(t, err.Error(), "Workflow already exists with a different class name: "+status.ClassName+", but the provided class name is: OtherClass")
	})

	// RunWorkflow stores the registry's class name, Enqueue by name stores none without WithEnqueueClassName.
	t.Run("UnsetClassNameMatchesAny", func(t *testing.T) {
		runFirstID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, slack.Send, "first", WithWorkflowID(runFirstID), WithRunInstance(slack))
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "slack: first", result)
		status, err := handle.GetStatus()
		require.NoError(t, err)
		require.NotEmpty(t, status.ClassName)

		enqueued, err := Enqueue[string](dbosCtx, queue.GetName(), status.Name, "second",
			WithEnqueueWorkflowID(runFirstID), WithEnqueueConfigName("slack"))
		require.NoError(t, err)
		result, err = enqueued.GetResult()
		require.NoError(t, err)
		require.Equal(t, "slack: first", result, "expected the existing workflow's result")

		enqueueFirstID := uuid.NewString()
		enqueued, err = Enqueue[string](dbosCtx, queue.GetName(), status.Name, "first",
			WithEnqueueWorkflowID(enqueueFirstID), WithEnqueueConfigName("slack"))
		require.NoError(t, err)
		result, err = enqueued.GetResult()
		require.NoError(t, err)
		require.Equal(t, "slack: first", result)
		enqueuedStatus, err := enqueued.GetStatus()
		require.NoError(t, err)
		require.Empty(t, enqueuedStatus.ClassName)

		handle, err = RunWorkflow(dbosCtx, slack.Send, "second", WithWorkflowID(enqueueFirstID), WithRunInstance(slack))
		require.NoError(t, err)
		result, err = handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "slack: first", result, "expected the existing workflow's result")
	})

	// A stored empty class name, config name or object counts as unset.
	t.Run("EmptyMatchesUnset", func(t *testing.T) {
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, conflictWorkflowA, "test-input", WithWorkflowID(workflowID))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		status, err := handle.GetStatus()
		require.NoError(t, err)

		_, err = Enqueue[string](dbosCtx, queue.GetName(), status.Name, "test-input",
			WithEnqueueWorkflowID(workflowID), WithEnqueueConfigName(""))
		require.NoError(t, err, "an empty config name must match an unset one")

		rawExec(t, dbosCtx, `UPDATE %sworkflow_status SET class_name = '', config_name = '', object_name = '', object_id = '' WHERE workflow_uuid = $1`, workflowID)
		_, err = RunWorkflow(dbosCtx, conflictWorkflowA, "test-input", WithWorkflowID(workflowID))
		require.NoError(t, err, "an unset config name and object must match empty ones")
		_, err = Enqueue[string](dbosCtx, queue.GetName(), status.Name, "test-input",
			WithEnqueueWorkflowID(workflowID), WithEnqueueClassName("OtherClass"))
		require.NoError(t, err, "a row with an empty class name must match any class name")
	})

	t.Run("ConfigNameConflict", func(t *testing.T) {
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, slack.Send, "hi", WithWorkflowID(workflowID), WithRunInstance(slack))
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "slack: hi", result)

		_, err = RunWorkflow(dbosCtx, email.Send, "hi", WithWorkflowID(workflowID), WithRunInstance(email))
		require.ErrorIs(t, err, ErrUnexpectedWorkflow)
		require.Contains(t, err.Error(), "Workflow already exists with a different config name: slack, but the provided config name is: email")
	})

	t.Run("ObjectConflict", func(t *testing.T) {
		// Nothing serves this queue: the row stays ENQUEUED.
		const objectQueue = "execution-mismatch-object-queue"
		workflowID := uuid.NewString()
		enqueue := func(opts ...EnqueueOption) error {
			_, err := Enqueue[string](dbosCtx, objectQueue, "Agent.onMessage", "x", append(opts, WithEnqueueWorkflowID(workflowID))...)
			return err
		}
		require.NoError(t, enqueue(WithEnqueueObject("Agent", "first")))
		require.NoError(t, enqueue(WithEnqueueObject("Agent", "first")), "the same object returns the existing workflow")

		// Without its recorded inputs, the row would keep any inputs a rejected start wrote.
		rawExec(t, dbosCtx, `DELETE FROM %sworkflow_input WHERE workflow_uuid = $1`, workflowID)
		for _, start := range []struct {
			opts     []EnqueueOption
			provided string
		}{
			{[]EnqueueOption{WithEnqueueObject("Agent", "second")}, "Agent/second"},
			{[]EnqueueOption{WithEnqueueObject("Other", "first")}, "Other/first"},
			{nil, "/"},
		} {
			tx, err := dbosCtx.(*dbosContext).systemDB.Pool().BeginTx(dbosCtx, TxOptions{})
			require.NoError(t, err)
			defer tx.Rollback(dbosCtx)
			err = enqueue(append(start.opts, WithEnqueueTransaction(tx))...)
			require.ErrorIs(t, err, ErrUnexpectedWorkflow)
			require.Contains(t, err.Error(), "Workflow already exists on a different durable object: Agent/first, but the provided object is: "+start.provided)
			// Commit anyway, as a caller that owns the transaction may.
			require.NoError(t, tx.Commit(dbosCtx))
			require.Nil(t, rawQueryString(t, dbosCtx, `SELECT MAX(inputs) FROM %sworkflow_input WHERE workflow_uuid = $1`, workflowID),
				"a rejected start must write no inputs")
		}
		require.NoError(t, CancelWorkflow(dbosCtx, workflowID))

		// A workflow on no object conflicts with a start on one.
		plainID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, conflictWorkflowA, "test-input", WithWorkflowID(plainID))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		status, err := handle.GetStatus()
		require.NoError(t, err)
		_, err = Enqueue[string](dbosCtx, queue.GetName(), status.Name, "test-input",
			WithEnqueueWorkflowID(plainID), WithEnqueueObject("Agent", "first"))
		require.ErrorIs(t, err, ErrUnexpectedWorkflow)
		require.Contains(t, err.Error(), "Workflow already exists on a different durable object: /, but the provided object is: Agent/first")
	})

	t.Run("RejectedStartWritesNoInputs", func(t *testing.T) {
		pool := dbosCtx.(*dbosContext).systemDB.Pool()
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, slack.Send, "hi", WithWorkflowID(workflowID), WithRunInstance(slack))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		stored, err := handle.GetStatus()
		require.NoError(t, err)

		// Without its recorded inputs, the row would keep any inputs a rejected start wrote.
		rawExec(t, dbosCtx, `DELETE FROM %sworkflow_input WHERE workflow_uuid = $1`, workflowID)
		// Each start differs in the field it is refused on and in every field checked after it.
		for _, start := range []struct{ name, className, configName, refusedOn string }{
			{"other-name", "OtherClass", "email", "name"},
			{stored.Name, "OtherClass", "email", "class name"},
			{stored.Name, stored.ClassName, "email", "config name"},
		} {
			tx, err := pool.BeginTx(dbosCtx, TxOptions{})
			require.NoError(t, err)
			defer tx.Rollback(dbosCtx)
			_, err = Enqueue[string](dbosCtx, queue.GetName(), start.name, "rejected-input",
				WithEnqueueWorkflowID(workflowID), WithEnqueueClassName(start.className), WithEnqueueConfigName(start.configName),
				WithEnqueueTransaction(tx))
			require.ErrorIs(t, err, ErrUnexpectedWorkflow)
			require.Contains(t, err.Error(), "Workflow already exists with a different "+start.refusedOn+":")
			// Commit anyway, as a caller that owns the transaction may.
			require.NoError(t, tx.Commit(dbosCtx))
			require.Nil(t, rawQueryString(t, dbosCtx, `SELECT MAX(inputs) FROM %sworkflow_input WHERE workflow_uuid = $1`, workflowID),
				"a rejected start must write no inputs")
		}
	})

	t.Run("StepNameConflict", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, workflowWithMultipleSteps, "test-input")
		require.NoError(t, err, "failed to start workflow")
		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from workflow")
		require.Equal(t, "step-a-result-step-b-result", result)

		// Check operation execution with a different step name for the same step ID
		workflowID := handle.GetWorkflowID()

		// This directly tests the CheckOperationExecution method with mismatched step name
		wrongStepName := "wrong-step-name"
		_, err = dbosCtx.(*dbosContext).systemDB.CheckOperationExecution(dbosCtx, sysdb.CheckOperationExecutionDBInput{
			WorkflowID: workflowID,
			StepID:     0,
			StepName:   wrongStepName,
		})

		require.Error(t, err, "expected ErrorCodeUnexpectedStep error when checking operation with wrong step name, but got none")

		// Check that it's the correct error type
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeUnexpectedStep, dbosErr.Code)

		// Check that the error message contains step information
		require.Contains(t, err.Error(), "Check that your workflow is deterministic")
		require.Contains(t, err.Error(), wrongStepName)
	})
}

func sleepRecoveryWorkflow(dbosCtx Context, duration time.Duration) (time.Duration, error) {
	return Sleep(dbosCtx, duration)
}

// sleepStepDeadlineMs returns the deadline a "DBOS.sleep" step recorded as its output.
func sleepStepDeadlineMs(t *testing.T, step StepInfo) int64 {
	t.Helper()
	require.Equal(t, "DBOS.sleep", step.StepName)
	output, ok := step.Output.(string)
	require.True(t, ok, "step %d output is %T", step.StepID, step.Output)
	deadlineMs, err := strconv.ParseInt(output, 10, 64)
	require.NoError(t, err)
	return deadlineMs
}

func TestSleep(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, sleepRecoveryWorkflow)

	// Sleeps many times and returns the smallest (time slept - time asked).
	const shortSleeps = 30
	shortSleepsWorkflow := func(ctx Context, asked time.Duration) (time.Duration, error) {
		shortest := time.Hour
		for range shortSleeps {
			start := time.Now()
			if _, err := Sleep(ctx, asked); err != nil {
				return 0, err
			}
			shortest = min(shortest, time.Since(start)-asked)
		}
		return shortest, nil
	}
	RegisterWorkflow(dbosCtx, shortSleepsWorkflow)

	// Cancelling Sleep's context mid-sleep should interrupt it and return the
	// partial duration actually slept (less than the full requested duration).
	sleepCancelWorkflow := func(ctx Context, _ string) (time.Duration, error) {
		cancelCtx, cancel := WithCancel(ctx)
		defer cancel()
		go func() {
			time.Sleep(500 * time.Millisecond)
			cancel()
		}()
		return Sleep(cancelCtx, time.Minute)
	}
	RegisterWorkflow(dbosCtx, sleepCancelWorkflow)

	// Sleeps a long time once released. Used by LostOwnershipParksAtSleep.
	staleSleepStarted := NewEvent()
	staleSleepRelease := make(chan struct{})
	staleSleepWorkflow := func(ctx Context, _ string) (string, error) {
		staleSleepStarted.Set()
		<-staleSleepRelease
		if _, err := Sleep(ctx, 20*time.Second); err != nil {
			return "", err
		}
		return "slept", nil
	}
	RegisterWorkflow(dbosCtx, staleSleepWorkflow)

	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	t.Run("SleepDurableRecovery", func(t *testing.T) {
		// Generous duration: recovery dispatches through the internal queue, so the
		// elapsed bound must absorb queue polling latency on top of the replay.
		sleepDuration := 5 * time.Second
		workflowID := uuid.NewString()

		handle1, err := RunWorkflow(dbosCtx, sleepRecoveryWorkflow, sleepDuration, WithWorkflowID(workflowID))
		require.NoError(t, err, "failed to start sleep recovery workflow")
		_, err = handle1.GetResult()
		require.NoError(t, err, "failed to get result from first run")

		setWorkflowStatusPending(t, dbosCtx, workflowID)

		// Run the workflow again; sleep step should be replayed from DB so return time is less than durable sleep
		startTime := time.Now()
		handles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "failed to start second sleep recovery workflow")
		require.Len(t, handles, 1, "expected 1 recovered handle")
		handle2 := handles[0]
		_, err = handle2.GetResult()
		require.NoError(t, err, "failed to get result from second run")
		elapsed := time.Since(startTime)
		assert.Less(t, elapsed, sleepDuration, "expected elapsed time to be less than sleep duration")

		// Verify the sleep step was recorded correctly
		steps, err := GetWorkflowSteps(dbosCtx, workflowID)
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 1, "expected 1 step (the sleep), got %d", len(steps))
		step := steps[0]
		assert.Equal(t, 0, step.StepID, "expected step to have StepID 0")
		assert.Equal(t, "DBOS.sleep", step.StepName, "expected step name to be 'DBOS.sleep'")
		assert.Nil(t, step.Error, "expected step to have no error")
		require.False(t, step.StartedAt.IsZero(), "expected sleep step to have StartedAt set")
		require.False(t, step.CompletedAt.IsZero(), "expected sleep step to have CompletedAt set")
		require.True(t, step.CompletedAt.After(step.StartedAt) || step.CompletedAt.Equal(step.StartedAt),
			"expected sleep step CompletedAt to be after or equal to StartedAt")
	})

	t.Run("SleepNeverEndsEarly", func(t *testing.T) {
		// The recorded wake time is whole milliseconds, rounded up.
		handle, err := RunWorkflow(dbosCtx, shortSleepsWorkflow, 20*time.Millisecond)
		require.NoError(t, err)
		shortest, err := handle.GetResult()
		require.NoError(t, err)
		assert.GreaterOrEqual(t, shortest, time.Duration(0), "a sleep waits at least the time asked, like time.Sleep")

		steps, err := GetWorkflowSteps(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err)
		require.Len(t, steps, shortSleeps)
		for _, step := range steps {
			assert.Equal(t, sleepStepDeadlineMs(t, step), step.CompletedAt.UnixMilli(), "step %d completes at its deadline", step.StepID)
		}
	})

	t.Run("SleepCannotBeCalledOutsideWorkflow", func(t *testing.T) {
		// Attempt to call Sleep outside of a workflow context
		_, err := Sleep(dbosCtx, 1*time.Second)
		require.Error(t, err, "expected error when calling Sleep outside of workflow context, but got none")

		// Check the error type
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeStepExecution, dbosErr.Code)

		// Test the specific message from the error
		expectedMessagePart := "workflow state not found in context: are you running this step within a workflow?"
		require.Contains(t, err.Error(), expectedMessagePart)
	})

	t.Run("SleepContextCancellation", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, sleepCancelWorkflow, "")
		require.NoError(t, err, "failed to start sleep workflow")

		slept, err := handle.GetResult()
		require.Error(t, err, "expected a cancellation error from the interrupted Sleep")
		assert.Less(t, slept, time.Minute, "expected interrupted Sleep to return a partial duration, got %v", slept)
	})

	t.Run("LostOwnershipParksAtSleep", func(t *testing.T) {
		// A stale execution reaching Sleep parks at its refused checkpoint instead
		// of sleeping the full duration.
		handle, err := RunWorkflow(dbosCtx, staleSleepWorkflow, "")
		require.NoError(t, err, "failed to start sleep workflow")
		wfID := handle.GetWorkflowID()
		staleSleepStarted.Wait()

		// The cancel ends this execution's ownership; the body is still running.
		require.NoError(t, CancelWorkflow(dbosCtx, wfID))
		close(staleSleepRelease)
		// Well inside the 20s it would otherwise sleep.
		require.Eventually(t, func() bool {
			return len(dbosCtx.(*dbosContext).activeExecutionsOf(wfID)) == 0
		}, 10*time.Second, 10*time.Millisecond, "the stale execution never parked")
		steps, err := GetWorkflowSteps(dbosCtx, wfID)
		require.NoError(t, err)
		require.Empty(t, steps, "the refused sleep must not be checkpointed")

		_, err = handle.GetResult()
		require.ErrorIs(t, err, ErrWorkflowCancelled)
	})
}

func TestWorkflowTimeout(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	waitForCancelWorkflow := func(ctx Context, _ string) (string, error) {
		// This workflow will wait indefinitely until it is cancelled
		<-ctx.Done()
		assert.True(t, errors.Is(ctx.Err(), context.Canceled) || errors.Is(ctx.Err(), context.DeadlineExceeded),
			"workflow was cancelled, but context error is not context.Canceled nor context.DeadlineExceeded: %v", ctx.Err())
		return "", ctx.Err()
	}
	RegisterWorkflow(dbosCtx, waitForCancelWorkflow)

	runWorkflowTimeout := func(t *testing.T) {
		// The reason this sequence works is that the timeout is so fast that the workflow AfterFunc
		// triggers as soon as it is set, likely even before the workflow goroutine is started
		// So we are almost guaranteed that the workflow will be cancelled before returning, hence GetStatus will show it as cancelled
		// Start a workflow that will wait indefinitely
		cancelCtx, cancelFunc := WithTimeout(dbosCtx, 1*time.Millisecond)
		defer cancelFunc() // Ensure we clean up the context
		handle, err := RunWorkflow(cancelCtx, waitForCancelWorkflow, "wait-for-cancel")
		require.NoError(t, err, "failed to start wait for cancel workflow")

		// The stored deadline is whole milliseconds, rounded up
		asked, _ := cancelCtx.Deadline()
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		assert.False(t, status.Deadline.Before(asked), "the stored deadline %v is before the deadline asked %v", status.Deadline, asked)

		// Wait for the workflow to complete and get the result
		result, err := handle.GetResult()
		assert.True(t, errors.Is(err, context.DeadlineExceeded), "Expected deadline exceeded error, got: %v", err)
		assert.Equal(t, "", result, "expected result to be an empty string")

		// Check the workflow status: should be cancelled
		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			require.NoError(t, err, "failed to get workflow status")
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 100*time.Millisecond, "workflow did not reach cancelled status in time")
	}

	wfcStart := NewEvent()
	wfcStop := NewEvent()
	waitForCancelWorkflowManual := func(ctx Context, _ string) (string, error) {
		// This workflow will wait indefinitely until it is cancelled
		<-ctx.Done()
		assert.True(t, errors.Is(ctx.Err(), context.Canceled) || errors.Is(ctx.Err(), context.DeadlineExceeded),
			"workflow was cancelled, but context error is not context.Canceled nor context.DeadlineExceeded: %v", ctx.Err())
		wfcStart.Set()
		wfcStop.Wait()
		return "", ctx.Err()
	}
	RegisterWorkflow(dbosCtx, waitForCancelWorkflowManual)

	runManuallyCancelWorkflow := func(t *testing.T) {
		// This test requires an event to prevent the workflow for returning before we GetStatus
		// This is because direct cancellation through the cancel function can happen faster than the timeout context AfterFunc
		// This is even more likely in contended environments with few CPU resources
		// When this happens, the workflow will complete first with an error status, and the AfterFunc cancelWorkflow will be a no-op
		// Thus the workflow status will be "Error" instead of "Cancelled" and the test fail
		cancelCtx, cancelFunc := WithTimeout(dbosCtx, 5*time.Hour)
		defer cancelFunc() // Ensure we clean up the context
		handle, err := RunWorkflow(cancelCtx, waitForCancelWorkflowManual, "manual-cancel")
		require.NoError(t, err, "failed to start manual cancel workflow")

		// Cancel the workflow manually
		cancelFunc()
		wfcStart.Wait()

		// Check the workflow status: should be cancelled
		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			require.NoError(t, err, "failed to get workflow status")
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 100*time.Millisecond, "workflow did not reach cancelled status in time")

		wfcStop.Set()

		result, err := handle.GetResult()
		assert.True(t, errors.Is(err, context.Canceled), "expected context.Canceled error, got: %v", err)
		assert.Equal(t, "", result, "expected result to be an empty string")
	}

	waitForCancelStep := func(ctx context.Context) (string, error) {
		// This step will trigger cancellation of the entire workflow context
		<-ctx.Done()
		if !errors.Is(ctx.Err(), context.Canceled) && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return "", fmt.Errorf("step was cancelled, but context error is not context.Canceled nor context.DeadlineExceeded: %v", ctx.Err())
		}
		return "", ctx.Err()
	}

	waitForCancelWorkflowWithStep := func(ctx Context, _ string) (string, error) {
		return RunAsStep(ctx, func(context context.Context) (string, error) {
			return waitForCancelStep(context)
		})
	}
	RegisterWorkflow(dbosCtx, waitForCancelWorkflowWithStep)

	runWorkflowWithStepTimeout := func(t *testing.T) {
		// Start a workflow that will run a step that triggers cancellation
		cancelCtx, cancelFunc := WithTimeout(dbosCtx, 100*time.Millisecond)
		defer cancelFunc() // Ensure we clean up the context
		handle, err := RunWorkflow(cancelCtx, waitForCancelWorkflowWithStep, "wf-with-step-timeout")
		require.NoError(t, err, "failed to start workflow with step timeout")

		// Wait for the workflow to complete and get the result
		result, err := handle.GetResult()
		assert.True(t, errors.Is(err, context.DeadlineExceeded), "Expected deadline exceeded error, got: %v", err)
		assert.Equal(t, "", result, "expected result to be an empty string")

		// Check the workflow status: should be cancelled
		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			require.NoError(t, err, "failed to get workflow status")
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 100*time.Millisecond, "workflow did not reach cancelled status in time")
	}

	waitForCancelWorkflowWithStepAfterCancel := func(ctx Context, _ string) (string, error) {
		uncancellableCtx := WithoutCancel(ctx)
		// Wait for cancellation
		<-ctx.Done()
		// Check that we have the correct cancellation error
		if !errors.Is(ctx.Err(), context.Canceled) && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return "", fmt.Errorf("workflow was cancelled, but context error is not context.Canceled nor context.DeadlineExceeded: %v", ctx.Err())
		}

		// The status of this workflow should transition to cancelled
		wfid, err := GetWorkflowID(uncancellableCtx)
		if err != nil {
			return "", fmt.Errorf("failed to get workflow ID: %w", err)
		}
		dbosCtxInternal, ok := uncancellableCtx.(*dbosContext)
		if !ok {
			return "", fmt.Errorf("failed to cast Context to dbosContext")
		}
		sysDB, ok := dbosCtxInternal.systemDB.(*sysdb.SysDB)
		if !ok {
			return "", fmt.Errorf("failed to cast systemDB to sysDB")
		}
		query := sysDB.RenderSQL(`SELECT status FROM %sworkflow_status WHERE workflow_uuid = $1`, sysDB.Dialect().SchemaPrefix(sysDB.Schema()))
		require.Eventually(t, func() bool {
			var status WorkflowStatusType
			err := sysDB.Pool().QueryRow(uncancellableCtx, query, wfid).Scan(&status)
			if err != nil {
				return false
			}
			return status == WorkflowStatusCancelled
		}, 5*time.Second, 50*time.Millisecond, "workflow did not transition to cancelled status in time")

		// After cancellation, try to run a simple step
		// This should return a ErrorCodeWorkflowCancelled error
		return RunAsStep(ctx, simpleStep)
	}
	RegisterWorkflow(dbosCtx, waitForCancelWorkflowWithStepAfterCancel)

	runWorkflowWithStepAfterTimeout := func(t *testing.T) {
		// Start a workflow that waits for cancellation then tries to run a step
		cancelCtx, cancelFunc := WithTimeout(dbosCtx, 1*time.Millisecond)
		defer cancelFunc() // Ensure we clean up the context
		handle, err := RunWorkflow(cancelCtx, waitForCancelWorkflowWithStepAfterCancel, "wf-with-step-after-timeout")
		require.NoError(t, err, "failed to start workflow with step after timeout")

		// Wait for the workflow to complete and get the result
		result, err := handle.GetResult()
		require.Error(t, err, "expected error from workflow")

		assert.True(t, errors.Is(err, context.DeadlineExceeded), "expected context.DeadlineExceeded, got: %v", err)
		assert.Equal(t, "", result, "expected result to be an empty string")

		// Check the workflow status: should be cancelled
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		assert.Equal(t, WorkflowStatusCancelled, status.Status, "expected workflow status to be WorkflowStatusCancelled")
	}

	shorterStepTimeoutWorkflow := func(ctx Context, _ string) (string, error) {
		// This workflow will run a step that has a shorter timeout than the workflow itself
		// The timeout will trigger a step error, the workflow can do whatever it wants with that error
		stepCtx, stepCancelFunc := WithTimeout(ctx, 1*time.Millisecond)
		defer stepCancelFunc() // Ensure we clean up the context
		_, err := RunAsStep(stepCtx, func(context context.Context) (string, error) {
			return waitForCancelStep(context)
		})
		assert.True(t, errors.Is(err, context.DeadlineExceeded), "expected step to timeout, got: %v", err)
		return "step-timed-out", nil
	}
	RegisterWorkflow(dbosCtx, shorterStepTimeoutWorkflow)

	runShorterStepTimeout := func(t *testing.T) {
		// Start a workflow that runs a step with a shorter timeout than the workflow itself
		cancelCtx, cancelFunc := WithTimeout(dbosCtx, 5*time.Second)
		defer cancelFunc() // Ensure we clean up the context
		handle, err := RunWorkflow(cancelCtx, shorterStepTimeoutWorkflow, "shorter-step-timeout")
		require.NoError(t, err, "failed to start shorter step timeout workflow")
		// Wait for the workflow to complete and get the result
		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from shorter step timeout workflow")
		assert.Equal(t, "step-timed-out", result, "expected result to be 'step-timed-out'")
		// Status is SUCCESS
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		assert.Equal(t, WorkflowStatusSuccess, status.Status, "expected workflow status to be WorkflowStatusSuccess")
	}

	detachedStep := func(ctx context.Context, timeout time.Duration) (string, error) {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(timeout):
		}
		return "detached-step-completed", nil
	}

	detachedStepWorkflow := func(ctx Context, timeout time.Duration) (string, error) {
		// This workflow will run a step that is not cancelable.
		// What this means is the workflow *will* be cancelled, but the step will run normally.
		// The workflow being cancelled mid-step interrupts the step checkpoint,
		// so the step's success is reported as the workflow's cancellation; a
		// resume would re-execute the step.
		stepCtx := WithoutCancel(ctx)
		res, err := RunAsStep(stepCtx, func(context context.Context) (string, error) {
			return detachedStep(context, timeout*2)
		})
		if err != nil {
			return "", err
		}
		assert.Equal(t, "detached-step-completed", res, "expected detached step result to be 'detached-step-completed'")
		return res, ctx.Err()
	}
	RegisterWorkflow(dbosCtx, detachedStepWorkflow)

	runDetachedStepWorkflow := func(t *testing.T) {
		// Start a workflow that runs a detached (uncancelable) step.
		// A detached step only ignores *context* cancellation; its start is still
		// gated by checkOperationExecution, which refuses the step if the workflow
		// is already marked CANCELLED in the DB. A 1ms deadline races the step's
		// first DB read against the deadline's cancel-DB-write, so under connection
		// contention the step can be refused with ErrorCodeWorkflowCancelled ("failed to run
		// detached step"). Give the step a comfortable head start to pass that check
		// before the deadline fires; the step still runs 2s (input*2), well past the
		// deadline, so the workflow is genuinely cancelled mid-step.
		cancelCtx, cancelFunc := WithTimeout(dbosCtx, 250*time.Millisecond)
		defer cancelFunc() // Ensure we clean up the context

		handle, err := RunWorkflow(cancelCtx, detachedStepWorkflow, 1*time.Second)
		require.NoError(t, err, "failed to start detached step workflow")
		// Wait for the workflow to complete and get the result
		result, err := handle.GetResult()
		assert.True(t, errors.Is(err, context.DeadlineExceeded), "Expected deadline exceeded error, got: %v", err)
		// A cancelled workflow delivers no result, even one it computed: the
		// CANCELLED row stores no outcome, and the run adopts the recorded outcome.
		assert.Equal(t, "", result, "expected no result for a cancelled workflow")
		// Check the workflow status: should be cancelled
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		assert.Equal(t, WorkflowStatusCancelled, status.Status, "expected workflow status to be WorkflowStatusCancelled")
	}

	waitForCancelParent := func(ctx Context, childWorkflowID string) (string, error) {
		// This workflow will run a child workflow that waits indefinitely until it is cancelled
		childHandle, err := RunWorkflow(ctx, waitForCancelWorkflow, "child-wait-for-cancel", WithWorkflowID(childWorkflowID))
		if err != nil {
			// Returned, not required: a failed require ends this goroutine and the handle never resolves.
			return "", fmt.Errorf("failed to start child workflow: %w", err)
		}

		// Wait for the child workflow to complete. The terminal error may come
		// back either wrapped as a DBOS ErrorCodeWorkflowCancelled error or as the raw
		// context deadline-exceeded, depending on which side observed the
		// cancellation first — both are valid signals that the child was
		// cancelled.
		result, err := childHandle.GetResult()
		assert.True(t,
			errors.Is(err, ErrWorkflowCancelled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled),
			"expected child workflow to be cancelled, got: %v", err)
		return result, ctx.Err()
	}
	RegisterWorkflow(dbosCtx, waitForCancelParent)

	runChildWorkflowTimesout := func(t *testing.T) {
		// Start a parent workflow that runs a child workflow that waits indefinitely. The timeout
		// leaves the parent time to start its child: once it passes, the timeout sweep can cancel
		// the parent first, and the child is then never started.
		cancelCtx, cancelFunc := WithTimeout(dbosCtx, 250*time.Millisecond)
		defer cancelFunc() // Ensure we clean up the context

		childWorkflowID := "child-wait-for-cancel-" + uuid.NewString()
		handle, err := RunWorkflow(cancelCtx, waitForCancelParent, childWorkflowID)
		require.NoError(t, err, "failed to start parent workflow")

		// Wait for the parent workflow to complete and get the result
		result, err := handle.GetResult()
		assert.True(t, errors.Is(err, context.DeadlineExceeded), "Expected deadline exceeded error, got: %v", err)
		assert.Equal(t, "", result, "expected result to be an empty string")

		// Check the workflow status: should be cancelled
		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			require.NoError(t, err, "failed to get workflow status")
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 100*time.Millisecond, "workflow did not reach cancelled status in time")

		// Check the child workflow status: should be cancelled
		childHandle, err := RetrieveWorkflow[string](dbosCtx, childWorkflowID)
		require.NoError(t, err, "failed to get child workflow handle")
		require.Eventually(t, func() bool {
			s, err := childHandle.GetStatus()
			return err == nil && s.Status == WorkflowStatusCancelled
		}, 5*time.Second, 50*time.Millisecond, "expected child workflow status to be WorkflowStatusCancelled")
	}

	var detachedChildExecutions atomic.Int64
	detachedChild := func(ctx Context, timeout time.Duration) (string, error) {
		detachedChildExecutions.Add(1)
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(timeout):
		}
		return "detached-step-completed", nil
	}
	RegisterWorkflow(dbosCtx, detachedChild)

	detachedChildWorkflowParent := func(ctx Context, timeout time.Duration) (string, error) {
		childCtx := WithoutCancel(ctx)
		myID, err := GetWorkflowID(ctx)
		require.NoError(t, err, "failed to get parent workflow ID")
		childWorkflowID := fmt.Sprintf("%s-detached-child", myID)
		childHandle, err := RunWorkflow(childCtx, detachedChild, timeout*2, WithWorkflowID(childWorkflowID))
		require.NoError(t, err, "failed to start child workflow")

		// Wait for the child workflow to complete. On the first execution the
		// parent is cancelled mid-await, so getResult is interrupted (not
		// checkpointed) even though the detached child succeeds; a resume
		// replays the await and adopts the child's recorded success.
		result, err := childHandle.GetResult()
		if err != nil {
			return "", err
		}
		return result, ctx.Err()
	}
	RegisterWorkflow(dbosCtx, detachedChildWorkflowParent)

	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	t.Run("WorkflowTimeout", runWorkflowTimeout)
	t.Run("ManuallyCancelWorkflow", runManuallyCancelWorkflow)
	t.Run("WorkflowWithStepTimeout", runWorkflowWithStepTimeout)
	t.Run("WorkflowWithStepAfterTimeout", runWorkflowWithStepAfterTimeout)
	t.Run("ShorterStepTimeout", runShorterStepTimeout)
	t.Run("DetachedStepWorkflow", runDetachedStepWorkflow)
	t.Run("ChildWorkflowTimesout", runChildWorkflowTimesout)

	t.Run("SuspendedWorkflowTimesOut", func(t *testing.T) {
		// The timeout sweep cancels SUSPENDED workflows past their deadline like the running ones.
		topic := "suspended-topic"
		farAway := time.Now().Add(24 * time.Hour).UnixMilli()
		past := time.Now().Add(-time.Minute).UnixMilli()
		timedOut := insertSuspendedWorkflow(t, dbosCtx, &topic, farAway, &past)
		inTime := insertSuspendedWorkflow(t, dbosCtx, &topic, farAway, &farAway)
		statusOf := func(workflowID string) WorkflowStatusType {
			statuses, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(workflowID), WithFilterLoadInput(false), WithFilterLoadOutput(false))
			require.NoError(t, err)
			require.Len(t, statuses, 1)
			return statuses[0].Status
		}
		require.Eventually(t, func() bool { return statusOf(timedOut) == WorkflowStatusCancelled }, 10*time.Second, 100*time.Millisecond)
		assert.Equal(t, WorkflowStatusSuspended, statusOf(inTime))
	})

	t.Run("ChildWorkflowDetached", func(t *testing.T) {
		timeout := 500 * time.Millisecond
		cancelCtx, cancelFunc := WithTimeout(dbosCtx, timeout)
		defer cancelFunc()
		handle, err := RunWorkflow(cancelCtx, detachedChildWorkflowParent, timeout)
		require.NoError(t, err, "failed to start parent workflow with detached child")

		// Wait for the parent workflow to complete and get the result
		result, err := handle.GetResult()
		assert.True(t, errors.Is(err, context.DeadlineExceeded), "Expected deadline exceeded error, got: %v", err)
		// A cancelled workflow delivers no result, even one it computed: the
		// CANCELLED row stores no outcome, and the run adopts the recorded outcome.
		assert.Equal(t, "", result, "expected no result for a cancelled workflow")

		// Check the workflow status: should be cancelled
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		assert.Equal(t, WorkflowStatusCancelled, status.Status, "expected workflow status to be WorkflowStatusCancelled")

		// Check the child workflow status: should be cancelled
		childHandle, err := RetrieveWorkflow[string](dbosCtx, fmt.Sprintf("%s-detached-child", handle.GetWorkflowID()))
		require.NoError(t, err, "failed to get child workflow handle")
		status, err = childHandle.GetStatus()
		require.NoError(t, err, "failed to get child workflow status")
		assert.Equal(t, WorkflowStatusSuccess, status.Status, "expected child workflow status to be WorkflowStatusSuccess")

		// Resuming the parent replays the interrupted getResult step: this time
		// it finds the detached child's recorded success and checkpoints it.
		resumedHandle, err := ResumeWorkflow[string](dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to resume parent workflow")
		result, err = resumedHandle.GetResult()
		require.NoError(t, err, "resumed parent should adopt the detached child's recorded success")
		assert.Equal(t, "detached-step-completed", result, "expected the resumed parent to report the child's result")
		require.EqualValues(t, 1, detachedChildExecutions.Load(), "child must not re-execute on parent resume")
	})

	t.Run("RecoverWaitForCancelWorkflow", func(t *testing.T) {
		start := time.Now()
		timeout := 1 * time.Second
		cancelCtx, cancelFunc := WithTimeout(dbosCtx, timeout)
		defer cancelFunc()
		handle, err := RunWorkflow(cancelCtx, waitForCancelWorkflow, "recover-wait-for-cancel")
		require.NoError(t, err, "failed to start wait for cancel workflow")

		// Wait for the workflow to complete (timeout cancels the workflow)
		_, err = handle.GetResult()
		require.True(t, errors.Is(err, context.DeadlineExceeded), "expected context.DeadlineExceeded, got: %v", err)
		// Check the workflow status: should be cancelled
		var status WorkflowStatus
		require.Eventually(t, func() bool {
			var err error
			status, err = handle.GetStatus()
			require.NoError(t, err, "failed to get workflow status")
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 100*time.Millisecond, "workflow did not reach cancelled status in time")

		// Flip the state and recover the pending workflow. Its deadline has passed, so the
		// timeout sweep can cancel it again before recovery lists it: retry until recovery wins.
		var recoveredHandles []WorkflowHandle[any]
		for attempt := 0; len(recoveredHandles) == 0 && attempt < 10; attempt++ {
			setWorkflowStatusPending(t, dbosCtx, handle.GetWorkflowID())
			recoveredHandles, err = recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
			require.NoError(t, err, "failed to recover pending workflows")
		}
		require.Len(t, recoveredHandles, 1, "expected 1 recovered handle, got %d", len(recoveredHandles))
		recoveredHandle := recoveredHandles[0]
		assert.Equal(t, handle.GetWorkflowID(), recoveredHandle.GetWorkflowID(), "expected recovered handle to have same ID")

		// Wait for the workflow to complete. Should return an ErrorCodeAwaitedWorkflowCancelled error.
		_, err = recoveredHandle.GetResult()
		// Check the error type
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		require.Equal(t, ErrorCodeAwaitedWorkflowCancelled, dbosErr.Code)

		// Check the workflow status: should be cancelled
		recoveredStatus, err := recoveredHandle.GetStatus()
		require.NoError(t, err, "failed to get recovered workflow status")
		assert.Equal(t, WorkflowStatusCancelled, recoveredStatus.Status, "expected recovered workflow status to be WorkflowStatusCancelled")

		// The durable deadline is insert time + timeout; allow tolerance for insert latency and ms truncation
		assert.WithinDuration(t, start.Add(timeout), status.Deadline, 500*time.Millisecond,
			"expected workflow deadline to be about %v, got %v", start.Add(timeout), status.Deadline)
	})

}

func notificationWaiterWorkflow(ctx Context, pairID int) (string, error) {
	result, err := GetEvent[string](ctx, fmt.Sprintf("notification-setter-%d", pairID), "event-key", 60*time.Second)
	if err != nil {
		return "", err
	}
	return result, nil
}

func notificationSetterWorkflow(ctx Context, pairID int) (string, error) {
	err := SetEvent(ctx, "event-key", fmt.Sprintf("notification-message-%d", pairID))
	if err != nil {
		return "", err
	}
	return "event-set", nil
}

func sendRecvReceiverWorkflow(ctx Context, pairID int) (string, error) {
	result, err := Recv[string](ctx, "send-recv-topic", 10*time.Second)
	if err != nil {
		return "", err
	}
	return result, nil
}

func sendRecvSenderWorkflow(ctx Context, pairID int) (string, error) {
	err := Send(ctx, fmt.Sprintf("send-recv-receiver-%d", pairID), fmt.Sprintf("send-recv-message-%d", pairID), "send-recv-topic")
	if err != nil {
		return "", err
	}
	return "message-sent", nil
}

func concurrentSimpleWorkflow(dbosCtx Context, input int) (int, error) {
	return RunAsStep(dbosCtx, func(ctx context.Context) (int, error) {
		return input * 2, nil
	})
}

func TestConcurrentWorkflows(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, concurrentSimpleWorkflow)
	RegisterWorkflow(dbosCtx, notificationWaiterWorkflow)
	RegisterWorkflow(dbosCtx, notificationSetterWorkflow)
	RegisterWorkflow(dbosCtx, sendRecvReceiverWorkflow)
	RegisterWorkflow(dbosCtx, sendRecvSenderWorkflow)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	t.Run("SimpleWorkflow", func(t *testing.T) {
		const numGoroutines = 500
		var wg sync.WaitGroup
		results := make(chan int, numGoroutines)
		errors := make(chan error, numGoroutines)

		wg.Add(numGoroutines)
		for i := range numGoroutines {
			go func(input int) {
				defer wg.Done()
				handle, err := RunWorkflow(dbosCtx, concurrentSimpleWorkflow, input)
				if err != nil {
					errors <- fmt.Errorf("failed to start workflow %d: %w", input, err)
					return
				}
				result, err := handle.GetResult()
				if err != nil {
					errors <- fmt.Errorf("failed to get result for workflow %d: %w", input, err)
					return
				}
				expectedResult := input * 2
				if result != expectedResult {
					errors <- fmt.Errorf("workflow %d: expected result %d, got %d", input, expectedResult, result)
					return
				}
				results <- result
			}(i)
		}

		wg.Wait()
		close(results)
		close(errors)

		if len(errors) > 0 {
			for err := range errors {
				t.Errorf("Error from send/recv workflows: %v", err)
			}
		}

		resultCount := 0
		receivedResults := make(map[int]bool)
		for result := range results {
			resultCount++
			if result < 0 || result >= numGoroutines*2 || result%2 != 0 {
				t.Errorf("Unexpected result %d", result)
			} else {
				receivedResults[result] = true
			}
		}

		assert.Equal(t, numGoroutines, resultCount, "Expected correct number of results")
	})

	t.Run("NotificationWorkflows", func(t *testing.T) {
		const numPairs = 500
		var wg sync.WaitGroup
		waiterResults := make(chan string, numPairs)
		setterResults := make(chan string, numPairs)
		errors := make(chan error, numPairs*2)

		wg.Add(numPairs * 2)

		for i := range numPairs {
			go func(pairID int) {
				defer wg.Done()
				handle, err := RunWorkflow(dbosCtx, notificationSetterWorkflow, pairID, WithWorkflowID(fmt.Sprintf("notification-setter-%d", pairID)))
				if err != nil {
					errors <- fmt.Errorf("failed to start setter workflow %d: %w", pairID, err)
					return
				}
				result, err := handle.GetResult()
				if err != nil {
					errors <- fmt.Errorf("failed to get result for setter workflow %d: %w", pairID, err)
					return
				}
				setterResults <- result
			}(i)

			go func(pairID int) {
				defer wg.Done()
				handle, err := RunWorkflow(dbosCtx, notificationWaiterWorkflow, pairID)
				if err != nil {
					errors <- fmt.Errorf("failed to start waiter workflow %d: %w", pairID, err)
					return
				}
				result, err := handle.GetResult()
				if err != nil {
					errors <- fmt.Errorf("failed to get result for waiter workflow %d: %w", pairID, err)
					return
				}
				expectedMessage := fmt.Sprintf("notification-message-%d", pairID)
				if result != expectedMessage {
					errors <- fmt.Errorf("waiter workflow %d: expected message '%s', got '%s'", pairID, expectedMessage, result)
					return
				}
				waiterResults <- result
			}(i)
		}

		wg.Wait()
		close(waiterResults)
		close(setterResults)
		close(errors)

		if len(errors) > 0 {
			for err := range errors {
				t.Errorf("Error from send/recv workflows: %v", err)
			}
		}

		waiterCount := 0
		receivedWaiterResults := make(map[string]bool)
		for result := range waiterResults {
			waiterCount++
			receivedWaiterResults[result] = true
		}

		setterCount := 0
		for result := range setterResults {
			setterCount++
			assert.Equal(t, "event-set", result, "Expected setter result to be 'event-set'")
		}

		assert.Equal(t, numPairs, waiterCount, "Expected correct number of waiter results")
		assert.Equal(t, numPairs, setterCount, "Expected correct number of setter results")

		for i := range numPairs {
			expectedWaiterResult := fmt.Sprintf("notification-message-%d", i)
			assert.True(t, receivedWaiterResults[expectedWaiterResult], "Expected waiter result '%s' not found", expectedWaiterResult)
		}
	})

	t.Run("SendRecvWorkflows", func(t *testing.T) {
		numPairs := 500
		if useSqliteBackend() {
			numPairs = 100
		}
		var wg sync.WaitGroup
		receiverResults := make(chan string, numPairs)
		senderResults := make(chan string, numPairs)
		errors := make(chan error, numPairs*2)

		// Phase 1: register all receivers in parallel so their workflow_status
		// rows exist before any sender does its Send-target lookup. Sequential
		// registration would let early receivers' 10s Recv timer expire before
		// later receivers were even registered (and before phase 2 launches
		// senders), causing every receiver to time out.
		receiverHandles := make([]WorkflowHandle[string], numPairs)
		regErrs := make([]error, numPairs)
		var regWg sync.WaitGroup
		regWg.Add(numPairs)
		for i := range numPairs {
			go func(pairID int) {
				defer regWg.Done()
				h, err := RunWorkflow(dbosCtx, sendRecvReceiverWorkflow, pairID, WithWorkflowID(fmt.Sprintf("send-recv-receiver-%d", pairID)))
				if err != nil {
					regErrs[pairID] = err
					return
				}
				receiverHandles[pairID] = h
			}(i)
		}
		regWg.Wait()
		for i, err := range regErrs {
			if err != nil {
				t.Fatalf("failed to start receiver workflow %d: %v", i, err)
			}
		}

		wg.Add(numPairs * 2)

		for i := range numPairs {
			go func(pairID int) {
				defer wg.Done()
				handle := receiverHandles[pairID]
				result, err := handle.GetResult()
				if err != nil {
					errors <- fmt.Errorf("failed to get result for receiver workflow %d: %w", pairID, err)
					return
				}
				expectedMessage := fmt.Sprintf("send-recv-message-%d", pairID)
				if result != expectedMessage {
					errors <- fmt.Errorf("receiver workflow %d: expected message '%s', got '%s'", pairID, expectedMessage, result)
					return
				}
				receiverResults <- result
			}(i)

			go func(pairID int) {
				defer wg.Done()
				handle, err := RunWorkflow(dbosCtx, sendRecvSenderWorkflow, pairID)
				if err != nil {
					errors <- fmt.Errorf("failed to start sender workflow %d: %w", pairID, err)
					return
				}
				result, err := handle.GetResult()
				if err != nil {
					errors <- fmt.Errorf("failed to get result for sender workflow %d: %w", pairID, err)
					return
				}
				senderResults <- result
			}(i)
		}

		wg.Wait()
		close(receiverResults)
		close(senderResults)
		close(errors)

		if len(errors) > 0 {
			for err := range errors {
				t.Errorf("Error from send/recv workflows: %v", err)
			}
		}

		receiverCount := 0
		receivedReceiverResults := make(map[string]bool)
		for result := range receiverResults {
			receiverCount++
			receivedReceiverResults[result] = true
		}

		senderCount := 0
		for result := range senderResults {
			senderCount++
			assert.Equal(t, "message-sent", result, "Expected sender result to be 'message-sent'")
		}

		assert.Equal(t, numPairs, receiverCount, "Expected correct number of receiver results")
		assert.Equal(t, numPairs, senderCount, "Expected correct number of sender results")

		for i := range numPairs {
			expectedReceiverResult := fmt.Sprintf("send-recv-message-%d", i)
			assert.True(t, receivedReceiverResults[expectedReceiverResult], "Expected receiver result '%s' not found", expectedReceiverResult)
		}
	})
}

func TestWorkflowAtVersion(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	RegisterWorkflow(dbosCtx, simpleWorkflow)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	version := "test-app-version-12345"
	handle, err := RunWorkflow(dbosCtx, simpleWorkflow, "input", WithApplicationVersion(version))
	require.NoError(t, err, "failed to start workflow")

	_, err = handle.GetResult()
	require.NoError(t, err, "failed to get workflow result")

	retrieved, err := RetrieveWorkflow[string](dbosCtx, handle.GetWorkflowID())
	require.NoError(t, err, "failed to retrieve workflow")

	status, err := retrieved.GetStatus()
	require.NoError(t, err, "failed to get workflow status")
	assert.Equal(t, version, status.ApplicationVersion, "expected correct application version")
}

func TestWorkflowCancel(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	blockingEvent := NewEvent()

	// Workflow that waits for an event, then calls Recv(). Returns raw error if Recv fails
	blockingWorkflow := func(ctx Context, topic string) (string, error) {
		// Wait for the event
		blockingEvent.Wait()

		// Now call Recv() - this should fail if the workflow is cancelled
		msg, err := Recv[string](ctx, topic, 5*time.Second)
		if err != nil {
			return "", err // Return the raw error from Recv
		}
		return msg, nil
	}
	RegisterWorkflow(dbosCtx, blockingWorkflow)

	blockingEventNoError := NewEvent()

	// Workflow that waits for an event, then calls Recv(). Does NOT return error when Recv times out
	blockingWorkflowNoError := func(ctx Context, topic string) (string, error) {
		// Wait for the event
		blockingEventNoError.Wait()
		Recv[string](ctx, topic, 5*time.Second)
		// Ignore the error
		return "", nil
	}
	RegisterWorkflow(dbosCtx, blockingWorkflowNoError)

	// Workflow that blocks until its context is cancelled.
	blockUntilCancelled := func(ctx Context, _ string) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	RegisterWorkflow(dbosCtx, blockUntilCancelled)

	// Installed before Launch so no goroutine reads sysDB.Pool() concurrently with
	// the swap; armed by TransientErrorDuringDurableCancel only.
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
	cancelPool := &cancelFaultPool{Pool: sysDB.Pool()}
	sysDB.SetPool(cancelPool)

	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	t.Run("TransientErrorDuringDurableCancel", func(t *testing.T) {
		// The workflow is cancelled through its context while the durable cancel's
		// first attempt fails with a transient DB error. The cancel runs because that
		// context is already cancelled, so its retry must not wait on it: a retry
		// that gives up leaves the row PENDING, the cancelled run parks on it
		// forever, and GetResult never returns.
		wfID := uuid.NewString()
		cancelPool.arm(wfID)
		defer cancelPool.arm("")

		cancelCtx, cancelFunc := WithCancel(dbosCtx)
		defer cancelFunc()
		handle, err := RunWorkflow(cancelCtx, blockUntilCancelled, "", WithWorkflowID(wfID))
		require.NoError(t, err, "failed to start workflow")
		cancelFunc()

		done := make(chan error, 1)
		go func() {
			_, err := handle.GetResult()
			done <- err
		}()
		select {
		case err := <-done:
			require.Error(t, err, "expected error from cancelled workflow")
			require.True(t, errors.Is(err, context.Canceled), "expected context.Canceled, got: %v", err)
		case <-time.After(30 * time.Second):
			t.Fatal("GetResult did not return: the durable cancel was dropped and the run parked on a PENDING row")
		}
		require.True(t, cancelPool.fired.Load(), "fault injection never triggered; the test did not exercise the cancel retry")

		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		assert.Equal(t, WorkflowStatusCancelled, status.Status, "the cancel must be retried until it is durable")
	})

	t.Run("TestWorkflowCancelWithRecvError", func(t *testing.T) {
		topic := "cancel-test-topic"

		// Start the blocking workflow
		handle, err := RunWorkflow(dbosCtx, blockingWorkflow, topic)
		require.NoError(t, err, "failed to start blocking workflow")

		// Cancel the workflow using DBOS.CancelWorkflow
		err = CancelWorkflow(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to cancel workflow")

		// Signal the event so the workflow can move on to Recv()
		blockingEvent.Set()

		// Check the return values of the workflow
		result, err := handle.GetResult()
		require.Error(t, err, "expected error from cancelled workflow")
		assert.Equal(t, "", result, "expected empty result from cancelled workflow")

		// Check that we get a Error with ErrorCodeWorkflowCancelled code
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr, "expected error to be of type *Error, got %T", err)
		assert.Equal(t, ErrorCodeWorkflowCancelled, dbosErr.Code, "expected ErrorCodeAwaitedWorkflowCancelled error code, got: %v", dbosErr.Code)

		// Ensure the workflow status is of an error type
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		assert.Equal(t, WorkflowStatusCancelled, status.Status, "expected workflow status to be WorkflowStatusCancelled")
	})

	t.Run("TestWorkflowCancelWithSuccess", func(t *testing.T) {
		topic := "cancel-no-error-test-topic"

		// Start the blocking workflow
		handle, err := RunWorkflow(dbosCtx, blockingWorkflowNoError, topic)
		require.NoError(t, err, "failed to start blocking workflow")

		// Cancel the workflow using DBOS.CancelWorkflow
		err = CancelWorkflow(dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to cancel workflow")

		// Signal the event so the workflow can move on to Recv()
		blockingEventNoError.Set()

		// The workflow swallowed the cancellation and returned success, but the
		// outcome gate detected the CANCELLED row and propagates the cancellation
		// to the caller instead of reporting success.
		result, err := handle.GetResult()
		require.Error(t, err, "expected cancellation error from direct handle")
		var directErr *Error
		require.ErrorAs(t, err, &directErr, "expected error to be of type *Error, got %T", err)
		assert.Equal(t, ErrorCodeWorkflowCancelled, directErr.Code, "expected ErrorCodeWorkflowCancelled error code, got: %v", directErr.Code)
		assert.Equal(t, "", result, "expected empty result from cancelled workflow")

		// Now use a polling handle to get result -- observe the error
		pollingHandle, err := RetrieveWorkflow[string](dbosCtx, handle.GetWorkflowID())
		require.NoError(t, err, "failed to retrieve workflow with polling handle")

		result, err = pollingHandle.GetResult()
		require.Error(t, err, "expected error from cancelled workflow even when workflow returns success")
		assert.Equal(t, "", result, "expected empty result from cancelled workflow")

		// Check that we still get a Error with ErrorCodeAwaitedWorkflowCancelled code
		// The gate prevents CANCELLED -> SUCCESS transition
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr, "expected error to be of type *Error, got %T", err)
		assert.Equal(t, ErrorCodeAwaitedWorkflowCancelled, dbosErr.Code, "expected ErrorCodeAwaitedWorkflowCancelled error code, got: %v", dbosErr.Code)

		// Ensure the workflow status remains CANCELLED
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		assert.Equal(t, WorkflowStatusCancelled, status.Status, "expected workflow status to remain WorkflowStatusCancelled due to gate")
	})
}

func payloadTestWorkflow(ctx Context, input string) (string, error) {
	return RunAsStep(ctx, func(_ context.Context) (string, error) {
		return "step:" + input, nil
	})
}

// rawQueryInt reads a single integer from the system database.
func rawQueryInt(t *testing.T, ctx Context, query string, args ...any) int {
	t.Helper()
	sdb := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)
	q := sdb.Dialect().RewriteQuery(fmt.Sprintf(query, sdb.Dialect().SchemaPrefix(sdb.Schema())))
	var value int
	require.NoError(t, sdb.Pool().QueryRow(context.Background(), q, args...).Scan(&value))
	return value
}

func payloadRowCounts(t *testing.T, ctx Context, workflowID string) (inputs, outputs, steps int) {
	t.Helper()
	inputs = rawQueryInt(t, ctx, `SELECT COUNT(*) FROM %sworkflow_input WHERE workflow_uuid = $1`, workflowID)
	outputs = rawQueryInt(t, ctx, `SELECT COUNT(*) FROM %sworkflow_output WHERE workflow_uuid = $1`, workflowID)
	steps = rawQueryInt(t, ctx, `SELECT COUNT(*) FROM %soperation_outputs WHERE workflow_uuid = $1`, workflowID)
	return inputs, outputs, steps
}

func runPayloadWorkflow(t *testing.T, ctx Context, input string) string {
	t.Helper()
	handle, err := RunWorkflow(ctx, payloadTestWorkflow, input)
	require.NoError(t, err)
	result, err := handle.GetResult()
	require.NoError(t, err)
	require.Equal(t, "step:"+input, result)
	return handle.GetWorkflowID()
}

// TestSpecialSteps tests that special workflow functions (ListWorkflows, CancelWorkflow,
// CancelWorkflows, ResumeWorkflow, ForkWorkflow, GetWorkflowSteps, WriteStream,
// SetWorkflowDelay, DeleteWorkflows, DeleteWorkflow) work correctly as durable steps
func TestSpecialSteps(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	childEvent := NewEvent()
	child2Event := NewEvent()

	// Child workflow that blocks on an event (for cancellation testing)
	childWorkflow := func(dbosCtx Context, input string) (string, error) {
		// Wait for event to be set (will be cancelled before this happens)
		childEvent.Wait()
		return fmt.Sprintf("auxiliary-result-%s", input), nil
	}

	// Second child workflow that blocks on its own event (for bulk cancel/delete testing)
	child2Workflow := func(dbosCtx Context, input string) (string, error) {
		child2Event.Wait()
		return fmt.Sprintf("auxiliary-result-2-%s", input), nil
	}

	// Workflow enqueued with a delay (for SetWorkflowDelay testing)
	delayedWorkflow := func(dbosCtx Context, input string) (string, error) {
		return input, nil
	}

	specialStepsQueue, err := RegisterQueue(dbosCtx, "special-steps-queue")
	require.NoError(t, err, "failed to register queue")

	// Main workflow that uses all special steps
	specialStepsWorkflow := func(dbosCtx Context, input string) (string, error) {
		currentWorkflowID, err := GetWorkflowID(dbosCtx)
		if err != nil {
			return "", fmt.Errorf("failed to get current workflow ID: %w", err)
		}

		// Step 0: Start a child workflow to use in other operations
		childHandle, err := RunWorkflow(dbosCtx, childWorkflow, "test")
		if err != nil {
			return "", fmt.Errorf("failed to start child workflow: %w", err)
		}

		// Step 1: Use CancelWorkflow on the child workflow (should be cancelled while waiting)
		err = CancelWorkflow(dbosCtx, childHandle.GetWorkflowID())
		if err != nil {
			return "", fmt.Errorf("CancelWorkflow failed: %w", err)
		}

		// Step 2: Use RetrieveWorkflow (list workflows under the hood)
		retrievedHandle, err := RetrieveWorkflow[string](dbosCtx, childHandle.GetWorkflowID())
		if err != nil {
			return "", fmt.Errorf("RetrieveWorkflow failed: %w", err)
		}
		if retrievedHandle.GetWorkflowID() != childHandle.GetWorkflowID() {
			return "", fmt.Errorf("RetrieveWorkflow returned wrong workflow ID")
		}

		// Step 3: Check status of cancelled workflow (calls listWorkflows under the hood)
		status, err := retrievedHandle.GetStatus()
		if err != nil {
			return "", fmt.Errorf("failed to get status of retrieved workflow: %w", err)
		}
		if status.Status != WorkflowStatusCancelled {
			return "", fmt.Errorf("expected cancelled workflow status, got %v", status.Status)
		}

		// Step 4: resume the cancelled workflow
		resumeHandle, err := ResumeWorkflow[string](dbosCtx, childHandle.GetWorkflowID())
		if err != nil {
			return "", fmt.Errorf("ResumeWorkflow failed: %w", err)
		}
		if resumeHandle.GetWorkflowID() != childHandle.GetWorkflowID() {
			return "", fmt.Errorf("ResumeWorkflow returned wrong workflow ID")
		}

		// Step 5: Use ForkWorkflow
		forkHandle, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: currentWorkflowID})
		if err != nil {
			return "", fmt.Errorf("ForkWorkflow failed: %w", err)
		}
		if forkHandle.GetWorkflowID() == "" {
			return "", fmt.Errorf("ForkWorkflow returned empty workflow ID")
		}

		// Step 6: Use GetWorkflowSteps on current workflow
		steps, err := GetWorkflowSteps(dbosCtx, currentWorkflowID)
		if err != nil {
			return "", fmt.Errorf("GetWorkflowSteps failed: %w", err)
		}
		if len(steps) != 6 {
			t.Logf("Expected 6 steps so far, got %d", len(steps))
			for step := range steps {
				t.Logf("Step %d: %s (Error: %v)\n", steps[step].StepID, steps[step].StepName, steps[step].Error)
			}
			return "", fmt.Errorf("Expected 6 steps so far, got %d", len(steps))
		}

		// Step 7: Use ListWorkflows at the end to check expected count
		workflows, err := ListWorkflows(dbosCtx, WithFilterLimit(100))
		if err != nil {
			return "", fmt.Errorf("ListWorkflows failed: %w", err)
		}
		// We should have at least 3 workflows: main, child, and forked
		foundMain := false
		foundChild := false
		foundForked := false
		for _, wf := range workflows {
			if wf.ID == currentWorkflowID {
				foundMain = true
			}
			if wf.ID == childHandle.GetWorkflowID() {
				foundChild = true
			}
			if wf.ID == forkHandle.GetWorkflowID() {
				foundForked = true
			}
		}
		if !foundMain || !foundChild || !foundForked {
			return "", fmt.Errorf("ListWorkflows did not return expected workflows. Found main: %v, child: %v, forked: %v", foundMain, foundChild, foundForked)
		}

		// Step 8: Use WriteStream
		if err := WriteStream(dbosCtx, "special-steps-stream", "stream-value"); err != nil {
			return "", fmt.Errorf("WriteStream failed: %w", err)
		}

		// Step 9: Start a second child workflow to use for bulk cancel/delete
		child2Handle, err := RunWorkflow(dbosCtx, child2Workflow, "test-2")
		if err != nil {
			return "", fmt.Errorf("failed to start second child workflow: %w", err)
		}

		// Step 10: Use CancelWorkflows (bulk) on the second child workflow
		if err := CancelWorkflows(dbosCtx, []string{child2Handle.GetWorkflowID()}); err != nil {
			return "", fmt.Errorf("CancelWorkflows failed: %w", err)
		}

		// Step 11: Use DeleteWorkflows on the (now cancelled) second child workflow
		if err := DeleteWorkflows(dbosCtx, []string{child2Handle.GetWorkflowID()}); err != nil {
			return "", fmt.Errorf("DeleteWorkflows failed: %w", err)
		}

		// Step 12: Enqueue a delayed workflow to use for SetWorkflowDelay
		delayedHandle, err := RunWorkflow(dbosCtx, delayedWorkflow, "delayed-input", WithQueue(specialStepsQueue), WithDelay(600*time.Second))
		if err != nil {
			return "", fmt.Errorf("failed to enqueue delayed workflow: %w", err)
		}

		// Step 13: Use SetWorkflowDelay to shorten the delay
		if err := SetWorkflowDelay(dbosCtx, delayedHandle.GetWorkflowID(), WithDelayDuration(300*time.Second)); err != nil {
			return "", fmt.Errorf("SetWorkflowDelay failed: %w", err)
		}

		// Step 14: Use DeleteWorkflow on the delayed workflow
		if err := DeleteWorkflow(dbosCtx, delayedHandle.GetWorkflowID()); err != nil {
			return "", fmt.Errorf("DeleteWorkflow failed: %w", err)
		}

		// Unblock the children
		childEvent.Set()
		child2Event.Set()

		return "success", nil
	}

	RegisterWorkflow(dbosCtx, childWorkflow, WithWorkflowName("child-workflow"))
	RegisterWorkflow(dbosCtx, child2Workflow, WithWorkflowName("child-workflow-2"))
	RegisterWorkflow(dbosCtx, delayedWorkflow, WithWorkflowName("delayed-workflow"))
	RegisterWorkflow(dbosCtx, specialStepsWorkflow)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	t.Run("SpecialStepsExecution", func(t *testing.T) {
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, specialStepsWorkflow, "test-input", WithWorkflowID(workflowID))
		require.NoError(t, err, "failed to start special steps workflow")

		// Wait for the workflow to complete
		result, err := handle.GetResult()
		require.NoError(t, err, "workflow should complete successfully")
		require.Equal(t, "success", result, "workflow should return success")

		// Flip status and trigger recovery
		setWorkflowStatusPending(t, dbosCtx, handle.GetWorkflowID())
		// The workflow's fork is still running and can deadlock with recovery, which then
		// re-enqueues nothing: try again.
		var recoveredHandles []WorkflowHandle[any]
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var err error
			recoveredHandles, err = recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
			assert.NoError(c, err, "failed to recover pending workflows")
		}, 10*time.Second, 100*time.Millisecond)

		var recoveredHandle WorkflowHandle[any]
		for _, h := range recoveredHandles {
			if h.GetWorkflowID() == workflowID {
				recoveredHandle = h
				break
			}
		}
		require.NotNil(t, recoveredHandle, "workflow should be recovered")

		// Check the result is the same
		recoveredResult, err := recoveredHandle.GetResult()
		require.NoError(t, err, "recovered workflow should complete successfully")
		require.Equal(t, "success", recoveredResult, "recovered workflow should return same result")

		// Check the steps are as expected
		steps, err := GetWorkflowSteps(dbosCtx, workflowID)
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 15, "expected 15 steps")
		require.Equal(t, "child-workflow", steps[0].StepName, "first step should be child-workflow")
		require.Equal(t, "DBOS.cancelWorkflow", steps[1].StepName, "second step should be DBOS.cancelWorkflow")
		require.Equal(t, "DBOS.retrieveWorkflow", steps[2].StepName, "third step should be DBOS.retrieveWorkflow")
		require.Equal(t, "DBOS.getStatus", steps[3].StepName, "fourth step should be DBOS.getStatus")
		require.Equal(t, "DBOS.resumeWorkflow", steps[4].StepName, "fifth step should be DBOS.resumeWorkflow")
		require.Equal(t, "DBOS.forkWorkflow", steps[5].StepName, "sixth step should be DBOS.forkWorkflow")
		require.Equal(t, "DBOS.getWorkflowSteps", steps[6].StepName, "seventh step should be DBOS.getWorkflowSteps")
		require.Equal(t, "DBOS.listWorkflows", steps[7].StepName, "eighth step should be DBOS.listWorkflows")
		require.Equal(t, "DBOS.writeStream", steps[8].StepName, "ninth step should be DBOS.writeStream")
		require.Equal(t, "child-workflow-2", steps[9].StepName, "tenth step should be child-workflow-2")
		require.Equal(t, "DBOS.cancelWorkflows", steps[10].StepName, "eleventh step should be DBOS.cancelWorkflows")
		require.Equal(t, "DBOS.deleteWorkflows", steps[11].StepName, "twelfth step should be DBOS.deleteWorkflows")
		require.Equal(t, "delayed-workflow", steps[12].StepName, "thirteenth step should be delayed-workflow")
		require.Equal(t, "DBOS.setWorkflowDelay", steps[13].StepName, "fourteenth step should be DBOS.setWorkflowDelay")
		require.Equal(t, "DBOS.deleteWorkflow", steps[14].StepName, "fifteenth step should be DBOS.deleteWorkflow")
	})
}

func TestRegisteredWorkflowListing(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Register some regular workflows
	RegisterWorkflow(dbosCtx, simpleWorkflow)
	RegisterWorkflow(dbosCtx, simpleWorkflowError, WithMaxRecoveryAttempts(5))
	RegisterWorkflow(dbosCtx, simpleWorkflowWithStep, WithWorkflowName("CustomStepWorkflow"))

	err := Launch(dbosCtx)
	require.NoError(t, err, "failed to launch DBOS")

	t.Run("ListRegisteredWorkflows", func(t *testing.T) {
		workflows := ListRegisteredWorkflows(dbosCtx)

		// Should have 3 registered workflows
		require.GreaterOrEqual(t, len(workflows), 3, "Should have 3 registered workflows")

		// Create a map for easier lookup
		workflowMap := make(map[string]WorkflowRegistryEntry)
		for _, wf := range workflows {
			workflowMap[wf.FQN] = wf
		}

		// Check that simpleWorkflow is registered
		simpleWorkflowFQN := runtime.FuncForPC(reflect.ValueOf(simpleWorkflow).Pointer()).Name()
		simpleWf, exists := workflowMap[simpleWorkflowFQN]
		require.True(t, exists, "simpleWorkflow should be registered")
		require.Equal(t, _DEFAULT_MAX_RECOVERY_ATTEMPTS, simpleWf.MaxRetries, "simpleWorkflow should have default max retries")

		// Check that simpleWorkflowError is registered with custom max retries
		simpleWorkflowErrorFQN := runtime.FuncForPC(reflect.ValueOf(simpleWorkflowError).Pointer()).Name()
		errorWf, exists := workflowMap[simpleWorkflowErrorFQN]
		require.True(t, exists, "simpleWorkflowError should be registered")
		require.Equal(t, 5, errorWf.MaxRetries, "simpleWorkflowError should have custom max retries")

		// Check that custom named workflow is registered
		customStepWorkflowFQN := runtime.FuncForPC(reflect.ValueOf(simpleWorkflowWithStep).Pointer()).Name()
		customWf, exists := workflowMap[customStepWorkflowFQN]
		require.True(t, exists, "CustomStepWorkflow should be found")
		require.Equal(t, "CustomStepWorkflow", customWf.Name, "CustomStepWorkflow should have the correct name")
	})
}

func TestWorkflowIdentity(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, simpleWorkflow)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")
	handle, err := RunWorkflow(
		dbosCtx,
		simpleWorkflow,
		"test",
		WithWorkflowID("my-workflow-id"),
		WithAuthenticatedUser("user123"),
		WithAssumedRole("admin"),
		WithAuthenticatedRoles("reader", "writer"))
	require.NoError(t, err, "failed to start workflow")

	// Retrieve the workflow's status.
	status, err := handle.GetStatus()
	require.NoError(t, err)

	t.Run("CheckAuthenticatedUser", func(t *testing.T) {
		assert.Equal(t, "user123", status.AuthenticatedUser)
	})

	t.Run("CheckAssumedRole", func(t *testing.T) {
		assert.Equal(t, "admin", status.AssumedRole)
	})

	t.Run("CheckAuthenticatedRoles", func(t *testing.T) {
		assert.Equal(t, []string{"reader", "writer"}, status.AuthenticatedRoles)
	})
}

// authSnapshot holds identity fields read from a workflow's DB row.
type authSnapshot struct {
	User  string
	Role  string
	Roles []string
}

// captureAuthFromDB reads the calling workflow's own identity from workflow_status.
func captureAuthFromDB(ctx Context) (authSnapshot, error) {
	wfID, err := GetWorkflowID(ctx)
	if err != nil {
		return authSnapshot{}, err
	}
	rows, err := ctx.(*dbosContext).systemDB.ListWorkflows(ctx, sysdb.ListWorkflowsDBInput{
		WorkflowIDs: []string{wfID},
	})
	if err != nil || len(rows) == 0 {
		return authSnapshot{}, err
	}
	return authSnapshot{
		User:  rows[0].AuthenticatedUser,
		Role:  rows[0].AssumedRole,
		Roles: rows[0].AuthenticatedRoles,
	}, nil
}

// authChildWorkflow returns its own auth snapshot as output.
func authChildWorkflow(ctx Context, _ string) (authSnapshot, error) {
	return captureAuthFromDB(ctx)
}

// authParentWorkflow spawns authChildWorkflow without passing any auth opts.
// Propagation from workflowState should carry the parent's identity.
func authParentWorkflow(ctx Context, _ string) (authSnapshot, error) {
	handle, err := RunWorkflow(ctx, authChildWorkflow, "")
	if err != nil {
		return authSnapshot{}, err
	}
	return handle.GetResult()
}

// authRecoveryParentWorkflow spawns its child only on re-execution, so the child
// spawn is not checkpointed by the first run: after recovery, the child can only
// inherit its identity from the auth context re-attached on the dequeue path.
var authRecoveryRuns atomic.Int64

func authRecoveryParentWorkflow(ctx Context, _ string) (authSnapshot, error) {
	if authRecoveryRuns.Add(1) == 1 {
		return authSnapshot{}, nil
	}
	handle, err := RunWorkflow(ctx, authChildWorkflow, "")
	if err != nil {
		return authSnapshot{}, err
	}
	return handle.GetResult()
}

// authGrandparentWorkflow tests three-level propagation.
func authGrandparentWorkflow(ctx Context, _ string) (authSnapshot, error) {
	handle, err := RunWorkflow(ctx, authParentWorkflow, "")
	if err != nil {
		return authSnapshot{}, err
	}
	return handle.GetResult()
}

// authParentWithOverrideWorkflow spawns a child that explicitly sets different auth.
func authParentWithOverrideWorkflow(ctx Context, _ string) (authSnapshot, error) {
	handle, err := RunWorkflow(ctx, authChildWorkflow, "",
		WithAuthenticatedUser("service-account"),
		WithAssumedRole("service"),
		WithAuthenticatedRoles("internal"),
	)
	if err != nil {
		return authSnapshot{}, err
	}
	return handle.GetResult()
}

func TestAuthPropagation(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, authChildWorkflow)
	RegisterWorkflow(dbosCtx, authParentWorkflow)
	RegisterWorkflow(dbosCtx, authGrandparentWorkflow)
	RegisterWorkflow(dbosCtx, authParentWithOverrideWorkflow)
	RegisterWorkflow(dbosCtx, authRecoveryParentWorkflow)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	t.Run("PropagatesFromParentToChild", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, authParentWorkflow, "",
			WithAuthenticatedUser("alice@example.com"),
			WithAssumedRole("customer"),
			WithAuthenticatedRoles("read", "write"),
		)
		require.NoError(t, err)
		childAuth, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "alice@example.com", childAuth.User)
		assert.Equal(t, "customer", childAuth.Role)
		assert.Equal(t, []string{"read", "write"}, childAuth.Roles)
	})

	t.Run("ChildExplicitOverridesParent", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, authParentWithOverrideWorkflow, "",
			WithAuthenticatedUser("alice@example.com"),
			WithAssumedRole("customer"),
			WithAuthenticatedRoles("read", "write"),
		)
		require.NoError(t, err)
		childAuth, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "service-account", childAuth.User)
		assert.Equal(t, "service", childAuth.Role)
		assert.Equal(t, []string{"internal"}, childAuth.Roles)
	})

	t.Run("EmptyParentDoesNotPropagateNoise", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, authParentWorkflow, "")
		require.NoError(t, err)
		childAuth, err := handle.GetResult()
		require.NoError(t, err)
		assert.Empty(t, childAuth.User)
		assert.Empty(t, childAuth.Role)
		assert.Empty(t, childAuth.Roles)
	})

	t.Run("PropagatesMultipleLevels", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, authGrandparentWorkflow, "",
			WithAuthenticatedUser("alice@example.com"),
			WithAssumedRole("customer"),
			WithAuthenticatedRoles("read", "write"),
		)
		require.NoError(t, err)
		grandchildAuth, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "alice@example.com", grandchildAuth.User)
		assert.Equal(t, "customer", grandchildAuth.Role)
		assert.Equal(t, []string{"read", "write"}, grandchildAuth.Roles)
	})

	t.Run("PropagatesAfterRecovery", func(t *testing.T) {
		const wfID = "auth-recovery-test-wf"
		authRecoveryRuns.Store(0)

		handle, err := RunWorkflow(dbosCtx, authRecoveryParentWorkflow, "",
			WithWorkflowID(wfID),
			WithAuthenticatedUser("alice@example.com"),
			WithAssumedRole("customer"),
			WithAuthenticatedRoles("read", "write"),
		)
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)

		// Simulate crash: reset parent to PENDING so recovery re-runs it. The
		// re-run spawns the child fresh (nothing checkpointed), so the child's
		// identity must come from the re-attached auth context.
		setWorkflowStatusPending(t, dbosCtx, wfID)

		recoveredHandles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err)
		require.Len(t, recoveredHandles, 1)

		// Use a typed handle so the JSON output decodes into authSnapshot.
		typedHandle, err := RetrieveWorkflow[authSnapshot](dbosCtx, wfID)
		require.NoError(t, err)
		childAuth, err := typedHandle.GetResult()
		require.NoError(t, err)

		assert.Equal(t, "alice@example.com", childAuth.User)
		assert.Equal(t, "customer", childAuth.Role)
		assert.Equal(t, []string{"read", "write"}, childAuth.Roles)
	})
}

// authenticatedUserSnapshot holds what GetAuthenticatedUser returns in a workflow and in one of its steps.
type authenticatedUserSnapshot struct {
	Workflow string
	Step     string
}

// getAuthenticatedUserWorkflow reads its authenticated user from the workflow context and from a step context.
func getAuthenticatedUserWorkflow(ctx Context, _ string) (authenticatedUserSnapshot, error) {
	workflowUser, err := GetAuthenticatedUser(ctx)
	if err != nil {
		return authenticatedUserSnapshot{}, err
	}
	stepUser, err := RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
		dbosStepCtx, ok := stepCtx.(Context)
		if !ok {
			return "", fmt.Errorf("expected step context to be a dbos.Context, got %T", stepCtx)
		}
		return GetAuthenticatedUser(dbosStepCtx)
	})
	if err != nil {
		return authenticatedUserSnapshot{}, err
	}
	return authenticatedUserSnapshot{Workflow: workflowUser, Step: stepUser}, nil
}

// getAuthenticatedUserParentWorkflow spawns getAuthenticatedUserWorkflow without passing any auth opts.
func getAuthenticatedUserParentWorkflow(ctx Context, _ string) (authenticatedUserSnapshot, error) {
	handle, err := RunWorkflow(ctx, getAuthenticatedUserWorkflow, "")
	if err != nil {
		return authenticatedUserSnapshot{}, err
	}
	return handle.GetResult()
}

func TestGetAuthenticatedUser(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, getAuthenticatedUserWorkflow)
	RegisterWorkflow(dbosCtx, getAuthenticatedUserParentWorkflow)
	queue, err := RegisterQueue(dbosCtx, "get-authenticated-user-queue")
	require.NoError(t, err, "failed to register queue")
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	t.Run("InWorkflowAndStep", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, getAuthenticatedUserWorkflow, "", WithAuthenticatedUser("alice@example.com"))
		require.NoError(t, err)
		users, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "alice@example.com", users.Workflow)
		assert.Equal(t, "alice@example.com", users.Step)
	})

	t.Run("InheritedFromParent", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, getAuthenticatedUserParentWorkflow, "", WithAuthenticatedUser("alice@example.com"))
		require.NoError(t, err)
		users, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "alice@example.com", users.Workflow)
		assert.Equal(t, "alice@example.com", users.Step)
	})

	t.Run("InEnqueuedWorkflow", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, getAuthenticatedUserWorkflow, "", WithQueue(queue), WithAuthenticatedUser("alice@example.com"))
		require.NoError(t, err)
		users, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "alice@example.com", users.Workflow)
		assert.Equal(t, "alice@example.com", users.Step)
	})

	t.Run("EmptyWhenNotSet", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, getAuthenticatedUserWorkflow, "")
		require.NoError(t, err)
		users, err := handle.GetResult()
		require.NoError(t, err)
		assert.Empty(t, users.Workflow)
		assert.Empty(t, users.Step)
	})

	t.Run("ErrorsOutsideWorkflow", func(t *testing.T) {
		_, err := GetAuthenticatedUser(dbosCtx)
		require.Error(t, err)
	})
}

func TestWorkflowHandles(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, slowWorkflow)
	RegisterWorkflow(dbosCtx, payloadTestWorkflow)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	t.Run("PayloadTablesHoldInputsAndOutputs", func(t *testing.T) {
		workflowID := runPayloadWorkflow(t, dbosCtx, "hello")

		assert.Nil(t, rawQueryString(t, dbosCtx, `SELECT inputs FROM %sworkflow_status WHERE workflow_uuid = $1`, workflowID))
		assert.Nil(t, rawQueryString(t, dbosCtx, `SELECT output FROM %sworkflow_status WHERE workflow_uuid = $1`, workflowID))
		inputs, outputs, steps := payloadRowCounts(t, dbosCtx, workflowID)
		assert.Equal(t, 1, inputs)
		assert.Equal(t, 1, outputs)
		assert.Equal(t, 1, steps)
		require.NotNil(t, rawQueryString(t, dbosCtx, `SELECT inputs FROM %sworkflow_input WHERE workflow_uuid = $1`, workflowID))
		require.NotNil(t, rawQueryString(t, dbosCtx, `SELECT output FROM %sworkflow_output WHERE workflow_uuid = $1`, workflowID))

		// Reads assemble the row from the split tables
		statuses, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(workflowID), WithFilterLoadInput(true), WithFilterLoadOutput(true))
		require.NoError(t, err)
		require.Len(t, statuses, 1)
		require.NotNil(t, statuses[0].Input)
		assert.NotEmpty(t, statuses[0].Output)
		handle, err := RetrieveWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "step:hello", result)
	})

	t.Run("LegacyPayloadColumnsStillRead", func(t *testing.T) {
		// A row written before the split carries its payloads on workflow_status
		// and has no payload rows at all.
		workflowID := runPayloadWorkflow(t, dbosCtx, "legacy")
		legacyInputs := rawQueryString(t, dbosCtx, `SELECT inputs FROM %sworkflow_input WHERE workflow_uuid = $1`, workflowID)
		legacyOutput := rawQueryString(t, dbosCtx, `SELECT output FROM %sworkflow_output WHERE workflow_uuid = $1`, workflowID)
		require.NotNil(t, legacyInputs)
		require.NotNil(t, legacyOutput)
		rawExec(t, dbosCtx, `UPDATE %sworkflow_status SET inputs = $1, output = $2 WHERE workflow_uuid = $3`, *legacyInputs, *legacyOutput, workflowID)
		rawExec(t, dbosCtx, `DELETE FROM %sworkflow_input WHERE workflow_uuid = $1`, workflowID)
		rawExec(t, dbosCtx, `DELETE FROM %sworkflow_output WHERE workflow_uuid = $1`, workflowID)

		statuses, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(workflowID), WithFilterLoadInput(true), WithFilterLoadOutput(true))
		require.NoError(t, err)
		require.Len(t, statuses, 1)
		require.NotNil(t, statuses[0].Input)
		assert.NotEmpty(t, statuses[0].Output)
		handle, err := RetrieveWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "step:legacy", result)
	})

	workflowSleep := 1 * time.Second

	// A handle timeout must look the same to a caller whichever flavor of handle
	// produced it: the two are meant to be interchangeable, and doc.go documents
	// ErrTimeout for GetResult without qualifying which one you hold. Table-driven
	// over both so the assertions cannot drift apart again.
	timeoutHandleFlavors := []struct {
		name       string
		makeHandle func(t *testing.T) WorkflowHandle[string]
	}{
		{
			name: "InMemoryHandle",
			makeHandle: func(t *testing.T) WorkflowHandle[string] {
				handle, err := RunWorkflow(dbosCtx, slowWorkflow, workflowSleep)
				require.NoError(t, err, "failed to start workflow")
				require.IsType(t, &workflowHandle[string]{}, handle, "expected an in-memory handle")
				return handle
			},
		},
		{
			name: "PollingHandle",
			makeHandle: func(t *testing.T) WorkflowHandle[string] {
				originalHandle, err := RunWorkflow(dbosCtx, slowWorkflow, workflowSleep)
				require.NoError(t, err, "failed to start workflow")
				pollingHandle, err := RetrieveWorkflow[string](dbosCtx, originalHandle.GetWorkflowID())
				require.NoError(t, err, "failed to retrieve workflow")
				require.IsType(t, &workflowPollingHandle[string]{}, pollingHandle, "expected a polling handle")
				return pollingHandle
			},
		},
	}

	for _, flavor := range timeoutHandleFlavors {
		t.Run("WorkflowHandleTimeout/"+flavor.name, func(t *testing.T) {
			handle := flavor.makeHandle(t)

			start := time.Now()
			_, err := handle.GetResult(WithHandleTimeout(10*time.Millisecond), WithHandlePollingInterval(1*time.Millisecond))
			duration := time.Since(start)

			require.Error(t, err, "expected timeout error")
			assert.True(t, duration < 100*time.Millisecond, "timeout should occur quickly")
			// Only the shared prefix is asserted: the polling handle can exit
			// through either the poll loop or the retrier's backoff depending on
			// which notices the expiry first, and the two word it differently.
			assert.Contains(t, err.Error(), "Operation timed out")
			assert.True(t, errors.Is(err, ErrTimeout), "expected a DBOS timeout error, got: %v", err)
			assert.True(t, errors.Is(err, context.DeadlineExceeded),
				"expected error to be detectable as context.DeadlineExceeded, got: %v", err)

			// The coded error exists so it survives being checkpointed: a bare
			// context sentinel degrades to a plain string and stops matching.
			encoded := serializeWorkflowError(nil, err, NewGobSerializer().Name())
			roundTripped := deserializeWorkflowError(&encoded)
			assert.True(t, errors.Is(roundTripped, ErrTimeout),
				"expected ErrTimeout to survive a DB round trip, got: %v", roundTripped)
			assert.True(t, errors.Is(roundTripped, context.DeadlineExceeded),
				"expected the cause to survive a DB round trip, got: %v", roundTripped)
		})
	}
}

func TestWorkflowHandleContextCancel(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	databaseURL := backendDatabaseURL(t)
	RegisterWorkflow(dbosCtx, getEventWorkflow)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	t.Run("WorkflowHandleContextCancel", func(t *testing.T) {
		getEventWorkflowStartedSignal.Clear()
		handle, err := RunWorkflow(dbosCtx, getEventWorkflow, getEventWorkflowInput{
			TargetWorkflowID: "test-workflow-id",
			Key:              "test-key",
		})
		require.NoError(t, err, "failed to start workflow")

		resultChan := make(chan error)
		go func() {
			_, err := handle.GetResult()
			resultChan <- err
		}()

		getEventWorkflowStartedSignal.Wait()
		getEventWorkflowStartedSignal.Clear()

		dbosCtx.Shutdown(dbosCtx, 1*time.Second)

		// The interrupted workflow's park exits with the shutdown cancellation.
		err = <-resultChan
		require.Error(t, err, "expected error from a shut-down runtime")
		assert.True(t, errors.Is(err, context.Canceled),
			"expected the shutdown cancellation, got: %v", err)

		// Shutdown must not durably cancel the in-flight workflow: its row
		// stays PENDING so the next launch recovers it.
		client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: databaseURL})
		require.NoError(t, err, "failed to create client")
		defer client.Shutdown(client, 10*time.Second)
		statusHandle, err := client.RetrieveWorkflow(client, handle.GetWorkflowID())
		require.NoError(t, err, "failed to retrieve workflow")
		status, err := statusHandle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		assert.Equal(t, WorkflowStatusPending, status.Status,
			"workflow interrupted by shutdown must remain PENDING for recovery")
	})
}

// stubPatchCheckDB answers every DoesPatchExists call made through the
// SystemDatabase interface with a fixed result. Only DeprecatePatch reaches
// it that way — SysDB.Patch invokes its own method directly, so Patch keeps
// working when the embedded SystemDatabase is real.
type stubPatchCheckDB struct {
	sysdb.SystemDatabase
	name string
	err  error
}

func (f *stubPatchCheckDB) DoesPatchExists(context.Context, sysdb.PatchDBInput) (string, error) {
	return f.name, f.err
}

// TestDeprecatePatchStepID exercises DeprecatePatch's step-ID accounting
// directly: the step ID may only advance when the history lookup confirms
// the patch marker occupies the next slot. In particular a failed lookup
// must leave it untouched — guessing either way corrupts step numbering.
func TestDeprecatePatchStepID(t *testing.T) {
	run := func(db sysdb.SystemDatabase) (*workflowState, error) {
		wfState := &workflowState{workflowID: "wf-id", stepID: 3}
		c := &dbosContext{
			ctx:      context.WithValue(context.Background(), workflowStateKey, wfState),
			config:   &Config{EnablePatching: true},
			logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
			systemDB: db,
		}
		return wfState, c.DeprecatePatch(nil, "my-patch")
	}

	t.Run("MarkerPresentConsumesStepID", func(t *testing.T) {
		ws, err := run(&stubPatchCheckDB{name: _DBOS_PATCH_PREFIX + "my-patch"})
		require.NoError(t, err)
		require.Equal(t, 4, ws.stepID)
	})

	t.Run("NoRowLeavesStepIDUntouched", func(t *testing.T) {
		ws, err := run(&stubPatchCheckDB{err: sysdb.ErrNoRows})
		require.NoError(t, err)
		require.Equal(t, 3, ws.stepID)
	})

	t.Run("OtherMarkerLeavesStepIDUntouched", func(t *testing.T) {
		ws, err := run(&stubPatchCheckDB{name: _DBOS_PATCH_PREFIX + "other-patch"})
		require.NoError(t, err)
		require.Equal(t, 3, ws.stepID)
	})

	t.Run("LookupErrorPropagatesAndLeavesStepIDUntouched", func(t *testing.T) {
		injected := errors.New("simulated patch lookup failure")
		ws, err := run(&stubPatchCheckDB{err: injected})
		require.ErrorIs(t, err, injected)
		require.Equal(t, 3, ws.stepID)
	})
}

func TestPatching(t *testing.T) {
	t.Run("PatchingEnabled", func(t *testing.T) {
		// Create a DBOS context with patching enabled
		databaseURL := backendDatabaseURL(t)
		resetTestDatabase(t, databaseURL)
		dbosCtx, err := NewContext(context.Background(), Config{
			DatabaseURL:        databaseURL,
			AppName:            "test-app-patching-enabled",
			EnablePatching:     true,
			ApplicationVersion: "PATCHING_ENABLED",
		})
		require.NoError(t, err, "failed to create DBOS context with patching enabled")
		require.Equal(t, "PATCHING_ENABLED", dbosCtx.GetApplicationVersion(), "expected application version to be PATCHING_ENABLED")

		// Register cleanup
		t.Cleanup(func() {
			if dbosCtx != nil {
				Shutdown(dbosCtx, 30*time.Second)
			}
		})

		step := func(input int) (int, error) {
			return input + 1, nil
		}

		stepPatched := func(input int) (int, error) {
			return input + 2, nil
		}

		wf := func(ctx Context, input int) (int, error) {
			// step < step to patch
			RunAsStep(ctx, func(ctx context.Context) (int, error) {
				return step(input)
			}, WithStepName("firstStep"))
			// step to patch
			res, err := RunAsStep(ctx, func(ctx context.Context) (int, error) {
				return step(input)
			}, WithStepName("patch-step"))
			if err != nil {
				return 0, err
			}
			// step > step to patch
			RunAsStep(ctx, func(ctx context.Context) (int, error) {
				return step(input)
			}, WithStepName("lastStep"))
			return res, nil
		}

		RegisterWorkflow(dbosCtx, wf, WithWorkflowName("wf"))
		require.NoError(t, Launch(dbosCtx))

		handle, err := RunWorkflow(dbosCtx, wf, 1)
		require.NoError(t, err, "failed to start workflow")
		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result")
		require.Equal(t, 2, result, "expected result to be 2")

		wfPatched := func(ctx Context, input int) (int, error) {
			// step < step to patch
			RunAsStep(ctx, func(ctx context.Context) (int, error) {
				return step(input)
			}, WithStepName("firstStep"))

			// step to patch
			patched, err := Patch(ctx, "my-patch")
			if err != nil {
				return 0, err
			}
			var res int
			if patched {
				res, err = RunAsStep(ctx, func(ctx context.Context) (int, error) {
					return stepPatched(input)
				}, WithStepName("patched-step"))
				if err != nil {
					return 0, err
				}
			} else {
				res, err = RunAsStep(ctx, func(ctx context.Context) (int, error) {
					return step(input)
				}, WithStepName("patch-step"))
				if err != nil {
					return 0, err
				}
			}

			// step > step to patch
			RunAsStep(ctx, func(ctx context.Context) (int, error) {
				return step(input)
			}, WithStepName("lastStep"))

			return res, nil
		}

		// Clear the context registries and re-register the patched wf with the same name
		dbosCtx.(*dbosContext).launched.Store(false)
		clearRegistries(dbosCtx)
		RegisterWorkflow(dbosCtx, wfPatched, WithWorkflowName("wf"))
		dbosCtx.(*dbosContext).launched.Store(true)

		// new invocation takes the new code and has the patch step recorded
		patchedHandle, err := RunWorkflow(dbosCtx, wfPatched, 1)
		require.NoError(t, err, "failed to start workflow")
		result, err = patchedHandle.GetResult()
		require.NoError(t, err, "failed to get result")
		require.Equal(t, 3, result, "expected result to be 3")
		steps, err := GetWorkflowSteps(dbosCtx, patchedHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Equal(t, 4, len(steps), "expected 4 steps")
		require.Equal(t, "DBOS.patch-my-patch", steps[1].StepName, "expected step name to be DBOS.patch-my-patch")

		// Fork the workflow at different steps and verify behavior
		// Steps 0 and 1 should take the new code (patched), step 2 should take the old code
		for startStep := 0; startStep <= 2; startStep++ {
			forkHandle, err := ForkWorkflow[int](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: handle.GetWorkflowID(), StartStep: uint(startStep)})
			require.NoError(t, err, "failed to fork workflow at step %d", startStep)
			result, err := forkHandle.GetResult()
			require.NoError(t, err, "failed to get result for fork at step %d", startStep)
			steps, err := GetWorkflowSteps(dbosCtx, forkHandle.GetWorkflowID())
			require.NoError(t, err, "failed to get workflow steps for fork at step %d", startStep)

			if startStep < 2 {
				// Forking before step 2 should take the new code
				require.Equal(t, 3, result, "expected result to be 3 when forking at step %d", startStep)
				require.Equal(t, 4, len(steps), "expected 4 steps when forking at step %d", startStep)
				require.Equal(t, "DBOS.patch-my-patch", steps[1].StepName, "expected step name to be DBOS.patch-my-patch when forking at step %d", startStep)
			} else {
				// Forking at step 2 should take the old code
				require.Equal(t, 2, result, "expected result to be 2 when forking at step %d", startStep)
				require.Equal(t, 3, len(steps), "expected 3 steps when forking at step %d", startStep)
			}
		}

		wfDeprecatePatch := func(ctx Context, input int) (int, error) {
			RunAsStep(ctx, func(ctx context.Context) (int, error) {
				return step(input)
			}, WithStepName("firstStep"))
			DeprecatePatch(ctx, "my-patch")
			res, err := RunAsStep(ctx, func(ctx context.Context) (int, error) {
				return stepPatched(input)
			}, WithStepName("patched-step"))
			if err != nil {
				return 0, err
			}
			RunAsStep(ctx, func(ctx context.Context) (int, error) {
				return step(input)
			}, WithStepName("lastStep"))
			return res, nil
		}

		// Clear the context registries and register the deprecated wf with the same name
		dbosCtx.(*dbosContext).launched.Store(false)
		clearRegistries(dbosCtx)
		RegisterWorkflow(dbosCtx, wfDeprecatePatch, WithWorkflowName("wf"))
		dbosCtx.(*dbosContext).launched.Store(true)

		// deprecated invocation skips the patch deprecation entirely
		deprecatedHandle, err := RunWorkflow(dbosCtx, wfDeprecatePatch, 1)
		require.NoError(t, err, "failed to start workflow")
		result, err = deprecatedHandle.GetResult()
		require.NoError(t, err, "failed to get result")
		require.Equal(t, 3, result, "expected result to be 3")
		steps, err = GetWorkflowSteps(dbosCtx, deprecatedHandle.GetWorkflowID())
		require.NoError(t, err, "failed to get workflow steps")
		require.Equal(t, 3, len(steps), "expected 3 steps")

		// Forking an old workflow (post-patch), at or after the patch step, on the new code should work without non-determinism errors
		// Because step 1 (the patch) is matched by DeprecatePatch in the new code
		for _, startStep := range []uint{2, 3} {
			forkHandle, err := ForkWorkflow[int](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: patchedHandle.GetWorkflowID(), StartStep: startStep})
			require.NoError(t, err, "failed to fork workflow")
			result, err = forkHandle.GetResult()
			require.NoError(t, err, "failed to get result")
			require.Equal(t, 3, result, "expected result to be 3")
			steps, err = GetWorkflowSteps(dbosCtx, forkHandle.GetWorkflowID())
			require.NoError(t, err, "failed to get workflow steps")
			require.Equal(t, 4, len(steps), "expected 4 steps")
			require.Equal(t, "DBOS.patch-my-patch", steps[1].StepName, "expected step name to be DBOS.patch-my-patch")
		}

		// Forking an old workflow (pre-patch), after the patch step, on the new code will result in a non-determinism error, because the 2nd step name changed
		// Because the patch step now has a new name
		forkHandle, err := ForkWorkflow[int](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: handle.GetWorkflowID(), StartStep: 2})
		require.NoError(t, err, "failed to fork workflow")
		_, err = forkHandle.GetResult()
		require.Error(t, err, "expected error when forking old workflow onto new workflow")
		require.Contains(t, err.Error(), fmt.Sprintf("DBOS Error %s", ErrorCodeUnexpectedStep))
	})

	// A DB error during DeprecatePatch's history check must surface, not be
	// swallowed. Swallowing it skips the patch marker's step ID, so every
	// subsequent step drifts one slot back into the marker's position and the
	// re-execution dies with a spurious ErrorCodeUnexpectedStep non-determinism error.
	t.Run("DeprecatePatchDBErrorPropagates", func(t *testing.T) {
		databaseURL := backendDatabaseURL(t)
		resetTestDatabase(t, databaseURL)
		dbosCtx, err := NewContext(context.Background(), Config{
			DatabaseURL:        databaseURL,
			AppName:            "test-app-deprecate-patch-db-error",
			EnablePatching:     true,
			ApplicationVersion: "PATCHING_ENABLED",
		})
		require.NoError(t, err, "failed to create DBOS context")
		t.Cleanup(func() {
			Shutdown(dbosCtx, 30*time.Second)
		})

		injectedErr := errors.New("simulated patch lookup failure")
		c := dbosCtx.(*dbosContext)
		c.systemDB = &stubPatchCheckDB{SystemDatabase: c.systemDB, err: injectedErr}

		step := func(input int) (int, error) {
			return input + 1, nil
		}

		wfPatched := func(ctx Context, input int) (int, error) {
			RunAsStep(ctx, func(ctx context.Context) (int, error) {
				return step(input)
			}, WithStepName("firstStep"))
			if _, err := Patch(ctx, "my-patch"); err != nil {
				return 0, err
			}
			return RunAsStep(ctx, func(ctx context.Context) (int, error) {
				return step(input)
			}, WithStepName("secondStep"))
		}

		RegisterWorkflow(dbosCtx, wfPatched, WithWorkflowName("wf"))
		require.NoError(t, Launch(dbosCtx))

		handle, err := RunWorkflow(dbosCtx, wfPatched, 1)
		require.NoError(t, err, "failed to start workflow")
		_, err = handle.GetResult()
		require.NoError(t, err, "failed to get result")
		// History: 0=firstStep, 1=DBOS.patch-my-patch, 2=secondStep

		wfDeprecated := func(ctx Context, input int) (int, error) {
			RunAsStep(ctx, func(ctx context.Context) (int, error) {
				return step(input)
			}, WithStepName("firstStep"))
			if err := DeprecatePatch(ctx, "my-patch"); err != nil {
				return 0, err
			}
			return RunAsStep(ctx, func(ctx context.Context) (int, error) {
				return step(input)
			}, WithStepName("secondStep"))
		}

		dbosCtx.(*dbosContext).launched.Store(false)
		clearRegistries(dbosCtx)
		RegisterWorkflow(dbosCtx, wfDeprecated, WithWorkflowName("wf"))
		dbosCtx.(*dbosContext).launched.Store(true)

		// Re-execute the patched history on the deprecated code: after
		// firstStep replays, DeprecatePatch checks the marker at step 1 and
		// the check fails with the injected error.
		forkHandle, err := ForkWorkflow[int](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: handle.GetWorkflowID(), StartStep: 2})
		require.NoError(t, err, "failed to fork workflow")
		_, err = forkHandle.GetResult()
		require.Error(t, err, "expected the patch lookup error to surface")
		require.Contains(t, err.Error(), "simulated patch lookup failure")
		require.NotContains(t, err.Error(), fmt.Sprintf("DBOS Error %s", ErrorCodeUnexpectedStep), "step IDs drifted into the patch marker's slot")
	})

	t.Run("PatchBeforeWaitingRecv", func(t *testing.T) {
		// Recv records its timeout sleep, at the step ID after its own, while it
		// waits. A patch added before that Recv finds the Recv's step ID empty on
		// recovery; it must read the sleep past it as "already passed", not insert
		// a marker that shifts the Recv onto the sleep's step ID.
		databaseURL := backendDatabaseURL(t)
		resetTestDatabase(t, databaseURL)
		dbosCtx, err := NewContext(context.Background(), Config{
			DatabaseURL:        databaseURL,
			AppName:            "test-app-patch-before-recv",
			ApplicationVersion: "test-version",
		})
		require.NoError(t, err, "failed to create DBOS context")
		t.Cleanup(func() {
			Shutdown(dbosCtx, 30*time.Second)
		})

		stepOne := func(ctx context.Context) (int, error) {
			return 1, nil
		}
		wf := func(ctx Context, _ string) (string, error) {
			if _, err := RunAsStep(ctx, stepOne, WithStepName("stepOne")); err != nil {
				return "", err
			}
			return Recv[string](ctx, "approval", time.Minute)
		}
		RegisterWorkflow(dbosCtx, wf, WithWorkflowName("wf"))
		require.NoError(t, Launch(dbosCtx))

		// v1: stepOne at 0, Recv at 1, its timeout sleep at 2.
		v1ID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, wf, "", WithWorkflowID(v1ID))
		require.NoError(t, err, "failed to start workflow")
		waitForStepName(t, dbosCtx, v1ID, "DBOS.sleep")
		require.NoError(t, Send(dbosCtx, v1ID, "first", "approval"))
		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result")
		require.Equal(t, "first", result)
		require.Equal(t, []string{"stepOne", "DBOS.recv", "DBOS.sleep"}, workflowStepNames(t, dbosCtx, v1ID))

		// The process died while the Recv waited: steps 0 and 2 recorded, 1 not.
		deleteStepCheckpoint(t, dbosCtx, v1ID, 1)
		setWorkflowStatusPending(t, dbosCtx, v1ID)

		// v2 adds a patch between the step and the Recv.
		var mu sync.Mutex
		var patchedRuns []string
		wfPatched := func(ctx Context, _ string) (string, error) {
			if _, err := RunAsStep(ctx, stepOne, WithStepName("stepOne")); err != nil {
				return "", err
			}
			patched, err := Patch(ctx, "before-wait")
			if err != nil {
				return "", err
			}
			if patched {
				wfID, err := GetWorkflowID(ctx)
				if err != nil {
					return "", err
				}
				mu.Lock()
				patchedRuns = append(patchedRuns, wfID)
				mu.Unlock()
			}
			return Recv[string](ctx, "approval", time.Minute)
		}
		dbosCtx.(*dbosContext).launched.Store(false)
		clearRegistries(dbosCtx)
		RegisterWorkflow(dbosCtx, wfPatched, WithWorkflowName("wf"))
		dbosCtx.(*dbosContext).launched.Store(true)

		// Recovery resumes the v1 execution, which stays on the old path.
		recovered, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err, "failed to recover pending workflows")
		require.Len(t, recovered, 1)
		require.Equal(t, v1ID, recovered[0].GetWorkflowID())
		require.NoError(t, Send(dbosCtx, v1ID, "second", "approval"))
		recoveredHandle, err := RetrieveWorkflow[string](dbosCtx, v1ID)
		require.NoError(t, err, "failed to retrieve workflow")
		result, err = recoveredHandle.GetResult()
		require.NoError(t, err, "the recovered execution must not hit a non-determinism error")
		require.Equal(t, "second", result)
		mu.Lock()
		require.Empty(t, patchedRuns, "the recovered execution must not take the patch")
		mu.Unlock()
		require.Equal(t, []string{"stepOne", "DBOS.recv", "DBOS.sleep"}, workflowStepNames(t, dbosCtx, v1ID))

		// A new execution takes the patch and records its marker before the Recv.
		v2ID := uuid.NewString()
		handle, err = RunWorkflow(dbosCtx, wfPatched, "", WithWorkflowID(v2ID))
		require.NoError(t, err, "failed to start workflow")
		waitForStepName(t, dbosCtx, v2ID, "DBOS.sleep")
		require.NoError(t, Send(dbosCtx, v2ID, "third", "approval"))
		result, err = handle.GetResult()
		require.NoError(t, err, "failed to get result")
		require.Equal(t, "third", result)
		mu.Lock()
		require.Equal(t, []string{v2ID}, patchedRuns)
		mu.Unlock()
		require.Equal(t, []string{"stepOne", "DBOS.patch-before-wait", "DBOS.recv", "DBOS.sleep"}, workflowStepNames(t, dbosCtx, v2ID))
	})

	t.Run("PatchBeforeConcurrentSteps", func(t *testing.T) {
		// Steps started with Go take their step IDs up front and checkpoint in any
		// order, so an execution can stop with a later step ID recorded and an
		// earlier one empty. A patch added before them must read the later
		// checkpoint as proof the execution passed that point on the old code.
		databaseURL := backendDatabaseURL(t)
		resetTestDatabase(t, databaseURL)
		dbosCtx, err := NewContext(context.Background(), Config{
			DatabaseURL:        databaseURL,
			AppName:            "test-app-patch-before-go",
			ApplicationVersion: "test-version",
		})
		require.NoError(t, err, "failed to create DBOS context")
		t.Cleanup(func() {
			Shutdown(dbosCtx, 30*time.Second)
		})

		stepOneStarted := NewEvent()
		stepOneRelease := make(chan struct{})
		stepOne := func(ctx context.Context) (int, error) {
			stepOneStarted.Set()
			select {
			case <-stepOneRelease:
				return 1, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		stepTwo := func(ctx context.Context) (int, error) {
			return 2, nil
		}
		runConcurrently := func(ctx Context) (int, error) {
			ch1, err := Go(ctx, stepOne, WithStepName("stepOne"))
			if err != nil {
				return 0, err
			}
			ch2, err := Go(ctx, stepTwo, WithStepName("stepTwo"))
			if err != nil {
				return 0, err
			}
			o1, o2 := <-ch1, <-ch2
			if err := errors.Join(o1.Err, o2.Err); err != nil {
				return 0, err
			}
			return o1.Result + o2.Result, nil
		}
		wf := func(ctx Context, _ string) (int, error) {
			return runConcurrently(ctx)
		}
		RegisterWorkflow(dbosCtx, wf, WithWorkflowName("wf"))
		require.NoError(t, Launch(dbosCtx))

		// v1: stepOne takes step ID 0 and stepTwo 1. stepTwo checkpoints while
		// stepOne is still running, then the workflow is cancelled, which
		// interrupts stepOne: step ID 0 stays empty. CancelWorkflow only marks
		// the row and does not interrupt a running step, so cancel the context
		// the workflow runs under, which also cancels it durably.
		cancelCtx, cancelFunc := WithCancel(dbosCtx)
		defer cancelFunc()
		v1ID := uuid.NewString()
		handle, err := RunWorkflow(cancelCtx, wf, "", WithWorkflowID(v1ID))
		require.NoError(t, err, "failed to start workflow")
		stepOneStarted.Wait()
		waitForStepName(t, dbosCtx, v1ID, "stepTwo")
		cancelFunc()
		_, err = handle.GetResult()
		require.Error(t, err, "expected error from cancelled workflow")
		require.ErrorIs(t, err, context.Canceled)
		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			require.NoError(t, err, "failed to get workflow status")
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 50*time.Millisecond, "workflow did not reach cancelled status in time")
		steps, err := GetWorkflowSteps(dbosCtx, v1ID)
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 1, "only stepTwo must be recorded")
		require.Equal(t, 1, steps[0].StepID)
		require.Equal(t, "stepTwo", steps[0].StepName)

		// v2 adds a patch before the concurrent steps.
		var mu sync.Mutex
		var patchedRuns []string
		wfPatched := func(ctx Context, _ string) (int, error) {
			patched, err := Patch(ctx, "before-steps")
			if err != nil {
				return 0, err
			}
			if patched {
				wfID, err := GetWorkflowID(ctx)
				if err != nil {
					return 0, err
				}
				mu.Lock()
				patchedRuns = append(patchedRuns, wfID)
				mu.Unlock()
			}
			return runConcurrently(ctx)
		}
		dbosCtx.(*dbosContext).launched.Store(false)
		clearRegistries(dbosCtx)
		RegisterWorkflow(dbosCtx, wfPatched, WithWorkflowName("wf"))
		dbosCtx.(*dbosContext).launched.Store(true)

		// Resumed on v2, the v1 execution stays on the old path: stepOne runs
		// again at 0 and stepTwo replays at 1.
		close(stepOneRelease)
		resumed, err := ResumeWorkflow[int](dbosCtx, v1ID)
		require.NoError(t, err, "failed to resume workflow")
		result, err := resumed.GetResult()
		require.NoError(t, err, "the resumed execution must not hit a non-determinism error")
		require.Equal(t, 3, result)
		mu.Lock()
		require.Empty(t, patchedRuns, "the resumed execution must not take the patch")
		mu.Unlock()
		steps, err = GetWorkflowSteps(dbosCtx, v1ID)
		require.NoError(t, err, "failed to get workflow steps")
		require.Len(t, steps, 2)
		require.Equal(t, 0, steps[0].StepID)
		require.Equal(t, "stepOne", steps[0].StepName)
		require.Equal(t, 1, steps[1].StepID)
		require.Equal(t, "stepTwo", steps[1].StepName)

		// A new execution takes the patch and records its marker first.
		v2ID := uuid.NewString()
		handle, err = RunWorkflow(dbosCtx, wfPatched, "", WithWorkflowID(v2ID))
		require.NoError(t, err, "failed to start workflow")
		result, err = handle.GetResult()
		require.NoError(t, err, "failed to get result")
		require.Equal(t, 3, result)
		mu.Lock()
		require.Equal(t, []string{v2ID}, patchedRuns)
		mu.Unlock()
		require.Equal(t, []string{"DBOS.patch-before-steps", "stepOne", "stepTwo"}, workflowStepNames(t, dbosCtx, v2ID))
	})

	t.Run("PatchingNeedsNoFlag", func(t *testing.T) {
		// Patch and DeprecatePatch work without EnablePatching: a fixed ApplicationVersion
		// is enough for every deployment to recover and dequeue each other's workflows.
		databaseURL := backendDatabaseURL(t)
		dbosCtxNoPatching, err := NewContext(context.Background(), Config{
			DatabaseURL: databaseURL,
			AppName:     "test-app-no-patching",
		})
		require.NoError(t, err, "failed to create DBOS context without patching")
		require.NotEqual(t, "PATCHING_ENABLED", dbosCtxNoPatching.GetApplicationVersion(), "expected application version to not be PATCHING_ENABLED")

		wfWithPatch := func(ctx Context, input int) (int, error) {
			patched, err := Patch(ctx, "test-patch")
			if err != nil {
				return 0, err
			}
			if patched {
				return input + 10, nil
			}
			return input, nil
		}
		RegisterWorkflow(dbosCtxNoPatching, wfWithPatch)

		wfWithDeprecatePatch := func(ctx Context, input int) (int, error) {
			if err := DeprecatePatch(ctx, "test-patch"); err != nil {
				return 0, err
			}
			return input + 10, nil
		}
		RegisterWorkflow(dbosCtxNoPatching, wfWithDeprecatePatch)

		err = Launch(dbosCtxNoPatching)
		require.NoError(t, err, "failed to launch DBOS context")
		defer Shutdown(dbosCtxNoPatching, 10*time.Second)

		// A new workflow takes the patched path.
		handle, err := RunWorkflow(dbosCtxNoPatching, wfWithPatch, 1)
		require.NoError(t, err, "failed to start workflow")
		result, err := handle.GetResult()
		require.NoError(t, err, "Patch must work without EnablePatching")
		require.Equal(t, 11, result)

		handle2, err := RunWorkflow(dbosCtxNoPatching, wfWithDeprecatePatch, 1)
		require.NoError(t, err, "failed to start workflow with DeprecatePatch")
		result, err = handle2.GetResult()
		require.NoError(t, err, "DeprecatePatch must work without EnablePatching")
		require.Equal(t, 11, result)
	})

	t.Run("PatchingEnabledWithVersioning", func(t *testing.T) {
		t.Run("PreservesApplicationVersionWhenSetInConfig", func(t *testing.T) {
			// Clear env vars to ensure we're testing config values
			t.Setenv("DBOS__APPVERSION", "")
			databaseURL := backendDatabaseURL(t)
			resetTestDatabase(t, databaseURL)

			// Create a DBOS context with patching enabled and a custom application version
			dbosCtx, err := NewContext(context.Background(), Config{
				DatabaseURL:        databaseURL,
				AppName:            "test-app-patching-with-version",
				EnablePatching:     true,
				ApplicationVersion: "custom-version-1.2.3",
			})
			require.NoError(t, err, "failed to create DBOS context with patching enabled and custom version")
			require.Equal(t, "custom-version-1.2.3", dbosCtx.GetApplicationVersion(), "expected application version to be preserved from config")

			// Register cleanup
			t.Cleanup(func() {
				if dbosCtx != nil {
					Shutdown(dbosCtx, 30*time.Second)
				}
			})
		})

		t.Run("EnvironmentVariableOverridesPatchingEnabled", func(t *testing.T) {
			// Set environment variable to override the automatic PATCHING_ENABLED value
			t.Setenv("DBOS__APPVERSION", "env-override-version-2.0.0")
			databaseURL := backendDatabaseURL(t)
			resetTestDatabase(t, databaseURL)

			// Create a DBOS context with patching enabled but no application version in config
			// The env var should override the automatic "PATCHING_ENABLED" value
			dbosCtx, err := NewContext(context.Background(), Config{
				DatabaseURL:    databaseURL,
				AppName:        "test-app-patching-env-override",
				EnablePatching: true,
				// ApplicationVersion left empty - should default to "PATCHING_ENABLED" but env var overrides it
			})
			require.NoError(t, err, "failed to create DBOS context with patching enabled")
			require.Equal(t, "env-override-version-2.0.0", dbosCtx.GetApplicationVersion(), "expected environment variable to override PATCHING_ENABLED")

			// Register cleanup
			t.Cleanup(func() {
				if dbosCtx != nil {
					Shutdown(dbosCtx, 30*time.Second)
				}
			})
		})
	})
}

// workflowStepNames returns the names of a workflow's recorded steps, in step ID order.
func workflowStepNames(t *testing.T, dbosCtx Context, workflowID string) []string {
	t.Helper()
	steps, err := GetWorkflowSteps(dbosCtx, workflowID)
	require.NoError(t, err, "failed to get workflow steps")
	names := make([]string, len(steps))
	for i, s := range steps {
		names[i] = s.StepName
	}
	return names
}

// waitForStepName waits until the workflow has a step with this name recorded.
func waitForStepName(t *testing.T, dbosCtx Context, workflowID, stepName string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return slices.Contains(workflowStepNames(t, dbosCtx, workflowID), stepName)
	}, 10*time.Second, 20*time.Millisecond, "no %s step recorded for %s", stepName, workflowID)
}

// deleteStepCheckpoint removes one step's checkpoint, as if the process had died
// before recording it.
func deleteStepCheckpoint(t *testing.T, dbosCtx Context, workflowID string, stepID int) {
	t.Helper()
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
	query := sysDB.Dialect().RewriteQuery(fmt.Sprintf(
		`DELETE FROM %soperation_outputs WHERE workflow_uuid = $1 AND function_id = $2`,
		sysDB.Dialect().SchemaPrefix(sysDB.Schema())))
	_, err := sysDB.Pool().Exec(context.Background(), query, workflowID, stepID)
	require.NoError(t, err, "failed to delete step checkpoint")
}

func TestEnablePatchingIsDeprecated(t *testing.T) {
	var logs bytes.Buffer
	ctx, err := NewContext(context.Background(), Config{
		AppName:        "test-app",
		DatabaseURL:    sqliteURL(t),
		EnablePatching: true,
		Logger:         slog.New(slog.NewTextHandler(&logs, nil)),
	})
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(ctx, 10*time.Second) })
	// The deprecated flag still pins the application version, and says it is deprecated.
	assert.Equal(t, "PATCHING_ENABLED", ctx.GetApplicationVersion())
	assert.Contains(t, logs.String(), "EnablePatching is deprecated")
}

// Helper workflows for stream testing

var (
	streamBlockEvent   *Event
	streamStartedEvent *Event
	streamWriteGate    chan struct{}
)

// gatedWriteStreamWorkflow writes one value each time the gate is signaled,
// letting the test measure the reader's wake-up latency per write.
func gatedWriteStreamWorkflow(ctx Context, input struct {
	StreamKey string
	NumValues int
}) (string, error) {
	for i := range input.NumValues {
		<-streamWriteGate
		if err := WriteStream(ctx, input.StreamKey, fmt.Sprintf("value-%d", i)); err != nil {
			return "", err
		}
	}
	if err := CloseStream(ctx, input.StreamKey); err != nil {
		return "", err
	}
	return "done", nil
}

func writeStreamWorkflow(ctx Context, input struct {
	StreamKey string
	Values    []string
	Close     bool
}) (string, error) {
	// Write from workflow level
	for _, value := range input.Values {
		if err := WriteStream(ctx, input.StreamKey, value); err != nil {
			return "", err
		}
	}

	if streamStartedEvent != nil {
		streamStartedEvent.Set()
	}

	if streamBlockEvent != nil {
		streamBlockEvent.Wait()
	}

	// Write from step level with custom step name
	_, err := RunAsStep(ctx, func(stepCtx context.Context) (string, error) {
		return "", WriteStream(stepCtx.(Context), input.StreamKey, "step-value")
	}, WithStepName("not-just-write"))
	if err != nil {
		return "", err
	}

	if input.Close {
		if err := CloseStream(ctx, input.StreamKey); err != nil {
			return "", err
		}
		// Try to write after close - should error
		return "", WriteStream(ctx, input.StreamKey, "should-fail")
	}
	return "done", nil
}

// readStreamFunc is a function type that reads from a stream and returns values, closed status, and error
type readStreamFunc func(ctx Context, workflowID string, key string) ([]string, bool, error)

// syncReadStream wraps ReadStream for use in test table
func syncReadStream(ctx Context, workflowID string, key string) ([]string, bool, error) {
	return ReadStream[string](ctx, workflowID, key)
}

// asyncReadStream wraps ReadStreamAsync and collects values for use in test table
func asyncReadStream(ctx Context, workflowID string, key string) ([]string, bool, error) {
	ch, err := ReadStreamAsync[string](ctx, workflowID, key)
	if err != nil {
		return nil, false, err
	}
	return collectStreamValues(ch)
}

func TestStreams(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Register all stream workflows
	RegisterWorkflow(dbosCtx, writeStreamWorkflow)
	RegisterWorkflow(dbosCtx, gatedWriteStreamWorkflow)

	Launch(dbosCtx)

	// Test table for sync and async versions
	readFuncs := map[string]readStreamFunc{
		"Sync":  syncReadStream,
		"Async": asyncReadStream,
	}

	for name, readFunc := range readFuncs {
		t.Run(name, func(t *testing.T) {
			t.Run("SimpleReadWrite", func(t *testing.T) {
				streamBlockEvent = NewEvent()
				streamBlockEvent.Set()   // Set immediately so workflow proceeds
				streamStartedEvent = nil // Not needed for this test

				streamKey := "test-stream"
				writerHandle, err := RunWorkflow(dbosCtx, writeStreamWorkflow, struct {
					StreamKey string
					Values    []string
					Close     bool
				}{
					StreamKey: streamKey,
					Values:    []string{"value1", "value2", "value3"},
					Close:     true,
				})
				require.NoError(t, err, "failed to start writer workflow")

				// Wait for writer to complete
				_, err = writerHandle.GetResult()
				require.Error(t, err, "expected error when writing to closed stream")
				require.Contains(t, err.Error(), "stream 'test-stream' is already closed")

				// Read from the stream
				values, closed, err := ReadStream[string](dbosCtx, writerHandle.GetWorkflowID(), streamKey)
				require.NoError(t, err, "failed to read stream")
				// Should have: value1, value2, value3 (from workflow level), step-value (from RunAsStep)
				require.Equal(t, []string{"value1", "value2", "value3", "step-value"}, values, "expected 4 values")
				require.True(t, closed, "expected stream to be closed")

				// Verify steps were recorded correctly
				steps, err := GetWorkflowSteps(dbosCtx, writerHandle.GetWorkflowID())
				require.NoError(t, err, "failed to get workflow steps")
				// Should have 3 WriteStream steps (workflow-level) + 1 RunAsStep with custom name (containing step-level write) + 1 CloseStream step + 1 failed writeStream step = 6 steps
				require.Len(t, steps, 6, "expected 6 steps (3 workflow writes + 1 RunAsStep with step write + 1 close + 1 failed writeStream step)")
				require.Equal(t, "DBOS.writeStream", steps[0].StepName, "expected first step to be DBOS.writeStream")
				require.Equal(t, "DBOS.writeStream", steps[1].StepName, "expected second step to be DBOS.writeStream")
				require.Equal(t, "DBOS.writeStream", steps[2].StepName, "expected third step to be DBOS.writeStream")
				require.Equal(t, "not-just-write", steps[3].StepName, "expected fourth step to be 'not-just-write' (RunAsStep with step-level write)")
				require.Equal(t, "DBOS.closeStream", steps[4].StepName, "expected last step to be DBOS.closeStream")
				require.Equal(t, "DBOS.writeStream", steps[5].StepName, "expected fifth step to be DBOS.writeStream")
			})

			t.Run("ReadWorkflowTermination", func(t *testing.T) {
				// Initialize global events for this test
				streamBlockEvent = NewEvent()
				streamBlockEvent.Set() // Set immediately so workflow proceeds

				streamKey := "test-stream-termination"
				writerHandle, err := RunWorkflow(dbosCtx, writeStreamWorkflow, struct {
					StreamKey string
					Values    []string
					Close     bool
				}{
					StreamKey: streamKey,
					Values:    []string{"value1", "value2", "value3"},
					Close:     false, // Do NOT close stream
				})
				require.NoError(t, err, "failed to start writer workflow")

				// Wait for writer to complete (workflow terminates)
				_, err = writerHandle.GetResult()
				require.NoError(t, err, "failed to get result from writer workflow")

				// Read from the stream
				values, closed, err := readFunc(dbosCtx, writerHandle.GetWorkflowID(), streamKey)
				require.NoError(t, err, "failed to read stream")
				// Should have: value1, value2, value3 (from workflow level), step-value (from RunAsStep)
				require.Equal(t, []string{"value1", "value2", "value3", "step-value"}, values, "expected 4 values")
				require.True(t, closed, "expected stream to be closed when workflow terminates")

				// Verify steps were recorded correctly
				steps, err := GetWorkflowSteps(dbosCtx, writerHandle.GetWorkflowID())
				require.NoError(t, err, "failed to get workflow steps")
				// Should have 3 WriteStream steps (workflow-level) + 1 RunAsStep with custom name (containing step-level write) = 4 steps (no CloseStream step)
				require.Len(t, steps, 4, "expected 4 steps (3 workflow writes + 1 RunAsStep with step write, no close)")
				require.Equal(t, "DBOS.writeStream", steps[0].StepName, "expected first step to be DBOS.writeStream")
				require.Equal(t, "DBOS.writeStream", steps[1].StepName, "expected second step to be DBOS.writeStream")
				require.Equal(t, "DBOS.writeStream", steps[2].StepName, "expected third step to be DBOS.writeStream")
				require.Equal(t, "not-just-write", steps[3].StepName, "expected fourth step to be 'not-just-write' (RunAsStep with step-level write)")
			})

			t.Run("StreamWorkflowRecovery", func(t *testing.T) {
				streamBlockEvent = NewEvent()
				streamBlockEvent.Set() // Unblock so workflow runs to completion
				streamStartedEvent = nil

				streamKey := "test-stream-recovery"
				workflowID := uuid.NewString()
				writerHandle, err := RunWorkflow(dbosCtx, writeStreamWorkflow, struct {
					StreamKey string
					Values    []string
					Close     bool
				}{
					StreamKey: streamKey,
					Values:    []string{"value1", "value2", "value3"},
					Close:     false, // Do NOT close stream
				}, WithWorkflowID(workflowID))
				require.NoError(t, err, "failed to start writer workflow")

				// Wait for workflow to complete
				_, err = writerHandle.GetResult()
				require.NoError(t, err, "failed to get result from writer workflow")

				// Flip writer workflow to PENDING and recover
				setWorkflowStatusPending(t, dbosCtx, workflowID)
				recoveredHandles, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
				require.NoError(t, err, "failed to recover pending workflows")
				require.Len(t, recoveredHandles, 1, "expected 1 recovered workflow")
				require.Equal(t, workflowID, recoveredHandles[0].GetWorkflowID(), "expected recovered workflow to have same ID")

				_, err = recoveredHandles[0].GetResult()
				require.NoError(t, err, "failed to get result from recovered workflow")

				// Verify values: value1, value2, value3 once each; step-value
				values, closed, err := readFunc(dbosCtx, workflowID, streamKey)
				require.NoError(t, err, "failed to read stream")
				require.True(t, closed, "expected stream to be closed when workflow terminates")
				require.Equal(t, []string{"value1", "value2", "value3", "step-value"}, values, "expected value1, value2, value3 and step-value once each")
				steps, err := GetWorkflowSteps(dbosCtx, workflowID)
				require.NoError(t, err, "failed to get workflow steps")
				require.Len(t, steps, 4, "expected less than or equal to 5 steps (3 workflow writes + 1 RunAsStep with step write that can concurrently write)")
				require.Equal(t, "DBOS.writeStream", steps[0].StepName, "expected first step to be DBOS.writeStream")
				require.Equal(t, "DBOS.writeStream", steps[1].StepName, "expected second step to be DBOS.writeStream")
				require.Equal(t, "DBOS.writeStream", steps[2].StepName, "expected third step to be DBOS.writeStream")
				require.Equal(t, "not-just-write", steps[3].StepName, "expected fourth step to be 'not-just-write' (RunAsStep with step-level write)")
			})

			t.Run("ForkStreams", func(t *testing.T) {
				streamBlockEvent = NewEvent()
				streamStartedEvent = NewEvent()

				streamKey := "test-stream-fork"
				originalHandle, err := RunWorkflow(dbosCtx, writeStreamWorkflow, struct {
					StreamKey string
					Values    []string
					Close     bool
				}{
					StreamKey: streamKey,
					Values:    []string{"value1", "value2"},
					Close:     false,
				})
				require.NoError(t, err, "failed to start original workflow")

				// Wait for workflow to start and do a few writes
				streamStartedEvent.Wait()

				// Fork workflow from step 2 (after the two first writes)
				forkHandle, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: originalHandle.GetWorkflowID(), StartStep: 2})
				require.NoError(t, err, "failed to fork workflow")

				// Verify forked workflow has stream entries up to step 2 (stream history copied)
				// Query database directly to avoid blocking (ReadStream would block)
				dbosCtxInternal, ok := dbosCtx.(*dbosContext)
				require.True(t, ok, "expected dbosContext")
				sysDB, ok := dbosCtxInternal.systemDB.(*sysdb.SysDB)
				require.True(t, ok, "expected sysDB")

				entries, closed, err := sysDB.ReadStream(context.Background(), sysdb.ReadStreamDBInput{
					WorkflowID: forkHandle.GetWorkflowID(),
					Key:        streamKey,
					FromOffset: 0,
				})
				require.NoError(t, err, "failed to read stream from database")
				require.False(t, closed, "expected stream not to be closed")
				require.Len(t, entries, 2, "expected 2 stream entries in forked workflow")

				// Decode base64-encoded JSON values from database
				serializer := newJSONSerializer[string]()
				decodedValue1, err := serializer.Decode(&entries[0].Value)
				require.NoError(t, err, "failed to decode first stream entry")
				require.Equal(t, "value1", decodedValue1, "expected first entry to be value1")

				decodedValue2, err := serializer.Decode(&entries[1].Value)
				require.NoError(t, err, "failed to decode second stream entry")
				require.Equal(t, "value2", decodedValue2, "expected second entry to be value2")

				// Now unblock both workflows to let them complete
				streamBlockEvent.Set()
				_, err = originalHandle.GetResult()
				require.NoError(t, err, "failed to get result from original workflow")
				_, err = forkHandle.GetResult()
				require.NoError(t, err, "failed to get result from forked workflow")
			})

			t.Run("WriteReadToClosedStream", func(t *testing.T) {
				streamBlockEvent = NewEvent()
				streamBlockEvent.Set()   // Set immediately so workflow proceeds
				streamStartedEvent = nil // Not needed for this test

				streamKey := "test-stream-closed"
				writerHandle, err := RunWorkflow(dbosCtx, writeStreamWorkflow, struct {
					StreamKey string
					Values    []string
					Close     bool
				}{
					StreamKey: streamKey,
					Values:    []string{"value1"},
					Close:     true, // Close stream, then try to write again
				})
				require.NoError(t, err, "failed to start writer workflow")

				// Wait for writer to complete (should error on second write)
				_, err = writerHandle.GetResult()
				require.Error(t, err, "expected error when writing to closed stream")
				require.Contains(t, err.Error(), "stream 'test-stream-closed' is already closed")

				// Verify the stream is closed
				_, closed, err := ReadStream[string](dbosCtx, writerHandle.GetWorkflowID(), streamKey)
				require.NoError(t, err, "failed to read stream")
				require.True(t, closed, "expected stream to be closed")
			})

			t.Run("StreamWithStruct", func(t *testing.T) {
				streamBlockEvent = NewEvent()
				streamBlockEvent.Set() // Set immediately so workflow proceeds

				streamKey := "test-stream-struct"
				// Use struct values in the workflow
				testData := []string{"value1", "value2", "value3"}
				writerHandle, err := RunWorkflow(dbosCtx, writeStreamWorkflow, struct {
					StreamKey string
					Values    []string
					Close     bool
				}{
					StreamKey: streamKey,
					Values:    testData,
					Close:     false,
				})
				require.NoError(t, err, "failed to start writer workflow")

				// Wait for writer to complete
				_, err = writerHandle.GetResult()
				require.NoError(t, err, "failed to get result from writer workflow")

				// Read the values from stream
				values, closed, err := readFunc(dbosCtx, writerHandle.GetWorkflowID(), streamKey)
				require.NoError(t, err, "failed to read stream")
				// Should have: value1, value2, value3 (from workflow level), step-value (from RunAsStep)
				require.Equal(t, []string{"value1", "value2", "value3", "step-value"}, values, "expected all 4 values")
				require.True(t, closed, "expected stream to be closed")
			})
		})
	}

	t.Run("ForkStreams", func(t *testing.T) {
		streamBlockEvent = NewEvent()
		streamStartedEvent = NewEvent()

		streamKey := "test-stream-fork"
		originalHandle, err := RunWorkflow(dbosCtx, writeStreamWorkflow, struct {
			StreamKey string
			Values    []string
			Close     bool
		}{
			StreamKey: streamKey,
			Values:    []string{"value1", "value2"},
			Close:     false,
		})
		require.NoError(t, err, "failed to start original workflow")

		// Wait for workflow to start and do a few writes
		streamStartedEvent.Wait()

		// Fork workflow from step 2 (after the two first writes)
		forkHandle, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: originalHandle.GetWorkflowID(), StartStep: 2})
		require.NoError(t, err, "failed to fork workflow")

		// Verify forked workflow has stream entries up to step 2 (stream history copied)
		// Query database directly to avoid blocking (ReadStream would block)
		dbosCtxInternal, ok := dbosCtx.(*dbosContext)
		require.True(t, ok, "expected dbosContext")
		sysDB, ok := dbosCtxInternal.systemDB.(*sysdb.SysDB)
		require.True(t, ok, "expected sysDB")

		entries, closed, err := sysDB.ReadStream(context.Background(), sysdb.ReadStreamDBInput{
			WorkflowID: forkHandle.GetWorkflowID(),
			Key:        streamKey,
			FromOffset: 0,
		})
		require.NoError(t, err, "failed to read stream from database")
		require.False(t, closed, "expected stream not to be closed")
		require.Len(t, entries, 2, "expected 2 stream entries in forked workflow")

		// Decode base64-encoded JSON values from database
		serializer := newJSONSerializer[string]()
		decodedValue1, err := serializer.Decode(&entries[0].Value)
		require.NoError(t, err, "failed to decode first stream entry")
		require.Equal(t, "value1", decodedValue1, "expected first entry to be value1")

		decodedValue2, err := serializer.Decode(&entries[1].Value)
		require.NoError(t, err, "failed to decode second stream entry")
		require.Equal(t, "value2", decodedValue2, "expected second entry to be value2")

		// Now unblock both workflows to let them complete
		streamBlockEvent.Set()
		_, err = originalHandle.GetResult()
		require.NoError(t, err, "failed to get result from original workflow")
		_, err = forkHandle.GetResult()
		require.NoError(t, err, "failed to get result from forked workflow")
	})

	t.Run("GoroutineLeakOnContextCancel", func(t *testing.T) {
		// Verifies that the readStream goroutine exits when the consumer's context is
		// cancelled, even if the consumer stops reading from the channel.
		// goleak (via checkLeaks:true on this test) will fail if the goroutine leaks.
		streamBlockEvent = NewEvent()   // not set — workflow blocks after initial writes
		streamStartedEvent = NewEvent() // signals that initial writes are done

		streamKey := "test-stream-leak"
		writerHandle, err := RunWorkflow(dbosCtx, writeStreamWorkflow, struct {
			StreamKey string
			Values    []string
			Close     bool
		}{
			StreamKey: streamKey,
			Values:    []string{"value1", "value2", "value3"},
			Close:     false,
		})
		require.NoError(t, err)

		// Wait until the workflow has written its values and is blocked
		streamStartedEvent.Wait()

		cancelCtx, cancel := WithCancelCause(dbosCtx)
		defer cancel(nil)

		ch, err := ReadStreamAsync[string](cancelCtx, writerHandle.GetWorkflowID(), streamKey)
		require.NoError(t, err)

		// Read one value to confirm the stream is working
		streamValue := <-ch
		require.NoError(t, streamValue.Err)
		require.Equal(t, "value1", streamValue.Value)

		// Cancel the context and abandon the channel — the goroutine must exit on its own
		cancel(nil)

		// Verify the channel closes within a reasonable time (goroutine unblocked)
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("readStream goroutine did not exit after context cancellation")
		}

		// Unblock and complete the workflow for clean test teardown
		streamBlockEvent.Set()
		_, err = writerHandle.GetResult()
		require.NoError(t, err)
	})

	t.Run("Snapshot", func(t *testing.T) {
		// A snapshot read drains all currently-available values and returns
		// immediately, even while the writer workflow is still active (PENDING) —
		// where a normal read would block until the workflow becomes inactive.
		streamBlockEvent = NewEvent()   // not set — workflow blocks after initial writes
		streamStartedEvent = NewEvent() // signals that initial writes are done

		streamKey := "test-stream-snapshot"
		writerHandle, err := RunWorkflow(dbosCtx, writeStreamWorkflow, struct {
			StreamKey string
			Values    []string
			Close     bool
		}{
			StreamKey: streamKey,
			Values:    []string{"value1", "value2", "value3"},
			Close:     false,
		})
		require.NoError(t, err)

		// Wait until the workflow has written its values and is blocked (still PENDING)
		streamStartedEvent.Wait()

		// Sync snapshot from the beginning: returns available values, reports not closed
		values, closed, err := ReadStream[string](dbosCtx, writerHandle.GetWorkflowID(), streamKey, WithReadStreamSnapshot())
		require.NoError(t, err)
		require.False(t, closed, "snapshot of an active workflow should report not closed")
		require.Equal(t, []string{"value1", "value2", "value3"}, values)

		// Snapshot honoring a base offset: skips the first two entries
		values, closed, err = ReadStream[string](dbosCtx, writerHandle.GetWorkflowID(), streamKey, WithReadStreamSnapshot(), WithReadStreamFromOffset(2))
		require.NoError(t, err)
		require.False(t, closed)
		require.Equal(t, []string{"value3"}, values)

		// Unblock and complete the workflow for clean teardown
		streamBlockEvent.Set()
		_, err = writerHandle.GetResult()
		require.NoError(t, err)
	})

	t.Run("AsyncErrorHandling", func(t *testing.T) {
		// Test reading from non-existent workflow
		nonExistentWorkflowID := uuid.NewString()
		ch, err := ReadStreamAsync[string](dbosCtx, nonExistentWorkflowID, "non-existent-stream")
		require.NoError(t, err, "failed to start async stream read")

		// Read from channel - should get error
		var receivedError error
		for streamValue := range ch {
			if streamValue.Err != nil {
				receivedError = streamValue.Err
				break
			}
		}

		require.Error(t, receivedError, "expected error for non-existent workflow")
		require.Contains(t, receivedError.Error(), "workflow", "error should mention workflow")

		// Test that channel closes after error
		_, ok := <-ch
		require.False(t, ok, "channel should be closed after error")
	})

	t.Run("NotificationLatency", func(t *testing.T) {
		// A blocked reader must be woken by the streams LISTEN/NOTIFY trigger,
		// not the bounded-wait fallback that fires every _READ_STREAM_POLL_INTERVAL (1s).
		if dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB).ListenNotifyPool() == nil {
			t.Skip("backend does not support LISTEN/NOTIFY")
		}

		const numValues = 5
		streamWriteGate = make(chan struct{})
		streamKey := "test-stream-latency"
		writerHandle, err := RunWorkflow(dbosCtx, gatedWriteStreamWorkflow, struct {
			StreamKey string
			NumValues int
		}{
			StreamKey: streamKey,
			NumValues: numValues,
		})
		require.NoError(t, err, "failed to start writer workflow")

		ch, err := ReadStreamAsync[string](dbosCtx, writerHandle.GetWorkflowID(), streamKey)
		require.NoError(t, err, "failed to start async stream read")

		var totalLatency time.Duration
		for i := range numValues {
			// Let the reader drain the stream and enter its blocked wait, so the
			// value below is delivered by a notification, not the read pass that
			// follows consuming the previous value.
			time.Sleep(100 * time.Millisecond)
			start := time.Now()
			streamWriteGate <- struct{}{}
			streamValue := <-ch
			require.NoError(t, streamValue.Err)
			require.Equal(t, fmt.Sprintf("value-%d", i), streamValue.Value)
			totalLatency += time.Since(start)
		}

		// Each write is delivered to a reader blocked mid-interval, so with the
		// polling fallback alone the five reads would take ~4.5s combined.
		t.Logf("%d stream values delivered in %v total", numValues, totalLatency)
		require.Less(t, totalLatency, 1*time.Second,
			"blocked readers should be woken by NOTIFY, not the polling fallback")

		streamValue := <-ch
		require.NoError(t, streamValue.Err)
		require.True(t, streamValue.Closed, "expected stream closed after CloseStream")

		_, err = writerHandle.GetResult()
		require.NoError(t, err)
	})
}

// collectStreamValues is a helper function to collect values from an async stream channel
func collectStreamValues[R any](ch <-chan StreamValue[R]) ([]R, bool, error) {
	var values []R
	var closed bool
	var err error

	for streamValue := range ch {
		if streamValue.Err != nil {
			return nil, false, streamValue.Err
		}
		if streamValue.Closed {
			closed = true
			break
		}
		values = append(values, streamValue.Value)
	}

	return values, closed, err
}

const (
	notifyTestStreamKey = "notify-test-stream"
	notifyTestEventKey  = "notify-test-event"
	// Each round is measured from a waiter that is already blocked. A waiter
	// woken by its own fallback instead of a notification takes most of that
	// interval, so several rounds separate the two cases by seconds.
	notifyTestRounds = 5
	// The budget every round must fit in when the wakeup is pushed. Falling back
	// costs ~(fallback interval - notifyTestSettle) per round, an order of
	// magnitude more.
	notifyTestBudget = time.Second
	// Time for a waiter to drain what is already written and block.
	notifyTestSettle = 100 * time.Millisecond
)

// gatedNotifyWorkflow parks before each write, so every measurement below
// starts with the waiter already blocked and nothing yet written.
func gatedNotifyWorkflow(gate chan struct{}) func(Context, string) (string, error) {
	return func(ctx Context, _ string) (string, error) {
		for i := range notifyTestRounds {
			<-gate
			if err := WriteStream(ctx, notifyTestStreamKey, fmt.Sprintf("streamed-%d", i)); err != nil {
				return "", err
			}
		}
		for i := range notifyTestRounds {
			<-gate
			if err := SetEvent(ctx, fmt.Sprintf("%s-%d", notifyTestEventKey, i), "evented"); err != nil {
				return "", err
			}
		}
		return "done", nil
	}
}

// awaitStreamValues returns how long a blocked reader took, in total, to
// receive notifyTestRounds values written one gate opening at a time.
func awaitStreamValues(t *testing.T, reader Client, workflowID string, gate chan struct{}) time.Duration {
	t.Helper()
	ch, err := ReadStreamAsync[string](reader, workflowID, notifyTestStreamKey)
	require.NoError(t, err)

	var total time.Duration
	for i := range notifyTestRounds {
		// Let the reader drain what it has and block, so the value written below
		// reaches it as a wakeup rather than as part of a read already in flight.
		time.Sleep(notifyTestSettle)
		start := time.Now()
		gate <- struct{}{}

		select {
		case value := <-ch:
			require.NoError(t, value.Err)
			require.Equal(t, fmt.Sprintf("streamed-%d", i), value.Value)
		case <-time.After(30 * time.Second):
			t.Fatal("reader never received the stream value")
		}
		total += time.Since(start)
	}
	return total
}

// awaitEvents returns how long blocked GetEvent calls took, in total, to see
// notifyTestRounds values set one gate opening at a time.
func awaitEvents(t *testing.T, reader Client, workflowID string, gate chan struct{}) time.Duration {
	t.Helper()
	type eventResult struct {
		value string
		err   error
	}

	var total time.Duration
	for i := range notifyTestRounds {
		results := make(chan eventResult, 1)
		go func() {
			value, err := GetEvent[string](reader, workflowID, fmt.Sprintf("%s-%d", notifyTestEventKey, i), 30*time.Second)
			results <- eventResult{value, err}
		}()

		// Let GetEvent register its listener and block.
		time.Sleep(notifyTestSettle)
		start := time.Now()
		gate <- struct{}{}

		select {
		case result := <-results:
			require.NoError(t, result.err)
			require.Equal(t, "evented", result.value)
		case <-time.After(30 * time.Second):
			t.Fatal("waiter never received the event")
		}
		total += time.Since(start)
	}
	return total
}

// With the triggers gone, a write only reaches waiters in other processes if
// the writing process pushes the notification itself. A second DBOS context,
// with its own pool, listener, and notifier, stands in for that process.
func TestNotificationsReachOtherProcesses(t *testing.T) {
	skipIfSqlite(t, "coalesced notifications require LISTEN/NOTIFY; sqlite waiters poll")
	skipIfCockroach(t, "coalesced notifications require LISTEN/NOTIFY; CockroachDB waiters poll")

	writerCtx := setupDBOS(t, setupDBOSOptions{dropDB: true})

	gate := make(chan struct{})
	writerWorkflow := gatedNotifyWorkflow(gate)
	RegisterWorkflow(writerCtx, writerWorkflow, WithWorkflowName("CrossProcessNotifyWorkflow"))
	require.NoError(t, Launch(writerCtx))

	// A client holds no listener, so the reader is a full context.
	reader := setupDBOS(t, setupDBOSOptions{})
	RegisterWorkflow(reader, writerWorkflow, WithWorkflowName("CrossProcessNotifyWorkflow"))
	require.NoError(t, Launch(reader))

	handle, err := RunWorkflow(writerCtx, writerWorkflow, "")
	require.NoError(t, err)

	// A reader that missed the notification would only re-read on its fallback
	// poll, one sysdb.DBRetryInterval later; a GetEvent waiter that missed it
	// would only re-check on its own fallback tick a minute later.
	require.Less(t, awaitStreamValues(t, reader, handle.GetWorkflowID(), gate), notifyTestBudget,
		"stream writes should have been pushed to the other process, not found by its fallback poll")
	require.Less(t, awaitEvents(t, reader, handle.GetWorkflowID(), gate), notifyTestBudget,
		"events should have been pushed to the other process, not found by its fallback re-check")

	_, err = handle.GetResult()
	require.NoError(t, err)
}

// Waiters in the writing process are woken directly, without waiting for the
// coalescing flush or a round trip through the database. The interval below is
// set far out so that any wakeup arriving in time can only be the local one.
func TestLocalWaitersAreWokenWithoutTheDatabase(t *testing.T) {
	databaseURL := backendDatabaseURL(t)
	resetTestDatabase(t, databaseURL)
	dbosCtx, err := NewContext(context.Background(), Config{
		DatabaseURL:                  databaseURL,
		AppName:                      "test-app",
		NotificationCoalesceInterval: time.Hour,
	})
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(dbosCtx, 30*time.Second) })

	gate := make(chan struct{})
	writerWorkflow := gatedNotifyWorkflow(gate)
	RegisterWorkflow(dbosCtx, writerWorkflow, WithWorkflowName("LocalNotifyWorkflow"))
	require.NoError(t, Launch(dbosCtx))

	handle, err := RunWorkflow(dbosCtx, writerWorkflow, "")
	require.NoError(t, err)

	require.Less(t, awaitStreamValues(t, dbosCtx, handle.GetWorkflowID(), gate), notifyTestBudget,
		"a local reader should be woken directly, not by its fallback poll")
	require.Less(t, awaitEvents(t, dbosCtx, handle.GetWorkflowID(), gate), notifyTestBudget,
		"a local waiter should be woken directly, not by its fallback re-check")

	_, err = handle.GetResult()
	require.NoError(t, err)
}

// Complex nested struct for testing rich input/output serialization in export/import
func aggregatesWorkflowSuccess(_ Context, _ string) (string, error) {
	return "ok", nil
}

func aggregatesWorkflowFail(_ Context, _ string) (string, error) {
	return "", fmt.Errorf("aggregate-fail")
}

func TestGetWorkflowAggregates(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	RegisterWorkflow(dbosCtx, aggregatesWorkflowSuccess)
	RegisterWorkflow(dbosCtx, aggregatesWorkflowFail)

	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS instance")

	successFQN := runtime.FuncForPC(reflect.ValueOf(aggregatesWorkflowSuccess).Pointer()).Name()
	failFQN := runtime.FuncForPC(reflect.ValueOf(aggregatesWorkflowFail).Pointer()).Name()

	// Run 3 successful workflows and 2 failing workflows
	for i := 0; i < 3; i++ {
		handle, err := RunWorkflow(dbosCtx, aggregatesWorkflowSuccess, fmt.Sprintf("ok-%d", i))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
	}
	for i := 0; i < 2; i++ {
		handle, err := RunWorkflow(dbosCtx, aggregatesWorkflowFail, fmt.Sprintf("fail-%d", i))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.Error(t, err)
	}

	t.Run("GroupByStatus", func(t *testing.T) {
		rows, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{GroupByStatus: true, SelectCount: true})
		require.NoError(t, err)
		statusCounts := map[string]int64{}
		for _, r := range rows {
			require.NotNil(t, r.Group["status"], "status grouping key should be non-nil")
			require.NotNil(t, r.Count)
			statusCounts[*r.Group["status"]] = *r.Count
		}
		assert.Equal(t, int64(3), statusCounts[string(WorkflowStatusSuccess)])
		assert.Equal(t, int64(2), statusCounts[string(WorkflowStatusError)])
	})

	t.Run("GroupByName", func(t *testing.T) {
		rows, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{GroupByName: true, SelectCount: true})
		require.NoError(t, err)
		nameCounts := map[string]int64{}
		for _, r := range rows {
			require.NotNil(t, r.Group["name"])
			require.NotNil(t, r.Count)
			nameCounts[*r.Group["name"]] = *r.Count
		}
		assert.Equal(t, int64(3), nameCounts[successFQN])
		assert.Equal(t, int64(2), nameCounts[failFQN])
	})

	t.Run("GroupByStatusAndName", func(t *testing.T) {
		rows, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			GroupByStatus: true,
			GroupByName:   true,
			SelectCount:   true,
		})
		require.NoError(t, err)
		type key struct {
			status string
			name   string
		}
		combo := map[key]int64{}
		for _, r := range rows {
			require.NotNil(t, r.Group["status"])
			require.NotNil(t, r.Group["name"])
			require.NotNil(t, r.Count)
			combo[key{status: *r.Group["status"], name: *r.Group["name"]}] = *r.Count
		}
		assert.Equal(t, int64(3), combo[key{status: string(WorkflowStatusSuccess), name: successFQN}])
		assert.Equal(t, int64(2), combo[key{status: string(WorkflowStatusError), name: failFQN}])
	})

	t.Run("FilterByStatus", func(t *testing.T) {
		rows, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			GroupByName: true,
			SelectCount: true,
			Status:      []WorkflowStatusType{WorkflowStatusSuccess},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.NotNil(t, rows[0].Group["name"])
		require.NotNil(t, rows[0].Count)
		assert.Equal(t, successFQN, *rows[0].Group["name"])
		assert.Equal(t, int64(3), *rows[0].Count)
	})

	t.Run("FilterByName", func(t *testing.T) {
		rows, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			GroupByStatus: true,
			SelectCount:   true,
			Name:          []string{failFQN},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.NotNil(t, rows[0].Group["status"])
		require.NotNil(t, rows[0].Count)
		assert.Equal(t, string(WorkflowStatusError), *rows[0].Group["status"])
		assert.Equal(t, int64(2), *rows[0].Count)
	})

	t.Run("FilterByWorkflowIDPrefix", func(t *testing.T) {
		// Run workflows with known prefixes
		for i := 0; i < 2; i++ {
			handle, err := RunWorkflow(dbosCtx, aggregatesWorkflowSuccess, fmt.Sprintf("prefix-%d", i),
				WithWorkflowID(fmt.Sprintf("agg-prefix-%d", i)))
			require.NoError(t, err)
			_, err = handle.GetResult()
			require.NoError(t, err)
		}

		rows, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			GroupByName:      true,
			SelectCount:      true,
			WorkflowIDPrefix: []string{"agg-prefix"},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.NotNil(t, rows[0].Group["name"])
		require.NotNil(t, rows[0].Count)
		assert.Equal(t, successFQN, *rows[0].Group["name"])
		assert.Equal(t, int64(2), *rows[0].Count)

		// Filter by nonexistent prefix yields no rows
		rows, err = GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			GroupByStatus:    true,
			SelectCount:      true,
			WorkflowIDPrefix: []string{"nonexistent-prefix-"},
		})
		require.NoError(t, err)
		assert.Empty(t, rows)
	})

	t.Run("FilterByAttributes", func(t *testing.T) {
		skipIfSqlite(t, "attribute filters require JSONB containment")

		for i := 0; i < 2; i++ {
			handle, err := RunWorkflow(dbosCtx, aggregatesWorkflowSuccess, fmt.Sprintf("attr-%d", i),
				WithWorkflowAttributes(map[string]any{"customer": "acme-agg", "tier": 1}))
			require.NoError(t, err)
			_, err = handle.GetResult()
			require.NoError(t, err)
		}

		rows, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			GroupByName: true,
			SelectCount: true,
			Attributes:  map[string]any{"customer": "acme-agg"},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.NotNil(t, rows[0].Group["name"])
		require.NotNil(t, rows[0].Count)
		assert.Equal(t, successFQN, *rows[0].Group["name"])
		assert.Equal(t, int64(2), *rows[0].Count)

		// A non-matching attribute value yields no rows
		rows, err = GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			GroupByStatus: true,
			SelectCount:   true,
			Attributes:    map[string]any{"customer": "nobody"},
		})
		require.NoError(t, err)
		assert.Empty(t, rows)
	})

	t.Run("FilterByAttributesUnsupportedOnSQLite", func(t *testing.T) {
		if !useSqliteBackend() {
			t.Skip("tests the SQLite-only error path")
		}
		_, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			GroupByStatus: true,
			SelectCount:   true,
			Attributes:    map[string]any{"customer": "acme"},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not supported")
	})

	t.Run("SelectMinCreatedAtAndLatency", func(t *testing.T) {
		// Selecting only the timestamp/latency aggregates leaves Count nil.
		rows, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			GroupByStatus:           true,
			SelectMinCreatedAt:      true,
			SelectMaxTotalLatencyMs: true,
			Status:                  []WorkflowStatusType{WorkflowStatusSuccess},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		assert.Nil(t, rows[0].Count, "count should not be selected")
		require.NotNil(t, rows[0].MinCreatedAt)
		assert.Greater(t, *rows[0].MinCreatedAt, int64(0))
		require.NotNil(t, rows[0].MaxTotalLatencyMs)
		assert.GreaterOrEqual(t, *rows[0].MaxTotalLatencyMs, int64(0))
	})

	t.Run("NoSelectFlagErrors", func(t *testing.T) {
		_, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{GroupByStatus: true})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "at least one select_")
	})

	t.Run("NoGroupByErrors", func(t *testing.T) {
		_, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{SelectCount: true})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "at least one group_by")
	})

	t.Run("NegativeTimeBucketErrors", func(t *testing.T) {
		_, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			GroupByStatus:  true,
			SelectCount:    true,
			TimeBucketSize: -time.Minute,
		})
		require.Error(t, err)
	})

	t.Run("TimeBucketAlone", func(t *testing.T) {
		oneHour := time.Hour
		rows, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			TimeBucketSize: oneHour,
			SelectCount:    true,
		})
		require.NoError(t, err)
		require.NotEmpty(t, rows)
		var total int64
		for _, r := range rows {
			require.NotNil(t, r.Group["time_bucket"])
			tb := *r.Group["time_bucket"]
			// Each bucket value must be a multiple of the bucket size in ms
			var bucketMs int64
			_, scanErr := fmt.Sscanf(tb, "%d", &bucketMs)
			require.NoError(t, scanErr, "expected numeric time_bucket value, got %q", tb)
			assert.Equal(t, int64(0), bucketMs%oneHour.Milliseconds(),
				"bucket %d must be a multiple of %d", bucketMs, oneHour.Milliseconds())
			require.NotNil(t, r.Count)
			total += *r.Count
		}
		// At least 3 + 2 + 2 prefix runs
		assert.GreaterOrEqual(t, total, int64(7))
	})

	t.Run("TimeBucketWithGroupByStatus", func(t *testing.T) {
		oneHour := time.Hour
		rows, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			GroupByStatus:  true,
			SelectCount:    true,
			TimeBucketSize: oneHour,
		})
		require.NoError(t, err)
		var successTotal, errorTotal int64
		for _, r := range rows {
			require.NotNil(t, r.Group["status"])
			require.NotNil(t, r.Group["time_bucket"])
			require.NotNil(t, r.Count)
			switch *r.Group["status"] {
			case string(WorkflowStatusSuccess):
				successTotal += *r.Count
			case string(WorkflowStatusError):
				errorTotal += *r.Count
			}
		}
		assert.GreaterOrEqual(t, successTotal, int64(5))
		assert.Equal(t, int64(2), errorTotal)
	})

	t.Run("TimeBucketWithStatusFilter", func(t *testing.T) {
		oneMinute := time.Minute
		rows, err := GetWorkflowAggregates(dbosCtx, GetWorkflowAggregatesInput{
			TimeBucketSize: oneMinute,
			SelectCount:    true,
			Status:         []WorkflowStatusType{WorkflowStatusError},
		})
		require.NoError(t, err)
		require.NotEmpty(t, rows)
		var total int64
		for _, r := range rows {
			require.NotNil(t, r.Group["time_bucket"])
			tb := *r.Group["time_bucket"]
			var bucketMs int64
			_, scanErr := fmt.Sscanf(tb, "%d", &bucketMs)
			require.NoError(t, scanErr)
			assert.Equal(t, int64(0), bucketMs%oneMinute.Milliseconds())
			require.NotNil(t, r.Count)
			total += *r.Count
		}
		assert.Equal(t, int64(2), total)
	})

	t.Run("GroupAndFilterByObject", func(t *testing.T) {
		// Nothing serves this queue: the rows stay ENQUEUED.
		const objectQueue = "aggregates-object-queue"
		var enqueued []string
		for _, opts := range [][]EnqueueOption{
			{WithEnqueueObject("Inbox", "a")}, {WithEnqueueObject("Inbox", "b")}, {WithEnqueueObject("Outbox", "a")}, nil,
		} {
			handle, err := Enqueue[string](dbosCtx, objectQueue, "Inbox.receive", "x", opts...)
			require.NoError(t, err)
			enqueued = append(enqueued, handle.GetWorkflowID())
		}
		counts := func(input GetWorkflowAggregatesInput) map[string]int64 {
			input.GroupByObjectName, input.SelectCount, input.QueueName = true, true, []string{objectQueue}
			rows, err := GetWorkflowAggregates(dbosCtx, input)
			require.NoError(t, err)
			byObject := map[string]int64{}
			for _, r := range rows {
				require.Contains(t, r.Group, "object_name")
				require.NotNil(t, r.Count)
				name := "<none>"
				if r.Group["object_name"] != nil {
					name = *r.Group["object_name"]
				}
				byObject[name] = *r.Count
			}
			return byObject
		}
		// Workflows on no object form their own group.
		assert.Equal(t, map[string]int64{"Inbox": 2, "Outbox": 1, "<none>": 1}, counts(GetWorkflowAggregatesInput{}))
		assert.Equal(t, map[string]int64{"Inbox": 2}, counts(GetWorkflowAggregatesInput{ObjectName: []string{"Inbox"}}))
		assert.Equal(t, map[string]int64{"Inbox": 1, "Outbox": 1}, counts(GetWorkflowAggregatesInput{ObjectID: []string{"a"}}))
		assert.Equal(t, map[string]int64{"Inbox": 1}, counts(GetWorkflowAggregatesInput{ObjectName: []string{"Inbox"}, ObjectID: []string{"a"}}))
		require.NoError(t, CancelWorkflows(dbosCtx, enqueued))
	})
}

func stepAggOK(_ context.Context) (string, error) { return "ok", nil }

func stepAggBad(_ context.Context) (string, error) { return "", errors.New("boom") }

// stepAggregatesWorkflow runs two successful steps (aggStepOK) and one failing step
// (aggStepBad, whose error is caught) so the operation_outputs table holds a known mix
// of SUCCESS and ERROR steps.
func stepAggregatesWorkflow(ctx Context, _ string) (string, error) {
	if _, err := RunAsStep(ctx, stepAggOK, WithStepName("aggStepOK")); err != nil {
		return "", err
	}
	if _, err := RunAsStep(ctx, stepAggOK, WithStepName("aggStepOK")); err != nil {
		return "", err
	}
	_, _ = RunAsStep(ctx, stepAggBad, WithStepName("aggStepBad"))
	return "done", nil
}

func TestGetStepAggregates(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	RegisterWorkflow(dbosCtx, stepAggregatesWorkflow)
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS instance")

	// Run 3 workflows: 6 aggStepOK (SUCCESS), 3 aggStepBad (ERROR).
	for i := 0; i < 3; i++ {
		handle, err := RunWorkflow(dbosCtx, stepAggregatesWorkflow, fmt.Sprintf("in-%d", i))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
	}

	t.Run("GroupByFunctionName", func(t *testing.T) {
		rows, err := GetStepAggregates(dbosCtx, GetStepAggregatesInput{
			GroupByFunctionName: true,
			SelectCount:         true,
		})
		require.NoError(t, err)
		counts := map[string]int64{}
		for _, r := range rows {
			require.NotNil(t, r.Group["function_name"])
			require.NotNil(t, r.Count)
			counts[*r.Group["function_name"]] = *r.Count
		}
		assert.Equal(t, int64(6), counts["aggStepOK"])
		assert.Equal(t, int64(3), counts["aggStepBad"])
	})

	t.Run("GroupByStatus", func(t *testing.T) {
		rows, err := GetStepAggregates(dbosCtx, GetStepAggregatesInput{
			GroupByStatus: true,
			SelectCount:   true,
		})
		require.NoError(t, err)
		counts := map[string]int64{}
		for _, r := range rows {
			require.NotNil(t, r.Group["status"])
			require.NotNil(t, r.Count)
			counts[*r.Group["status"]] = *r.Count
		}
		assert.Equal(t, int64(6), counts["SUCCESS"])
		assert.Equal(t, int64(3), counts["ERROR"])
	})

	t.Run("FilterByFunctionName", func(t *testing.T) {
		rows, err := GetStepAggregates(dbosCtx, GetStepAggregatesInput{
			GroupByStatus: true,
			SelectCount:   true,
			FunctionName:  []string{"aggStepBad"},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.NotNil(t, rows[0].Group["status"])
		assert.Equal(t, "ERROR", *rows[0].Group["status"])
		require.NotNil(t, rows[0].Count)
		assert.Equal(t, int64(3), *rows[0].Count)
	})

	t.Run("FilterByStatus", func(t *testing.T) {
		rows, err := GetStepAggregates(dbosCtx, GetStepAggregatesInput{
			GroupByFunctionName: true,
			SelectCount:         true,
			Status:              []string{"SUCCESS"},
		})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.NotNil(t, rows[0].Group["function_name"])
		assert.Equal(t, "aggStepOK", *rows[0].Group["function_name"])
		require.NotNil(t, rows[0].Count)
		assert.Equal(t, int64(6), *rows[0].Count)
	})

	t.Run("SelectMaxDuration", func(t *testing.T) {
		rows, err := GetStepAggregates(dbosCtx, GetStepAggregatesInput{
			GroupByFunctionName: true,
			SelectMaxDurationMs: true,
		})
		require.NoError(t, err)
		require.NotEmpty(t, rows)
		for _, r := range rows {
			assert.Nil(t, r.Count, "count should not be selected")
			require.NotNil(t, r.MaxDurationMs, "max_duration_ms should be selected")
			assert.GreaterOrEqual(t, *r.MaxDurationMs, int64(0))
		}
	})

	t.Run("FilterByWorkflowIDPrefix", func(t *testing.T) {
		// Prefixes are case-sensitive: "StepAgg-" must not match "stepagg-2".
		for _, id := range []string{"StepAgg-1", "stepagg-2"} {
			handle, err := RunWorkflow(dbosCtx, stepAggregatesWorkflow, id, WithWorkflowID(id))
			require.NoError(t, err)
			_, err = handle.GetResult()
			require.NoError(t, err)
		}

		rows, err := GetStepAggregates(dbosCtx, GetStepAggregatesInput{
			GroupByFunctionName: true,
			SelectCount:         true,
			WorkflowIDPrefix:    []string{"StepAgg-"},
		})
		require.NoError(t, err)
		counts := map[string]int64{}
		for _, r := range rows {
			require.NotNil(t, r.Group["function_name"])
			require.NotNil(t, r.Count)
			counts[*r.Group["function_name"]] = *r.Count
		}
		assert.Equal(t, map[string]int64{"aggStepOK": 2, "aggStepBad": 1}, counts)

		// Filter by nonexistent prefix yields no rows
		rows, err = GetStepAggregates(dbosCtx, GetStepAggregatesInput{
			GroupByFunctionName: true,
			SelectCount:         true,
			WorkflowIDPrefix:    []string{"nonexistent-prefix-"},
		})
		require.NoError(t, err)
		assert.Empty(t, rows)
	})

	t.Run("NoGroupByReturnsError", func(t *testing.T) {
		_, err := GetStepAggregates(dbosCtx, GetStepAggregatesInput{SelectCount: true})
		require.Error(t, err)
	})

	t.Run("NoSelectReturnsError", func(t *testing.T) {
		_, err := GetStepAggregates(dbosCtx, GetStepAggregatesInput{GroupByFunctionName: true})
		require.Error(t, err)
	})
}

var (
	attrBlockingStartEvent = NewEvent()
	attrBlockingBlockEvent = NewEvent()
)

func attrChildWorkflow(dbosCtx Context, _ string) (string, error) {
	return "child", nil
}

// attrParentWorkflow runs a child workflow and returns the child's workflow ID
func attrParentWorkflow(dbosCtx Context, _ string) (string, error) {
	handle, err := RunWorkflow(dbosCtx, attrChildWorkflow, "")
	if err != nil {
		return "", err
	}
	if _, err := handle.GetResult(); err != nil {
		return "", err
	}
	return handle.GetWorkflowID(), nil
}

func attrNoopWorkflow(dbosCtx Context, x int) (int, error) {
	return x, nil
}

func attrBlockingWorkflow(dbosCtx Context, _ string) (string, error) {
	attrBlockingStartEvent.Set()
	attrBlockingBlockEvent.Wait()
	return "done", nil
}

func attrDebouncedWorkflow(dbosCtx Context, x int) (int, error) {
	return x, nil
}

func attrUpdatingWorkflow(dbosCtx Context, _ int) (int, error) {
	id, err := GetWorkflowID(dbosCtx)
	if err != nil {
		return 0, err
	}
	if err := SetWorkflowAttributes(dbosCtx, id, map[string]any{"phase": "running"}); err != nil {
		return 0, err
	}
	if err := SetWorkflowAttributes(dbosCtx, id, map[string]any{"progress": 50}, WithMergeAttributes()); err != nil {
		return 0, err
	}
	return 1, nil
}

func TestWorkflowAttributes(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	databaseURL := backendDatabaseURL(t) // resolve here: a subtest's t gets its own sqlite file

	RegisterWorkflow(dbosCtx, attrParentWorkflow)
	RegisterWorkflow(dbosCtx, attrChildWorkflow)
	RegisterWorkflow(dbosCtx, attrNoopWorkflow)
	RegisterWorkflow(dbosCtx, attrBlockingWorkflow)
	RegisterWorkflow(dbosCtx, attrDebouncedWorkflow)
	RegisterWorkflow(dbosCtx, attrUpdatingWorkflow)

	queue, err := RegisterQueue(dbosCtx, "attr-test-queue")
	require.NoError(t, err)

	debouncer, err := NewDebouncer(dbosCtx, attrDebouncedWorkflow)
	require.NoError(t, err, "failed to create the debouncer")

	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	// matchedIDs returns the set of workflow IDs whose attributes contain all the given key-value pairs
	matchedIDs := func(t *testing.T, attributes map[string]any) map[string]bool {
		t.Helper()
		statuses, err := ListWorkflows(dbosCtx, WithFilterAttributes(attributes))
		require.NoError(t, err)
		ids := make(map[string]bool, len(statuses))
		for _, s := range statuses {
			ids[s.ID] = true
		}
		return ids
	}

	t.Run("DirectInvocation", func(t *testing.T) {
		wfid := uuid.NewString()
		attributes := map[string]any{"customer": "acme", "tier": 3}
		handle, err := RunWorkflow(dbosCtx, attrParentWorkflow, "", WithWorkflowID(wfid), WithWorkflowAttributes(attributes))
		require.NoError(t, err)
		childID, err := handle.GetResult()
		require.NoError(t, err)

		status, err := handle.GetStatus()
		require.NoError(t, err)
		// Numbers round-trip through JSON as float64
		assert.Equal(t, map[string]any{"customer": "acme", "tier": float64(3)}, status.Attributes)

		// Child workflows do not inherit their parent's attributes
		childStatuses, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(childID))
		require.NoError(t, err)
		require.Len(t, childStatuses, 1)
		assert.Nil(t, childStatuses[0].Attributes)
		// Workflows not enqueued by a named schedule have no schedule name and
		// are never returned by the schedule name filter.
		assert.Empty(t, childStatuses[0].ScheduleName)

		// Workflows started without the option have no attributes
		plainHandle, err := RunWorkflow(dbosCtx, attrParentWorkflow, "")
		require.NoError(t, err)
		_, err = plainHandle.GetResult()
		require.NoError(t, err)
		plainStatus, err := plainHandle.GetStatus()
		require.NoError(t, err)
		assert.Nil(t, plainStatus.Attributes)
	})

	t.Run("Enqueue", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, attrNoopWorkflow, 5, WithQueue(queue), WithWorkflowAttributes(map[string]any{"source": "queue"}))
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, 5, result)
		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"source": "queue"}, status.Attributes)
	})

	t.Run("Fork", func(t *testing.T) {
		wfid := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, attrNoopWorkflow, 7, WithWorkflowID(wfid), WithWorkflowAttributes(map[string]any{"customer": "acme-fork"}))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)

		forkedHandle, err := ForkWorkflow[int](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: wfid})
		require.NoError(t, err)
		_, err = forkedHandle.GetResult()
		require.NoError(t, err)
		forkedStatus, err := forkedHandle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"customer": "acme-fork"}, forkedStatus.Attributes)
	})

	t.Run("ClientEnqueue", func(t *testing.T) {
		config := ClientConfig{
			DatabaseURL: databaseURL,
		}
		client, err := NewClient(dbosCtx, config)
		require.NoError(t, err)
		t.Cleanup(func() {
			client.Shutdown(client, 30*time.Second)
		})

		// Enqueue to a queue nothing consumes; the workflow stays ENQUEUED, which
		// is enough to check the attributes recorded at creation.
		handle, err := client.Enqueue(client, "unconsumed-queue", "client-workflow", 1, WithEnqueueAttributes(map[string]any{"source": "client", "n": 1}))
		require.NoError(t, err)
		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"source": "client", "n": float64(1)}, status.Attributes)

		if !useSqliteBackend() {
			handle2, err := client.Enqueue(client, "unconsumed-queue", "client-workflow", 2, WithEnqueueAttributes(map[string]any{"source": "client", "n": 2}))
			require.NoError(t, err)
			statuses, err := client.ListWorkflows(client, WithFilterAttributes(map[string]any{"source": "client"}))
			require.NoError(t, err)
			ids := make(map[string]bool, len(statuses))
			for _, s := range statuses {
				ids[s.ID] = true
			}
			assert.Equal(t, map[string]bool{handle.GetWorkflowID(): true, handle2.GetWorkflowID(): true}, ids)
			queued, err := client.ListWorkflows(client, WithFilterQueuesOnly(), WithFilterAttributes(map[string]any{"n": 2}))
			require.NoError(t, err)
			require.Len(t, queued, 1)
			assert.Equal(t, handle2.GetWorkflowID(), queued[0].ID)
		}
	})

	t.Run("ListFilter", func(t *testing.T) {
		skipIfSqlite(t, "attribute filters require JSONB containment")

		h1, err := RunWorkflow(dbosCtx, attrNoopWorkflow, 1, WithWorkflowAttributes(map[string]any{"customer": "acme-list", "tier": 1, "beta": true, "note": nil}))
		require.NoError(t, err)
		h2, err := RunWorkflow(dbosCtx, attrNoopWorkflow, 2, WithWorkflowAttributes(map[string]any{"customer": "bigco-list", "tier": 2, "meta": map[string]any{"region": "us-east-1"}}))
		require.NoError(t, err)
		_, err = h1.GetResult()
		require.NoError(t, err)
		_, err = h2.GetResult()
		require.NoError(t, err)

		// Single key
		assert.Equal(t, map[string]bool{h1.GetWorkflowID(): true}, matchedIDs(t, map[string]any{"customer": "acme-list"}))
		// Multiple keys AND together
		assert.Equal(t, map[string]bool{h2.GetWorkflowID(): true}, matchedIDs(t, map[string]any{"customer": "bigco-list", "tier": 2}))
		// Value mismatch on one key matches nothing
		assert.Empty(t, matchedIDs(t, map[string]any{"customer": "acme-list", "tier": 2}))
		// Non-string value types
		assert.Equal(t, map[string]bool{h1.GetWorkflowID(): true}, matchedIDs(t, map[string]any{"beta": true}))
		assert.Equal(t, map[string]bool{h1.GetWorkflowID(): true}, matchedIDs(t, map[string]any{"note": nil}))
		assert.Equal(t, map[string]bool{h2.GetWorkflowID(): true}, matchedIDs(t, map[string]any{"meta": map[string]any{"region": "us-east-1"}}))
		// Composes with other filters
		composed, err := ListWorkflows(dbosCtx, WithFilterAttributes(map[string]any{"tier": 1}), WithFilterWorkflowIDs(h2.GetWorkflowID()))
		require.NoError(t, err)
		assert.Empty(t, composed)
		// Workflows without attributes never match
		assert.Empty(t, matchedIDs(t, map[string]any{"missing": "key"}))
	})

	t.Run("ListQueued", func(t *testing.T) {
		skipIfSqlite(t, "attribute filters require JSONB containment")

		handle, err := RunWorkflow(dbosCtx, attrBlockingWorkflow, "", WithQueue(queue), WithWorkflowAttributes(map[string]any{"side": "queued"}))
		require.NoError(t, err)
		attrBlockingStartEvent.Wait()

		queued, err := ListWorkflows(dbosCtx, WithFilterQueuesOnly(), WithFilterAttributes(map[string]any{"side": "queued"}))
		require.NoError(t, err)
		require.Len(t, queued, 1)
		assert.Equal(t, handle.GetWorkflowID(), queued[0].ID)

		other, err := ListWorkflows(dbosCtx, WithFilterQueuesOnly(), WithFilterAttributes(map[string]any{"side": "other"}))
		require.NoError(t, err)
		assert.Empty(t, other)

		attrBlockingBlockEvent.Set()
		_, err = handle.GetResult()
		require.NoError(t, err)
	})

	t.Run("FilterUnsupportedOnSQLite", func(t *testing.T) {
		if !useSqliteBackend() {
			t.Skip("tests the SQLite-only error path")
		}
		_, err := ListWorkflows(dbosCtx, WithFilterAttributes(map[string]any{"customer": "acme"}))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not supported")
	})

	t.Run("NonSerializableAttributesRejected", func(t *testing.T) {
		_, err := RunWorkflow(dbosCtx, attrNoopWorkflow, 1, WithWorkflowAttributes(map[string]any{"bad": make(chan int)}))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to marshal workflow attributes")
	})

	t.Run("Debouncer", func(t *testing.T) {
		handle, err := debouncer.Debounce(dbosCtx, "attr-key", 100*time.Millisecond, 9, WithWorkflowAttributes(map[string]any{"source": "debouncer"}))
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, 9, result)
		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"source": "debouncer"}, status.Attributes)
	})

	t.Run("Update", func(t *testing.T) {
		wfid := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, attrNoopWorkflow, 1, WithWorkflowID(wfid), WithWorkflowAttributes(map[string]any{"customer": "acme-upd", "tier": 1}))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)

		// Replace the attributes entirely
		require.NoError(t, SetWorkflowAttributes(dbosCtx, wfid, map[string]any{"customer": "globex-upd"}))
		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"customer": "globex-upd"}, status.Attributes)

		// The old attribute value no longer matches; the new one does (Postgres only)
		if !useSqliteBackend() {
			assert.NotContains(t, matchedIDs(t, map[string]any{"customer": "acme-upd"}), wfid)
			assert.Contains(t, matchedIDs(t, map[string]any{"customer": "globex-upd"}), wfid)
		}

		// Passing nil clears all attributes
		require.NoError(t, SetWorkflowAttributes(dbosCtx, wfid, nil))
		status, err = handle.GetStatus()
		require.NoError(t, err)
		assert.Nil(t, status.Attributes)
	})

	t.Run("UpdateNonExistentWorkflow", func(t *testing.T) {
		err := SetWorkflowAttributes(dbosCtx, "does-not-exist-"+uuid.NewString(), map[string]any{"k": "v"})
		require.Error(t, err)
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		assert.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code)
	})

	t.Run("Merge", func(t *testing.T) {
		wfid := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, attrNoopWorkflow, 1, WithWorkflowID(wfid), WithWorkflowAttributes(map[string]any{"customer": "acme", "tier": 1}))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)

		// Merge keeps unrelated keys, replaces matching keys, and is shallow.
		require.NoError(t, SetWorkflowAttributes(dbosCtx, wfid, map[string]any{
			"tier":     3,
			"nested":   map[string]any{"old": 1},
			"nullable": nil,
		}, WithMergeAttributes()))
		require.NoError(t, SetWorkflowAttributes(dbosCtx, wfid, map[string]any{
			"nested": map[string]any{"new": 2},
			"a.b":    1,
		}, WithMergeAttributes()))
		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{
			"customer": "acme",
			"tier":     float64(3),
			"nested":   map[string]any{"new": float64(2)},
			"nullable": nil,
			"a.b":      float64(1),
		}, status.Attributes)

		// Keys that need escaping in JSON paths, and values of every JSON type.
		special := map[string]any{
			"a[0]":  1,
			"$":     2,
			"a b":   3,
			"a'b":   4,
			"a\\b":  5,
			"é":     6,
			"日本":    7,
			"":      8,
			"list":  []any{1, "two", nil},
			"float": 1.5,
			"bool":  false,
			"text":  `it's "quoted"`,
		}
		require.NoError(t, SetWorkflowAttributes(dbosCtx, wfid, special, WithMergeAttributes()))
		require.NoError(t, SetWorkflowAttributes(dbosCtx, wfid, map[string]any{"é": "again", "a[0]": nil}, WithMergeAttributes()))
		expected := map[string]any{
			"customer": "acme",
			"tier":     float64(3),
			"nested":   map[string]any{"new": float64(2)},
			"nullable": nil,
			"a.b":      float64(1),
			"a[0]":     nil,
			"$":        float64(2),
			"a b":      float64(3),
			"a'b":      float64(4),
			"a\\b":     float64(5),
			"é":        "again",
			"日本":       float64(7),
			"":         float64(8),
			"list":     []any{float64(1), "two", nil},
			"float":    1.5,
			"bool":     false,
			"text":     `it's "quoted"`,
		}
		status, err = handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, expected, status.Attributes)

		// Merging an empty map changes nothing.
		require.NoError(t, SetWorkflowAttributes(dbosCtx, wfid, map[string]any{}, WithMergeAttributes()))
		status, err = handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, expected, status.Attributes)

		// A cleared workflow can gain attributes through a merge.
		require.NoError(t, SetWorkflowAttributes(dbosCtx, wfid, nil))
		require.NoError(t, SetWorkflowAttributes(dbosCtx, wfid, map[string]any{"merged": true}, WithMergeAttributes()))
		status, err = handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"merged": true}, status.Attributes)

		// A nil map cannot be merged, and the previous value stays.
		err = SetWorkflowAttributes(dbosCtx, wfid, nil, WithMergeAttributes())
		require.ErrorIs(t, err, ErrInvalidOption)
		assert.ErrorContains(t, err, "cannot merge nil")
		status, err = handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"merged": true}, status.Attributes)

		err = SetWorkflowAttributes(dbosCtx, "does-not-exist-"+uuid.NewString(), map[string]any{"k": "v"}, WithMergeAttributes())
		require.ErrorIs(t, err, ErrNonExistentWorkflow)
	})

	t.Run("MergeManyKeys", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, attrNoopWorkflow, 1, WithWorkflowAttributes(map[string]any{"k0": "old", "keep": true}))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)

		// Enough keys to span several SQLite json_set chunks.
		many := make(map[string]any, 300)
		expected := map[string]any{"keep": true}
		for i := range 300 {
			key := fmt.Sprintf("k%d", i)
			many[key] = i
			expected[key] = float64(i)
		}
		require.NoError(t, SetWorkflowAttributes(dbosCtx, handle.GetWorkflowID(), many, WithMergeAttributes()))
		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, expected, status.Attributes)
	})

	t.Run("MergeConcurrently", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, attrNoopWorkflow, 1)
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)

		var wg sync.WaitGroup
		errCh := make(chan error, 8)
		for i := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				err := SetWorkflowAttributes(dbosCtx, handle.GetWorkflowID(), map[string]any{
					fmt.Sprintf("%d", i): i,
					"last":               i,
				}, WithMergeAttributes())
				if err != nil {
					errCh <- err
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			require.NoError(t, err)
		}

		status, err := handle.GetStatus()
		require.NoError(t, err)
		require.NotNil(t, status.Attributes)
		last, ok := status.Attributes["last"].(float64)
		require.True(t, ok, "last attribute should be a number, got %#v", status.Attributes["last"])
		assert.Contains(t, []float64{0, 1, 2, 3, 4, 5, 6, 7}, last)
		delete(status.Attributes, "last")
		expected := make(map[string]any, 8)
		for i := range 8 {
			expected[fmt.Sprintf("%d", i)] = float64(i)
		}
		assert.Equal(t, expected, status.Attributes)
	})

	t.Run("MergeAfterRewind", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, attrNoopWorkflow, 1, WithWorkflowAttributes(map[string]any{"source": "original"}))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)

		for attempt := 1; attempt <= 2; attempt++ {
			rewound, err := RewindWorkflow[int](dbosCtx, handle.GetWorkflowID())
			require.NoError(t, err)
			_, err = rewound.GetResult()
			require.NoError(t, err)
			require.NoError(t, SetWorkflowAttributes(dbosCtx, handle.GetWorkflowID(), map[string]any{
				fmt.Sprintf("rewind_%d", attempt): true,
			}, WithMergeAttributes()))
		}

		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{
			"source":   "original",
			"rewind_1": true,
			"rewind_2": true,
		}, status.Attributes)
	})

	t.Run("MergeInsideWorkflow", func(t *testing.T) {
		wfid := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, attrUpdatingWorkflow, 1, WithWorkflowID(wfid), WithWorkflowAttributes(map[string]any{"phase": "start"}))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)

		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"phase": "running", "progress": float64(50)}, status.Attributes)

		steps, err := GetWorkflowSteps(dbosCtx, wfid)
		require.NoError(t, err)
		require.Len(t, steps, 2)
		assert.Equal(t, "DBOS.updateWorkflowAttributes", steps[0].StepName)
		assert.Equal(t, "DBOS.updateWorkflowAttributes", steps[1].StepName)

		// Recovery replays the recorded steps and does not merge again.
		setWorkflowStatusPending(t, dbosCtx, wfid)
		recovered, err := recoverPendingWorkflows(dbosCtx.(*dbosContext), []string{"local"})
		require.NoError(t, err)
		var recoveredHandle WorkflowHandle[any]
		for _, h := range recovered {
			if h.GetWorkflowID() == wfid {
				recoveredHandle = h
				break
			}
		}
		require.NotNil(t, recoveredHandle)
		_, err = recoveredHandle.GetResult()
		require.NoError(t, err)
		status, err = handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"phase": "running", "progress": float64(50)}, status.Attributes)
	})

	t.Run("MergeClient", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, attrNoopWorkflow, 1, WithWorkflowAttributes(map[string]any{"source": "updated"}))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)

		client, err := NewClient(dbosCtx, ClientConfig{DatabaseURL: databaseURL})
		require.NoError(t, err)
		t.Cleanup(func() {
			client.Shutdown(client, 30*time.Second)
		})

		require.NoError(t, client.SetWorkflowAttributes(client, handle.GetWorkflowID(), map[string]any{"count": 1}, WithMergeAttributes()))
		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"source": "updated", "count": float64(1)}, status.Attributes)

		err = client.SetWorkflowAttributes(client, handle.GetWorkflowID(), nil, WithMergeAttributes())
		require.ErrorIs(t, err, ErrInvalidOption)
		status, err = handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"source": "updated", "count": float64(1)}, status.Attributes)
	})

	// updateAttributes calls the system database's batch update, which only the commercial module uses.
	updateAttributes := func(workflowIDs []string, set map[string]any, remove []string) error {
		return dbosCtx.(*dbosContext).systemDB.SetWorkflowAttributes(dbosCtx, sysdb.SetWorkflowAttributesDBInput{
			WorkflowIDs: workflowIDs,
			Attributes:  set,
			Merge:       true,
			Remove:      remove,
		})
	}
	finishedNoop := func(t *testing.T, attributes map[string]any) WorkflowHandle[int] {
		t.Helper()
		var opts []WorkflowOption
		if attributes != nil {
			opts = append(opts, WithWorkflowAttributes(attributes))
		}
		handle, err := RunWorkflow(dbosCtx, attrNoopWorkflow, 1, opts...)
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		return handle
	}
	attributesOf := func(t *testing.T, handle WorkflowHandle[int]) map[string]any {
		t.Helper()
		status, err := handle.GetStatus()
		require.NoError(t, err)
		return status.Attributes
	}

	t.Run("BatchSetsAndRemovesKeys", func(t *testing.T) {
		first := finishedNoop(t, map[string]any{"customer": "acme", "stale": 1, "nested": map[string]any{"old": 1}, "dbos.reserved": "kept"})
		second := finishedNoop(t, map[string]any{"stale": 2, "region": "eu"})
		untouched := finishedNoop(t, nil)

		// A duplicate ID counts once, and removing a key a workflow lacks is no error.
		require.NoError(t, updateAttributes(
			[]string{first.GetWorkflowID(), second.GetWorkflowID(), first.GetWorkflowID()},
			map[string]any{"nested": map[string]any{"new": 2}, "nullable": nil},
			[]string{"stale", "absent"},
		))
		assert.Equal(t, map[string]any{
			"customer":      "acme",
			"nested":        map[string]any{"new": float64(2)},
			"nullable":      nil,
			"dbos.reserved": "kept",
		}, attributesOf(t, first))
		assert.Equal(t, map[string]any{
			"region":   "eu",
			"nested":   map[string]any{"new": float64(2)},
			"nullable": nil,
		}, attributesOf(t, second))
		assert.Nil(t, attributesOf(t, untouched))

		// Removing the last key leaves {}, not NULL.
		require.NoError(t, updateAttributes([]string{second.GetWorkflowID()}, map[string]any{}, []string{"region", "nested", "nullable"}))
		assert.Equal(t, map[string]any{}, attributesOf(t, second))

		// An empty batch is a no-op.
		require.NoError(t, updateAttributes([]string{}, map[string]any{"a": 1}, nil))
	})

	t.Run("BatchRefusesMissingWorkflows", func(t *testing.T) {
		handle := finishedNoop(t, map[string]any{"customer": "acme"})

		// An ID may hold the separator the message joins IDs with.
		missing := []string{"missing, " + uuid.NewString(), uuid.NewString()}
		err := updateAttributes(
			[]string{missing[0], handle.GetWorkflowID(), missing[1], missing[0]},
			map[string]any{"tier": 1},
			[]string{"customer"},
		)
		require.ErrorIs(t, err, ErrNonExistentWorkflow)
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		assert.Equal(t, missing, dbosErr.MissingWorkflowIDs)
		assert.Equal(t, map[string]any{"customer": "acme"}, attributesOf(t, handle))

		// The public API's error for one workflow reads as before.
		err = SetWorkflowAttributes(dbosCtx, missing[1], map[string]any{"k": "v"})
		require.ErrorAs(t, err, &dbosErr)
		assert.Equal(t, missing[1], dbosErr.WorkflowID)
		assert.Equal(t, fmt.Sprintf("workflow %s does not exist", missing[1]), dbosErr.Message)
		assert.Equal(t, []string{missing[1]}, dbosErr.MissingWorkflowIDs)
	})

	t.Run("BatchRefusals", func(t *testing.T) {
		handle := finishedNoop(t, map[string]any{"customer": "acme"})
		id := handle.GetWorkflowID()
		systemDB := dbosCtx.(*dbosContext).systemDB

		err := updateAttributes([]string{id}, map[string]any{"customer": "bigco", "tier": 1}, []string{"customer"})
		require.ErrorIs(t, err, ErrInvalidOption)
		assert.ErrorContains(t, err, `"customer"`)

		err = systemDB.SetWorkflowAttributes(dbosCtx, sysdb.SetWorkflowAttributesDBInput{WorkflowIDs: []string{id}, Attributes: map[string]any{}, Remove: []string{"customer"}})
		require.ErrorIs(t, err, ErrInvalidOption)
		assert.ErrorContains(t, err, "requires merge")

		err = systemDB.SetWorkflowAttributes(dbosCtx, sysdb.SetWorkflowAttributesDBInput{WorkflowID: id, WorkflowIDs: []string{id}, Attributes: map[string]any{}, Merge: true})
		require.ErrorIs(t, err, ErrInvalidOption)

		assert.Equal(t, map[string]any{"customer": "acme"}, attributesOf(t, handle))
	})

	t.Run("BatchAnyKey", func(t *testing.T) {
		for _, key := range []string{`a"b`, "é", `a\b`, "", "a.b", "a[0]", "$", "a'b", "日本", "😀", "a\nb", "<&>", "dbos.x"} {
			handle := finishedNoop(t, map[string]any{"keep": true})
			update := func(set map[string]any, remove []string) map[string]any {
				require.NoError(t, updateAttributes([]string{handle.GetWorkflowID()}, set, remove), "key %q", key)
				return attributesOf(t, handle)
			}
			assert.Equal(t, map[string]any{"keep": true, key: float64(1)}, update(map[string]any{key: 1}, nil), "key %q", key)
			assert.Equal(t, map[string]any{"keep": true, key: float64(2)}, update(map[string]any{key: 2}, nil), "key %q", key)
			assert.Equal(t, map[string]any{"keep": true, key: float64(2), "other": float64(3)}, update(map[string]any{"other": 3}, []string{"absent"}), "key %q", key)
			assert.Equal(t, map[string]any{"keep": true, "other": float64(3)}, update(map[string]any{}, []string{key}), "key %q", key)
		}
	})

	// Raw access to the column, for values the API would refuse or can't show.
	sysDB := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
	storeAttributes := func(t *testing.T, workflowID string, stored *string) {
		t.Helper()
		columnType := "JSONB"
		if useSqliteBackend() {
			columnType = "TEXT"
		}
		query := sysDB.Dialect().RewriteQuery(fmt.Sprintf(`UPDATE %sworkflow_status SET attributes = CAST($1 AS %s) WHERE workflow_uuid = $2`,
			sysDB.Dialect().SchemaPrefix(sysDB.Schema()), columnType))
		_, err := sysDB.Pool().Exec(context.Background(), query, stored, workflowID)
		require.NoError(t, err)
	}
	rawMembers := func(t *testing.T, workflowID string) map[string]json.RawMessage {
		t.Helper()
		column := "attributes::text"
		if useSqliteBackend() {
			column = "attributes"
		}
		query := sysDB.Dialect().RewriteQuery(fmt.Sprintf(`SELECT %s FROM %sworkflow_status WHERE workflow_uuid = $1`,
			column, sysDB.Dialect().SchemaPrefix(sysDB.Schema())))
		var text string
		require.NoError(t, sysDB.Pool().QueryRow(context.Background(), query, workflowID).Scan(&text))
		var members map[string]json.RawMessage
		require.NoError(t, json.Unmarshal([]byte(text), &members))
		return members
	}

	t.Run("BatchPreservesValues", func(t *testing.T) {
		// Numbers are float64 so that they read back equal.
		values := map[string]any{
			"null":         nil,
			"true":         true,
			"false":        false,
			"float":        0.1 + 0.2,
			"text":         "it's \"quoted\" \\ é\n",
			"json text":    `{"a": 1}`,
			"list":         []any{float64(1), "two", nil, true, map[string]any{"a": 0.1 + 0.2}},
			"object":       map[string]any{"a": map[string]any{"b": nil}, `c"d`: []any{false}},
			"empty list":   []any{},
			"empty object": map[string]any{},
		}
		kept := finishedNoop(t, values)
		written := finishedNoop(t, nil)

		require.NoError(t, updateAttributes([]string{kept.GetWorkflowID()}, map[string]any{"new": 1}, []string{"absent"}))
		require.NoError(t, updateAttributes([]string{written.GetWorkflowID()}, values, nil))
		assert.Equal(t, values, attributesOf(t, written))
		values["new"] = float64(1)
		assert.Equal(t, values, attributesOf(t, kept))

		// The status API reads numbers as float64, so read the column to see an integer
		// beyond 64 bits survive being set, then being kept by another update.
		big := "1180591620717411303425" // 2^70 + 1
		require.NoError(t, updateAttributes([]string{written.GetWorkflowID()}, map[string]any{"integer": json.Number(big)}, nil))
		require.NoError(t, updateAttributes([]string{written.GetWorkflowID()}, map[string]any{"other": 1}, []string{"null"}))
		assert.Equal(t, big, string(rawMembers(t, written.GetWorkflowID())["integer"]))
	})

	t.Run("BatchOfNonObjectAttributes", func(t *testing.T) {
		stored := []*string{nil}
		for _, s := range []string{"null", "[1, 2]", `"text"`, "3", "true"} {
			stored = append(stored, &s)
		}
		for _, s := range stored {
			handle := finishedNoop(t, nil)
			storeAttributes(t, handle.GetWorkflowID(), s)
			require.NoError(t, updateAttributes([]string{handle.GetWorkflowID()}, map[string]any{"a": 1}, []string{"b"}))
			assert.Equal(t, map[string]any{"a": float64(1)}, attributesOf(t, handle))

			storeAttributes(t, handle.GetWorkflowID(), s)
			require.NoError(t, updateAttributes([]string{handle.GetWorkflowID()}, map[string]any{}, []string{"b"}))
			assert.Equal(t, map[string]any{}, attributesOf(t, handle))
		}
	})

	t.Run("BatchOfStoredJSONText", func(t *testing.T) {
		if !useSqliteBackend() {
			t.Skip("Postgres stores JSONB, not text")
		}
		// Another writer may escape and space the stored JSON differently.
		for _, stored := range []string{
			`{"\u00e9": 1, "a\/b": 2, "keep": 3}`,
			"{ \"é\" : 1 , \"a/b\" : 2 , \"keep\" : 3 }\n",
		} {
			handle := finishedNoop(t, nil)
			storeAttributes(t, handle.GetWorkflowID(), &stored)
			require.NoError(t, updateAttributes([]string{handle.GetWorkflowID()}, map[string]any{"é": "new"}, []string{"a/b"}))
			assert.Equal(t, map[string]any{"é": "new", "keep": float64(3)}, attributesOf(t, handle), "stored %q", stored)
		}
	})

	t.Run("BatchKeepsALoneSurrogate", func(t *testing.T) {
		if !useSqliteBackend() {
			t.Skip("JSONB can't store a lone surrogate")
		}
		handle := finishedNoop(t, nil)
		stored := `{"text": "\ud800"}`
		storeAttributes(t, handle.GetWorkflowID(), &stored)
		require.NoError(t, updateAttributes([]string{handle.GetWorkflowID()}, map[string]any{"new": 1}, nil))
		// The row stays readable (Go decodes the lone surrogate as U+FFFD), and the stored escape survives.
		assert.Equal(t, map[string]any{"text": "\ufffd", "new": float64(1)}, attributesOf(t, handle))
		assert.Equal(t, `"\ud800"`, string(rawMembers(t, handle.GetWorkflowID())["text"]))
	})

	t.Run("BatchListFilter", func(t *testing.T) {
		skipIfSqlite(t, "filtering by attributes is Postgres only")
		// Values unique to this subtest, so no other workflow matches.
		ticket := "INC-" + uuid.NewString()
		var ids []string
		for range 3 {
			ids = append(ids, finishedNoop(t, map[string]any{"stale": ticket}).GetWorkflowID())
		}
		require.NoError(t, updateAttributes(ids[:2], map[string]any{"ticket": ticket, "note": nil}, []string{"stale"}))

		updated := map[string]bool{ids[0]: true, ids[1]: true}
		assert.Equal(t, updated, matchedIDs(t, map[string]any{"ticket": ticket}))
		assert.Equal(t, updated, matchedIDs(t, map[string]any{"ticket": ticket, "note": nil}))
		assert.Equal(t, map[string]bool{ids[2]: true}, matchedIDs(t, map[string]any{"stale": ticket}))
	})

	t.Run("BatchConcurrently", func(t *testing.T) {
		old := make(map[string]any, 8)
		expected := make(map[string]any, 8)
		for i := range 8 {
			old[fmt.Sprintf("old%d", i)] = i
			expected[fmt.Sprintf("new%d", i)] = float64(i)
		}
		handles := []WorkflowHandle[int]{finishedNoop(t, old), finishedNoop(t, old)}
		ids := []string{handles[0].GetWorkflowID(), handles[1].GetWorkflowID()}

		var wg sync.WaitGroup
		errCh := make(chan error, 8)
		for i := range 8 {
			wg.Go(func() {
				// Retried as a batch caller retries: SQLite may report the database busy, and
				// CockroachDB may report a serialization conflict.
				errCh <- sysdb.Retry(dbosCtx, func() error {
					return updateAttributes(ids, map[string]any{fmt.Sprintf("new%d", i): i}, []string{fmt.Sprintf("old%d", i)})
				}, sysdb.WithRetryCondition(sysDB.Dialect().IsRetryableTransaction))
			})
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			require.NoError(t, err)
		}
		for _, handle := range handles {
			assert.Equal(t, expected, attributesOf(t, handle))
		}
	})
}

func TestFork(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Always-succeeding workflow for bulk fork tests.
	var stepOneCount, stepTwoCount, stepThreeCount atomic.Int64
	threeStepWorkflow := func(ctx Context, _ string) (int, error) {
		one, err := RunAsStep(ctx, func(ctx context.Context) (int, error) {
			stepOneCount.Add(1)
			return 1, nil
		}, WithStepName("stepOne"))
		if err != nil {
			return 0, err
		}
		two, err := RunAsStep(ctx, func(ctx context.Context) (int, error) {
			stepTwoCount.Add(1)
			return 2, nil
		}, WithStepName("stepTwo"))
		if err != nil {
			return 0, err
		}
		three, err := RunAsStep(ctx, func(ctx context.Context) (int, error) {
			stepThreeCount.Add(1)
			return 3, nil
		}, WithStepName("stepThree"))
		if err != nil {
			return 0, err
		}
		return one + two + three, nil
	}

	// Completes on its first run so it can be forked; every fork blocks until cancelled.
	var blockingRuns atomic.Int64
	blockingWorkflow := func(ctx Context, _ string) (int, error) {
		if blockingRuns.Add(1) == 1 {
			return 1, nil
		}
		<-ctx.Done()
		return 0, ctx.Err()
	}

	// Parent/child pair for replacement-children forks. The child's result depends on a
	// multiplier the test changes between runs, so a replaced child is visible in the sum.
	childMultiplier := atomic.Int64{}
	childMultiplier.Store(2)
	multiplyChild := func(ctx Context, x int) (int, error) {
		return RunAsStep(ctx, func(ctx context.Context) (int, error) {
			return x * int(childMultiplier.Load()), nil
		}, WithStepName("multiply"))
	}
	var lastChildIDs atomic.Value
	sumParent := func(ctx Context, _ string) (int, error) {
		inputs := []int{10, 20, 30, 40, 50}
		handles := make([]WorkflowHandle[int], 0, len(inputs))
		childIDs := make([]string, 0, len(inputs))
		for _, x := range inputs {
			h, err := RunWorkflow(ctx, multiplyChild, x)
			if err != nil {
				return 0, err
			}
			handles = append(handles, h)
			childIDs = append(childIDs, h.GetWorkflowID())
		}
		lastChildIDs.Store(childIDs)
		results := make([]int, 0, len(handles))
		for _, h := range handles {
			r, err := h.GetResult()
			if err != nil {
				return 0, err
			}
			results = append(results, r)
		}
		return RunAsStep(ctx, func(ctx context.Context) (int, error) {
			sum := 0
			for _, r := range results {
				sum += r
			}
			return sum, nil
		}, WithStepName("combine"))
	}

	RegisterWorkflow(dbosCtx, threeStepWorkflow, WithWorkflowName("bulkForkWorkflow"))
	RegisterWorkflow(dbosCtx, blockingWorkflow, WithWorkflowName("forkTimeoutWorkflow"))
	RegisterWorkflow(dbosCtx, multiplyChild, WithWorkflowName("replacementChildWorkflow"))
	RegisterWorkflow(dbosCtx, sumParent, WithWorkflowName("replacementParentWorkflow"))
	RegisterWorkflow(dbosCtx, payloadTestWorkflow)
	require.NoError(t, Launch(dbosCtx))

	t.Run("CopiesInputs", func(t *testing.T) {
		workflowID := runPayloadWorkflow(t, dbosCtx, "forked")
		forkHandle, err := ForkWorkflow[string](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: workflowID})
		require.NoError(t, err)
		result, err := forkHandle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "step:forked", result)
		original := rawQueryString(t, dbosCtx, `SELECT inputs FROM %sworkflow_input WHERE workflow_uuid = $1`, workflowID)
		forked := rawQueryString(t, dbosCtx, `SELECT inputs FROM %sworkflow_input WHERE workflow_uuid = $1`, forkHandle.GetWorkflowID())
		require.NotNil(t, original)
		require.NotNil(t, forked)
		assert.Equal(t, *original, *forked)
	})

	sysDB := dbosCtx.(*dbosContext).systemDB

	t.Run("ForkWorkflows", func(t *testing.T) {
		// Run three workflows to completion
		originalIDs := make([]string, 3)
		for i := range originalIDs {
			originalIDs[i] = uuid.NewString()
			handle, err := RunWorkflow(dbosCtx, threeStepWorkflow, "", WithWorkflowID(originalIDs[i]))
			require.NoError(t, err)
			res, err := handle.GetResult()
			require.NoError(t, err)
			require.Equal(t, 6, res)
		}
		require.Equal(t, int64(3), stepOneCount.Load())
		require.Equal(t, int64(3), stepTwoCount.Load())
		require.Equal(t, int64(3), stepThreeCount.Load())

		awaitForks := func(forkedIDs []string) {
			for i, fid := range forkedIDs {
				fh, err := RetrieveWorkflow[int](dbosCtx, fid)
				require.NoError(t, err)
				res, err := fh.GetResult()
				require.NoError(t, err)
				require.Equal(t, 6, res)
				status, err := fh.GetStatus()
				require.NoError(t, err)
				require.Equal(t, originalIDs[i], status.ForkedFrom)
			}
		}

		t.Run("MixedStartSteps", func(t *testing.T) {
			forkedIDs, err := sysDB.ForkWorkflows(dbosCtx, sysdb.ForkWorkflowsDBInput{
				OriginalWorkflowIDs: originalIDs,
				StartSteps:          []int{0, 1, 2},
			})
			require.NoError(t, err)
			require.Len(t, forkedIDs, 3)
			require.Len(t, map[string]bool{forkedIDs[0]: true, forkedIDs[1]: true, forkedIDs[2]: true}, 3)
			awaitForks(forkedIDs)

			// fork 1 re-runs all steps, fork 2 replays stepOne, fork 3 replays stepOne and stepTwo
			require.Equal(t, int64(4), stepOneCount.Load())
			require.Equal(t, int64(5), stepTwoCount.Load())
			require.Equal(t, int64(6), stepThreeCount.Load())

			// The originals are marked as forked from
			for _, id := range originalIDs {
				oh, err := RetrieveWorkflow[int](dbosCtx, id)
				require.NoError(t, err)
				status, err := oh.GetStatus()
				require.NoError(t, err)
				require.True(t, status.WasForkedFrom)
			}
		})

		t.Run("CustomForkedIDs", func(t *testing.T) {
			customID := "custom-forked-" + uuid.NewString()
			forkedIDs, err := sysDB.ForkWorkflows(dbosCtx, sysdb.ForkWorkflowsDBInput{
				OriginalWorkflowIDs: originalIDs[:2],
				ForkedWorkflowIDs:   []string{customID, ""}, // empty entry is auto-generated
				StartSteps:          []int{2, 2},
			})
			require.NoError(t, err)
			require.Len(t, forkedIDs, 2)
			require.Equal(t, customID, forkedIDs[0])
			require.NotEmpty(t, forkedIDs[1])
			awaitForks(forkedIDs)
		})

		t.Run("PublicAPI", func(t *testing.T) {
			// Exercise the public batch fork API end-to-end, including a custom
			// forked ID, mixed start steps, and an auto-generated ID.
			customID := "public-forked-" + uuid.NewString()
			handles, err := ForkWorkflows[int](dbosCtx, ForkWorkflowsInput{
				Workflows: []ForkWorkflowSpec{
					{OriginalWorkflowID: originalIDs[0], ForkedWorkflowID: customID, StartStep: 2},
					{OriginalWorkflowID: originalIDs[1], StartStep: 1},
					{OriginalWorkflowID: originalIDs[2]},
				},
			})
			require.NoError(t, err)
			require.Len(t, handles, 3)
			// Handles are returned in the same order as the input specs.
			require.Equal(t, customID, handles[0].GetWorkflowID())
			require.NotEmpty(t, handles[1].GetWorkflowID())

			forkedIDs := make([]string, len(handles))
			for i, h := range handles {
				res, err := h.GetResult()
				require.NoError(t, err)
				require.Equal(t, 6, res)
				forkedIDs[i] = h.GetWorkflowID()
			}
			awaitForks(forkedIDs)

			t.Run("Validation", func(t *testing.T) {
				_, err := ForkWorkflows[int](nil, ForkWorkflowsInput{})
				require.ErrorContains(t, err, "ctx cannot be nil")

				_, err = ForkWorkflows[int](dbosCtx, ForkWorkflowsInput{})
				require.ErrorContains(t, err, "at least one workflow")

				_, err = ForkWorkflows[int](dbosCtx, ForkWorkflowsInput{
					Workflows: []ForkWorkflowSpec{{OriginalWorkflowID: ""}},
				})
				require.ErrorContains(t, err, "original workflow ID cannot be empty")
			})
		})

		t.Run("Validation", func(t *testing.T) {
			// Empty input is a no-op
			forkedIDs, err := sysDB.ForkWorkflows(dbosCtx, sysdb.ForkWorkflowsDBInput{})
			require.NoError(t, err)
			require.Empty(t, forkedIDs)

			// startSteps length mismatch
			_, err = sysDB.ForkWorkflows(dbosCtx, sysdb.ForkWorkflowsDBInput{
				OriginalWorkflowIDs: originalIDs,
				StartSteps:          []int{0},
			})
			require.ErrorContains(t, err, "same length")

			// forkedWorkflowIDs length mismatch
			_, err = sysDB.ForkWorkflows(dbosCtx, sysdb.ForkWorkflowsDBInput{
				OriginalWorkflowIDs: originalIDs,
				ForkedWorkflowIDs:   []string{"only-one"},
				StartSteps:          []int{0, 0, 0},
			})
			require.ErrorContains(t, err, "same length")

			// Negative start step
			_, err = sysDB.ForkWorkflows(dbosCtx, sysdb.ForkWorkflowsDBInput{
				OriginalWorkflowIDs: originalIDs[:1],
				StartSteps:          []int{-1},
			})
			require.ErrorContains(t, err, "startStep must be >= 0")
		})

		t.Run("Atomicity", func(t *testing.T) {
			// Count existing forks of the first original
			listForks := func() int {
				wfs, err := sysDB.ListWorkflows(dbosCtx, sysdb.ListWorkflowsDBInput{ForkedFrom: originalIDs[:1]})
				require.NoError(t, err)
				return len(wfs)
			}
			forksBefore := listForks()

			// A batch containing a nonexistent workflow fails and forks nothing
			_, err := sysDB.ForkWorkflows(dbosCtx, sysdb.ForkWorkflowsDBInput{
				OriginalWorkflowIDs: []string{originalIDs[0], "nonexistent-workflow-id"},
				StartSteps:          []int{2, 2},
			})
			require.ErrorContains(t, err, "nonexistent-workflow-id does not exist")
			require.Equal(t, forksBefore, listForks())
		})
	})

	t.Run("Timeout", func(t *testing.T) {
		// Run the original under a generous deadline so it records a timeout of its own.
		originalCtx, cancel := WithTimeout(dbosCtx, time.Hour)
		defer cancel()
		handle, err := RunWorkflow(originalCtx, blockingWorkflow, "")
		require.NoError(t, err)
		res, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, 1, res)

		// The stored timeout is whole milliseconds, rounded up
		timeout := time.Second + 400*time.Microsecond
		forkHandle, err := ForkWorkflow[int](dbosCtx, ForkWorkflowInput{
			OriginalWorkflowID: handle.GetWorkflowID(),
			Timeout:            timeout,
		})
		require.NoError(t, err)

		// Every fork of this workflow blocks, so it must be cancelled once its timeout elapses.
		_, err = forkHandle.GetResult()
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		require.Equal(t, ErrorCodeAwaitedWorkflowCancelled, dbosErr.Code)

		status, err := forkHandle.GetStatus()
		require.NoError(t, err)
		require.Equal(t, WorkflowStatusCancelled, status.Status)
		require.Equal(t, 1001*time.Millisecond, status.Timeout)
		// The deadline was computed at dequeue. The stored start time is cut down, so the deadline adds 1 ms.
		require.False(t, status.Deadline.IsZero())
		require.GreaterOrEqual(t, status.Deadline.Sub(status.StartedAt), timeout+time.Millisecond)

		t.Run("NotInherited", func(t *testing.T) {
			// A fork without a timeout runs unbounded, even though its original had one.
			forkHandle, err := ForkWorkflow[int](dbosCtx, ForkWorkflowInput{OriginalWorkflowID: handle.GetWorkflowID()})
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				status, err := forkHandle.GetStatus()
				return err == nil && status.Status == WorkflowStatusPending
			}, 10*time.Second, 50*time.Millisecond, "fork never started")

			status, err := forkHandle.GetStatus()
			require.NoError(t, err)
			require.Zero(t, status.Timeout)
			require.True(t, status.Deadline.IsZero())

			require.NoError(t, CancelWorkflow(dbosCtx, forkHandle.GetWorkflowID()))
			_, err = forkHandle.GetResult()
			require.Error(t, err)
		})

		t.Run("Validation", func(t *testing.T) {
			_, err := ForkWorkflow[int](dbosCtx, ForkWorkflowInput{
				OriginalWorkflowID: handle.GetWorkflowID(),
				Timeout:            -time.Second,
			})
			require.ErrorContains(t, err, "fork timeout cannot be negative")
		})
	})

	t.Run("ReplacementChildren", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, sumParent, "")
		require.NoError(t, err)
		res, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, 300, res) // (10+20+30+40+50) * 2
		originalChildIDs, ok := lastChildIDs.Load().([]string)
		require.True(t, ok)
		require.Len(t, originalChildIDs, 5)

		// Re-run children 0, 2 and 4 from their only step, with a larger multiplier.
		childMultiplier.Store(10)
		replacements := make(map[string]string, 3)
		for _, i := range []int{0, 2, 4} {
			childFork, err := ForkWorkflow[int](dbosCtx, ForkWorkflowInput{
				OriginalWorkflowID: originalChildIDs[i],
				StartStep:          0,
			})
			require.NoError(t, err)
			childRes, err := childFork.GetResult()
			require.NoError(t, err)
			require.Equal(t, (i+1)*10*10, childRes)
			replacements[originalChildIDs[i]] = childFork.GetWorkflowID()
		}

		// Fork the parent past its five child-start steps but before it awaits them:
		// the copied checkpoints point at the forked children, so the parent re-reads
		// their results and re-runs combine.
		parentFork, err := ForkWorkflow[int](dbosCtx, ForkWorkflowInput{
			OriginalWorkflowID:  handle.GetWorkflowID(),
			StartStep:           5,
			ReplacementChildren: replacements,
		})
		require.NoError(t, err)
		forkedRes, err := parentFork.GetResult()
		require.NoError(t, err)
		// [10*10, 20*2, 30*10, 40*2, 50*10] = [100, 40, 300, 80, 500]
		require.Equal(t, 1020, forkedRes)

		// The copied child-start checkpoints record the replacements.
		steps, err := GetWorkflowSteps(dbosCtx, parentFork.GetWorkflowID())
		require.NoError(t, err)
		recorded := make([]string, 0, 5)
		for _, step := range steps {
			if step.StepName == "replacementChildWorkflow" {
				recorded = append(recorded, step.ChildWorkflowID)
			}
		}
		expected := make([]string, 0, 5)
		for _, id := range originalChildIDs {
			if replaced, ok := replacements[id]; ok {
				expected = append(expected, replaced)
			} else {
				expected = append(expected, id)
			}
		}
		require.Equal(t, expected, recorded)

		t.Run("UnmatchedIDsIgnored", func(t *testing.T) {
			// A replacement for a child the workflow never started leaves the copies untouched.
			plainFork, err := ForkWorkflow[int](dbosCtx, ForkWorkflowInput{
				OriginalWorkflowID:  handle.GetWorkflowID(),
				StartStep:           5,
				ReplacementChildren: map[string]string{uuid.NewString(): uuid.NewString()},
			})
			require.NoError(t, err)
			plainRes, err := plainFork.GetResult()
			require.NoError(t, err)
			require.Equal(t, 300, plainRes)
		})
	})
}

// TestConcurrentStartRaceSameExecutor fires two concurrent recovery requests for the
// same PENDING workflow: only one claim may win, so the workflow body must never run
// concurrently with itself on one executor, and every handle must still resolve.
func TestConcurrentStartRaceSameExecutor(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	c := dbosCtx.(*dbosContext)

	var running atomic.Int32
	var doubleExecutions atomic.Int32
	raceWorkflow := func(ctx Context, _ string) (string, error) {
		if running.Add(1) > 1 {
			doubleExecutions.Add(1)
		}
		defer running.Add(-1)
		// Keep the body open long enough for an overlapping execution to be observed.
		time.Sleep(50 * time.Millisecond)
		return "done", nil
	}
	RegisterWorkflow(dbosCtx, raceWorkflow, WithWorkflowName("start-race-workflow"))
	require.NoError(t, Launch(dbosCtx), "failed to launch DBOS")

	const attempts = 20
	for i := range attempts {
		workflowID := fmt.Sprintf("start-race-%d", i)
		handle, err := RunWorkflow(dbosCtx, raceWorkflow, "in", WithWorkflowID(workflowID))
		require.NoError(t, err, "failed to run workflow")
		_, err = handle.GetResult()
		require.NoError(t, err, "failed to get seed result")

		setWorkflowStatusPending(t, dbosCtx, workflowID)

		// Fire two concurrent recovery requests for the same PENDING workflow.
		var wg sync.WaitGroup
		recoveredHandles := make([][]WorkflowHandle[any], 2)
		for j := range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				handles, err := recoverPendingWorkflows(c, []string{"local"})
				assert.NoError(t, err, "recoverPendingWorkflows failed")
				recoveredHandles[j] = handles
			}()
		}
		wg.Wait()

		// Join every recovered execution before asserting; a handle that never
		// resolves (workflow stuck PENDING) fails the test via the suite timeout.
		var handleErrs []error
		for _, handles := range recoveredHandles {
			for _, h := range handles {
				if _, err := h.GetResult(); err != nil {
					handleErrs = append(handleErrs, err)
				}
			}
		}

		require.Zero(t, doubleExecutions.Load(),
			"attempt %d: workflow body executed concurrently with itself on the same executor", i)
		for _, err := range handleErrs {
			require.NoError(t, err, "attempt %d: a recovered handle returned an error", i)
		}

		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")
		require.Equal(t, WorkflowStatusSuccess, status.Status, "attempt %d: workflow must end SUCCESS", i)
	}
}

func stepTimingChildWorkflow(ctx Context, _ string) (string, error) {
	time.Sleep(300 * time.Millisecond)
	return "child-done", nil
}

func stepTimingParentWorkflow(ctx Context, _ string) (string, error) {
	handle, err := RunWorkflow(ctx, stepTimingChildWorkflow, "")
	if err != nil {
		return "", err
	}
	if _, err := handle.GetResult(); err != nil {
		return "", err
	}
	if _, err := Sleep(ctx, 500*time.Millisecond); err != nil {
		return "", err
	}
	return "ok", nil
}

func TestRewind(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// A child that fails its first call and succeeds on every call after, standing in
	// for a child repaired by a code fix between runs.
	var childRuns atomic.Int64
	repairableChild := func(ctx Context, x int) (int, error) {
		return RunAsStep(ctx, func(ctx context.Context) (int, error) {
			if childRuns.Add(1) == 1 {
				return 0, errors.New("child is bogus")
			}
			return x * 2, nil
		}, WithStepName("double"))
	}

	// A parent that touches every communication primitive around the failing child.
	// The first run dies at the child's result, so the recv and everything after it
	// only ever execute on a replay.
	commsParent := func(ctx Context, _ string) (int, error) {
		if err := SetEvent(ctx, "phase", "started"); err != nil {
			return 0, err
		}
		if err := WriteStream(ctx, "log", "a"); err != nil {
			return 0, err
		}
		if err := WriteStream(ctx, "log", "b"); err != nil {
			return 0, err
		}
		handle, err := RunWorkflow(ctx, repairableChild, 21)
		if err != nil {
			return 0, err
		}
		doubled, err := handle.GetResult()
		if err != nil {
			return 0, err
		}
		cmd, err := Recv[string](ctx, "cmd", 20*time.Second)
		if err != nil {
			return 0, err
		}
		if err := WriteStream(ctx, "log", "c"); err != nil {
			return 0, err
		}
		if err := CloseStream(ctx, "log"); err != nil {
			return 0, err
		}
		if err := SetEvent(ctx, "phase", "done"); err != nil {
			return 0, err
		}
		if err := SetEvent(ctx, "answer", doubled+len(cmd)); err != nil {
			return 0, err
		}
		return doubled + len(cmd), nil
	}

	// A workflow that completes, having closed its stream: rewinding it must clear the
	// closed sentinel, or the replay's first write fails with "stream is already closed".
	var publisherRuns atomic.Int64
	publisher := func(ctx Context, _ string) (int, error) {
		run := int(publisherRuns.Add(1))
		if err := WriteStream(ctx, "out", run); err != nil {
			return 0, err
		}
		if err := CloseStream(ctx, "out"); err != nil {
			return 0, err
		}
		return run, nil
	}

	// A workflow that publishes one key on both sides of a cut and another only past
	// it, the two shapes the event undo log has to tell apart.
	var eventRuns atomic.Int64
	eventGate := make(chan struct{})
	divergentPublisher := func(ctx Context, _ string) (string, error) {
		run := eventRuns.Add(1)
		if err := SetEvent(ctx, "stage", "one"); err != nil { // step 0, below the cut
			return "", err
		}
		if run == 1 {
			if err := SetEvent(ctx, "stage", "two"); err != nil { // step 1, at the cut
				return "", err
			}
			if err := SetEvent(ctx, "transient", "published"); err != nil { // step 2
				return "", err
			}
			return "first", nil
		}
		<-eventGate
		if err := SetEvent(ctx, "stage", "three"); err != nil {
			return "", err
		}
		return "second", nil
	}

	// Consumes one message, then blocks so the test can inspect the mailbox between
	// the recv and the workflow's end.
	var recvRuns atomic.Int64
	recvGate := make(chan struct{})
	recvWorkflow := func(ctx Context, _ string) (string, error) {
		run := recvRuns.Add(1)
		msg, err := Recv[string](ctx, "inbox", 20*time.Second)
		if err != nil {
			return "", err
		}
		if run > 1 {
			<-recvGate
		}
		return msg, nil
	}

	// Takes one message and returns it.
	var keepOnceRuns atomic.Int64
	keepOnceWorkflow := func(ctx Context, _ string) (string, error) {
		keepOnceRuns.Add(1)
		return Recv[string](ctx, "inbox", 5*time.Second)
	}

	// Fails its first run before it receives, then takes one message.
	var approvalRuns atomic.Int64
	approvalWorkflow := func(ctx Context, _ string) (string, error) {
		if _, err := RunAsStep(ctx, func(context.Context) (string, error) {
			if approvalRuns.Add(1) == 1 {
				return "", errors.New("prepare failed")
			}
			return "ready", nil
		}, WithStepName("prepare")); err != nil {
			return "", err
		}
		return Recv[string](ctx, "approval", 5*time.Second)
	}

	// Takes three messages and returns them in the order it took them.
	drainWorkflow := func(ctx Context, _ string) (string, error) {
		var got []string
		for range 3 {
			msg, err := Recv[string](ctx, "inbox", 5*time.Second)
			if err != nil {
				return "", err
			}
			got = append(got, msg)
		}
		return strings.Join(got, ","), nil
	}

	// Takes one message on its first run, and two on every replay.
	var keepRuns atomic.Int64
	keepWorkflow := func(ctx Context, _ string) (string, error) {
		run := keepRuns.Add(1)
		first, err := Recv[string](ctx, "inbox", 5*time.Second)
		if err != nil {
			return "", err
		}
		if run == 1 {
			return first, nil
		}
		second, err := Recv[string](ctx, "inbox", 5*time.Second)
		if err != nil {
			return "", err
		}
		return first + "," + second, nil
	}

	// Does nothing; it only ever needs to sit in a saturated queue's backlog.
	idleWorkflow := func(ctx Context, _ string) (string, error) {
		return "idle", nil
	}

	// A workflow that stays PENDING until the test releases it, for the guard below.
	blockedCtx, cancelBlocked := context.WithCancel(context.Background())
	t.Cleanup(cancelBlocked)
	blockerStarted := make(chan struct{})
	blocker := func(ctx Context, _ string) (string, error) {
		close(blockerStarted)
		<-blockedCtx.Done()
		return "unblocked", nil
	}

	RegisterWorkflow(dbosCtx, repairableChild, WithWorkflowName("rewindRepairableChild"))
	RegisterWorkflow(dbosCtx, commsParent, WithWorkflowName("rewindCommsParent"))
	RegisterWorkflow(dbosCtx, publisher, WithWorkflowName("rewindPublisherWorkflow"))
	RegisterWorkflow(dbosCtx, divergentPublisher, WithWorkflowName("rewindDivergentPublisher"))
	RegisterWorkflow(dbosCtx, recvWorkflow, WithWorkflowName("rewindRecvWorkflow"))
	RegisterWorkflow(dbosCtx, keepOnceWorkflow, WithWorkflowName("rewindKeepOnceWorkflow"))
	RegisterWorkflow(dbosCtx, approvalWorkflow, WithWorkflowName("rewindApprovalWorkflow"))
	RegisterWorkflow(dbosCtx, drainWorkflow, WithWorkflowName("rewindDrainWorkflow"))
	RegisterWorkflow(dbosCtx, keepWorkflow, WithWorkflowName("rewindKeepWorkflow"))
	RegisterWorkflow(dbosCtx, idleWorkflow, WithWorkflowName("rewindIdleWorkflow"))
	RegisterWorkflow(dbosCtx, blocker, WithWorkflowName("rewindBlockingWorkflow"))
	// One slot, so a blocked workflow leaves everything behind it ENQUEUED.
	gateQueue, err := registerWFQ(dbosCtx, "rewind-gate-queue", WithWorkerConcurrency(1))
	require.NoError(t, err)
	partitionedQueue, err := registerWFQ(dbosCtx, "rewind-partitioned-queue", WithPartitionQueue())
	require.NoError(t, err)
	require.NoError(t, Launch(dbosCtx))

	// runToFailure runs the parent to its first failure and returns the parent and child IDs.
	runToFailure := func(t *testing.T) (string, string) {
		t.Helper()
		parentID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, commsParent, "", WithWorkflowID(parentID))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.ErrorContains(t, err, "child is bogus")

		steps, err := GetWorkflowSteps(dbosCtx, parentID)
		require.NoError(t, err)
		var childID string
		for _, step := range steps {
			if step.ChildWorkflowID != "" {
				childID = step.ChildWorkflowID
			}
		}
		require.NotEmpty(t, childID, "parent should have recorded a child workflow")
		return parentID, childID
	}

	getWorkflow := func(t *testing.T, workflowID string) WorkflowStatus {
		t.Helper()
		wfs, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(workflowID))
		require.NoError(t, err)
		require.Len(t, wfs, 1)
		return wfs[0]
	}
	getStatus := func(t *testing.T, workflowID string) WorkflowStatusType {
		t.Helper()
		return getWorkflow(t, workflowID).Status
	}

	t.Run("RepairsChildAndAdoptsItOnReplay", func(t *testing.T) {
		childRuns.Store(0)
		parentID, childID := runToFailure(t)
		require.Equal(t, WorkflowStatusError, getStatus(t, parentID))
		require.Equal(t, WorkflowStatusError, getStatus(t, childID))
		require.Equal(t, int64(1), childRuns.Load())

		// Everything the parent published before dying is still readable at the same
		// workflow ID: this is the state a fork would have left behind.
		phase, err := GetEvent[string](dbosCtx, parentID, "phase", 5*time.Second)
		require.NoError(t, err)
		assert.Equal(t, "started", phase)
		entries, closed, err := ReadStream[string](dbosCtx, parentID, "log", WithReadStreamSnapshot())
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b"}, entries)
		assert.False(t, closed)

		// A peer blocks on an event the parent only sets on a successful pass, without
		// ever learning a new workflow ID.
		answerCh := make(chan int, 1)
		answerErrCh := make(chan error, 1)
		go func() {
			answer, err := GetEvent[int](dbosCtx, parentID, "answer", 30*time.Second)
			answerErrCh <- err
			answerCh <- answer
		}()

		// Repair the child in place, then rewind the parent onto it.
		childHandle, err := RewindWorkflow[int](dbosCtx, childID)
		require.NoError(t, err)
		childResult, err := childHandle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, 42, childResult)
		assert.Equal(t, int64(2), childRuns.Load(), "child should have re-run exactly once")

		parentHandle, err := RewindWorkflow[int](dbosCtx, parentID)
		require.NoError(t, err)
		assert.Equal(t, 0, rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %sworkflow_output WHERE workflow_uuid = $1`, parentID),
			"the rewind should drop the failed run's recorded error")
		// The rewind empties the mailbox, so the peer sends once the replay is under way.
		require.NoError(t, Send(dbosCtx, parentID, "go", "cmd"))
		parentResult, err := parentHandle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, 44, parentResult, "42 from the repaired child plus len(\"go\")")

		// The parent adopted the repaired child rather than re-running it.
		assert.Equal(t, int64(2), childRuns.Load(), "replaying the parent must not re-run a succeeded child")
		steps, err := GetWorkflowSteps(dbosCtx, parentID)
		require.NoError(t, err)
		var replayedChildID string
		for _, step := range steps {
			if step.ChildWorkflowID != "" {
				replayedChildID = step.ChildWorkflowID
			}
		}
		assert.Equal(t, childID, replayedChildID, "the replay must resolve the same deterministic child ID")

		// Messages: the rewind deletes unconsumed messages, so the only one left is the
		// Send issued after it, which the replayed recv consumed.
		remaining := rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1 AND consumed = false`, parentID)
		assert.Equal(t, 0, remaining, "the replayed recv should have consumed the pending message")

		// Events: the blocked peer was released by the replay, and re-set keys hold the
		// value from the new run.
		require.NoError(t, <-answerErrCh)
		assert.Equal(t, 44, <-answerCh)
		phase, err = GetEvent[string](dbosCtx, parentID, "phase", 5*time.Second)
		require.NoError(t, err)
		assert.Equal(t, "done", phase)

		// Streams: the discarded run's entries keep their offsets and the replay appends
		// after them, so a peer that read offset 0 still finds what it read there.
		entries, closed, err = ReadStream[string](dbosCtx, parentID, "log", WithReadStreamSnapshot())
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b", "a", "b", "c"}, entries)
		assert.True(t, closed)
		rowCount := rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %sstreams WHERE workflow_uuid = $1 AND key = $2`, parentID, "log")
		assert.Equal(t, 6, rowCount, "both runs' values plus the replay's closed sentinel")
		maxOffset := rawQueryInt(t, dbosCtx,
			`SELECT MAX("offset") FROM %sstreams WHERE workflow_uuid = $1 AND key = $2`, parentID, "log")
		assert.Equal(t, 5, maxOffset, "offsets are append-only, never reused by the replay")
	})

	t.Run("PartialRewindKeepsEarlierHistory", func(t *testing.T) {
		childRuns.Store(0)
		parentID, childID := runToFailure(t)

		steps, err := GetWorkflowSteps(dbosCtx, parentID)
		require.NoError(t, err)
		getResultStep := -1
		for _, step := range steps {
			if step.StepName == "DBOS.getResult" {
				getResultStep = step.StepID
			}
		}
		require.NotEqual(t, -1, getResultStep, "parent should have recorded a getResult step")
		before := make(map[int]time.Time, len(steps))
		for _, step := range steps {
			if step.StepID < getResultStep {
				before[step.StepID] = step.StartedAt
			}
		}
		require.NotEmpty(t, before)

		childHandle, err := RewindWorkflow[int](dbosCtx, childID)
		require.NoError(t, err)
		_, err = childHandle.GetResult()
		require.NoError(t, err)

		// Rewinding only to the failed getResult keeps the child-start checkpoint, both
		// stream writes, and the event: the surgical recovery for this shape.
		parentHandle, err := RewindWorkflow[int](dbosCtx, parentID, WithRewindStartStep(uint(getResultStep)))
		require.NoError(t, err)
		// The rewind empties the mailbox, so the peer sends once the replay is under way.
		require.NoError(t, Send(dbosCtx, parentID, "go", "cmd"))
		parentResult, err := parentHandle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, 44, parentResult)
		assert.Equal(t, int64(2), childRuns.Load(), "only the explicit child rewind should re-run the child")

		steps, err = GetWorkflowSteps(dbosCtx, parentID)
		require.NoError(t, err)
		for _, step := range steps {
			if started, ok := before[step.StepID]; ok {
				assert.True(t, step.StartedAt.Equal(started),
					"step %d (%s) below the rewind point must not have re-executed", step.StepID, step.StepName)
			}
		}

		// The retained prefix's stream entries were not rewritten, so the replay appended
		// to them rather than restarting the stream.
		entries, closed, err := ReadStream[string](dbosCtx, parentID, "log", WithReadStreamSnapshot())
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b", "c"}, entries)
		assert.True(t, closed)
	})

	t.Run("RewindsSucceededWorkflowWithClosedStream", func(t *testing.T) {
		publisherRuns.Store(0)
		handle, err := RunWorkflow(dbosCtx, publisher, "")
		require.NoError(t, err)
		first, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, 1, first)
		workflowID := handle.GetWorkflowID()
		require.Equal(t, WorkflowStatusSuccess, getStatus(t, workflowID))

		// Rewinding a successful workflow is the point of the primitive, and the replay
		// has to be able to reopen a stream the first run closed.
		rewound, err := RewindWorkflow[int](dbosCtx, workflowID)
		require.NoError(t, err)
		second, err := rewound.GetResult()
		require.NoError(t, err)
		assert.Equal(t, 2, second, "the replay re-executed and produced a new value")

		// The sentinel the discarded run wrote is gone, so the replay's entry is
		// visible after the surviving one rather than hidden behind the close.
		// Offsets are addresses peers read by, so the first run's entry keeps its own.
		entries, closed, err := ReadStream[int](dbosCtx, workflowID, "out", WithReadStreamSnapshot())
		require.NoError(t, err)
		assert.Equal(t, []int{1, 2}, entries)
		assert.True(t, closed)

		// Cut above the close: its step survives, so nothing replays it and the
		// sentinel has to stay. Checked in the table, because the replay writes
		// nothing new and a reader cannot tell the two behaviours apart.
		steps, err := GetWorkflowSteps(dbosCtx, workflowID)
		require.NoError(t, err)
		aboveEverything := 1
		for _, step := range steps {
			if step.StepID >= aboveEverything {
				aboveEverything = step.StepID + 1
			}
		}
		rewoundAgain, err := RewindWorkflow[int](dbosCtx, workflowID, WithRewindStartStep(uint(aboveEverything)))
		require.NoError(t, err)
		third, err := rewoundAgain.GetResult()
		require.NoError(t, err)
		assert.Equal(t, 3, third)

		sentinels := rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %sstreams WHERE workflow_uuid = $1 AND key = $2 AND value = $3`,
			workflowID, "out", sysdb.StreamClosedSentinel)
		assert.Equal(t, 1, sentinels, "a close below the cut is not the discarded run's to undo")
	})

	t.Run("RollsBackEventsPublishedPastTheCut", func(t *testing.T) {
		eventRuns.Store(0)
		handle, err := RunWorkflow(dbosCtx, divergentPublisher, "")
		require.NoError(t, err)
		first, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "first", first)
		workflowID := handle.GetWorkflowID()

		stage, err := GetEvent[string](dbosCtx, workflowID, "stage", time.Second)
		require.NoError(t, err)
		require.Equal(t, "two", stage)
		transient, err := GetEvent[string](dbosCtx, workflowID, "transient", time.Second)
		require.NoError(t, err)
		require.Equal(t, "published", transient)

		// Cut between the two SetEvents on "stage". The replay blocks before publishing
		// anything, so whatever peers read now is the rewind's doing alone.
		_, err = RewindWorkflow[string](dbosCtx, workflowID, WithRewindStartStep(1))
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return getStatus(t, workflowID) == WorkflowStatusPending
		}, 10*time.Second, 50*time.Millisecond)
		assert.Equal(t, 0, rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %sworkflow_output WHERE workflow_uuid = $1`, workflowID),
			"the rewind should drop the successful run's recorded output")

		// workflow_events_history is an undo log: "stage" was published on both sides
		// of the cut, so it reverts to the value it held below it.
		stage, err = GetEvent[string](dbosCtx, workflowID, "stage", time.Second)
		require.NoError(t, err)
		assert.Equal(t, "one", stage)
		// "transient" was only ever published past the cut, so there is nothing to
		// revert to and it is unpublished outright: a reader now blocks on it, exactly
		// as it would have before the discarded run ever ran.
		_, err = GetEvent[string](dbosCtx, workflowID, "transient", 500*time.Millisecond)
		require.ErrorContains(t, err, "no event found for key 'transient'")
		published := rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %sworkflow_events WHERE workflow_uuid = $1 AND key = $2`, workflowID, "transient")
		assert.Equal(t, 0, published, "a key only the discarded run published is unpublished")

		// The history is the step log, so it is cut like any other history.
		historyRows := rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %sworkflow_events_history WHERE workflow_uuid = $1`, workflowID)
		assert.Equal(t, 1, historyRows, "only the SetEvent below the cut keeps its history row")

		// The replay republishes "stage" and never touches "transient", which stays gone.
		close(eventGate)
		second, err := RetrieveWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		result, err := second.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "second", result)
		stage, err = GetEvent[string](dbosCtx, workflowID, "stage", time.Second)
		require.NoError(t, err)
		assert.Equal(t, "three", stage)
		_, err = GetEvent[string](dbosCtx, workflowID, "transient", 500*time.Millisecond)
		require.ErrorContains(t, err, "no event found for key 'transient'",
			"the replay never sets 'transient', so it stays unpublished")
	})

	t.Run("DeletesMessagesConsumedPastTheCut", func(t *testing.T) {
		recvRuns.Store(0)
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, recvWorkflow, "", WithWorkflowID(workflowID))
		require.NoError(t, err)
		require.NoError(t, Send(dbosCtx, workflowID, "first", "inbox"))
		got, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "first", got)

		// The recv consumed it, and recorded which step did so.
		consumed := rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1 AND consumed_by_function_id IS NOT NULL`,
			workflowID)
		require.Equal(t, 1, consumed, "the recv should have stamped itself on the row it took")

		// A message that lands after the cut is never taken by the replay either.
		require.NoError(t, Send(dbosCtx, workflowID, "stray", "inbox"))
		require.Equal(t, 1, rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1 AND consumed = false`,
			workflowID))

		// Rewinding past the recv empties the mailbox. Leaving the consumed row would
		// strand the replayed recv on a message it can never see; leaving it unconsumed
		// would deliver it a second time.
		_, err = RewindWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return rawQueryInt(t, dbosCtx,
				`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1`, workflowID) == 0
		}, 10*time.Second, 50*time.Millisecond, "the rewind should empty the mailbox")

		// So the replayed recv waits for a new message rather than taking either of them.
		require.Never(t, func() bool {
			return getStatus(t, workflowID) == WorkflowStatusSuccess
		}, 2*time.Second, 200*time.Millisecond, "the replayed recv must block, not re-consume")

		require.NoError(t, Send(dbosCtx, workflowID, "second", "inbox"))
		close(recvGate)
		replayed, err := RetrieveWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		result, err := replayed.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "second", result, "the replay took the new message, not the deleted one")
		assert.Equal(t, int64(2), recvRuns.Load())
	})

	// runKeepWorkflow runs keepWorkflow to success on message "a", then sends "b", which
	// stays unread. It returns the workflow ID.
	runKeepWorkflow := func(t *testing.T) string {
		t.Helper()
		keepRuns.Store(0)
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, keepWorkflow, "", WithWorkflowID(workflowID))
		require.NoError(t, err)
		require.NoError(t, Send(dbosCtx, workflowID, "a", "inbox"))
		got, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "a", got)
		// Messages sort by the millisecond they were sent, so keep the two apart.
		time.Sleep(5 * time.Millisecond)
		require.NoError(t, Send(dbosCtx, workflowID, "b", "inbox"))
		return workflowID
	}

	notificationCounts := func(t *testing.T, workflowID string) (consumed, unread int) {
		t.Helper()
		consumed = rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1 AND consumed = true`, workflowID)
		unread = rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1 AND consumed = false`, workflowID)
		return consumed, unread
	}

	// forgetRecvStep makes the received message look like one received before migration
	// 121, which recorded no step ID.
	forgetRecvStep := func(t *testing.T, workflowID string) {
		t.Helper()
		rawExec(t, dbosCtx,
			`UPDATE %snotifications SET consumed_by_function_id = NULL WHERE destination_uuid = $1 AND consumed = true`, workflowID)
	}

	// runKeepOnce runs keepOnceWorkflow to success on the message "old", which it then
	// makes look like one received before migration 121. It returns the workflow ID.
	runKeepOnce := func(t *testing.T, opts ...SendOption) string {
		t.Helper()
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, keepOnceWorkflow, "", WithWorkflowID(workflowID))
		require.NoError(t, err)
		require.NoError(t, Send(dbosCtx, workflowID, "old", "inbox", opts...))
		got, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "old", got)
		forgetRecvStep(t, workflowID)
		return workflowID
	}

	// replayResult returns what the rewound workflow's replay returned.
	replayResult := func(t *testing.T, workflowID string) string {
		t.Helper()
		replayed, err := RetrieveWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		result, err := replayed.GetResult()
		require.NoError(t, err)
		return result
	}

	t.Run("KeepMessagesOnAFullRewindRestoresAMessageWithNoRecordedStep", func(t *testing.T) {
		workflowID := runKeepWorkflow(t)
		forgetRecvStep(t, workflowID)

		_, err := RewindWorkflow[string](dbosCtx, workflowID, WithRewindKeepMessages())
		require.NoError(t, err)

		assert.Equal(t, "a,b", replayResult(t, workflowID), "the replay received both messages in the order they were sent")
	})

	t.Run("KeepMessagesOnAPartialRewindLeavesAMessageWithNoRecordedStep", func(t *testing.T) {
		workflowID := runKeepWorkflow(t)
		forgetRecvStep(t, workflowID)

		// The cut is past the recv, so the replay reads "a" from the recorded step.
		_, err := RewindWorkflow[string](dbosCtx, workflowID, WithRewindStartStep(1), WithRewindKeepMessages())
		require.NoError(t, err)

		assert.Equal(t, "a,b", replayResult(t, workflowID), "the message the recorded step received is not delivered again")
	})

	t.Run("PartialRewindLeavesAMessageWithNoRecordedStep", func(t *testing.T) {
		workflowID := runKeepWorkflow(t)
		forgetRecvStep(t, workflowID)

		_, err := RewindWorkflow[string](dbosCtx, workflowID, WithRewindStartStep(1))
		require.NoError(t, err)
		consumed, _ := notificationCounts(t, workflowID)
		assert.Equal(t, 1, consumed, "the step that received it is not known to be dropped")

		require.NoError(t, Send(dbosCtx, workflowID, "c", "inbox"))
		assert.Equal(t, "a,c", replayResult(t, workflowID))
	})

	t.Run("FullRewindDeletesAMessageWithNoRecordedStep", func(t *testing.T) {
		workflowID := runKeepOnce(t)

		_, err := RewindWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		consumed, unread := notificationCounts(t, workflowID)
		assert.Equal(t, 0, consumed)
		assert.Equal(t, 0, unread)

		require.NoError(t, Send(dbosCtx, workflowID, "new", "inbox"))
		require.Equal(t, "new", replayResult(t, workflowID))

		_, err = RewindWorkflow[string](dbosCtx, workflowID, WithRewindKeepMessages())
		require.NoError(t, err)
		assert.Equal(t, "new", replayResult(t, workflowID), "the deleted message does not come back")
	})

	t.Run("FullRewindAcceptsTheIdempotencyKeyOfAMessageWithNoRecordedStep", func(t *testing.T) {
		workflowID := runKeepOnce(t, WithIdempotencyKey("approval"))

		_, err := RewindWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		require.NoError(t, Send(dbosCtx, workflowID, "again", "inbox", WithIdempotencyKey("approval")))

		assert.Equal(t, "again", replayResult(t, workflowID), "the send after the rewind is not dropped as a repeat")
	})

	t.Run("KeepMessagesRedeliversAMessageADiscardedStepReceived", func(t *testing.T) {
		keepOnceRuns.Store(0)
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, keepOnceWorkflow, "", WithWorkflowID(workflowID))
		require.NoError(t, err)
		require.NoError(t, Send(dbosCtx, workflowID, "a", "inbox"))
		got, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "a", got)

		_, err = RewindWorkflow[string](dbosCtx, workflowID, WithRewindKeepMessages())
		require.NoError(t, err)

		replayed, err := RetrieveWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		result, err := replayed.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "a", result, "the replay received the message the dropped recv had taken")
		assert.Equal(t, int64(2), keepOnceRuns.Load())
		consumed, unread := notificationCounts(t, workflowID)
		assert.Equal(t, 1, consumed, "the message is received once, by the replay")
		assert.Equal(t, 0, unread)
	})

	t.Run("KeepMessagesDeliversAnUnreadMessageSentBeforeTheRewind", func(t *testing.T) {
		approvalRuns.Store(0)
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, approvalWorkflow, "", WithWorkflowID(workflowID))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.ErrorContains(t, err, "prepare failed")

		// The workflow is in ERROR and no step has received yet.
		require.NoError(t, Send(dbosCtx, workflowID, "approved", "approval"))
		consumed, unread := notificationCounts(t, workflowID)
		require.Equal(t, 0, consumed)
		require.Equal(t, 1, unread)

		_, err = RewindWorkflow[string](dbosCtx, workflowID, WithRewindKeepMessages())
		require.NoError(t, err)

		replayed, err := RetrieveWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		result, err := replayed.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "approved", result, "the replay received the message that was sent before the rewind")
		consumed, unread = notificationCounts(t, workflowID)
		assert.Equal(t, 1, consumed)
		assert.Equal(t, 0, unread)
	})

	t.Run("KeepMessagesLeavesMessagesTakenBelowTheCutConsumed", func(t *testing.T) {
		workflowID := runKeepWorkflow(t)
		takenAt := rawQueryInt(t, dbosCtx,
			`SELECT consumed_by_function_id FROM %snotifications WHERE destination_uuid = $1 AND consumed = true`, workflowID)

		// The cut is past the recv, so the recorded step stays and its message stays taken.
		_, err := RewindWorkflow[string](dbosCtx, workflowID,
			WithRewindStartStep(uint(takenAt+1)), WithRewindKeepMessages())
		require.NoError(t, err)

		replayed, err := RetrieveWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		result, err := replayed.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "a,b", result, "a message taken below the cut is not delivered a second time")
		assert.Equal(t, int64(2), keepRuns.Load())
	})

	t.Run("KeepMessagesKeepsTheOrderTheyWereSentIn", func(t *testing.T) {
		workflowID := uuid.NewString()
		handle, err := RunWorkflow(dbosCtx, drainWorkflow, "", WithWorkflowID(workflowID))
		require.NoError(t, err)
		// Send order differs from alphabetical order, and each send gets its own millisecond.
		for _, msg := range []string{"c", "a", "b"} {
			require.NoError(t, Send(dbosCtx, workflowID, msg, "inbox"))
			time.Sleep(5 * time.Millisecond)
		}
		got, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "c,a,b", got)

		_, err = RewindWorkflow[string](dbosCtx, workflowID, WithRewindKeepMessages())
		require.NoError(t, err)

		replayed, err := RetrieveWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		result, err := replayed.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "c,a,b", result, "the replay received the messages in the order they were sent")
	})

	t.Run("RewindsOntoADifferentApplicationVersion", func(t *testing.T) {
		publisherRuns.Store(0)
		handle, err := RunWorkflow(dbosCtx, publisher, "")
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		workflowID := handle.GetWorkflowID()

		runningVersion := dbosCtx.(*dbosContext).applicationVersion
		require.NotEmpty(t, runningVersion)

		// Strand the workflow on a version no executor is running. Without a restamp a
		// rewind would re-enqueue it where nothing will ever dequeue it.
		rawExec(t, dbosCtx, `UPDATE %sworkflow_status SET application_version = $1 WHERE workflow_uuid = $2`,
			"some-retired-version", workflowID)

		rewound, err := RewindWorkflow[int](dbosCtx, workflowID, WithRewindApplicationVersion(runningVersion))
		require.NoError(t, err)
		result, err := rewound.GetResult()
		require.NoError(t, err)
		assert.Equal(t, 2, result)

		wfs, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(workflowID))
		require.NoError(t, err)
		require.Len(t, wfs, 1)
		assert.Equal(t, runningVersion, wfs[0].ApplicationVersion)
	})

	t.Run("KeepsItsQueueAndPartitionKey", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, idleWorkflow, "", WithQueue(partitionedQueue), WithQueuePartitionKey("pk"))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		workflowID := handle.GetWorkflowID()

		// No queue given: the replay runs on the workflow's own queue and partition.
		rewound, err := RewindWorkflow[string](dbosCtx, workflowID)
		require.NoError(t, err)
		// Checked before waiting: without its partition key, nothing would ever dequeue it.
		status := getWorkflow(t, workflowID)
		require.Equal(t, partitionedQueue.Name, status.QueueName)
		require.Equal(t, "pk", status.QueuePartitionKey)
		_, err = rewound.GetResult()
		require.NoError(t, err)
	})

	t.Run("ClearsALegacyRowsOutcome", func(t *testing.T) {
		handle, err := RunWorkflow(dbosCtx, idleWorkflow, "")
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		workflowID := handle.GetWorkflowID()

		// Move the outcome to where rows written before the workflow_output split keep it.
		rawExec(t, dbosCtx, `UPDATE %[1]sworkflow_status SET error = 'stale error',
			output = (SELECT output FROM %[1]sworkflow_output WHERE workflow_uuid = $1)
			WHERE workflow_uuid = $1`, workflowID)
		rawExec(t, dbosCtx, `DELETE FROM %sworkflow_output WHERE workflow_uuid = $1`, workflowID)
		require.NotNil(t, getWorkflow(t, workflowID).Output, "reads should fall back to the legacy column")

		// Onto a version no executor runs, so it waits ENQUEUED: the old outcome must not
		// show while it does.
		_, err = RewindWorkflow[string](dbosCtx, workflowID, WithRewindApplicationVersion("no-executor-runs-this"))
		require.NoError(t, err)
		status := getWorkflow(t, workflowID)
		require.Equal(t, WorkflowStatusEnqueued, status.Status)
		assert.Nil(t, status.Output)
		assert.Nil(t, status.Error)
		require.NoError(t, CancelWorkflow(dbosCtx, workflowID))
	})

	t.Run("RefusesActiveWorkflow", func(t *testing.T) {
		requireRefused := func(t *testing.T, workflowID string, status WorkflowStatusType) {
			t.Helper()
			_, err := RewindWorkflow[string](dbosCtx, workflowID)
			require.Error(t, err)
			assert.Contains(t, err.Error(), string(status))
			assert.Contains(t, err.Error(), "terminal state")
		}

		blocked, err := RunWorkflow(dbosCtx, blocker, "", WithQueue(gateQueue))
		require.NoError(t, err)
		<-blockerStarted
		// PENDING: running on some executor, so its history is not ours to delete.
		requireRefused(t, blocked.GetWorkflowID(), WorkflowStatusPending)

		// ENQUEUED: the queue's only slot is held by the blocker, so this one has not
		// started. It has a future, not a past to repair.
		queued, err := RunWorkflow(dbosCtx, idleWorkflow, "", WithQueue(gateQueue))
		require.NoError(t, err)
		require.Equal(t, WorkflowStatusEnqueued, getStatus(t, queued.GetWorkflowID()))
		requireRefused(t, queued.GetWorkflowID(), WorkflowStatusEnqueued)

		cancelBlocked()
		_, err = blocked.GetResult()
		require.NoError(t, err)
		_, err = queued.GetResult()
		require.NoError(t, err)
	})

	t.Run("NonExistentWorkflow", func(t *testing.T) {
		_, err := RewindWorkflow[int](dbosCtx, uuid.NewString())
		require.Error(t, err)
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		assert.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code)
	})
}

func TestRewindWorkflows(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Each step returns how often a step of its name has run, so a result shows which
	// steps a rewind re-ran.
	var runsMu sync.Mutex
	runs := map[string]int{}
	runCount := func(name string) int {
		runsMu.Lock()
		defer runsMu.Unlock()
		return runs[name]
	}
	threeSteps := func(ctx Context, name string) ([]int, error) {
		results := make([]int, 0, 3)
		for _, step := range []string{"a", "b", "c"} {
			n, err := RunAsStep(ctx, func(context.Context) (int, error) {
				runsMu.Lock()
				defer runsMu.Unlock()
				runs[name+"."+step]++
				return runs[name+"."+step], nil
			}, WithStepName(step))
			if err != nil {
				return nil, err
			}
			results = append(results, n)
		}
		return results, nil
	}
	RegisterWorkflow(dbosCtx, threeSteps, WithWorkflowName("batchRewindThreeSteps"))
	// A step, then a recv of one message, which it returns.
	stepThenRecv := func(ctx Context, _ string) (string, error) {
		if _, err := RunAsStep(ctx, func(context.Context) (string, error) { return "step", nil }, WithStepName("first")); err != nil {
			return "", err
		}
		return Recv[string](ctx, "inbox", 5*time.Second)
	}
	RegisterWorkflow(dbosCtx, stepThenRecv, WithWorkflowName("batchRewindStepThenRecv"))
	partitionedQueue, err := registerWFQ(dbosCtx, "batch-rewind-partitioned", WithPartitionQueue())
	require.NoError(t, err)
	plainQueue, err := registerWFQ(dbosCtx, "batch-rewind-plain")
	require.NoError(t, err)
	_, err = registerWFQ(dbosCtx, "batch-rewind-override", WithPartitionQueue())
	require.NoError(t, err)
	require.NoError(t, Launch(dbosCtx))

	rewind := func(workflowIDs []string, startSteps []int) error {
		return dbosCtx.(*dbosContext).RewindWorkflows(sysdb.RewindWorkflowsDBInput{WorkflowIDs: workflowIDs, StartSteps: startSteps})
	}
	run := func(t *testing.T, workflowID, name string, opts ...WorkflowOption) {
		t.Helper()
		handle, err := RunWorkflow(dbosCtx, threeSteps, name, append(opts, WithWorkflowID(workflowID))...)
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
	}
	result := func(t *testing.T, workflowID string) []int {
		t.Helper()
		handle, err := RetrieveWorkflow[[]int](dbosCtx, workflowID)
		require.NoError(t, err)
		res, err := handle.GetResult()
		require.NoError(t, err)
		return res
	}
	getStatus := func(t *testing.T, workflowID string) WorkflowStatus {
		t.Helper()
		wfs, err := ListWorkflows(dbosCtx, WithFilterWorkflowIDs(workflowID))
		require.NoError(t, err)
		require.Len(t, wfs, 1)
		return wfs[0]
	}
	stepCount := func(t *testing.T, workflowID string) int {
		t.Helper()
		steps, err := GetWorkflowSteps(dbosCtx, workflowID)
		require.NoError(t, err)
		return len(steps)
	}

	t.Run("RerunsEachWorkflowFromItsOwnStartStep", func(t *testing.T) {
		partitionedID, plainID := uuid.NewString(), uuid.NewString()
		run(t, partitionedID, "partitioned", WithQueue(partitionedQueue), WithQueuePartitionKey("pk"))
		run(t, plainID, "plain", WithQueue(plainQueue))

		require.NoError(t, rewind([]string{partitionedID, plainID}, []int{1, 2}))

		// Same IDs, and only the steps from each workflow's own Start Step ran again.
		assert.Equal(t, []int{1, 2, 2}, result(t, partitionedID))
		assert.Equal(t, []int{1, 1, 2}, result(t, plainID))
		steps, err := GetWorkflowSteps(dbosCtx, partitionedID)
		require.NoError(t, err)
		stepIDs := make([]int, 0, len(steps))
		for _, step := range steps {
			stepIDs = append(stepIDs, step.StepID)
		}
		assert.Equal(t, []int{0, 1, 2}, stepIDs)

		// With no queue given, each kept its own queue and partition key.
		partitioned := getStatus(t, partitionedID)
		assert.Equal(t, partitionedQueue.Name, partitioned.QueueName)
		assert.Equal(t, "pk", partitioned.QueuePartitionKey)
		plain := getStatus(t, plainID)
		assert.Equal(t, plainQueue.Name, plain.QueueName)
		assert.Empty(t, plain.QueuePartitionKey)
	})

	t.Run("KeepMessagesRestoresEachWorkflowsMailbox", func(t *testing.T) {
		// The recv is step 1. One workflow is cut at the recv, the other past it.
		ids := []string{uuid.NewString(), uuid.NewString()}
		for i, id := range ids {
			handle, err := RunWorkflow(dbosCtx, stepThenRecv, "", WithWorkflowID(id))
			require.NoError(t, err)
			require.NoError(t, Send(dbosCtx, id, fmt.Sprintf("msg-%d", i), "inbox"))
			got, err := handle.GetResult()
			require.NoError(t, err)
			require.Equal(t, fmt.Sprintf("msg-%d", i), got)
		}

		require.NoError(t, dbosCtx.(*dbosContext).RewindWorkflows(sysdb.RewindWorkflowsDBInput{
			WorkflowIDs: ids, StartSteps: []int{1, 2}, KeepMessages: true,
		}))

		for i, id := range ids {
			handle, err := RetrieveWorkflow[string](dbosCtx, id)
			require.NoError(t, err)
			got, err := handle.GetResult()
			require.NoError(t, err)
			assert.Equal(t, fmt.Sprintf("msg-%d", i), got)
		}
		// Cut at the recv: the message was received again. Cut past it: the recorded recv was
		// kept, and its message stayed received.
		for _, id := range ids {
			assert.Equal(t, 1, rawQueryInt(t, dbosCtx,
				`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1 AND consumed = true`, id))
			assert.Equal(t, 0, rawQueryInt(t, dbosCtx,
				`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1 AND consumed = false`, id))
		}
	})

	t.Run("KeepMessagesRestoresAMessageWithNoRecordedStepOnlyAtCutZero", func(t *testing.T) {
		// The recv is step 1. One workflow is rewound in full, the other past the recv.
		ids := []string{uuid.NewString(), uuid.NewString()}
		for i, id := range ids {
			handle, err := RunWorkflow(dbosCtx, stepThenRecv, "", WithWorkflowID(id))
			require.NoError(t, err)
			require.NoError(t, Send(dbosCtx, id, fmt.Sprintf("msg-%d", i), "inbox"))
			_, err = handle.GetResult()
			require.NoError(t, err)
			// A message received before migration 121 has no step ID.
			rawExec(t, dbosCtx,
				`UPDATE %snotifications SET consumed_by_function_id = NULL WHERE destination_uuid = $1`, id)
		}

		require.NoError(t, dbosCtx.(*dbosContext).RewindWorkflows(sysdb.RewindWorkflowsDBInput{
			WorkflowIDs: ids, StartSteps: []int{0, 2}, KeepMessages: true,
		}))

		for i, id := range ids {
			handle, err := RetrieveWorkflow[string](dbosCtx, id)
			require.NoError(t, err)
			got, err := handle.GetResult()
			require.NoError(t, err)
			assert.Equal(t, fmt.Sprintf("msg-%d", i), got)
		}
		// The full rewind's replay received the message again and recorded its step. The
		// other message was left as it was.
		assert.Equal(t, 1, rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1 AND consumed_by_function_id = 1`, ids[0]))
		assert.Equal(t, 1, rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %snotifications WHERE destination_uuid = $1 AND consumed = true AND consumed_by_function_id IS NULL`, ids[1]))
	})

	t.Run("RefusesAnUnfinishedWorkflow", func(t *testing.T) {
		for _, unfinished := range []WorkflowStatusType{WorkflowStatusPending, WorkflowStatusEnqueued, WorkflowStatusDelayed, WorkflowStatusSuspended} {
			t.Run(string(unfinished), func(t *testing.T) {
				finishedID, unfinishedID := uuid.NewString(), uuid.NewString()
				run(t, finishedID, "finished-"+string(unfinished))
				run(t, unfinishedID, "unfinished-"+string(unfinished))
				rawExec(t, dbosCtx, `UPDATE %sworkflow_status SET status = $1 WHERE workflow_uuid = $2`, unfinished, unfinishedID)

				err := rewind([]string{finishedID, unfinishedID}, []int{0, 0})
				require.ErrorContains(t, err, "cannot rewind workflow "+unfinishedID)

				// Nothing changed, not even for the finished workflow.
				assert.Equal(t, WorkflowStatusSuccess, getStatus(t, finishedID).Status)
				assert.Equal(t, 3, stepCount(t, finishedID))
				assert.Equal(t, 1, runCount("finished-"+string(unfinished)+".a"))
				assert.Equal(t, unfinished, getStatus(t, unfinishedID).Status)
				assert.Equal(t, 3, stepCount(t, unfinishedID))
			})
		}
	})

	t.Run("RefusesAMissingWorkflow", func(t *testing.T) {
		finishedID, missingID := uuid.NewString(), uuid.NewString()
		run(t, finishedID, "finished-missing")

		err := rewind([]string{finishedID, missingID}, []int{1, 1})
		var dbosErr *Error
		require.ErrorAs(t, err, &dbosErr)
		assert.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code)
		assert.Equal(t, missingID, dbosErr.WorkflowID)

		assert.Equal(t, WorkflowStatusSuccess, getStatus(t, finishedID).Status)
		assert.Equal(t, 3, stepCount(t, finishedID))
		assert.Equal(t, 1, runCount("finished-missing.b"))
	})

	t.Run("IsOneTransaction", func(t *testing.T) {
		skipIfSqlite(t, "the test injects the status change with a plpgsql trigger")
		skipIfCockroach(t, "the test injects the status change with a plpgsql trigger")
		// The batch goes in ID order, whatever the order given.
		firstID, secondID := "a-"+uuid.NewString(), "z-"+uuid.NewString()
		run(t, firstID, "txn-first")
		run(t, secondID, "txn-second")

		// As if the second workflow were resumed between the batch's read and its
		// rewind: re-enqueueing the first one moves the second out of SUCCESS, inside
		// the batch's own transaction.
		sdb := dbosCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		prefix := sdb.Dialect().SchemaPrefix(sdb.Schema())
		exec := func(query string) {
			_, err := sdb.Pool().Exec(context.Background(), query)
			require.NoError(t, err)
		}
		exec(fmt.Sprintf(`CREATE FUNCTION %[1]sbatch_rewind_race() RETURNS trigger AS $$
			BEGIN
				UPDATE %[1]sworkflow_status SET status = 'ENQUEUED' WHERE workflow_uuid = '%[2]s';
				RETURN NULL;
			END $$ LANGUAGE plpgsql`, prefix, secondID))
		exec(fmt.Sprintf(`CREATE TRIGGER batch_rewind_race AFTER UPDATE ON %[1]sworkflow_status FOR EACH ROW
			WHEN (NEW.workflow_uuid = '%[2]s' AND NEW.status = 'ENQUEUED') EXECUTE FUNCTION %[1]sbatch_rewind_race()`,
			prefix, firstID))
		t.Cleanup(func() {
			exec(fmt.Sprintf(`DROP TRIGGER IF EXISTS batch_rewind_race ON %sworkflow_status`, prefix))
			exec(fmt.Sprintf(`DROP FUNCTION IF EXISTS %sbatch_rewind_race()`, prefix))
		})

		err := rewind([]string{secondID, firstID}, []int{1, 1})
		require.ErrorContains(t, err, "status likely changed from SUCCESS while rewinding")

		// The first workflow's rewind was rolled back with the rest.
		for _, workflowID := range []string{firstID, secondID} {
			assert.Equal(t, WorkflowStatusSuccess, getStatus(t, workflowID).Status)
			assert.Equal(t, 3, stepCount(t, workflowID))
		}
		assert.Equal(t, []int{1, 1, 1}, result(t, firstID))
		assert.Equal(t, 1, runCount("txn-first.b"))
	})

	t.Run("KeepsOrOverridesVersionAndQueue", func(t *testing.T) {
		elsewhereID, hereID := uuid.NewString(), uuid.NewString()
		run(t, elsewhereID, "elsewhere")
		run(t, hereID, "here")
		runningVersion := getStatus(t, hereID).ApplicationVersion
		// Stamp one workflow with a version nothing runs, so it stays ENQUEUED.
		rawExec(t, dbosCtx, `UPDATE %sworkflow_status SET application_version = $1 WHERE workflow_uuid = $2`,
			"not-this-deployment", elsewhereID)

		// Given no version, each keeps its own: only the other one runs again.
		require.NoError(t, rewind([]string{elsewhereID, hereID}, []int{2, 2}))
		assert.Equal(t, []int{1, 1, 2}, result(t, hereID))
		elsewhere := getStatus(t, elsewhereID)
		assert.Equal(t, "not-this-deployment", elsewhere.ApplicationVersion)
		assert.Equal(t, WorkflowStatusEnqueued, elsewhere.Status)
		require.NoError(t, CancelWorkflow(dbosCtx, elsewhereID))

		// A version and queue given apply to every workflow in the batch.
		require.NoError(t, dbosCtx.(*dbosContext).RewindWorkflows(sysdb.RewindWorkflowsDBInput{
			WorkflowIDs:        []string{elsewhereID, hereID},
			StartSteps:         []int{2, 2},
			ApplicationVersion: runningVersion,
			QueueName:          "batch-rewind-override",
			QueuePartitionKey:  "repair",
		}))
		assert.Equal(t, []int{1, 1, 2}, result(t, elsewhereID))
		assert.Equal(t, []int{1, 1, 3}, result(t, hereID))
		for _, workflowID := range []string{elsewhereID, hereID} {
			status := getStatus(t, workflowID)
			assert.Equal(t, runningVersion, status.ApplicationVersion)
			assert.Equal(t, "batch-rewind-override", status.QueueName)
			assert.Equal(t, "repair", status.QueuePartitionKey)
		}
	})

	t.Run("RewindsALegacyRow", func(t *testing.T) {
		workflowID := uuid.NewString()
		run(t, workflowID, "legacy")
		// A legacy row records its outcome in workflow_status, and no queue as ''.
		rawExec(t, dbosCtx, `UPDATE %sworkflow_status SET output = 'stale', error = 'stale', queue_name = '' WHERE workflow_uuid = $1`, workflowID)

		require.NoError(t, rewind([]string{workflowID}, []int{0}))
		require.Equal(t, models.InternalQueueName, getStatus(t, workflowID).QueueName)
		assert.Equal(t, []int{2, 2, 2}, result(t, workflowID))
		assert.Equal(t, 0, rawQueryInt(t, dbosCtx,
			`SELECT COUNT(*) FROM %sworkflow_status WHERE workflow_uuid = $1 AND (output IS NOT NULL OR error IS NOT NULL)`, workflowID))
	})

	t.Run("ValidatesAndDedupesItsInputs", func(t *testing.T) {
		workflowID := uuid.NewString()
		run(t, workflowID, "inputs")

		// An empty batch changes nothing.
		require.NoError(t, rewind(nil, nil))

		// A negative start step, or lists of different lengths, refuse the batch
		// before anything changes.
		require.ErrorContains(t, rewind([]string{workflowID}, []int{-1}), "must be >= 0")
		require.ErrorContains(t, rewind([]string{workflowID}, []int{0, 1}), "same length")
		assert.Equal(t, WorkflowStatusSuccess, getStatus(t, workflowID).Status)
		assert.Equal(t, 1, runCount("inputs.a"))

		// A workflow listed twice is rewound once, from its first listing's step.
		require.NoError(t, rewind([]string{workflowID, workflowID}, []int{1, 2}))
		assert.Equal(t, []int{1, 2, 2}, result(t, workflowID))
	})
}

// notificationRow is a row of the notifications table, as listNotifications reads it.
type notificationRow struct {
	Topic   *string
	Message string
}

// listNotifications returns every notification sent to workflowID, in arrival order.
func listNotifications(t *testing.T, ctx Context, workflowID string) []notificationRow {
	t.Helper()
	sysDB := ctx.(*dbosContext).systemDB
	query := sysDB.RenderSQL(`SELECT topic, message FROM %snotifications WHERE destination_uuid = $1 ORDER BY created_at_epoch_ms`,
		sysDB.Dialect().SchemaPrefix(sysDB.Schema()))
	rows, err := sysDB.Pool().Query(context.Background(), query, workflowID)
	require.NoError(t, err)
	defer rows.Close()
	var out []notificationRow
	for rows.Next() {
		var row notificationRow
		require.NoError(t, rows.Scan(&row.Topic, &row.Message))
		out = append(out, row)
	}
	require.NoError(t, rows.Err())
	return out
}
