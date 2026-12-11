package internals

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	_ "github.com/dbos-inc/dbos-transact-golang/dbos/driver/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The commercial module reaches the runtime through RuntimeOf, from outside package dbos.
func TestTheRootContextIsARuntime(t *testing.T) {
	ctx, err := dbos.NewContext(context.Background(), dbos.Config{
		AppName:     "test-app",
		DatabaseURL: "sqlite:" + filepath.Join(t.TempDir(), "dbos.db"),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbos.Shutdown(ctx, 5*time.Second) })

	rt, err := RuntimeOf(ctx)
	require.NoError(t, err)

	consume := func(ctx dbos.Context, msg string) (string, error) { return msg, nil }
	dbos.RegisterWorkflow(ctx, consume, dbos.WithWorkflowName("consume"))
	name, err := rt.ResolveWorkflowName(consume)
	require.NoError(t, err)
	assert.Equal(t, "consume", name)

	serialization, err := rt.ResolveWorkflowSerialization(consume)
	require.NoError(t, err)
	encoded, err := rt.EncodeWorkflowInput("message", serialization)
	require.NoError(t, err)
	decoded, err := rt.DecodeStoredValue(*encoded, serialization)
	require.NoError(t, err)
	assert.Equal(t, "message", decoded)

	queue, err := rt.RegisterInternalQueue("_test_queue", dbos.WithPartitionConcurrency(1))
	require.NoError(t, err)
	assert.True(t, queue.GetPartitionQueue())

	// The Kafka registrations, handed to the integration factory at launch.
	require.NoError(t, rt.RegisterKafkaConsumer("consumer"))
	require.NoError(t, rt.ConfigureKafka("config"))

	// The batch enqueue the commercial module inserts its rows with.
	var _ func(context.Context, EnqueueWorkflowsInput) ([]string, error) = rt.SystemDB().EnqueueWorkflows

	// What the executor's answers to a client read and write as stored.
	var _ func(context.Context, GetWorkflowStepsInput) ([]StepRow, error) = rt.SystemDB().GetWorkflowSteps
	var _ func(context.Context, WorkflowSendInput) error = rt.SystemDB().Send
	var _ []WorkflowSendRow = WorkflowSendInput{}.Messages
	assert.NoError(t, rt.CheckSerialization(serialization))
	var _ func(string, string, EnqueueSerializedInput, ...dbos.EnqueueOption) (string, error) = rt.EnqueueSerialized

	// A listing as stored: the input a client sent comes back undecoded.
	id, err := rt.EnqueueSerialized("stored-queue", "consume", EnqueueSerializedInput{Input: encoded, Serialization: serialization})
	require.NoError(t, err)
	stored, err := dbos.ListWorkflows(ctx, dbos.WithFilterWorkflowIDs(id), dbos.WithFilterLoadInput(true), WithSkipSerialization())
	require.NoError(t, err)
	require.Len(t, stored, 1)
	assert.Equal(t, encoded, stored[0].Input)
	listed, err := dbos.ListWorkflows(ctx, dbos.WithFilterWorkflowIDs(id), dbos.WithFilterLoadInput(true))
	require.NoError(t, err)
	require.Len(t, listed, 1)
	assert.NotEqual(t, encoded, listed[0].Input)
}
