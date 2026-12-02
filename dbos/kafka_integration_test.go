package dbos

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func internalQueueNames(ctx Context) []string {
	var names []string
	for _, q := range ctx.(*dbosContext).queueRunner.internalQueueList() {
		names = append(names, q.Name)
	}
	return names
}

func TestInternalQueues(t *testing.T) {
	t.Run("RegisteringANameTwiceReturnsTheFirstQueue", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		c := ctx.(*dbosContext)
		first, err := c.RegisterInternalQueue("_test_ordered_queue",
			WithPartitionConcurrency(1), WithQueueBasePollingInterval(20*time.Millisecond))
		require.NoError(t, err)
		again, err := c.RegisterInternalQueue("_test_ordered_queue", WithQueueBasePollingInterval(time.Second))
		require.NoError(t, err)
		for _, q := range []Queue{first, again} {
			assert.Equal(t, "_test_ordered_queue", q.GetName())
			assert.Equal(t, 20*time.Millisecond, q.GetPollingInterval())
			require.NotNil(t, q.GetPartitionConcurrency())
			assert.Equal(t, 1, *q.GetPartitionConcurrency())
			assert.True(t, q.GetPartitionQueue())
		}
		assert.Equal(t, []string{models.InternalQueueName, "_test_ordered_queue"}, internalQueueNames(ctx))
		// _dbos_internal_queue is on the list already.
		internal, err := c.RegisterInternalQueue(models.InternalQueueName, WithWorkerConcurrency(1))
		require.NoError(t, err)
		assert.Nil(t, internal.GetWorkerConcurrency())
		assert.Len(t, internalQueueNames(ctx), 2)
	})

	t.Run("InvalidQueuesAreRefused", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		c := ctx.(*dbosContext)
		_, err := c.RegisterInternalQueue("")
		require.Error(t, err)
		_, err = c.RegisterInternalQueue("_test_bad", WithPartitionConcurrency(0))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "partition concurrency must be at least 1")
		_, err = c.RegisterInternalQueue("_test_bad", WithQueueBasePollingInterval(0))
		require.Error(t, err)
		_, err = c.RegisterInternalQueue("_test_bad", WithPartitionQueue(), WithPartitionConcurrency(1))
		require.Error(t, err)
		assert.Equal(t, []string{models.InternalQueueName}, internalQueueNames(ctx))
	})

	t.Run("NotStoredNorChangeableAndItsNameIsReserved", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		c := ctx.(*dbosContext)
		q, err := c.RegisterInternalQueue("_test_local_queue")
		require.NoError(t, err)
		require.NoError(t, Launch(ctx))
		_, err = RetrieveQueue(ctx, "_test_local_queue")
		require.ErrorIs(t, err, &models.Error{Code: models.ErrorCodeQueueNotFound})
		require.Error(t, q.SetPollingInterval(ctx, time.Second))
		for _, name := range []string{"_test_local_queue", models.InternalQueueName} {
			_, err = RegisterQueue(ctx, name)
			require.Error(t, err, name)
			assert.Contains(t, err.Error(), "reserved for a DBOS internal queue")
		}
	})

	t.Run("DequeuedWhateverListenQueuesSays", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		c := ctx.(*dbosContext)
		if c.systemDB.Sharded() {
			t.Skip("the batch enqueue refuses a sharded system database")
		}

		var mu sync.Mutex
		running := map[string]int{}
		overlapped := map[string]bool{}
		order := map[string][]string{}
		consume := func(ctx Context, msg string) (string, error) {
			key := msg[:2]
			mu.Lock()
			running[key]++
			if running[key] > 1 {
				overlapped[key] = true
			}
			order[key] = append(order[key], msg)
			mu.Unlock()
			time.Sleep(30 * time.Millisecond)
			mu.Lock()
			running[key]--
			mu.Unlock()
			return "done-" + msg, nil
		}
		RegisterWorkflow(ctx, consume, WithWorkflowName("consume"))
		ListenQueues(ctx, "some-other-queue")

		// One queue registered before launch, as the Kafka integration does, one after.
		_, err := c.RegisterInternalQueue("_test_ordered_queue",
			WithPartitionConcurrency(1), WithQueueBasePollingInterval(10*time.Millisecond))
		require.NoError(t, err)
		require.NoError(t, Launch(ctx))
		_, err = c.RegisterInternalQueue("_test_unordered_queue", WithQueueBasePollingInterval(10*time.Millisecond))
		require.NoError(t, err)

		// Build the rows as the commercial module does, through the runtime.
		name, err := c.ResolveWorkflowName(consume)
		require.NoError(t, err)
		assert.Equal(t, "consume", name)
		row := func(id, queue, partitionKey, msg string) WorkflowStatus {
			input, serialization, err := c.EncodeWorkflowInput(msg, false)
			require.NoError(t, err)
			return WorkflowStatus{
				ID:                 id,
				Status:             WorkflowStatusEnqueued,
				Name:               name,
				QueueName:          queue,
				QueuePartitionKey:  partitionKey,
				Input:              input,
				Serialization:      serialization,
				ExecutorID:         ctx.GetExecutorID(),
				ApplicationVersion: ctx.GetApplicationVersion(),
				ApplicationID:      ctx.GetApplicationID(),
			}
		}
		var rows []WorkflowStatus
		var ids []string
		expected := map[string][]string{}
		for _, key := range []string{"k1", "k2"} {
			for i := range 5 {
				msg := fmt.Sprintf("%s-%d", key, i)
				// IDs sort against the batch order, which per-key order follows.
				id := fmt.Sprintf("ordered-%d-%s", 9-i, key)
				rows = append(rows, row(id, "_test_ordered_queue", key, msg))
				ids = append(ids, id)
				expected[key] = append(expected[key], msg)
			}
		}
		for i := range 3 {
			id := fmt.Sprintf("unordered-%d", i)
			rows = append(rows, row(id, "_test_unordered_queue", "", fmt.Sprintf("u%d", i)))
			ids = append(ids, id)
		}
		inserted, err := c.systemDB.EnqueueWorkflows(c, sysdb.EnqueueWorkflowsDBInput{Workflows: rows})
		require.NoError(t, err)
		assert.Len(t, inserted, len(rows))

		for _, id := range ids {
			handle, err := RetrieveWorkflow[string](ctx, id)
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				status, err := handle.GetStatus()
				return err == nil && status.Status == WorkflowStatusSuccess
			}, 20*time.Second, 20*time.Millisecond, id)
			result, err := handle.GetResult()
			require.NoError(t, err, id)
			assert.Contains(t, result, "done-")
		}
		mu.Lock()
		defer mu.Unlock()
		for _, key := range []string{"k1", "k2"} {
			assert.Equal(t, expected[key], order[key], "a key's workflows run in enqueue order")
			assert.False(t, overlapped[key], "a key's workflows run one at a time")
		}
	})
}

// The runtime methods the Kafka integration builds its rows with.
func TestKafkaRuntimeAccessors(t *testing.T) {
	ctx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(ctx, 5*time.Second) })
	c := ctx.(*dbosContext)

	named := func(ctx Context, msg string) (string, error) { return msg, nil }
	unnamed := func(ctx Context, msg string) (string, error) { return msg, nil }
	unregistered := func(ctx Context, msg string) (string, error) { return msg, nil }
	instance := &upgradeInstance{name: "inst"}
	RegisterWorkflow(ctx, named, WithWorkflowName("named"))
	RegisterWorkflow(ctx, unnamed)
	RegisterWorkflow(ctx, instance.Run, WithInstance(instance))

	t.Run("ResolveWorkflowName", func(t *testing.T) {
		name, err := c.ResolveWorkflowName(named)
		require.NoError(t, err)
		assert.Equal(t, "named", name)
		name, err = c.ResolveWorkflowName(unnamed)
		require.NoError(t, err)
		assert.Contains(t, name, "TestKafkaRuntimeAccessors")

		for _, fn := range []any{unregistered, instance.Run, nil, "not a function"} {
			_, err := c.ResolveWorkflowName(fn)
			require.Error(t, err, "%T", fn)
			assert.ErrorIs(t, err, &models.Error{Code: models.ErrorCodeInvalidOption})
			assert.NotContains(t, err.Error(), "scheduled workflows")
		}
		// The scheduler's resolution keeps its hint.
		_, err = c.resolveWorkflowName(unregistered)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "scheduled workflows")
	})

	t.Run("EncodeWorkflowInput", func(t *testing.T) {
		input := map[string]any{"key": "k", "value": []byte{0, 1, 2}}
		encoded, serialization, err := c.EncodeWorkflowInput(input, false)
		require.NoError(t, err)
		assert.Equal(t, "DBOS_JSON", serialization)
		decoded, err := c.DecodeStoredValue(*encoded, serialization)
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"key": "k", "value": "AAEC"}, decoded)

		encoded, serialization, err = c.EncodeWorkflowInput(input, true)
		require.NoError(t, err)
		assert.Equal(t, PortableSerializerName, serialization)
		_, err = c.DecodeStoredValue(*encoded, serialization)
		require.NoError(t, err)

		_, _, err = c.EncodeWorkflowInput(func() {}, false)
		require.Error(t, err)
	})

	t.Run("EncodeWorkflowInputUsesTheConfiguredSerializer", func(t *testing.T) {
		gobCtx, err := NewContext(context.Background(), Config{AppName: "test-app", DatabaseURL: sqliteURL(t), Serializer: NewGobSerializer()})
		require.NoError(t, err)
		t.Cleanup(func() { Shutdown(gobCtx, 5*time.Second) })
		encoded, serialization, err := gobCtx.(*dbosContext).EncodeWorkflowInput("message", false)
		require.NoError(t, err)
		assert.Equal(t, NewGobSerializer().Name(), serialization)
		decoded, err := gobCtx.(*dbosContext).DecodeStoredValue(*encoded, serialization)
		require.NoError(t, err)
		assert.Equal(t, "message", decoded)
	})
}
