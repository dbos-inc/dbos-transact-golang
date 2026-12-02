package dbos

import (
	"context"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
