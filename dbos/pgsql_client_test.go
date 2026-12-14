package dbos

// PostgreSQL stored function tests for direct SQL client calls.
// Ports python/tests/test_pgsql_client.py (commit e2d420b).

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// callEnqueueWorkflow calls the enqueue_workflow plpgsql stored function directly.
// Uses positional parameters (not named) for CockroachDB compatibility.
// Signature: enqueue_workflow(workflow_name, queue_name, positional_args, named_args,
//
//	class_name, config_name, workflow_id, app_version, timeout_ms,
//	deadline_epoch_ms, deduplication_id, priority, queue_partition_key,
//	authenticated_user, authenticated_roles, delay_until_epoch_ms,
//	application_name, object_name, object_id)
//
// authenticated_roles is a JSON-encoded array of strings.
func callEnqueueWorkflow(ctx context.Context, pool interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, schema string, params map[string]any) (string, error) {
	sanitized := pgx.Identifier{schema}.Sanitize()
	query := fmt.Sprintf(`SELECT %s.enqueue_workflow($1, $2, $3::json[], $4::json, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)`, sanitized)

	get := func(key string) any { return params[key] }

	var wfID string
	err := pool.QueryRow(ctx, query,
		get("workflow_name"),        // $1
		get("queue_name"),           // $2
		get("positional_args"),      // $3
		get("named_args"),           // $4
		get("class_name"),           // $5
		get("config_name"),          // $6
		get("workflow_id"),          // $7
		get("app_version"),          // $8
		get("timeout_ms"),           // $9
		get("deadline_epoch_ms"),    // $10
		get("deduplication_id"),     // $11
		get("priority"),             // $12
		get("queue_partition_key"),  // $13
		get("authenticated_user"),   // $14
		get("authenticated_roles"),  // $15
		get("delay_until_epoch_ms"), // $16
		get("application_name"),     // $17
		get("object_name"),          // $18
		get("object_id"),            // $19
	).Scan(&wfID)
	return wfID, err
}

// callSendMessage calls the send_message plpgsql stored function directly.
// Uses positional parameters (not named) for CockroachDB compatibility.
// Signature: send_message(destination_id, message, topic, message_id)
func callSendMessage(ctx context.Context, pool *pgxpool.Pool, schema string, destinationID string, message any, topic *string, messageID *string) error {
	sanitized := pgx.Identifier{schema}.Sanitize()
	query := fmt.Sprintf(`SELECT %s.send_message($1, $2::json, $3, $4)`, sanitized)

	msgJSON, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}

	_, err = pool.Exec(ctx, query, destinationID, string(msgJSON), topic, messageID)
	return err
}

// jsonArray encodes values as a []string of JSON-encoded elements, suitable for casting to json[] in Postgres.
func jsonArray(values ...any) ([]string, error) {
	out := make([]string, len(values))
	for i, v := range values {
		b, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		out[i] = string(b)
	}
	return out, nil
}

func TestPgsqlClient(t *testing.T) {
	skipIfSqlite(t, "exercises pg/CRDB plpgsql stored functions; sqlite has none")
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	pool := PgxPool(serverCtx.(*dbosContext).systemDB.Pool())
	schema := serverCtx.(*dbosContext).systemDB.(*sysdb.SysDB).Schema()

	queue, err := RegisterQueue(serverCtx, "pgsql-test-queue")
	require.NoError(t, err)

	// A simple workflow that joins its positional args into a string.
	type enqueueArgs struct {
		Num    int
		Str    string
		Person struct {
			First string
			Last  string
			Age   int
		}
	}
	enqueueWorkflow := func(ctx Context, args enqueueArgs) (string, error) {
		personJSON, err := json.Marshal(args.Person)
		if err != nil {
			return "", fmt.Errorf("failed to marshal person: %w", err)
		}
		return fmt.Sprintf("%d-%s-%s", args.Num, args.Str, string(personJSON)), nil
	}
	RegisterWorkflow(serverCtx, enqueueWorkflow, WithWorkflowName("pgsql_enqueue_test"))

	// A workflow that blocks until cancelled.
	blockedWorkflow := func(ctx Context, _ string) (string, error) {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(30 * time.Second):
			return "should-never-complete", nil
		}
	}
	RegisterWorkflow(serverCtx, blockedWorkflow, WithWorkflowName("pgsql_blocked_workflow"))

	// A workflow that just returns its input string.
	retrieveWorkflow := func(ctx Context, input string) (string, error) {
		return input, nil
	}
	RegisterWorkflow(serverCtx, retrieveWorkflow, WithWorkflowName("pgsql_retrieve_test"))

	// A workflow that waits for a message on a topic and returns it.
	recvWorkflow := func(ctx Context, topic string) (string, error) {
		return Recv[string](ctx, topic, 30*time.Second)
	}
	RegisterWorkflow(serverCtx, recvWorkflow, WithWorkflowName("pgsql_recv_test"))

	// A durable object's method, which returns "<object ID>:<input>".
	RegisterDurableObject[testInbox](serverCtx, "SqlEnqueued", nil)
	RegisterObjectWorkflow(serverCtx, (*testInbox).Receive, WithWorkflowName("SqlEnqueued.run"))

	err = Launch(serverCtx)
	require.NoError(t, err)

	t.Run("EnqueueAndGetResult", func(t *testing.T) {
		input := enqueueArgs{Num: 42, Str: "test"}
		input.Person.First = "John"
		input.Person.Last = "Doe"
		input.Person.Age = 30

		args, err := jsonArray(input, "extra-ignored-arg")
		require.NoError(t, err)

		wfID, err := callEnqueueWorkflow(context.Background(), pool, schema, map[string]any{
			"workflow_name":       "pgsql_enqueue_test",
			"queue_name":          queue.GetName(),
			"positional_args":     args,
			"named_args":          `{"ignored_key": "ignored_value"}`,
			"workflow_id":         nil,
			"app_version":         serverCtx.GetApplicationVersion(),
			"timeout_ms":          nil,
			"deadline_epoch_ms":   nil,
			"deduplication_id":    nil,
			"priority":            nil,
			"queue_partition_key": nil,
		})
		require.NoError(t, err)
		require.NotEmpty(t, wfID)

		handle, err := RetrieveWorkflow[string](serverCtx, wfID)
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, `42-test-{"First":"John","Last":"Doe","Age":30}`, result)

		assert.Nil(t, rawQueryString(t, serverCtx, `SELECT inputs FROM %sworkflow_status WHERE workflow_uuid = $1`, wfID))
		assert.NotNil(t, rawQueryString(t, serverCtx, `SELECT inputs FROM %sworkflow_input WHERE workflow_uuid = $1`, wfID))
	})

	t.Run("EnqueueWithTimeout", func(t *testing.T) {
		wfID, err := callEnqueueWorkflow(context.Background(), pool, schema, map[string]any{
			"workflow_name":       "pgsql_blocked_workflow",
			"queue_name":          queue.GetName(),
			"positional_args":     []string{`""`},
			"named_args":          `{}`,
			"workflow_id":         nil,
			"app_version":         serverCtx.GetApplicationVersion(),
			"timeout_ms":          int64(500),
			"deadline_epoch_ms":   nil,
			"deduplication_id":    nil,
			"priority":            nil,
			"queue_partition_key": nil,
		})
		require.NoError(t, err)

		handle, err := RetrieveWorkflow[string](serverCtx, wfID)
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.Error(t, err, "expected timeout/cancellation error")
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected Error, got %T: %v", err, err)
		assert.Equal(t, ErrorCodeAwaitedWorkflowCancelled, dbosErr.Code)
	})

	t.Run("EnqueueIdempotent", func(t *testing.T) {
		wfID := fmt.Sprintf("pgsql-idempotent-%d", time.Now().UnixNano())
		params := map[string]any{
			"workflow_name":       "pgsql_retrieve_test",
			"queue_name":          queue.GetName(),
			"positional_args":     []string{`"idempotent-input"`},
			"named_args":          `{}`,
			"workflow_id":         wfID,
			"app_version":         serverCtx.GetApplicationVersion(),
			"timeout_ms":          nil,
			"deadline_epoch_ms":   nil,
			"deduplication_id":    nil,
			"priority":            nil,
			"queue_partition_key": nil,
		}

		id1, err := callEnqueueWorkflow(context.Background(), pool, schema, params)
		require.NoError(t, err)
		id2, err := callEnqueueWorkflow(context.Background(), pool, schema, params)
		require.NoError(t, err)
		assert.Equal(t, id1, id2)

		handle, err := RetrieveWorkflow[string](serverCtx, wfID)
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "idempotent-input", result)
	})

	t.Run("EnqueueWithDeduplication", func(t *testing.T) {
		wfID1 := fmt.Sprintf("pgsql-dedup-wf1-%d", time.Now().UnixNano())
		wfID2 := fmt.Sprintf("pgsql-dedup-wf2-%d", time.Now().UnixNano())
		dedupID := fmt.Sprintf("pgsql-dedup-%d", time.Now().UnixNano())

		// Use the blocking workflow so wfID1 cannot complete (completion clears
		// deduplication_id, which would let the wfID2 enqueue below succeed).
		// First enqueue succeeds.
		_, err := callEnqueueWorkflow(context.Background(), pool, schema, map[string]any{
			"workflow_name":       "pgsql_blocked_workflow",
			"queue_name":          queue.GetName(),
			"positional_args":     []string{`""`},
			"named_args":          `{}`,
			"workflow_id":         wfID1,
			"app_version":         serverCtx.GetApplicationVersion(),
			"timeout_ms":          nil,
			"deadline_epoch_ms":   nil,
			"deduplication_id":    dedupID,
			"priority":            nil,
			"queue_partition_key": nil,
		})
		require.NoError(t, err)

		// Same wfID again is idempotent.
		_, err = callEnqueueWorkflow(context.Background(), pool, schema, map[string]any{
			"workflow_name":       "pgsql_blocked_workflow",
			"queue_name":          queue.GetName(),
			"positional_args":     []string{`""`},
			"named_args":          `{}`,
			"workflow_id":         wfID1,
			"app_version":         serverCtx.GetApplicationVersion(),
			"timeout_ms":          nil,
			"deadline_epoch_ms":   nil,
			"deduplication_id":    dedupID,
			"priority":            nil,
			"queue_partition_key": nil,
		})
		require.NoError(t, err)

		// Different wfID with same dedup key must fail.
		_, err = callEnqueueWorkflow(context.Background(), pool, schema, map[string]any{
			"workflow_name":       "pgsql_blocked_workflow",
			"queue_name":          queue.GetName(),
			"positional_args":     []string{`""`},
			"named_args":          `{}`,
			"workflow_id":         wfID2,
			"app_version":         serverCtx.GetApplicationVersion(),
			"timeout_ms":          nil,
			"deadline_epoch_ms":   nil,
			"deduplication_id":    dedupID,
			"priority":            nil,
			"queue_partition_key": nil,
		})
		require.Error(t, err)
		pgErr := &pgconn.PgError{}
		require.ErrorAs(t, err, &pgErr, "expected pgconn.PgError, got %T: %v", err, err)
		assert.Equal(t, pgerrcode.UniqueViolation, pgErr.Code)
		assert.Equal(t, "DBOS queue duplicated", pgErr.Message)
		assert.Contains(t, pgErr.Detail, fmt.Sprintf("Workflow %s with queue %s and deduplication ID %s already exists", wfID2, queue.GetName(), dedupID))

		// Release the dedup slot and wait for wfID1 to finish.
		require.NoError(t, CancelWorkflow(serverCtx, wfID1))
		handle, err := RetrieveWorkflow[string](serverCtx, wfID1)
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.Error(t, err, "expected cancellation error")
	})

	t.Run("EnqueueWithPriority", func(t *testing.T) {
		wfID := fmt.Sprintf("pgsql-priority-%d", time.Now().UnixNano())

		_, err := callEnqueueWorkflow(context.Background(), pool, schema, map[string]any{
			"workflow_name":       "pgsql_retrieve_test",
			"queue_name":          queue.GetName(),
			"positional_args":     []string{`"priority-input"`},
			"named_args":          `{}`,
			"workflow_id":         wfID,
			"app_version":         serverCtx.GetApplicationVersion(),
			"timeout_ms":          nil,
			"deadline_epoch_ms":   nil,
			"deduplication_id":    nil,
			"priority":            int32(5),
			"queue_partition_key": nil,
		})
		require.NoError(t, err)

		// Verify priority is set correctly in the DB.
		sanitized := pgx.Identifier{schema}.Sanitize()
		var priority int
		err = pool.QueryRow(context.Background(),
			fmt.Sprintf(`SELECT priority FROM %s.workflow_status WHERE workflow_uuid = $1`, sanitized),
			wfID,
		).Scan(&priority)
		require.NoError(t, err)
		assert.Equal(t, 5, priority)

		handle, err := RetrieveWorkflow[string](serverCtx, wfID)
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "priority-input", result)
	})

	t.Run("EnqueueWithAuthMetadata", func(t *testing.T) {
		wfID := fmt.Sprintf("pgsql-auth-%d", time.Now().UnixNano())
		roles := []string{"admin", "reader"}
		rolesJSON, err := json.Marshal(roles)
		require.NoError(t, err)

		_, err = callEnqueueWorkflow(context.Background(), pool, schema, map[string]any{
			"workflow_name":       "pgsql_retrieve_test",
			"queue_name":          queue.GetName(),
			"positional_args":     []string{`"auth-input"`},
			"named_args":          `{}`,
			"workflow_id":         wfID,
			"app_version":         serverCtx.GetApplicationVersion(),
			"authenticated_user":  "alice",
			"authenticated_roles": string(rolesJSON),
		})
		require.NoError(t, err)

		handle, err := RetrieveWorkflow[string](serverCtx, wfID)
		require.NoError(t, err)

		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, "alice", status.AuthenticatedUser)
		assert.Equal(t, roles, status.AuthenticatedRoles)

		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "auth-input", result)
	})

	t.Run("EnqueueWithDelay", func(t *testing.T) {
		wfID := fmt.Sprintf("pgsql-delay-%d", time.Now().UnixNano())
		// Far enough in the future that the workflow is not promoted during the test.
		delayUntil := time.Now().Add(60 * time.Second).UnixMilli()

		_, err := callEnqueueWorkflow(context.Background(), pool, schema, map[string]any{
			"workflow_name":        "pgsql_retrieve_test",
			"queue_name":           queue.GetName(),
			"positional_args":      []string{`"delay-input"`},
			"named_args":           `{}`,
			"workflow_id":          wfID,
			"app_version":          serverCtx.GetApplicationVersion(),
			"delay_until_epoch_ms": delayUntil,
		})
		require.NoError(t, err)

		handle, err := RetrieveWorkflow[string](serverCtx, wfID)
		require.NoError(t, err)

		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusDelayed, status.Status)
		assert.Equal(t, delayUntil, status.DelayUntil.UnixMilli())

		require.NoError(t, CancelWorkflow(serverCtx, wfID))
	})

	t.Run("EnqueueNegativeDelayRejected", func(t *testing.T) {
		_, err := callEnqueueWorkflow(context.Background(), pool, schema, map[string]any{
			"workflow_name":        "pgsql_retrieve_test",
			"queue_name":           queue.GetName(),
			"positional_args":      []string{`"negative-delay-input"`},
			"named_args":           `{}`,
			"workflow_id":          fmt.Sprintf("pgsql-negative-delay-%d", time.Now().UnixNano()),
			"app_version":          serverCtx.GetApplicationVersion(),
			"delay_until_epoch_ms": int64(-1),
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "delay_until_epoch_ms must be >= 0")
	})

	t.Run("EnqueueOntoAnObject", func(t *testing.T) {
		// Nothing serves this queue: the row stays ENQUEUED.
		wfID, err := callEnqueueWorkflow(context.Background(), pool, schema, map[string]any{
			"workflow_name":   "SqlEnqueued.run",
			"queue_name":      "unserved_queue",
			"positional_args": []string{`"v"`},
			"object_name":     "SqlEnqueued",
			"object_id":       "s1",
		})
		require.NoError(t, err)
		handle, err := RetrieveWorkflow[string](serverCtx, wfID)
		require.NoError(t, err)
		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusEnqueued, status.Status)
		assert.Equal(t, "SqlEnqueued", status.ObjectName)
		assert.Equal(t, "s1", status.ObjectID)
		require.NoError(t, CancelWorkflow(serverCtx, wfID))

		for _, refused := range []struct {
			params map[string]any
			msg    string
		}{
			{map[string]any{"object_name": "SqlEnqueued"}, "object_name and object_id must be given together"},
			{map[string]any{"object_id": "s1"}, "object_name and object_id must be given together"},
			{map[string]any{"object_name": "SqlEnqueued", "object_id": ""}, "object_name and object_id cannot be empty strings"},
			{map[string]any{"object_name": "SqlEnqueued", "object_id": "s1", "class_name": "C"}, "cannot be combined with class_name or config_name"},
			{map[string]any{"object_name": "SqlEnqueued", "object_id": "s1", "config_name": "c"}, "cannot be combined with class_name or config_name"},
		} {
			refused.params["workflow_name"] = "SqlEnqueued.run"
			refused.params["queue_name"] = "unserved_queue"
			_, err := callEnqueueWorkflow(context.Background(), pool, schema, refused.params)
			require.Error(t, err)
			assert.Contains(t, err.Error(), refused.msg)
		}

		t.Run("RunsOnTheObject", func(t *testing.T) {
			wfID, err := callEnqueueWorkflow(context.Background(), pool, schema, map[string]any{
				"workflow_name":   "SqlEnqueued.run",
				"queue_name":      queue.GetName(),
				"positional_args": []string{`"v"`},
				"object_name":     "SqlEnqueued",
				"object_id":       "s1",
			})
			require.NoError(t, err)
			handle, err := RetrieveWorkflow[string](serverCtx, wfID)
			require.NoError(t, err)
			result, err := handle.GetResult(WithHandleTimeout(objectTestWait))
			require.NoError(t, err)
			assert.Equal(t, "s1:v", result, "the dequeued workflow runs on the object with the enqueued ID")
		})

		t.Run("NoOtherOverload", func(t *testing.T) {
			skipIfCockroach(t, "reads the function's arity from Postgres' pg_proc")
			var arities []int
			rows, err := pool.Query(context.Background(), `SELECT p.pronargs FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
				WHERE n.nspname = $1 AND p.proname = 'enqueue_workflow'`, schema)
			require.NoError(t, err)
			for rows.Next() {
				var arity int
				require.NoError(t, rows.Scan(&arity))
				arities = append(arities, arity)
			}
			require.NoError(t, rows.Err())
			assert.Equal(t, []int{19}, arities, "the 19-argument signature replaces the 17-argument one")
		})
	})

	t.Run("SendWithTopic", func(t *testing.T) {
		topic := fmt.Sprintf("pgsql-topic-%d", time.Now().UnixNano())
		message := fmt.Sprintf("hello-pgsql-%d", time.Now().UnixNano())

		handle, err := RunWorkflow(serverCtx, recvWorkflow, topic, WithWorkflowID(fmt.Sprintf("pgsql-send-topic-%d", time.Now().UnixNano())))
		require.NoError(t, err)

		err = callSendMessage(context.Background(), pool, schema, handle.GetWorkflowID(), message, &topic, nil)
		require.NoError(t, err)

		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, message, result)
	})

	t.Run("SendNoTopic", func(t *testing.T) {
		message := fmt.Sprintf("hello-pgsql-notopic-%d", time.Now().UnixNano())
		defaultTopic := ""

		handle, err := RunWorkflow(serverCtx, recvWorkflow, defaultTopic, WithWorkflowID(fmt.Sprintf("pgsql-send-notopic-%d", time.Now().UnixNano())))
		require.NoError(t, err)

		err = callSendMessage(context.Background(), pool, schema, handle.GetWorkflowID(), message, nil, nil)
		require.NoError(t, err)

		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, message, result)
	})

	t.Run("SendIdempotent", func(t *testing.T) {
		topic := fmt.Sprintf("pgsql-idempotent-topic-%d", time.Now().UnixNano())
		message := fmt.Sprintf("hello-pgsql-idempotent-%d", time.Now().UnixNano())
		messageID := fmt.Sprintf("pgsql-msg-id-%d", time.Now().UnixNano())

		handle, err := RunWorkflow(serverCtx, recvWorkflow, topic, WithWorkflowID(fmt.Sprintf("pgsql-send-idempotent-%d", time.Now().UnixNano())))
		require.NoError(t, err)

		// Send the same message twice with the same message ID.
		err = callSendMessage(context.Background(), pool, schema, handle.GetWorkflowID(), message, &topic, &messageID)
		require.NoError(t, err)
		err = callSendMessage(context.Background(), pool, schema, handle.GetWorkflowID(), message, &topic, &messageID)
		require.NoError(t, err)

		// Verify only one notification row exists.
		sanitized := pgx.Identifier{schema}.Sanitize()
		var count int
		err = pool.QueryRow(context.Background(),
			fmt.Sprintf(`SELECT COUNT(*) FROM %s.notifications WHERE destination_uuid = $1`, sanitized),
			handle.GetWorkflowID(),
		).Scan(&count)
		require.NoError(t, err)
		assert.Equal(t, 1, count)

		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, message, result)
	})

	t.Run("SendWakesASuspendedRecv", func(t *testing.T) {
		topic, otherTopic := "suspended-topic", "other-topic"
		farAway := time.Now().Add(24 * time.Hour).UnixMilli()
		waiting := insertSuspendedWorkflow(t, serverCtx, &topic, farAway, nil)
		waitingElsewhere := insertSuspendedWorkflow(t, serverCtx, &otherTopic, farAway, nil)
		sleeping := insertSuspendedWorkflow(t, serverCtx, nil, farAway, nil)
		for _, workflowID := range []string{waiting, waitingElsewhere, sleeping} {
			require.NoError(t, callSendMessage(context.Background(), pool, schema, workflowID, "hello", &topic, nil))
		}
		assert.Zero(t, wakeTimeOf(t, serverCtx, waiting), "a send on the awaited topic makes the workflow due")
		assert.Equal(t, farAway, wakeTimeOf(t, serverCtx, waitingElsewhere), "a send on another topic wakes nothing")
		assert.Equal(t, farAway, wakeTimeOf(t, serverCtx, sleeping), "a send never wakes a suspended sleep")
	})

	clockMillis := func(t *testing.T, q interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	}, fn string) int64 {
		t.Helper()
		var ms int64
		require.NoError(t, q.QueryRow(context.Background(), fmt.Sprintf("SELECT (EXTRACT(epoch FROM %s()) * 1000)::bigint", fn)).Scan(&ms))
		return ms
	}
	waitPast := func(t *testing.T, ms int64) {
		t.Helper()
		require.Eventually(t, func() bool { return clockMillis(t, pool, "clock_timestamp") > ms }, 5*time.Second, 10*time.Millisecond)
	}
	enqueueRetrieve := func(t *testing.T, q interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	}, workflowID string) {
		t.Helper()
		_, err := callEnqueueWorkflow(context.Background(), q, schema, map[string]any{
			"workflow_name": "pgsql_retrieve_test",
			"queue_name":    "unserved_queue",
			"workflow_id":   workflowID,
		})
		require.NoError(t, err)
	}
	timestampsOf := func(t *testing.T, workflowID string) (createdAt, updatedAt int64) {
		t.Helper()
		require.NoError(t, pool.QueryRow(context.Background(), fmt.Sprintf(
			`SELECT created_at, updated_at FROM %s.workflow_status WHERE workflow_uuid = $1`, pgx.Identifier{schema}.Sanitize()),
			workflowID).Scan(&createdAt, &updatedAt))
		return createdAt, updatedAt
	}

	// A transaction that starts first but enqueues after another commits sorts behind it.
	t.Run("EnqueueCreatedAtFollowsCommitOrder", func(t *testing.T) {
		bg := context.Background()
		earlyID, lateID := uuid.NewString(), uuid.NewString()
		early, err := pool.Begin(bg)
		require.NoError(t, err)
		defer early.Rollback(bg)
		earlyStart := clockMillis(t, early, "now")
		waitPast(t, earlyStart)
		enqueueRetrieve(t, pool, lateID)
		lateCreatedAt, _ := timestampsOf(t, lateID)
		waitPast(t, lateCreatedAt)
		enqueueRetrieve(t, early, earlyID)
		require.NoError(t, early.Commit(bg))

		earlyCreatedAt, earlyUpdatedAt := timestampsOf(t, earlyID)
		assert.Greater(t, earlyCreatedAt, lateCreatedAt)
		// Each column reads clock_timestamp() separately, so they can round to adjacent ms.
		assert.GreaterOrEqual(t, earlyUpdatedAt-earlyCreatedAt, int64(0))
		assert.LessOrEqual(t, earlyUpdatedAt-earlyCreatedAt, int64(1))
	})

	// Inputs take statement time like their status row, so retention never sees inputs
	// older than the workflow that owns them.
	t.Run("EnqueueStampsInputsNoEarlierThanTheirWorkflow", func(t *testing.T) {
		bg := context.Background()
		workflowID := uuid.NewString()
		tx, err := pool.Begin(bg)
		require.NoError(t, err)
		defer tx.Rollback(bg)
		start := clockMillis(t, tx, "now")
		require.Eventually(t, func() bool { return clockMillis(t, tx, "clock_timestamp") > start }, 5*time.Second, 10*time.Millisecond)
		enqueueRetrieve(t, tx, workflowID)
		require.NoError(t, tx.Commit(bg))

		createdAt, _ := timestampsOf(t, workflowID)
		assert.Greater(t, createdAt, start)
		var inputsAt int64
		require.NoError(t, pool.QueryRow(bg, fmt.Sprintf(
			`SELECT retention_timestamp FROM %s.workflow_input WHERE workflow_uuid = $1`, pgx.Identifier{schema}.Sanitize()),
			workflowID).Scan(&inputsAt))
		assert.GreaterOrEqual(t, inputsAt, createdAt)
	})
}
