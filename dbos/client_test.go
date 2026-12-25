package dbos

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClientEnqueue(t *testing.T) {
	// Setup server context - this will process tasks
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Create queue for communication between client and server
	queue, err := RegisterQueue(serverCtx, "client-enqueue-queue")
	require.NoError(t, err)

	// Create a priority-enabled queue with max concurrency of 1 to ensure ordering
	priorityQueue, err := RegisterQueue(serverCtx, "priority-test-queue", WithGlobalConcurrency(1), WithPriorityEnabled())
	require.NoError(t, err)

	// Create a partitioned queue for partition key test
	partitionedQueue, err := RegisterQueue(serverCtx, "client-partitioned-queue", WithPartitionQueue())
	require.NoError(t, err)

	// Concurrency-1 queue to hold a workflow ENQUEUED past its timeout (timeout clock test)
	timeoutClockQueue, err := RegisterQueue(serverCtx, "client-timeout-clock-queue", WithGlobalConcurrency(1))
	require.NoError(t, err)

	// Track execution order for priority test
	var executionOrder []string
	var mu sync.Mutex

	// Register workflows with custom names so client can reference them
	type wfInput struct {
		Input string
	}
	serverWorkflow := func(ctx Context, input wfInput) (string, error) {
		if input.Input != "test-input" {
			return "", fmt.Errorf("unexpected input: %s", input.Input)
		}
		return "processed: " + input.Input, nil
	}
	RegisterWorkflow(serverCtx, serverWorkflow, WithWorkflowName("ServerWorkflow"))

	// Workflow that blocks until cancelled (for timeout test)
	blockingWorkflow := func(ctx Context, _ string) (string, error) {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(10 * time.Second):
			return "should-never-complete", nil
		}
	}
	RegisterWorkflow(serverCtx, blockingWorkflow, WithWorkflowName("BlockingWorkflow"))

	// Workflow that blocks until released via channel (for timeout clock test)
	blockerRelease := make(chan struct{})
	signalBlockingWorkflow := func(ctx Context, _ string) (string, error) {
		select {
		case <-blockerRelease:
			return "released", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	RegisterWorkflow(serverCtx, signalBlockingWorkflow, WithWorkflowName("SignalBlockingWorkflow"))

	quickWorkflow := func(ctx Context, input string) (string, error) {
		return "quick: " + input, nil
	}
	RegisterWorkflow(serverCtx, quickWorkflow, WithWorkflowName("QuickWorkflow"))

	// Register a workflow that records its execution order (for priority test)
	priorityWorkflow := func(ctx Context, input string) (string, error) {
		mu.Lock()
		executionOrder = append(executionOrder, input)
		mu.Unlock()
		return input, nil
	}
	RegisterWorkflow(serverCtx, priorityWorkflow, WithWorkflowName("PriorityWorkflow"))

	// Simple workflow for partitioned queue test
	partitionedWorkflow := func(ctx Context, input string) (string, error) {
		return "partitioned: " + input, nil
	}
	RegisterWorkflow(serverCtx, partitionedWorkflow, WithWorkflowName("PartitionedWorkflow"))

	// Two configured instances of the same workflow method, sharing a custom name (for the config name test)
	slackNotifier := &configuredNotifier{channel: "slack"}
	emailNotifier := &configuredNotifier{channel: "email"}
	RegisterWorkflow(serverCtx, slackNotifier.Send, WithWorkflowName("NotifierWorkflow"), WithInstance(slackNotifier))
	RegisterWorkflow(serverCtx, emailNotifier.Send, WithWorkflowName("NotifierWorkflow"), WithInstance(emailNotifier))

	// Launch the server context to start processing tasks
	err = Launch(serverCtx)
	require.NoError(t, err)

	// Setup client - this will enqueue tasks
	databaseURL := backendDatabaseURL(t)
	config := ClientConfig{
		DatabaseURL: databaseURL,
	}
	client, err := NewClient(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(func() {
		if client != nil {
			client.Shutdown(client, 30*time.Second)
		}
	})

	t.Run("EnqueueToConfiguredInstance", func(t *testing.T) {
		// The config name routes the workflow to the matching registered instance
		for _, inst := range []*configuredNotifier{slackNotifier, emailNotifier} {
			handle, err := Enqueue[string, string](client, queue.GetName(), "NotifierWorkflow", "hi",
				WithEnqueueConfigName(inst.channel),
				WithEnqueueClassName("interop"),
				WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
			require.NoError(t, err)

			result, err := handle.GetResult()
			require.NoError(t, err)
			assert.Equal(t, inst.channel+": hi", result, "workflow ran on the wrong instance")

			status, err := handle.GetStatus()
			require.NoError(t, err)
			assert.Equal(t, "NotifierWorkflow", status.Name)
			require.NotNil(t, status.ConfigName, "config name not recorded")
			assert.Equal(t, inst.channel, *status.ConfigName)
			assert.Equal(t, "interop", status.ClassName, "enqueuer-provided class name not preserved")
		}
		assert.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up")
	})

	t.Run("EnqueueAndGetResult", func(t *testing.T) {
		// Client enqueues a task using the new Enqueue method
		handle, err := Enqueue[string, wfInput](client, queue.GetName(), "ServerWorkflow", wfInput{Input: "test-input"},
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err)

		// Verify we got a polling handle
		_, ok := handle.(*workflowPollingHandle[string])
		require.True(t, ok, "expected handle to be of type workflowPollingHandle, got %T", handle)

		// Client retrieves the result
		result, err := handle.GetResult()
		require.NoError(t, err)

		expectedResult := "processed: test-input"
		assert.Equal(t, expectedResult, result)

		// Verify the workflow status
		status, err := handle.GetStatus()
		require.NoError(t, err)

		assert.Equal(t, WorkflowStatusSuccess, status.Status)
		assert.Equal(t, "ServerWorkflow", status.Name)
		assert.Equal(t, queue.GetName(), status.QueueName)

		assert.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after global concurrency test")
	})

	t.Run("EnqueueWithCustomWorkflowID", func(t *testing.T) {
		customWorkflowID := "custom-client-workflow-id"

		// Client enqueues a task with a custom workflow ID
		_, err := Enqueue[string, wfInput](client, queue.GetName(), "ServerWorkflow", wfInput{Input: "test-input"},
			WithEnqueueWorkflowID(customWorkflowID))
		require.NoError(t, err)

		// Verify the workflow ID is what we set
		retrieveHandle, err := client.RetrieveWorkflow(client, customWorkflowID)
		require.NoError(t, err)

		result, err := retrieveHandle.GetResult()
		require.NoError(t, err)

		assert.Equal(t, "processed: test-input", result)

		// Under the reject policy, the same ID is refused
		_, err = Enqueue[string, wfInput](client, queue.GetName(), "ServerWorkflow", wfInput{Input: "test-input"},
			WithEnqueueWorkflowID(customWorkflowID), WithEnqueueWorkflowIDReusePolicy(WorkflowIDReusePolicyReject))
		require.ErrorIs(t, err, ErrWorkflowIDInUse)

		assert.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after global concurrency test")
	})

	t.Run("EnqueueWithTimeout", func(t *testing.T) {
		handle, err := Enqueue[string, string](client, queue.GetName(), "BlockingWorkflow", "blocking-input",
			WithEnqueueTimeout(500*time.Millisecond))
		require.NoError(t, err)

		// Should timeout when trying to get result
		_, err = handle.GetResult()
		require.Error(t, err, "expected timeout error, but got none")

		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T (%v)", err, err)

		assert.Equal(t, ErrorCodeAwaitedWorkflowCancelled, dbosErr.Code)

		// Verify workflow is cancelled
		status, err := handle.GetStatus()
		require.NoError(t, err)

		assert.Equal(t, WorkflowStatusCancelled, status.Status)
	})

	t.Run("EnqueueTimeoutClockStartsAtDequeue", func(t *testing.T) {
		// Occupy the concurrency-1 queue so the timed workflow stays ENQUEUED past its timeout
		blockerHandle, err := Enqueue[string, string](client, timeoutClockQueue.GetName(), "SignalBlockingWorkflow", "blocker")
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			status, err := blockerHandle.GetStatus()
			return err == nil && status.Status == WorkflowStatusPending
		}, 10*time.Second, 50*time.Millisecond, "blocker workflow never started")

		// The stored timeout is whole milliseconds, rounded up
		timeout := 500*time.Millisecond + 400*time.Microsecond
		enqueueTime := time.Now()
		handle, err := Enqueue[string, string](client, timeoutClockQueue.GetName(), "QuickWorkflow", "timed-input",
			WithEnqueueTimeout(timeout))
		require.NoError(t, err)

		// While ENQUEUED the timeout must be persisted but the deadline must not be set:
		// the clock only starts at dequeue
		status, err := handle.GetStatus()
		require.NoError(t, err)
		require.Equal(t, WorkflowStatusEnqueued, status.Status)
		assert.Equal(t, 501*time.Millisecond, status.Timeout)
		assert.True(t, status.Deadline.IsZero(), "deadline should not be set while the workflow is queued, got %v", status.Deadline)

		// Keep it queued for well over its timeout, then release the blocker
		time.Sleep(3 * timeout)
		close(blockerRelease)
		_, err = blockerHandle.GetResult()
		require.NoError(t, err)

		// The workflow spent longer than its timeout in the queue, yet must complete
		// because the deadline is computed at dequeue time
		result, err := handle.GetResult()
		require.NoError(t, err, "workflow should not time out while waiting in the queue")
		assert.Equal(t, "quick: timed-input", result)

		status, err = handle.GetStatus()
		require.NoError(t, err)
		require.Equal(t, WorkflowStatusSuccess, status.Status)
		assert.True(t, status.Deadline.After(enqueueTime.Add(3*timeout)),
			"deadline %v should be computed at dequeue, after %v", status.Deadline, enqueueTime.Add(3*timeout))
		// The stored start time is cut down, so the deadline adds 1 ms
		assert.GreaterOrEqual(t, status.Deadline.Sub(status.StartedAt), timeout+time.Millisecond)

		assert.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up")
	})

	t.Run("EnqueueWithPriority", func(t *testing.T) {
		// Reset execution order for this test
		mu.Lock()
		executionOrder = []string{}
		mu.Unlock()

		// Enqueue workflow without priority (will use default priority of 0)
		handle1, err := Enqueue[string, string](client, priorityQueue.GetName(), "PriorityWorkflow", "abc",
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue workflow without priority")

		// Enqueue with a lower priority (higher number = lower priority)
		handle2, err := Enqueue[string, string](client, priorityQueue.GetName(), "PriorityWorkflow", "def",
			WithEnqueuePriority(5),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue workflow with priority 5")

		// Enqueue with a higher priority (lower number = higher priority)
		handle3, err := Enqueue[string, string](client, priorityQueue.GetName(), "PriorityWorkflow", "ghi",
			WithEnqueuePriority(1),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue workflow with priority 1")

		// Get results
		result1, err := handle1.GetResult()
		require.NoError(t, err, "failed to get result from first workflow")
		assert.Equal(t, "abc", result1)

		result3, err := handle3.GetResult()
		require.NoError(t, err, "failed to get result from third workflow")
		assert.Equal(t, "ghi", result3)

		result2, err := handle2.GetResult()
		require.NoError(t, err, "failed to get result from second workflow")
		assert.Equal(t, "def", result2)

		// Verify execution order: workflows should execute in priority order
		// Priority 0 (abc) executes first (already running when others are enqueued)
		// Priority 1 (ghi) executes second (higher priority than def)
		// Priority 5 (def) executes last (lowest priority)
		expectedOrder := []string{"abc", "ghi", "def"}
		assert.Equal(t, expectedOrder, executionOrder, "workflows should execute in priority order")

		// Verify queue entries are cleaned up
		assert.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after priority test")
	})

	t.Run("EnqueueWithDedupID", func(t *testing.T) {
		dedupID := "my-client-dedup-id"
		wfid1 := "client-dedup-wf1"
		wfid2 := "client-dedup-wf2"

		// First workflow with deduplication ID - should succeed
		handle1, err := Enqueue[string, wfInput](client, queue.GetName(), "ServerWorkflow", wfInput{Input: "test-input"},
			WithEnqueueWorkflowID(wfid1),
			WithEnqueueDeduplicationID(dedupID),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue first workflow with deduplication ID")

		// Second workflow with same deduplication ID but different workflow ID - should fail
		_, err = Enqueue[string, wfInput](client, queue.GetName(), "ServerWorkflow", wfInput{Input: "test-input"},
			WithEnqueueWorkflowID(wfid2),
			WithEnqueueDeduplicationID(dedupID),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.Error(t, err, "expected error when enqueueing workflow with same deduplication ID")

		// Check that it's the correct error type and message
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)
		assert.Equal(t, ErrorCodeQueueDeduplicated, dbosErr.Code, "expected error code to be ErrorCodeQueueDeduplicated")

		expectedMsgPart := fmt.Sprintf("Workflow %s was deduplicated due to an existing workflow in queue %s with deduplication ID %s", wfid2, queue.GetName(), dedupID)
		assert.Contains(t, err.Error(), expectedMsgPart, "expected error message to contain deduplication information")

		// Third workflow with different deduplication ID - should succeed
		handle3, err := Enqueue[string, wfInput](client, queue.GetName(), "ServerWorkflow", wfInput{Input: "test-input"},
			WithEnqueueDeduplicationID("different-dedup-id"),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue workflow with different deduplication ID")

		// Fourth workflow without deduplication ID - should succeed
		handle4, err := Enqueue[string, wfInput](client, queue.GetName(), "ServerWorkflow", wfInput{Input: "test-input"},
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue workflow without deduplication ID")

		// Wait for all successful workflows to complete
		result1, err := handle1.GetResult()
		require.NoError(t, err, "failed to get result from first workflow")
		assert.Equal(t, "processed: test-input", result1)

		result3, err := handle3.GetResult()
		require.NoError(t, err, "failed to get result from third workflow")
		assert.Equal(t, "processed: test-input", result3)

		result4, err := handle4.GetResult()
		require.NoError(t, err, "failed to get result from fourth workflow")
		assert.Equal(t, "processed: test-input", result4)

		// After first workflow completes, we should be able to enqueue with same deduplication ID
		handle5, err := Enqueue[string, wfInput](client, queue.GetName(), "ServerWorkflow", wfInput{Input: "test-input"},
			WithEnqueueWorkflowID(wfid2),        // Reuse the workflow ID that failed before
			WithEnqueueDeduplicationID(dedupID), // Same deduplication ID as first workflow
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue workflow with same dedup ID after completion")

		result5, err := handle5.GetResult()
		require.NoError(t, err, "failed to get result from fifth workflow")
		assert.Equal(t, "processed: test-input", result5)

		assert.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after deduplication test")
	})

	t.Run("EnqueueWithDedupReturnExisting", func(t *testing.T) {
		dedupID := "client-return-existing-dedup-id"

		// First enqueue holds the dedup slot (BlockingWorkflow stays running)
		handle1, err := Enqueue[string, string](client, queue.GetName(), "BlockingWorkflow", "first",
			WithEnqueueDeduplicationID(dedupID),
			WithEnqueueDeduplicationPolicy(DeduplicationPolicyReturnExisting),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue first workflow")

		// Second enqueue with the same dedup ID returns a handle to the existing workflow instead of erroring
		handle2, err := Enqueue[string, string](client, queue.GetName(), "BlockingWorkflow", "second",
			WithEnqueueDeduplicationID(dedupID),
			WithEnqueueDeduplicationPolicy(DeduplicationPolicyReturnExisting),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "expected return-existing policy to not error on collision")
		assert.Equal(t, handle1.GetWorkflowID(), handle2.GetWorkflowID(), "expected handle2 to point to the existing workflow")

		// Free the slot: cancel the blocking workflow and wait for it to reach a terminal state
		require.NoError(t, client.CancelWorkflow(client, handle1.GetWorkflowID()))
		_, _ = handle1.GetResult() // returns a cancellation error; we only need it terminal so the dedup slot clears

		// With the slot cleared, a new enqueue starts a fresh workflow with a different ID
		handle3, err := Enqueue[string, string](client, queue.GetName(), "BlockingWorkflow", "third",
			WithEnqueueDeduplicationID(dedupID),
			WithEnqueueDeduplicationPolicy(DeduplicationPolicyReturnExisting),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue after the dedup slot cleared")
		assert.NotEqual(t, handle1.GetWorkflowID(), handle3.GetWorkflowID(), "expected a fresh workflow after the slot cleared")

		// Clean up the second blocking workflow
		require.NoError(t, client.CancelWorkflow(client, handle3.GetWorkflowID()))
	})

	t.Run("EnqueueWithDedupReturnExistingMissingID", func(t *testing.T) {
		_, err := Enqueue[string, wfInput](client, queue.GetName(), "ServerWorkflow", wfInput{Input: "x"},
			WithEnqueueDeduplicationPolicy(DeduplicationPolicyReturnExisting),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.Error(t, err, "expected error when deduplication ID is missing")
		assert.Contains(t, err.Error(), "requires a deduplication ID")
	})

	t.Run("EnqueueToPartitionedQueue", func(t *testing.T) {
		// Enqueue a workflow to a partitioned queue with a partition key
		handle, err := Enqueue[string, string](client, partitionedQueue.GetName(), "PartitionedWorkflow", "test-input",
			WithEnqueueQueuePartitionKey("partition-1"),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue workflow to partitioned queue")

		// Verify we got a polling handle
		_, ok := handle.(*workflowPollingHandle[string])
		require.True(t, ok, "expected handle to be of type workflowPollingHandle, got %T", handle)

		// Get the result
		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from partitioned queue workflow")

		expectedResult := "partitioned: test-input"
		assert.Equal(t, expectedResult, result, "expected result to match")

		// Verify the workflow status
		status, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")

		assert.Equal(t, WorkflowStatusSuccess, status.Status, "expected workflow status to be SUCCESS")
		assert.Equal(t, "PartitionedWorkflow", status.Name, "expected workflow name to match")
		assert.Equal(t, partitionedQueue.GetName(), status.QueueName, "expected queue name to match")

		assert.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after partitioned queue test")
	})

	t.Run("EnqueueWithPartitionKeyWithoutQueue", func(t *testing.T) {
		// Attempt to enqueue with a partition key but no queue name
		_, err := Enqueue[string, string](client, "", "PartitionedWorkflow", "test-input",
			WithEnqueueQueuePartitionKey("partition-1"))
		require.Error(t, err, "expected error when enqueueing with partition key but no queue name")

		// Verify the error message contains the expected text
		assert.Contains(t, err.Error(), "queue name is required", "expected error message to contain 'queue name is required'")
	})

	t.Run("EnqueueWithPartitionKeyAndDeduplicationID", func(t *testing.T) {
		// Both the partition key and the deduplication ID reach the row
		handle, err := Enqueue[string, string](client, partitionedQueue.GetName(), "PartitionedWorkflow", "test-input",
			WithEnqueueQueuePartitionKey("partition-1"),
			WithEnqueueDeduplicationID("dedup-id"),
			WithEnqueueDelay(time.Hour))
		require.NoError(t, err, "failed to enqueue with both partition key and deduplication ID")

		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusDelayed, status.Status)
		assert.Equal(t, "partition-1", status.QueuePartitionKey)
		assert.Equal(t, "dedup-id", status.DeduplicationID)
		require.NoError(t, client.CancelWorkflow(client, handle.GetWorkflowID()))
	})

	t.Run("EnqueueWithEmptyQueueName", func(t *testing.T) {
		// Attempt to enqueue with empty queue name
		// This should return an error
		_, err := Enqueue[string, wfInput](client, "", "ServerWorkflow", wfInput{Input: "test-input"})
		require.Error(t, err, "expected error when enqueueing with empty queue name")

		// Verify the error message contains the expected text
		assert.Contains(t, err.Error(), "queue name is required", "expected error message to contain 'queue name is required'")
	})

	t.Run("EnqueueWithEmptyWorkflowName", func(t *testing.T) {
		// Attempt to enqueue with empty workflow name
		// This should return an error
		_, err := Enqueue[string, wfInput](client, queue.GetName(), "", wfInput{Input: "test-input"})
		require.Error(t, err, "expected error when enqueueing with empty workflow name")

		// Verify the error message contains the expected text
		assert.Contains(t, err.Error(), "workflow name is required", "expected error message to contain 'workflow name is required'")
	})

	t.Run("EnqueueWithAuthOptions", func(t *testing.T) {
		wfID := "client-auth-options-wf"
		handle, err := Enqueue[string, wfInput](client, queue.GetName(), "ServerWorkflow", wfInput{Input: "test-input"},
			WithEnqueueWorkflowID(wfID),
			WithEnqueueAuthenticatedUser("test-user"),
			WithEnqueueAssumedRole("test-role"),
			WithEnqueueAuthenticatedRoles("role1", "role2"),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err)

		status, err := handle.GetStatus()
		require.NoError(t, err)

		assert.Equal(t, "test-user", status.AuthenticatedUser)
		assert.Equal(t, "test-role", status.AssumedRole)
		assert.Equal(t, []string{"role1", "role2"}, status.AuthenticatedRoles)

		_, err = handle.GetResult()
		require.NoError(t, err)
	})

	t.Run("EnqueueOntoAnObject", func(t *testing.T) {
		// Nothing serves this queue: the rows stay ENQUEUED.
		const objectQueue = "client-object-queue"
		var enqueued []string
		for _, enqueuer := range []Client{client, serverCtx} {
			handle, err := Enqueue[string](enqueuer, objectQueue, "Inbox.receive", "hello", WithEnqueueObject("Inbox", "i1"))
			require.NoError(t, err)
			enqueued = append(enqueued, handle.GetWorkflowID())
			status, err := handle.GetStatus()
			require.NoError(t, err)
			assert.Equal(t, WorkflowStatusEnqueued, status.Status)
			assert.Equal(t, "Inbox", status.ObjectName)
			assert.Equal(t, "i1", status.ObjectID)
			assert.Empty(t, status.ClassName)
			assert.Nil(t, status.ConfigName)

			for _, refused := range []struct {
				opts []EnqueueOption
				msg  string
			}{
				{[]EnqueueOption{WithEnqueueObject("Inbox", "")}, "the object name and ID cannot be empty"},
				{[]EnqueueOption{WithEnqueueObject("", "i1")}, "the object name and ID cannot be empty"},
				{[]EnqueueOption{WithEnqueueObject("Inbox", "i1"), WithEnqueueClassName("Inbox")}, "WithEnqueueObject cannot be combined with a class name or a config name"},
				{[]EnqueueOption{WithEnqueueObject("Inbox", "i1"), WithEnqueueConfigName("")}, "WithEnqueueObject cannot be combined with a class name or a config name"},
			} {
				_, err := Enqueue[string](enqueuer, objectQueue, "Inbox.receive", "refused", refused.opts...)
				require.ErrorIs(t, err, ErrInvalidOption)
				assert.Contains(t, err.Error(), refused.msg)
			}
		}

		// A fork keeps the object.
		forked, err := ForkWorkflow[string](client, ForkWorkflowInput{OriginalWorkflowID: enqueued[0], QueueName: objectQueue})
		require.NoError(t, err)
		enqueued = append(enqueued, forked.GetWorkflowID())
		status, err := forked.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, enqueued[0], status.ForkedFrom)
		assert.Equal(t, "Inbox", status.ObjectName)
		assert.Equal(t, "i1", status.ObjectID)

		require.NoError(t, CancelWorkflows(client, enqueued))
	})

	t.Run("ObjectRowIsNotRunAsAPlainWorkflow", func(t *testing.T) {
		// A row on an object under a plain workflow's name, on a served queue, then a plain row behind it.
		onObject, err := Enqueue[string](client, queue.GetName(), "QuickWorkflow", "object",
			WithEnqueueObject("Inbox", "i1"), WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err)
		plain, err := Enqueue[string](client, queue.GetName(), "QuickWorkflow", "plain",
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err)
		result, err := plain.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "quick: plain", result)

		// Claimed before the plain row, and not run.
		status, err := onObject.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusPending, status.Status)
		assert.Nil(t, status.Output)
		require.NoError(t, CancelWorkflow(client, onObject.GetWorkflowID()))
	})

	// Verify all queue entries are cleaned up
	require.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after client tests")
}

func TestCancelResume(t *testing.T) {
	var stepsCompleted int

	// Setup server context - this will process tasks
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Create queue for communication between client and server
	queue, err := RegisterQueue(serverCtx, "cancel-resume-queue")
	require.NoError(t, err)

	// Step functions
	step := func(ctx context.Context) (string, error) {
		stepsCompleted++
		return "step-complete", nil
	}

	// Events for synchronization
	workflowStarted := NewEvent()
	proceedSignal := NewEvent()

	// Workflow that executes steps with blocking behavior
	cancelResumeWorkflow := func(ctx Context, input int) (int, error) {
		// Execute step one
		_, err := RunAsStep(ctx, step)
		if err != nil {
			return 0, err
		}

		// Signal that workflow has started and step one completed
		workflowStarted.Set()

		// Wait for signal from main test to proceed
		proceedSignal.Wait()

		// Execute step two (will only happen if not cancelled)
		_, err = RunAsStep(ctx, step)
		if err != nil {
			return 0, err
		}

		return input, nil
	}
	RegisterWorkflow(serverCtx, cancelResumeWorkflow, WithWorkflowName("CancelResumeWorkflow"))

	// Timeout blocking workflow that spins until context is done
	timeoutBlockingWorkflow := func(ctx Context, _ string) (string, error) {
		for {
			select {
			case <-ctx.Done():
				return "cancelled", ctx.Err()
			default:
				// Small sleep to avoid tight loop
				time.Sleep(10 * time.Millisecond)
			}
		}
	}
	RegisterWorkflow(serverCtx, timeoutBlockingWorkflow, WithWorkflowName("TimeoutBlockingWorkflow"))

	// Launch the server context to start processing tasks
	err = Launch(serverCtx)
	require.NoError(t, err)

	// Setup client - this will enqueue tasks
	databaseURL := backendDatabaseURL(t)
	config := ClientConfig{
		DatabaseURL: databaseURL,
	}
	client, err := NewClient(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(func() {
		if client != nil {
			client.Shutdown(client, 30*time.Second)
		}
	})

	t.Run("CancelAndResume", func(t *testing.T) {
		// Reset the global counter
		stepsCompleted = 0
		input := 5
		workflowID := "test-cancel-resume-workflow"

		// Start the workflow - it will execute step one and then wait
		handle, err := Enqueue[int, int](client, queue.GetName(), "CancelResumeWorkflow", input,
			WithEnqueueWorkflowID(workflowID),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue workflow from client")

		// Wait for workflow to signal it has started and step one completed
		workflowStarted.Wait()

		// Verify step one completed but step two hasn't
		assert.Equal(t, 1, stepsCompleted, "expected steps completed to be 1")

		// Cancel the workflow
		err = client.CancelWorkflow(client, workflowID)
		require.NoError(t, err, "failed to cancel workflow")

		// Verify workflow is cancelled
		cancelStatus, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status")

		assert.Equal(t, WorkflowStatusCancelled, cancelStatus.Status, "expected workflow status to be CANCELLED")

		// Release the cancelled run: it stops at step two without running it
		proceedSignal.Set()
		_, err = handle.GetResult()
		require.Error(t, err, "expected the cancelled workflow to report cancellation")
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected a DBOS error, got %T", err)
		assert.Equal(t, ErrorCodeAwaitedWorkflowCancelled, dbosErr.Code)
		assert.Equal(t, 1, stepsCompleted, "expected steps completed to remain 1 after cancellation")
		// The polling handle reports the CANCELLED row before the run has reached step two.
		// Resuming earlier would hand the row to a new execution the old run still races.
		require.Eventually(t, func() bool {
			return len(serverCtx.(*dbosContext).activeExecutionsOf(workflowID)) == 0
		}, 10*time.Second, 10*time.Millisecond, "the cancelled run never stopped")

		// Resume the workflow
		resumeHandle, err := client.ResumeWorkflow(client, workflowID)
		require.NoError(t, err, "failed to resume workflow")

		resultAny, err := resumeHandle.GetResult()
		require.NoError(t, err, "failed to get result from resumed workflow")

		// Will be a float64 from json decode
		require.Equal(t, input, int(resultAny.(float64)), "expected result to match input")

		// Verify both steps completed
		assert.Equal(t, 2, stepsCompleted, "expected steps completed to be 2")

		// Check final status
		finalStatus, err := resumeHandle.GetStatus()
		require.NoError(t, err, "failed to get final workflow status")

		assert.Equal(t, WorkflowStatusSuccess, finalStatus.Status, "expected final workflow status to be SUCCESS")

		// The cancel kept the workflow's queue, and the resume put it back there
		assert.Equal(t, queue.GetName(), finalStatus.QueueName, "expected the resumed workflow to stay on its queue")

		// Resume the workflow again - should not run again
		resumeAgainHandle, err := client.ResumeWorkflow(client, workflowID)
		require.NoError(t, err, "failed to resume workflow again")

		resultAgainAny, err := resumeAgainHandle.GetResult()
		require.NoError(t, err, "failed to get result from second resume")

		// Will be a float64 from json decode
		require.Equal(t, input, int(resultAgainAny.(float64)), "expected result to match input")

		// Verify steps didn't run again
		assert.Equal(t, 2, stepsCompleted, "expected steps completed to remain 2 after second resume")

		require.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after cancel/resume test")
	})

	t.Run("CancelAndResumeTimeout", func(t *testing.T) {
		workflowID := "test-cancel-resume-timeout-workflow"
		workflowTimeout := 2 * time.Second

		// Start the workflow with a 2-second timeout
		handle, err := Enqueue[string, string](client, queue.GetName(), "TimeoutBlockingWorkflow", "timeout-test",
			WithEnqueueWorkflowID(workflowID),
			WithEnqueueTimeout(workflowTimeout),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue timeout blocking workflow")

		// The deadline is not set at enqueue: it is computed at dequeue.
		// Wait for the workflow to be dequeued and get its deadline.
		var originalDeadline time.Time
		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			if err != nil {
				return false
			}
			originalDeadline = status.Deadline
			return status.Status == WorkflowStatusPending && !status.Deadline.IsZero()
		}, 10*time.Second, 50*time.Millisecond, "workflow was never dequeued with a deadline")

		// Cancel the workflow before timeout expires
		err = client.CancelWorkflow(client, workflowID)
		require.NoError(t, err, "failed to cancel workflow")

		// Verify workflow is cancelled
		cancelStatus, err := handle.GetStatus()
		require.NoError(t, err, "failed to get workflow status after cancel")

		assert.Equal(t, WorkflowStatusCancelled, cancelStatus.Status, "expected workflow status to be CANCELLED")

		// Resume the workflow
		resumeHandle, err := client.ResumeWorkflow(client, workflowID)
		require.NoError(t, err, "failed to resume workflow")
		resumeStart := time.Now()

		// Get status after resume to check the deadline
		resumeStatus, err := resumeHandle.GetStatus()
		require.NoError(t, err, "failed to get workflow status after resume")

		// Resume clears the deadline; it is recomputed at the next dequeue. Depending
		// on timing we observe either the cleared deadline or a fresh, later one.
		assert.True(t, resumeStatus.Deadline.IsZero() || resumeStatus.Deadline.After(originalDeadline),
			"expected deadline to be reset after resume, but got %v (original %v)", resumeStatus.Deadline, originalDeadline)

		// Wait for the workflow to complete
		_, err = resumeHandle.GetResult()
		require.Error(t, err, "expected timeout error, but got none")

		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)

		assert.Equal(t, ErrorCodeAwaitedWorkflowCancelled, dbosErr.Code, "expected error code to be ErrorCodeAwaitedWorkflowCancelled")

		assert.Contains(t, dbosErr.Error(), "test-cancel-resume-timeout-workflow was cancelled", "expected error message to contain cancellation text")

		finalStatus, err := resumeHandle.GetStatus()
		require.NoError(t, err, "failed to get final workflow status")

		// The new deadline should have been set after resumeStart + workflowTimeout
		expectedDeadline := resumeStart.Add(workflowTimeout - 100*time.Millisecond) // Allow some leeway for processing time
		assert.True(t, finalStatus.Deadline.After(expectedDeadline), "deadline %v is too early (expected around %v)", resumeStatus.Deadline, expectedDeadline)

		assert.Equal(t, WorkflowStatusCancelled, finalStatus.Status, "expected final workflow status to be CANCELLED")

		require.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after cancel/resume timeout test")
	})

	t.Run("CancelNonExistentWorkflow", func(t *testing.T) {
		nonExistentWorkflowID := "non-existent-workflow-id"

		// Try to cancel a non-existent workflow
		err := client.CancelWorkflow(client, nonExistentWorkflowID)
		require.Error(t, err, "expected error when canceling non-existent workflow, but got none")

		// Verify error type and code
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)

		assert.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code, "expected error code to be ErrorCodeNonExistentWorkflow")

		assert.Equal(t, nonExistentWorkflowID, dbosErr.WorkflowID, "expected WorkflowID to match")
	})

	t.Run("ResumeNonExistentWorkflow", func(t *testing.T) {
		nonExistentWorkflowID := "non-existent-resume-workflow-id"

		// Try to resume a non-existent workflow
		_, err := client.ResumeWorkflow(client, nonExistentWorkflowID)
		require.Error(t, err, "expected error when resuming non-existent workflow, but got none")

		// Verify error type and code
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)

		assert.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code, "expected error code to be ErrorCodeNonExistentWorkflow")

		assert.Equal(t, nonExistentWorkflowID, dbosErr.WorkflowID, "expected WorkflowID to match")
	})
}

func TestDeleteWorkflow(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	queue, err := RegisterQueue(serverCtx, "delete-workflow-queue")
	require.NoError(t, err)

	simpleWf := func(ctx Context, input string) (string, error) {
		return "done: " + input, nil
	}
	RegisterWorkflow(serverCtx, simpleWf, WithWorkflowName("SimpleDeleteWorkflow"))

	err = Launch(serverCtx)
	require.NoError(t, err)

	databaseURL := backendDatabaseURL(t)
	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: databaseURL})
	require.NoError(t, err)
	t.Cleanup(func() {
		if client != nil {
			client.Shutdown(client, 30*time.Second)
		}
	})

	t.Run("DeleteCompletedWorkflow", func(t *testing.T) {
		workflowID := "test-delete-completed-workflow"

		handle, err := Enqueue[string, string](client, queue.GetName(), "SimpleDeleteWorkflow", "test",
			WithEnqueueWorkflowID(workflowID),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err)

		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "done: test", result)

		_, err = client.RetrieveWorkflow(client, workflowID)
		require.NoError(t, err)

		err = client.DeleteWorkflows(client, []string{workflowID})
		require.NoError(t, err)

		_, err = client.RetrieveWorkflow(client, workflowID)
		require.Error(t, err)
		dbosErr, ok := err.(*Error)
		require.True(t, ok)
		assert.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code)
	})

	t.Run("DeleteSingleWorkflow", func(t *testing.T) {
		workflowID := "test-delete-single-workflow"

		handle, err := Enqueue[string, string](client, queue.GetName(), "SimpleDeleteWorkflow", "test",
			WithEnqueueWorkflowID(workflowID),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)

		require.NoError(t, DeleteWorkflow(client, workflowID))
		_, err = client.RetrieveWorkflow(client, workflowID)
		require.ErrorIs(t, err, ErrNonExistentWorkflow)

		require.NoError(t, DeleteWorkflow(client, workflowID), "deleting a missing workflow is a no-op")
	})
}

func TestForkWorkflow(t *testing.T) {
	// Global counters for tracking execution (no mutex needed since workflows run solo)
	var (
		stepCount1  int
		stepCount2  int
		child1Count int
		child2Count int
	)

	// Setup server context - this will process tasks
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Create queue for communication between client and server
	queue, err := RegisterQueue(serverCtx, "fork-workflow-queue")
	require.NoError(t, err)

	// Simple child workflows (no steps, just increment counters)
	childWorkflow1 := func(ctx Context, input string) (string, error) {
		child1Count++
		return "child1-" + input, nil
	}
	RegisterWorkflow(serverCtx, childWorkflow1, WithWorkflowName("ChildWorkflow1"))

	childWorkflow2 := func(ctx Context, input string) (string, error) {
		child2Count++
		return "child2-" + input, nil
	}
	RegisterWorkflow(serverCtx, childWorkflow2, WithWorkflowName("ChildWorkflow2"))

	// Parent workflow with 2 steps and 2 child workflows
	parentWorkflow := func(ctx Context, input string) (string, error) {
		// Set events: A=1, B=1, A=2, B=2
		err := SetEvent(ctx, "A", "1")
		if err != nil {
			return "", err
		}

		err = SetEvent(ctx, "B", "1")
		if err != nil {
			return "", err
		}

		err = SetEvent(ctx, "A", "2")
		if err != nil {
			return "", err
		}

		err = SetEvent(ctx, "B", "2")
		if err != nil {
			return "", err
		}

		// Step 1
		step1Result, err := RunAsStep(ctx, func(ctx context.Context) (string, error) {
			stepCount1++
			return "step1-" + input, nil
		})
		if err != nil {
			return "", err
		}

		// Child workflow 1
		child1Handle, err := RunWorkflow(ctx, childWorkflow1, input)
		if err != nil {
			return "", err
		}
		child1Result, err := child1Handle.GetResult()
		if err != nil {
			return "", err
		}

		// Step 2
		step2Result, err := RunAsStep(ctx, func(ctx context.Context) (string, error) {
			stepCount2++
			return "step2-" + input, nil
		})
		if err != nil {
			return "", err
		}

		// Child workflow 2
		child2Handle, err := RunWorkflow(ctx, childWorkflow2, input)
		if err != nil {
			return "", err
		}
		child2Result, err := child2Handle.GetResult()
		if err != nil {
			return "", err
		}

		return step1Result + "+" + step2Result + "+" + child1Result + "+" + child2Result, nil
	}
	RegisterWorkflow(serverCtx, parentWorkflow, WithWorkflowName("ParentWorkflow"))

	// Launch the server context to start processing tasks
	err = Launch(serverCtx)
	require.NoError(t, err)

	// Setup client
	databaseURL := backendDatabaseURL(t)
	config := ClientConfig{
		DatabaseURL: databaseURL,
	}
	client, err := NewClient(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(func() {
		if client != nil {
			client.Shutdown(client, 30*time.Second)
		}
	})

	t.Run("ForkAtAllSteps", func(t *testing.T) {
		// Reset counters
		stepCount1, stepCount2, child1Count, child2Count = 0, 0, 0, 0

		originalWorkflowID := "original-workflow-fork-test"

		// 1. Run the entire workflow first and check counters are 1
		handle, err := Enqueue[string, string](client, queue.GetName(), "ParentWorkflow", "test",
			WithEnqueueWorkflowID(originalWorkflowID),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue original workflow")

		// Wait for the original workflow to complete
		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from original workflow")

		expectedResult := "step1-test+step2-test+child1-test+child2-test"
		assert.Equal(t, expectedResult, result, "expected result to match")

		// Verify all counters are 1 after original workflow
		assert.Equal(t, 1, stepCount1, "step1 counter should be 1")
		assert.Equal(t, 1, stepCount2, "step2 counter should be 1")
		assert.Equal(t, 1, child1Count, "child1 counter should be 1")
		assert.Equal(t, 1, child2Count, "child2 counter should be 1")

		// 2. Fork from each startStep 1 to 10 and verify results
		// Step mapping: 0=SetEvent A=1, 1=SetEvent B=1, 2=SetEvent A=2, 3=SetEvent B=2,
		//               4=RunAsStep(step1), 5=RunWorkflow(child1), 6=GetResult(child1),
		//               7=RunAsStep(step2), 8=RunWorkflow(child2), 9=GetResult(child2)
		// Expected events history: function_id 0: A=1, function_id 1: B=1, function_id 2: A=2, function_id 3: B=2
		type eventTuple struct {
			functionID int
			key        string
			value      string
		}
		expectedEventTuples := []eventTuple{
			{0, "A", "1"},
			{1, "B", "1"},
			{2, "A", "2"},
			{3, "B", "2"},
		}

		for startStep := 0; startStep <= 9; startStep++ {
			t.Logf("Forking at step %d", startStep)

			customForkedWorkflowID := fmt.Sprintf("forked-workflow-step-%d", startStep)
			forkedHandle, err := client.ForkWorkflow(client, ForkWorkflowInput{
				OriginalWorkflowID: originalWorkflowID,
				ForkedWorkflowID:   customForkedWorkflowID,
				StartStep:          uint(startStep),
			})
			require.NoError(t, err, "failed to fork workflow at step %d", startStep)

			forkedWorkflowID := forkedHandle.GetWorkflowID()
			assert.Equal(t, customForkedWorkflowID, forkedWorkflowID, "expected forked workflow ID to match")

			// Verify forked_from is set
			forkedStatus, err := forkedHandle.GetStatus()
			require.NoError(t, err, "failed to get forked workflow status")
			assert.Equal(t, originalWorkflowID, forkedStatus.ForkedFrom, "expected forked_from to be set to original workflow ID")

			forkedResult, err := forkedHandle.GetResult()
			require.NoError(t, err, "failed to get result from forked workflow at step %d", startStep)

			// 1) Verify workflow result is correct
			assert.Equal(t, expectedResult, forkedResult, "forked workflow at step %d: expected result to match", startStep)

			// 2) Verify events in workflow_events_history table
			// The forked workflow will always execute all 4 SetEvent calls, so we should always have all 4 entries
			// Get database pool from serverCtx to query workflow_events_history
			dbosCtx, ok := serverCtx.(*dbosContext)
			require.True(t, ok, "expected dbosContext")
			sysDB, ok := dbosCtx.systemDB.(*sysdb.SysDB)
			require.True(t, ok, "expected sysDB")

			// Query all events from workflow_events_history
			query := sysDB.RenderSQL(`SELECT function_id, key, value FROM %sworkflow_events_history WHERE workflow_uuid = $1 ORDER BY function_id, key`, sysDB.Dialect().SchemaPrefix(sysDB.Schema()))
			rows, err := sysDB.Pool().Query(context.Background(), query, forkedWorkflowID)
			require.NoError(t, err, "failed to query workflow_events_history for forked workflow at step %d", startStep)
			defer rows.Close()

			// Collect all events as (function_id, key, value) tuples

			var actualEventTuples []eventTuple
			for rows.Next() {
				var functionID int
				var key, jsonb64Value string
				err := rows.Scan(&functionID, &key, &jsonb64Value)
				require.NoError(t, err, "failed to scan workflow_events_history row")
				jsonValue, err := base64.StdEncoding.DecodeString(jsonb64Value)
				require.NoError(t, err, "failed to decode base64 value")
				var value string
				err = json.Unmarshal(jsonValue, &value)
				require.NoError(t, err, "failed to unmarshal value")
				actualEventTuples = append(actualEventTuples, eventTuple{functionID, key, value})
			}
			require.NoError(t, rows.Err(), "error iterating workflow_events_history rows")

			// Verify all 4 events are present and match
			assert.Equal(t, expectedEventTuples, actualEventTuples, "forked workflow at step %d: events history mismatch", startStep)

			// 3) Verify counters are at expected totals based on the step where we're forking
			t.Logf("Start step %d: actual counters - step1:%d, step2:%d, child1:%d, child2:%d", startStep, stepCount1, stepCount2, child1Count, child2Count)

			expectedStep1Count := 1 + min(startStep+1, 5)
			assert.Equal(t, expectedStep1Count, stepCount1, "forked workflow at step %d: step1 counter should be %d", startStep, expectedStep1Count)

			expectedChild1Count := 1 + min(startStep+1, 6)
			assert.Equal(t, expectedChild1Count, child1Count, "forked workflow at step %d: child1 counter should be %d", startStep, expectedChild1Count)

			expectedStep2Count := 1 + min(startStep+1, 8)
			assert.Equal(t, expectedStep2Count, stepCount2, "forked workflow at step %d: step2 counter should be %d", startStep, expectedStep2Count)

			expectedChild2Count := 1 + min(startStep+1, 9)
			assert.Equal(t, expectedChild2Count, child2Count, "forked workflow at step %d: child2 counter should be %d", startStep, expectedChild2Count)
		}

		t.Logf("Final counters after all forks - steps:%d, child1:%d, child2:%d", stepCount1, child1Count, child2Count)

		// Verify the original workflow is marked as having been forked from
		originalStatus, err := client.ListWorkflows(client, WithFilterWorkflowIDs(originalWorkflowID))
		require.NoError(t, err, "failed to list original workflow")
		require.Len(t, originalStatus, 1)
		assert.True(t, originalStatus[0].WasForkedFrom, "original workflow should be marked was_forked_from")

		// WithFilterWasForkedFrom(true) returns the original; WithFilterWasForkedFrom(false) excludes it
		forkedFromTrue, err := client.ListWorkflows(client, WithFilterWasForkedFrom(true))
		require.NoError(t, err)
		foundOriginal := false
		for _, wf := range forkedFromTrue {
			assert.True(t, wf.WasForkedFrom, "WithFilterWasForkedFrom(true) must only return forked-from workflows")
			if wf.ID == originalWorkflowID {
				foundOriginal = true
			}
		}
		assert.True(t, foundOriginal, "expected original workflow in WithFilterWasForkedFrom(true) results")
		forkedFromFalse, err := client.ListWorkflows(client, WithFilterWasForkedFrom(false))
		require.NoError(t, err)
		for _, wf := range forkedFromFalse {
			assert.NotEqual(t, originalWorkflowID, wf.ID, "WithFilterWasForkedFrom(false) must exclude forked-from workflows")
		}

		// WithFilterIsFork filters on the other end of the relationship: the forks themselves.
		forks, err := client.ListWorkflows(client, WithFilterForkedFrom(originalWorkflowID))
		require.NoError(t, err)
		require.NotEmpty(t, forks, "expected forks of the original workflow")

		isForkTrue, err := client.ListWorkflows(client, WithFilterIsFork(true))
		require.NoError(t, err)
		isForkIDs := make(map[string]bool)
		for _, wf := range isForkTrue {
			assert.NotEmpty(t, wf.ForkedFrom, "WithFilterIsFork(true) must only return forks")
			isForkIDs[wf.ID] = true
		}
		for _, fork := range forks {
			assert.True(t, isForkIDs[fork.ID], "fork %s should be returned by WithFilterIsFork(true)", fork.ID)
		}
		assert.False(t, isForkIDs[originalWorkflowID], "original workflow must not be returned by WithFilterIsFork(true)")

		isForkFalse, err := client.ListWorkflows(client, WithFilterIsFork(false))
		require.NoError(t, err)
		nonForkIDs := make(map[string]bool)
		for _, wf := range isForkFalse {
			assert.Empty(t, wf.ForkedFrom, "WithFilterIsFork(false) must only return non-forks")
			nonForkIDs[wf.ID] = true
		}
		assert.True(t, nonForkIDs[originalWorkflowID], "original workflow should be returned by WithFilterIsFork(false)")
		for _, fork := range forks {
			assert.False(t, nonForkIDs[fork.ID], "fork %s must be excluded by WithFilterIsFork(false)", fork.ID)
		}
	})

	t.Run("ForkNonExistentWorkflow", func(t *testing.T) {
		nonExistentWorkflowID := "non-existent-workflow-for-fork"

		// Try to fork a non-existent workflow
		_, err := client.ForkWorkflow(client, ForkWorkflowInput{
			OriginalWorkflowID: nonExistentWorkflowID,
			StartStep:          1,
		})
		require.Error(t, err, "expected error when forking non-existent workflow, but got none")

		// Verify error type
		dbosErr, ok := err.(*Error)
		require.True(t, ok, "expected error to be of type *Error, got %T", err)

		assert.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code, "expected error code to be ErrorCodeNonExistentWorkflow")

		assert.Equal(t, nonExistentWorkflowID, dbosErr.WorkflowID, "expected WorkflowID to match")
	})

	// Verify all queue entries are cleaned up
	require.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after fork workflow tests")
}

func TestListWorkflows(t *testing.T) {
	// Setup server context. On pg we also exercise a non-default schema; on
	// sqlite there is no per-schema isolation so the default is used. The
	// filtering assertions below are schema-agnostic.
	databaseURL := backendDatabaseURL(t)
	resetTestDatabase(t, databaseURL)

	customSchema := "dbos_list_test"
	if useSqliteBackend() {
		customSchema = ""
	}
	serverCtx, err := NewContext(context.Background(), Config{
		DatabaseURL:    databaseURL,
		AppName:        "test-list-workflows",
		DatabaseSchema: customSchema,
	})
	require.NoError(t, err)
	require.NotNil(t, serverCtx)

	// Register cleanup for server context
	t.Cleanup(func() {
		if serverCtx != nil {
			Shutdown(serverCtx, 30*time.Second)
		}
	})

	// Create queues for communication (second queue used for multi-value filter tests)
	queue, err := RegisterQueue(serverCtx, "list-workflows-queue")
	require.NoError(t, err)
	queue2, err := RegisterQueue(serverCtx, "list-workflows-queue-2")
	require.NoError(t, err)

	// Simple test workflow
	type testInput struct {
		Value int
		ID    string
	}

	simpleWorkflow := func(ctx Context, input testInput) (string, error) {
		if input.Value < 0 {
			return "", fmt.Errorf("negative value: %d", input.Value)
		}
		return fmt.Sprintf("result-%d-%s", input.Value, input.ID), nil
	}
	otherWorkflow := func(ctx Context, input testInput) (string, error) {
		if input.Value < 0 {
			return "", fmt.Errorf("negative value: %d", input.Value)
		}
		return fmt.Sprintf("result-%d-%s", input.Value, input.ID), nil
	}
	RegisterWorkflow(serverCtx, simpleWorkflow, WithWorkflowName("SimpleWorkflow"))
	RegisterWorkflow(serverCtx, otherWorkflow, WithWorkflowName("OtherWorkflow"))

	// Parent/child workflows for WithFilterParentWorkflowID filter test
	childWfForListTest := func(ctx Context, input string) (string, error) { return input, nil }
	parentWfForListTest := func(ctx Context, _ string) (string, error) {
		h, err := RunWorkflow(ctx, childWfForListTest, "child-input")
		if err != nil {
			return "", err
		}
		return h.GetResult()
	}
	RegisterWorkflow(serverCtx, childWfForListTest, WithWorkflowName("ChildForListTest"))
	RegisterWorkflow(serverCtx, parentWfForListTest, WithWorkflowName("ParentForListTest"))

	// Launch server
	err = Launch(serverCtx)
	require.NoError(t, err)

	// Setup client with same custom schema
	config := ClientConfig{
		DatabaseURL:    databaseURL,
		DatabaseSchema: customSchema,
	}
	client, err := NewClient(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(func() {
		if client != nil {
			client.Shutdown(client, 30*time.Second)
		}
	})

	t.Run("ListWorkflowsFiltering", func(t *testing.T) {
		var workflowIDs []string
		var handles []WorkflowHandle[string]

		// Record start time for filtering tests
		testStartTime := time.Now()

		// Boundary between the test-batch-* and test-other-* workflows, observed
		// rather than derived from the sleep cadence below: enqueue latency (notably
		// on CockroachDB) makes wall-clock arithmetic unreliable.
		var firstHalfTime time.Time

		// Start 10 workflows at 100ms intervals with different patterns
		for i := range 10 {
			var workflowID string
			var handle WorkflowHandle[string]

			if i < 5 {
				// First 5 workflows: use prefix "test-batch-" and succeed
				workflowID = fmt.Sprintf("test-batch-%d", i)
				handle, err = Enqueue[string, testInput](client, queue.GetName(), "SimpleWorkflow", testInput{Value: i, ID: fmt.Sprintf("success-%d", i)},
					WithEnqueueWorkflowID(workflowID),
					WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
			} else {
				// Last 5 workflows: use prefix "test-other-" and some will fail
				workflowID = fmt.Sprintf("test-other-%d", i)
				value := i
				if i >= 8 {
					value = -i // These will fail
				}
				handle, err = Enqueue[string, testInput](client, queue.GetName(), "SimpleWorkflow", testInput{Value: value, ID: fmt.Sprintf("test-%d", i)},
					WithEnqueueWorkflowID(workflowID),
					WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
			}

			require.NoError(t, err, "failed to enqueue workflow %d", i)

			workflowIDs = append(workflowIDs, workflowID)
			handles = append(handles, handle)

			// Wait 100ms between workflow starts
			time.Sleep(100 * time.Millisecond)
		}

		// The boundary between the two halves, on the database's clock like the created_at
		// stamps it is compared with: just before test-other-5's, which WithFilterCreatedBefore
		// includes.
		boundaryStatus, err := handles[5].GetStatus()
		require.NoError(t, err, "failed to get the status of workflow 5")
		firstHalfTime = boundaryStatus.CreatedAt.Add(-time.Millisecond)

		// Wait for all workflows to complete
		for i, handle := range handles {
			_, err := handle.GetResult()
			if i < 8 {
				// First 8 should succeed
				require.NoError(t, err, "workflow %d should have succeeded", i)
			} else {
				// Last 2 should fail
				require.Error(t, err, "workflow %d should have failed", i)
			}
		}

		// Run 2 workflows with different name (OtherWorkflow) for multi-name filter test
		for i := range 2 {
			h, err := Enqueue[string, testInput](client, queue.GetName(), "OtherWorkflow", testInput{Value: i, ID: fmt.Sprintf("other-%d", i)},
				WithEnqueueWorkflowID(fmt.Sprintf("test-other-name-%d", i)),
				WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
			require.NoError(t, err, "failed to enqueue OtherWorkflow %d", i)
			_, err = h.GetResult()
			require.NoError(t, err, "OtherWorkflow %d should succeed", i)
		}

		// Run 2 workflows on second queue for multi-queue filter test
		for i := range 2 {
			h, err := Enqueue[string, testInput](client, queue2.GetName(), "SimpleWorkflow", testInput{Value: 100 + i, ID: fmt.Sprintf("q2-%d", i)},
				WithEnqueueWorkflowID(fmt.Sprintf("test-queue2-%d", i)),
				WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
			require.NoError(t, err, "failed to enqueue to queue2 %d", i)
			_, err = h.GetResult()
			require.NoError(t, err, "queue2 workflow %d should succeed", i)
		}

		// Test 1: List all workflows (no filters)
		allWorkflows, err := client.ListWorkflows(client)
		require.NoError(t, err, "failed to list all workflows")
		assert.GreaterOrEqual(t, len(allWorkflows), 14, "expected at least 14 workflows (10 initial + 2 OtherWorkflow + 2 on queue2)")

		for _, wf := range allWorkflows {
			// These fields should exist (may be zero/empty for some workflows)
			// Timeout and Deadline are time.Duration and time.Time, so they're always present
			_ = wf.Timeout
			_ = wf.Deadline
			_ = wf.DeduplicationID
			_ = wf.Priority
			_ = wf.QueuePartitionKey
			_ = wf.ForkedFrom
		}

		// Test 2: Filter by workflow IDs
		expectedIDs := workflowIDs[:3]
		specificWorkflows, err := client.ListWorkflows(client, WithFilterWorkflowIDs(expectedIDs...))
		require.NoError(t, err, "failed to list workflows by IDs")
		assert.Len(t, specificWorkflows, 3, "expected 3 workflows")
		// Verify returned workflow IDs match expected
		returnedIDs := make(map[string]bool)
		for _, wf := range specificWorkflows {
			returnedIDs[wf.ID] = true
		}
		for _, expectedID := range expectedIDs {
			assert.True(t, returnedIDs[expectedID], "expected workflow ID %s not found in results", expectedID)
		}

		// Test 3: Filter by workflow ID prefix
		batchWorkflows, err := client.ListWorkflows(client, WithFilterWorkflowIDPrefix("test-batch-"))
		require.NoError(t, err, "failed to list workflows by prefix")
		assert.Len(t, batchWorkflows, 5, "expected 5 batch workflows")
		// Verify all returned workflow IDs have the correct prefix
		for _, wf := range batchWorkflows {
			assert.True(t, strings.HasPrefix(wf.ID, "test-batch-"), "workflow ID %s does not have expected prefix 'test-batch-'", wf.ID)
		}

		// Test 4: Filter by status - SUCCESS
		successWorkflows, err := client.ListWorkflows(client,
			WithFilterWorkflowIDPrefix("test-"), // Only our test workflows
			WithFilterStatus(WorkflowStatusSuccess))
		require.NoError(t, err, "failed to list successful workflows")
		assert.Len(t, successWorkflows, 12, "expected 12 successful workflows (8 initial + 2 OtherWorkflow + 2 queue2)")
		// Verify all returned workflows have SUCCESS status
		for _, wf := range successWorkflows {
			assert.Equal(t, WorkflowStatusSuccess, wf.Status, "workflow %s has unexpected status", wf.ID)
		}

		// Test 5: Filter by status - ERROR
		errorWorkflows, err := client.ListWorkflows(client,
			WithFilterWorkflowIDPrefix("test-"),
			WithFilterStatus(WorkflowStatusError))
		require.NoError(t, err, "failed to list error workflows")
		assert.Len(t, errorWorkflows, 2, "expected 2 error workflows")
		// Verify all returned workflows have ERROR status
		for _, wf := range errorWorkflows {
			assert.Equal(t, WorkflowStatusError, wf.Status, "workflow %s has unexpected status", wf.ID)
		}

		// Test 6: Filter by time range - the 5 test-batch-* workflows
		firstHalfWorkflows, err := client.ListWorkflows(client,
			WithFilterWorkflowIDPrefix("test-"),
			WithFilterCreatedBefore(firstHalfTime))
		require.NoError(t, err, "failed to list first half workflows by time range")
		assert.Len(t, firstHalfWorkflows, 5, "expected 5 workflows in first half time range")

		// Test 6b: Filter by time range - workflows started at or after firstHalfTime
		secondHalfWorkflows, err := client.ListWorkflows(client,
			WithFilterWorkflowIDPrefix("test-"),
			WithFilterCreatedAfter(firstHalfTime))
		require.NoError(t, err, "failed to list second half workflows by time range")
		assert.Len(t, secondHalfWorkflows, 9, "expected 9 workflows in second half (5 test-other-5..9 + 2 test-other-name + 2 test-queue2)")

		// Test 7: Test sorting order (ascending - default)
		ascWorkflows, err := client.ListWorkflows(client,
			WithFilterWorkflowIDPrefix("test-"))
		require.NoError(t, err, "failed to list workflows ascending")

		// Test 8: Test sorting order (descending)
		descWorkflows, err := client.ListWorkflows(client,
			WithFilterWorkflowIDPrefix("test-"),
			WithFilterSortDesc())
		require.NoError(t, err, "failed to list workflows descending")

		// Verify sorting - workflows should be ordered by creation time
		// First workflow in desc should be last in asc (latest created)
		assert.Equal(t, ascWorkflows[len(ascWorkflows)-1].ID, descWorkflows[0].ID, "sorting verification failed: asc last != desc first")
		// Last workflow in desc should be first in asc (earliest created)
		assert.Equal(t, ascWorkflows[0].ID, descWorkflows[len(descWorkflows)-1].ID, "sorting verification failed: asc first != desc last")

		// Verify ascending order: each workflow should be created at or after the previous
		for i := 1; i < len(ascWorkflows); i++ {
			assert.False(t, ascWorkflows[i].CreatedAt.Before(ascWorkflows[i-1].CreatedAt), "ascending order violation: workflow at index %d created before previous", i)
		}

		// Verify descending order: each workflow should be created at or before the previous
		for i := 1; i < len(descWorkflows); i++ {
			assert.False(t, descWorkflows[i].CreatedAt.After(descWorkflows[i-1].CreatedAt), "descending order violation: workflow at index %d created after previous", i)
		}

		// Test 9: Test limit and offset
		limitedWorkflows, err := client.ListWorkflows(client,
			WithFilterWorkflowIDPrefix("test-"),
			WithFilterLimit(5))
		require.NoError(t, err, "failed to list workflows with limit")
		assert.Len(t, limitedWorkflows, 5, "expected 5 workflows with limit")
		// Verify we got the first 5 workflows (earliest created)
		expectedFirstFive := ascWorkflows[:5]
		for i, wf := range limitedWorkflows {
			assert.Equal(t, expectedFirstFive[i].ID, wf.ID, "limited workflow at index %d: unexpected ID", i)
		}

		offsetWorkflows, err := client.ListWorkflows(client,
			WithFilterWorkflowIDPrefix("test-"),
			WithFilterOffset(5),
			WithFilterLimit(3))
		require.NoError(t, err, "failed to list workflows with offset")
		assert.Len(t, offsetWorkflows, 3, "expected 3 workflows with offset")
		// Verify we got workflows 5, 6, 7 from the ascending list
		expectedOffsetThree := ascWorkflows[5:8]
		for i, wf := range offsetWorkflows {
			assert.Equal(t, expectedOffsetThree[i].ID, wf.ID, "offset workflow at index %d: unexpected ID", i)
		}

		// Offset without a limit: SQLite rejects a bare OFFSET, so this exercises
		// the dialect's "no limit" sentinel. Expect all workflows after the first 5.
		offsetNoLimitWorkflows, err := client.ListWorkflows(client,
			WithFilterWorkflowIDPrefix("test-"),
			WithFilterOffset(5))
		require.NoError(t, err, "failed to list workflows with offset and no limit")
		expectedOffsetNoLimit := ascWorkflows[5:]
		require.Len(t, offsetNoLimitWorkflows, len(expectedOffsetNoLimit), "unexpected workflow count with offset and no limit")
		for i, wf := range offsetNoLimitWorkflows {
			assert.Equal(t, expectedOffsetNoLimit[i].ID, wf.ID, "offset-no-limit workflow at index %d: unexpected ID", i)
		}

		// Test 10: Test input/output loading
		noDataWorkflows, err := client.ListWorkflows(client,
			WithFilterWorkflowIDs(workflowIDs[:2]...),
			WithFilterLoadInput(false),
			WithFilterLoadOutput(false))
		require.NoError(t, err, "failed to list workflows without data")
		assert.Len(t, noDataWorkflows, 2, "expected 2 workflows without data")

		// Verify input/output are not loaded
		for _, wf := range noDataWorkflows {
			assert.Nil(t, wf.Input, "expected input to be nil when LoadInput=false")
			assert.Nil(t, wf.Output, "expected output to be nil when LoadOutput=false")
		}

		// Test 11: Filter by multiple workflow ID prefixes (slice option)
		multiPrefixWorkflows, err := client.ListWorkflows(client, WithFilterWorkflowIDPrefix("test-batch-", "test-other-"))
		require.NoError(t, err, "failed to list workflows by multiple prefixes")
		// Matches test-batch-0..4 (5) + test-other-5..9 (5) + test-other-name-0,1 (2) = 12
		assert.Len(t, multiPrefixWorkflows, 12, "expected 12 workflows matching either prefix")
		for _, wf := range multiPrefixWorkflows {
			assert.True(t, strings.HasPrefix(wf.ID, "test-batch-") || strings.HasPrefix(wf.ID, "test-other-"),
				"workflow ID %s should have one of the prefixes", wf.ID)
		}

		// Test 12: Filter by multiple workflow names (slice option)
		multiNameWorkflows, err := client.ListWorkflows(client, WithFilterName("SimpleWorkflow", "OtherWorkflow"))
		require.NoError(t, err, "failed to list workflows by multiple names")
		assert.Len(t, multiNameWorkflows, 14, "expected 14 workflows (10 SimpleWorkflow + 2 OtherWorkflow + 2 SimpleWorkflow on queue2)")
		namesSeen := make(map[string]int)
		for _, wf := range multiNameWorkflows {
			if wf.Name != "" {
				namesSeen[wf.Name]++
			}
		}
		assert.GreaterOrEqual(t, namesSeen["SimpleWorkflow"], 12, "expected at least 12 SimpleWorkflow")
		assert.GreaterOrEqual(t, namesSeen["OtherWorkflow"], 2, "expected at least 2 OtherWorkflow")

		// Test 13: Filter by multiple queue names (slice option)
		multiQueueWorkflows, err := client.ListWorkflows(client, WithFilterQueueName(queue.GetName(), queue2.GetName()))
		require.NoError(t, err, "failed to list workflows by multiple queues")
		assert.Len(t, multiQueueWorkflows, 14, "expected 14 workflows (12 on queue + 2 on queue2)")
		queuesSeen := make(map[string]int)
		for _, wf := range multiQueueWorkflows {
			if wf.QueueName != "" {
				queuesSeen[wf.QueueName]++
			}
		}
		assert.GreaterOrEqual(t, queuesSeen[queue.GetName()], 12, "expected at least 12 workflows on first queue")
		assert.GreaterOrEqual(t, queuesSeen[queue2.GetName()], 2, "expected at least 2 workflows on second queue")

		// Test 14: Filter by parent workflow ID (child ID is parentID-0 for first step)
		parentID := "list-test-parent-id"
		parentHandle, err := Enqueue[string, string](client, queue.GetName(), "ParentForListTest", "ignored",
			WithEnqueueWorkflowID(parentID),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err, "failed to enqueue parent workflow")
		_, err = parentHandle.GetResult()
		require.NoError(t, err, "parent workflow should succeed")
		assert.Equal(t, parentID, parentHandle.GetWorkflowID(), "parent should have requested workflow ID")
		expectedChildID := parentID + "-0"
		childWorkflows, err := client.ListWorkflows(client, WithFilterParentWorkflowID(parentID))
		require.NoError(t, err, "failed to list workflows by parent ID")
		assert.Len(t, childWorkflows, 1, "expected one child workflow")
		assert.Equal(t, parentID, childWorkflows[0].ParentWorkflowID, "child should have ParentWorkflowID set")
		assert.Equal(t, expectedChildID, childWorkflows[0].ID, "child workflow ID should be parentID-0")
		// Filter with nonexistent parent returns empty
		nonexistent, err := client.ListWorkflows(client, WithFilterParentWorkflowID("nonexistent-parent-id"))
		require.NoError(t, err)
		assert.Len(t, nonexistent, 0)

		// Test 15: Filter by presence of a parent workflow
		withParent, err := client.ListWorkflows(client, WithFilterHasParent(true))
		require.NoError(t, err, "failed to list workflows with a parent")
		foundChild := false
		for _, wf := range withParent {
			assert.NotEmpty(t, wf.ParentWorkflowID, "WithFilterHasParent(true) must only return workflows with a parent")
			if wf.ID == expectedChildID {
				foundChild = true
			}
		}
		assert.True(t, foundChild, "expected child workflow in WithFilterHasParent(true) results")
		withoutParent, err := client.ListWorkflows(client, WithFilterHasParent(false))
		require.NoError(t, err, "failed to list workflows without a parent")
		for _, wf := range withoutParent {
			assert.Empty(t, wf.ParentWorkflowID, "WithFilterHasParent(false) must only return workflows without a parent")
		}

		// Test 16: completed_at is populated for terminal workflows and supports range filters
		completedChild, err := client.ListWorkflows(client, WithFilterWorkflowIDs(expectedChildID))
		require.NoError(t, err)
		require.Len(t, completedChild, 1)
		require.False(t, completedChild[0].CompletedAt.IsZero(), "completed workflow should have CompletedAt set")
		afterStart, err := client.ListWorkflows(client, WithFilterParentWorkflowID(parentID), WithFilterCompletedAfter(testStartTime))
		require.NoError(t, err)
		assert.Len(t, afterStart, 1, "child completed after test start should be returned")
		beforeStart, err := client.ListWorkflows(client, WithFilterParentWorkflowID(parentID), WithFilterCompletedBefore(testStartTime))
		require.NoError(t, err)
		assert.Len(t, beforeStart, 0, "no child completed before test start")

		// Test 17: dequeued_after/before filter on started_at (the parent was
		// enqueued, so it has a started_at; direct child workflows do not).
		dequeuedAfter, err := client.ListWorkflows(client, WithFilterWorkflowIDs(parentID), WithFilterDequeuedAfter(testStartTime))
		require.NoError(t, err)
		assert.Len(t, dequeuedAfter, 1, "parent dequeued after test start should be returned")
		dequeuedBefore, err := client.ListWorkflows(client, WithFilterWorkflowIDs(parentID), WithFilterDequeuedBefore(testStartTime))
		require.NoError(t, err)
		assert.Len(t, dequeuedBefore, 0, "parent not dequeued before test start")

		// Test 18: Workflow ID prefixes are literal: "_" and "%" are not
		// wildcards, backslashes are literal, and case must match.
		for _, id := range []string{`customer_1-job`, `customerA1-job`, `customer%2-job`, `customerZZ2-job`, `back\slash-job`, `backXslash-job`, `Batch-1`, `batch-2`} {
			h, err := RunWorkflow(serverCtx, simpleWorkflow, testInput{Value: 1, ID: id}, WithWorkflowID(id))
			require.NoError(t, err, "failed to run workflow %s", id)
			_, err = h.GetResult()
			require.NoError(t, err, "workflow %s should succeed", id)
		}
		for prefix, want := range map[string]string{
			`customer_1`: `customer_1-job`,
			`customer%2`: `customer%2-job`,
			`back\slash`: `back\slash-job`,
			`Batch-`:     `Batch-1`,
			`batch-`:     `batch-2`,
		} {
			literal, err := client.ListWorkflows(client, WithFilterWorkflowIDPrefix(prefix))
			require.NoError(t, err, "failed to list workflows by prefix %q", prefix)
			require.Len(t, literal, 1, "prefix %q", prefix)
			assert.Equal(t, want, literal[0].ID)
		}
	})

	t.Run("ListWorkflowsByObject", func(t *testing.T) {
		// Nothing serves this queue: the rows stay ENQUEUED.
		const objectQueue = "list-object-queue"
		enqueue := func(objectName, objectID string) string {
			handle, err := Enqueue[string](client, objectQueue, "Inbox.receive", "hi", WithEnqueueObject(objectName, objectID))
			require.NoError(t, err)
			return handle.GetWorkflowID()
		}
		inboxI1, inboxI2, outboxI1 := enqueue("Inbox", "i1"), enqueue("Inbox", "i2"), enqueue("Outbox", "i1")
		idsOf := func(listed []WorkflowStatus) []string {
			ids := make([]string, len(listed))
			for i, wf := range listed {
				ids[i] = wf.ID
			}
			return ids
		}
		for _, lister := range []Client{serverCtx, client} {
			for _, tc := range []struct {
				name string
				opts []ListWorkflowsOption
				want []string
			}{
				{"name and ID", []ListWorkflowsOption{WithFilterObjectName("Inbox"), WithFilterObjectID("i1")}, []string{inboxI1}},
				{"name", []ListWorkflowsOption{WithFilterObjectName("Inbox")}, []string{inboxI1, inboxI2}},
				{"an ID alone matches every type", []ListWorkflowsOption{WithFilterObjectID("i1")}, []string{inboxI1, outboxI1}},
				{"names", []ListWorkflowsOption{WithFilterObjectName("Inbox", "Outbox")}, []string{inboxI1, inboxI2, outboxI1}},
				{"IDs", []ListWorkflowsOption{WithFilterObjectID("i1", "i2")}, []string{inboxI1, inboxI2, outboxI1}},
				{"an empty name list filters nothing", []ListWorkflowsOption{WithFilterObjectName(), WithFilterObjectID("i1")}, []string{inboxI1, outboxI1}},
				{"an empty ID list filters nothing", []ListWorkflowsOption{WithFilterObjectName("Inbox"), WithFilterObjectID()}, []string{inboxI1, inboxI2}},
				{"queued", []ListWorkflowsOption{WithFilterQueuesOnly(), WithFilterObjectName("Inbox"), WithFilterObjectID("i2")}, []string{inboxI2}},
				{"no match", []ListWorkflowsOption{WithFilterObjectID("i3")}, []string{}},
			} {
				listed, err := ListWorkflows(lister, tc.opts...)
				require.NoError(t, err, tc.name)
				assert.ElementsMatch(t, tc.want, idsOf(listed), tc.name)
			}
			byID, err := ListWorkflows(lister, WithFilterObjectID("i1"), WithFilterLoadInput(false), WithFilterLoadOutput(false))
			require.NoError(t, err)
			objects := make(map[string]string, len(byID))
			for _, wf := range byID {
				objects[wf.ID] = wf.ObjectName + "/" + wf.ObjectID
			}
			assert.Equal(t, map[string]string{inboxI1: "Inbox/i1", outboxI1: "Outbox/i1"}, objects)
		}
		require.NoError(t, CancelWorkflows(client, []string{inboxI1, inboxI2, outboxI1}))
	})
	// Verify all queue entries are cleaned up
	require.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after list workflows tests")
}

func TestGetWorkflowSteps(t *testing.T) {
	// Setup server context
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Create queue for communication
	queue, err := RegisterQueue(serverCtx, "get-workflow-steps-queue")
	require.NoError(t, err)

	// Workflow with one step
	stepFunction := func(ctx context.Context) (string, error) {
		return "abc", nil
	}

	testWorkflow := func(ctx Context, input string) (string, error) {
		result, err := RunAsStep(ctx, stepFunction, WithStepName("TestStep"))
		if err != nil {
			return "", err
		}
		return result, nil
	}
	RegisterWorkflow(serverCtx, testWorkflow, WithWorkflowName("TestWorkflow"))

	runStepsOfEveryKind := registerStepsOfEveryKind(serverCtx, "ListedStepsOfEveryKind")

	// A workflow that lists another's steps from its body, keeping each run's listing
	var listingMu sync.Mutex
	var listings [][]StepInfo
	listingWorkflow := func(ctx Context, targetID string) (string, error) {
		steps, err := GetWorkflowSteps(ctx, targetID)
		if err != nil {
			return "", err
		}
		listingMu.Lock()
		listings = append(listings, steps)
		listingMu.Unlock()
		return fmt.Sprint(len(steps)), nil
	}
	RegisterWorkflow(serverCtx, listingWorkflow, WithWorkflowName("StepsListingWorkflow"))

	// Launch server
	err = Launch(serverCtx)
	require.NoError(t, err)

	// Setup client
	databaseURL := backendDatabaseURL(t)
	config := ClientConfig{
		DatabaseURL: databaseURL,
	}
	client, err := NewClient(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(func() {
		if client != nil {
			client.Shutdown(client, 30*time.Second)
		}
	})

	// Enqueue and run the workflow
	workflowID := "test-get-workflow-steps"
	handle, err := Enqueue[string, string](client, queue.GetName(), "TestWorkflow", "test-input", WithEnqueueWorkflowID(workflowID))
	require.NoError(t, err)

	// Wait for workflow to complete
	result, err := handle.GetResult()
	require.NoError(t, err)
	assert.Equal(t, "abc", result)

	// A client loads step outputs by default; this call turns them off
	stepsWithOutput, err := client.GetWorkflowSteps(client, workflowID, WithStepsLoadOutput(false))
	require.NoError(t, err)
	require.Len(t, stepsWithOutput, 1, "expected exactly 1 step")

	step := stepsWithOutput[0]
	assert.Equal(t, 0, step.StepID, "expected step ID to be 0")
	assert.Equal(t, "TestStep", step.StepName, "expected step name to be set")
	assert.Nil(t, step.Error, "expected no error in step")
	assert.Equal(t, "", step.ChildWorkflowID, "expected no child workflow ID")

	// Verify timestamps are present
	assert.False(t, step.StartedAt.IsZero(), "expected step to have StartedAt timestamp")
	assert.False(t, step.CompletedAt.IsZero(), "expected step to have CompletedAt timestamp")
	assert.True(t, step.CompletedAt.After(step.StartedAt) || step.CompletedAt.Equal(step.StartedAt), "expected CompletedAt to be after or equal to StartedAt")

	// Verify the output wasn't loaded
	require.Nil(t, step.Output, "expected output not to be loaded")

	// Verify all queue entries are cleaned up
	require.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after get workflow steps test")

	t.Run("AListingInAWorkflowReplays", func(t *testing.T) {
		targetID := runStepsOfEveryKind(t)
		handle, err := RunWorkflow(serverCtx, listingWorkflow, targetID)
		require.NoError(t, err)
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Equal(t, "4", result)
		steps, err := GetWorkflowSteps(serverCtx, handle.GetWorkflowID())
		require.NoError(t, err)
		assert.Equal(t, []string{"DBOS.getWorkflowSteps"}, stepNames(steps))
		assert.Equal(t, result, rerunInPlace[string](t, serverCtx, handle.GetWorkflowID()))

		listingMu.Lock()
		defer listingMu.Unlock()
		require.Len(t, listings, 2, "the first run and the replay")
		assertSameSteps(t, listings[0], listings[1])
	})

	t.Run("AnEarlierRecordWithoutErrorsDecodes", func(t *testing.T) {
		// A DBOS.getWorkflowSteps output as recorded before StepRow had JSON methods
		old := `[{"function_id":0,"function_name":"OutputStep","output":"\"abc\"","started_at":"2026-12-01T10:00:00Z","completed_at":"2026-12-01T10:00:01Z","serialization":"DBOS_JSON"},` +
			`{"function_id":1,"function_name":"ChildStep","child_workflow_id":"child-1","started_at":"2026-12-01T10:00:00Z","completed_at":"2026-12-01T10:00:01Z"}]`
		started := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
		output := `"abc"`
		want := []sysdb.StepRow{
			{StepID: 0, StepName: "OutputStep", Output: &output, StartedAt: started, CompletedAt: started.Add(time.Second), Serialization: "DBOS_JSON"},
			{StepID: 1, StepName: "ChildStep", ChildWorkflowID: "child-1", StartedAt: started, CompletedAt: started.Add(time.Second)},
		}
		// Native JSON records are base64; a portable workflow's are the JSON itself
		stored := map[string]string{"DBOS_JSON": base64.StdEncoding.EncodeToString([]byte(old)), PortableSerializerName: old}
		for serialization, record := range stored {
			decoder, err := resolveDecoder[[]sysdb.StepRow](serialization, nil)
			require.NoError(t, err)
			rows, err := decoder.Decode(&record)
			require.NoError(t, err, serialization)
			assert.Equal(t, want, rows, serialization)
		}
	})
}

// clientReadStreamFunc is a function type that reads from a stream using a client and returns values, closed status, and error
type clientReadStreamFunc func(c Client, workflowID string, key string) ([]string, bool, error)

// syncClientReadStream wraps ClientReadStream for use in test table
func syncClientReadStream(c Client, workflowID string, key string) ([]string, bool, error) {
	return ReadStream[string](c, workflowID, key)
}

// asyncClientReadStream wraps ClientReadStreamAsync and collects values for use in test table
func asyncClientReadStream(c Client, workflowID string, key string) ([]string, bool, error) {
	ch, err := ReadStreamAsync[string](c, workflowID, key)
	if err != nil {
		return nil, false, err
	}
	return collectStreamValues(ch)
}

func TestClientReadStream(t *testing.T) {
	// Setup server context
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Create queue for communication
	queue, err := RegisterQueue(serverCtx, "read-stream-queue")
	require.NoError(t, err)

	// Workflow that writes to a stream
	streamWriterWorkflow := func(ctx Context, input struct {
		StreamKey string
		Values    []string
	}) (string, error) {
		// Write values to stream
		for _, value := range input.Values {
			if err := WriteStream(ctx, input.StreamKey, value); err != nil {
				return "", err
			}
		}
		return "done", nil
	}
	RegisterWorkflow(serverCtx, streamWriterWorkflow, WithWorkflowName("StreamWriterWorkflow"))

	// Launch server
	err = Launch(serverCtx)
	require.NoError(t, err)

	// Setup client
	databaseURL := backendDatabaseURL(t)
	config := ClientConfig{
		DatabaseURL: databaseURL,
	}
	client, err := NewClient(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(func() {
		if client != nil {
			client.Shutdown(client, 30*time.Second)
		}
	})

	// Test table for sync and async versions
	readFuncs := map[string]clientReadStreamFunc{
		"Sync":  syncClientReadStream,
		"Async": asyncClientReadStream,
	}

	for name, readFunc := range readFuncs {
		t.Run(name, func(t *testing.T) {
			streamKey := "test-client-stream"
			workflowID := "test-read-stream-workflow-" + name
			testValues := []string{"value1", "value2", "value3"}

			// Enqueue and run the writer workflow
			handle, err := Enqueue[string](client, queue.GetName(), "StreamWriterWorkflow", struct {
				StreamKey string
				Values    []string
			}{
				StreamKey: streamKey,
				Values:    testValues,
			}, WithEnqueueWorkflowID(workflowID))
			require.NoError(t, err, "failed to enqueue stream writer workflow")

			// Wait for workflow to complete
			result, err := handle.GetResult()
			require.NoError(t, err, "failed to get result from writer workflow")
			assert.Equal(t, "done", result)

			// Read from the stream using client
			values, closed, err := readFunc(client, workflowID, streamKey)
			require.NoError(t, err, "failed to read stream from client")
			assert.Equal(t, testValues, values, "expected stream values to match")
			assert.True(t, closed, "expected stream to be closed when workflow terminates")

			// Verify all queue entries are cleaned up
			require.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after read stream test")
		})
	}
}

func TestClientReadStreamAsyncGoroutineLeak(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: false, checkLeaks: true})

	// Workflow that writes values then blocks waiting for a message, keeping it PENDING
	blockingStreamWorkflow := func(ctx Context, streamKey string) (string, error) {
		for _, v := range []string{"value1", "value2", "value3"} {
			if err := WriteStream(ctx, streamKey, v); err != nil {
				return "", err
			}
		}
		// Block until a message arrives (long timeout keeps workflow PENDING)
		Recv[string](ctx, "unblock", 10*time.Minute) //nolint:errcheck
		return "done", nil
	}
	RegisterWorkflow(serverCtx, blockingStreamWorkflow, WithWorkflowName("BlockingStreamWorkflow"))
	require.NoError(t, Launch(serverCtx))

	databaseURL := backendDatabaseURL(t)
	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: databaseURL})
	require.NoError(t, err)
	t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })

	streamKey := "test-client-leak-stream"
	handle, err := RunWorkflow(serverCtx, blockingStreamWorkflow, streamKey)
	require.NoError(t, err)

	ch, err := ReadStreamAsync[string](client, handle.GetWorkflowID(), streamKey)
	require.NoError(t, err)

	// Read one value then abandon the channel — goroutine must exit on client shutdown
	streamValue := <-ch
	require.NoError(t, streamValue.Err)
	require.Equal(t, "value1", streamValue.Value)

	// Cancel the workflow so it doesn't keep running after the test
	require.NoError(t, CancelWorkflow(serverCtx, handle.GetWorkflowID()))
}

// TestDebouncerClient tests the DebouncerClient functionality using a Client interface
func TestDebouncerClient(t *testing.T) {
	// Setup server context - this will process tasks
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Set internal queue polling interval to 10ms for faster tests
	serverCtx.(*dbosContext).queueRunner.internalQueues[0].basePollingInterval = 10 * time.Millisecond
	serverCtx.(*dbosContext).queueRunner.reconcileInterval = 50 * time.Millisecond

	// Register test workflow with a custom name
	debounceTestWorkflow := func(ctx Context, input string) (string, error) {
		return input, nil
	}
	RegisterWorkflow(serverCtx, debounceTestWorkflow, WithWorkflowName("DebounceTestWorkflow"))

	// Launch the server context to start processing tasks
	err := Launch(serverCtx)
	require.NoError(t, err)

	// Setup client
	databaseURL := backendDatabaseURL(t)
	config := ClientConfig{
		DatabaseURL: databaseURL,
	}
	client, err := NewClient(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(func() {
		if client != nil {
			client.Shutdown(client, 30*time.Second)
		}
	})

	// Create debouncer clients
	debouncer10sTimeout := NewDebouncerClient[string, string]("DebounceTestWorkflow", client, WithDebouncerTimeout(10*time.Second))
	debouncer200msTimeout := NewDebouncerClient[string, string]("DebounceTestWorkflow", client, WithDebouncerTimeout(200*time.Millisecond))

	t.Run("TestSingleDebounceCall", func(t *testing.T) {
		startTime := time.Now()
		handle, err := debouncer10sTimeout.Debounce("test-key-1", 500*time.Millisecond, "test-input-1")
		require.NoError(t, err, "failed to call Debounce")

		result, err := handle.GetResult(WithHandlePollingInterval(50 * time.Millisecond))
		require.NoError(t, err, "failed to get result")
		assert.Equal(t, "test-input-1", result, "result should match input")

		// Verify execution happened approximately 500ms after first call
		elapsed := time.Since(startTime)
		assert.GreaterOrEqual(t, elapsed, 500*time.Millisecond, "execution should take at least 450ms")
		assert.LessOrEqual(t, elapsed, 10*time.Second, "execution should take less than 10s")
	})

	t.Run("TestMultipleCallsPushBackAndLatestInput", func(t *testing.T) {
		// CockroachDB has longer notification latency due to polling. Only pg
		// backends expose a *pgxpool.Pool we can sniff; sqlite is never CRDB.
		isCockroach := false
		if pgxPool := PgxPool(serverCtx.(*dbosContext).systemDB.Pool()); pgxPool != nil {
			conn, err := pgxPool.Acquire(serverCtx)
			require.NoError(t, err)
			defer conn.Release()
			isCockroach = sysdb.IsCockroachDB(conn.Conn())
		}

		var delay time.Duration
		if isCockroach || useSqliteBackend() {
			// CRDB and sqlite both use polling for notifications. Each Debounce
			// call's Send + GetEvent ACK round-trip can take ~2s, so the debouncer
			// expires before the next call arrives. Bump the delay so the debouncer
			// stays alive across all 5 calls.
			delay = 5000 * time.Millisecond
		} else {
			delay = 200 * time.Millisecond
		}

		// Call Debounce 5 times
		key := "test-key-2"
		startTime := time.Now()

		// First call
		handle1, err := debouncer10sTimeout.Debounce(key, delay, "input-1")
		require.NoError(t, err, "failed to call Debounce (first call)")

		handle2, err := debouncer10sTimeout.Debounce(key, delay, "input-2")
		require.NoError(t, err, "failed to call Debounce (second call)")

		handle3, err := debouncer10sTimeout.Debounce(key, delay, "input-3")
		require.NoError(t, err, "failed to call Debounce (third call)")

		handle4, err := debouncer10sTimeout.Debounce(key, delay, "input-4")
		require.NoError(t, err, "failed to call Debounce (fourth call)")

		handle5, err := debouncer10sTimeout.Debounce(key, delay, "input-5")
		require.NoError(t, err, "failed to call Debounce (fifth call)")

		// All handles should refer to the same workflow ID
		assert.Equal(t, handle1.GetWorkflowID(), handle2.GetWorkflowID(), "all handles should refer to the same workflow ID")
		assert.Equal(t, handle1.GetWorkflowID(), handle3.GetWorkflowID(), "all handles should refer to the same workflow ID")
		assert.Equal(t, handle1.GetWorkflowID(), handle4.GetWorkflowID(), "all handles should refer to the same workflow ID")
		assert.Equal(t, handle1.GetWorkflowID(), handle5.GetWorkflowID(), "all handles should refer to the same workflow ID")

		result, err := handle5.GetResult(WithHandlePollingInterval(50 * time.Millisecond))
		require.NoError(t, err, "failed to get result")
		assert.Equal(t, "input-5", result, "result should match latest input")

		// Verify execution happened at least delay after first call
		elapsed := time.Since(startTime)
		assert.GreaterOrEqual(t, elapsed, delay, "execution should take at least delay")
		assert.LessOrEqual(t, elapsed, 10*time.Second+delay, "execution should take at most the debouncer timeout plus completion slack")
	})

	t.Run("TestDelayGreaterThanTimeout", func(t *testing.T) {
		// Call Debounce with delay=2s (greater than timeout of 200ms)
		startTime := time.Now()
		handle, err := debouncer200msTimeout.Debounce("test-key-4", 2*time.Second, "timeout-input")
		require.NoError(t, err, "failed to call Debounce with delay > timeout")

		result, err := handle.GetResult(WithHandlePollingInterval(50 * time.Millisecond))
		require.NoError(t, err, "failed to get result")
		assert.Equal(t, "timeout-input", result, "result should match input")

		// Verify execution happened at timeout (200ms), not delay (2s)
		elapsed := time.Since(startTime)
		assert.GreaterOrEqual(t, elapsed, 200*time.Millisecond, "execution should take at least 200ms")
		assert.LessOrEqual(t, elapsed, 2*time.Second, "execution should take less than 2s")
	})

	t.Run("TestDelayOverride", func(t *testing.T) {
		// First call: Debounce with a very long delay (creates debouncer workflow)
		key := "test-key-5"
		handle1, err := debouncer10sTimeout.Debounce(key, 10*time.Second, "first-input")
		require.NoError(t, err, "failed to call Debounce (first call)")

		// Second call: Debounce with delay=0 (should trigger immediate execution)
		startTime := time.Now()
		handle2, err := debouncer10sTimeout.Debounce(key, 0, "second-input")
		require.NoError(t, err, "failed to call Debounce (second call)")

		// Verify both handles refer to the same workflow ID
		assert.Equal(t, handle1.GetWorkflowID(), handle2.GetWorkflowID(), "both handles should refer to the same workflow ID")

		// Verify the second call completes immediately
		result, err := handle2.GetResult(WithHandlePollingInterval(50 * time.Millisecond))
		require.NoError(t, err, "failed to get result")
		assert.Equal(t, "second-input", result, "result should match latest input")

		elapsed := time.Since(startTime)
		assert.LessOrEqual(t, elapsed, 2*time.Second, "execution should happen immediately with delay=0")
	})

	t.Run("TestDifferentKeys", func(t *testing.T) {
		// Call Debounce with different keys - each should create a separate group
		handle1, err := debouncer10sTimeout.Debounce("different-key-1", 200*time.Millisecond, "input-key-1")
		require.NoError(t, err, "failed to call Debounce with first key")

		handle2, err := debouncer10sTimeout.Debounce("different-key-2", 200*time.Millisecond, "input-key-2")
		require.NoError(t, err, "failed to call Debounce with second key")

		handle3, err := debouncer10sTimeout.Debounce("different-key-3", 200*time.Millisecond, "input-key-3")
		require.NoError(t, err, "failed to call Debounce with third key")

		// All handles should have different workflow IDs
		assert.NotEqual(t, handle1.GetWorkflowID(), handle2.GetWorkflowID(), "different keys should create different workflow IDs")
		assert.NotEqual(t, handle2.GetWorkflowID(), handle3.GetWorkflowID(), "different keys should create different workflow IDs")
		assert.NotEqual(t, handle1.GetWorkflowID(), handle3.GetWorkflowID(), "different keys should create different workflow IDs")

		// Each handle should get its own input
		result1, err := handle1.GetResult(WithHandlePollingInterval(50 * time.Millisecond))
		require.NoError(t, err, "failed to get result from first handle")
		assert.Equal(t, "input-key-1", result1, "first handle should get its own input")

		result2, err := handle2.GetResult(WithHandlePollingInterval(50 * time.Millisecond))
		require.NoError(t, err, "failed to get result from second handle")
		assert.Equal(t, "input-key-2", result2, "second handle should get its own input")

		result3, err := handle3.GetResult(WithHandlePollingInterval(50 * time.Millisecond))
		require.NoError(t, err, "failed to get result from third handle")
		assert.Equal(t, "input-key-3", result3, "third handle should get its own input")
	})

	t.Run("TestDifferentKeysExecuteIndependently", func(t *testing.T) {
		// Call Debounce with different keys and verify they execute independently
		handle1, err := debouncer10sTimeout.Debounce("independent-key-1", 5*time.Second, "independent-1")
		require.NoError(t, err, "failed to call Debounce with first key")

		startTime2 := time.Now()
		handle2, err := debouncer10sTimeout.Debounce("independent-key-2", 200*time.Millisecond, "independent-2")
		require.NoError(t, err, "failed to call Debounce with second key")

		result2, err := handle2.GetResult(WithHandlePollingInterval(50 * time.Millisecond))
		require.NoError(t, err, "failed to get result from second handle")
		assert.Equal(t, "independent-2", result2, "second handle should get its own input")

		// Verify key-2 executed independently (should complete before the 5s delay of key-1)
		elapsed2 := time.Since(startTime2)
		assert.GreaterOrEqual(t, elapsed2, 200*time.Millisecond, "key-2 should execute after its delay")
		assert.Less(t, elapsed2, 5*time.Second, "key-2 should not be affected by key-1's delay")

		result1, err := handle1.GetResult(WithHandlePollingInterval(50 * time.Millisecond))
		require.NoError(t, err, "failed to get result from first handle")
		assert.Equal(t, "independent-1", result1, "first handle should get its own input")
	})
}

// TestDebouncerClientConfiguredInstance verifies that a client-side debouncer targets the
// workflow registration bound to a specific configured instance via WithDebouncerConfigName.
func TestDebouncerClientConfiguredInstance(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Set internal queue polling interval to 10ms for faster tests
	serverCtx.(*dbosContext).queueRunner.internalQueues[0].basePollingInterval = 10 * time.Millisecond

	// Two configured instances of the same workflow method, sharing a custom name
	slackNotifier := &configuredNotifier{channel: "slack"}
	emailNotifier := &configuredNotifier{channel: "email"}
	RegisterWorkflow(serverCtx, slackNotifier.Send, WithWorkflowName("NotifierWorkflow"), WithInstance(slackNotifier))
	RegisterWorkflow(serverCtx, emailNotifier.Send, WithWorkflowName("NotifierWorkflow"), WithInstance(emailNotifier))

	err := Launch(serverCtx)
	require.NoError(t, err)

	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() {
		if client != nil {
			client.Shutdown(client, 30*time.Second)
		}
	})

	// The config name routes the debounced workflow to the matching registered instance
	for _, inst := range []*configuredNotifier{slackNotifier, emailNotifier} {
		debouncer := NewDebouncerClient[string, string]("NotifierWorkflow", client,
			WithDebouncerTimeout(10*time.Second),
			WithDebouncerConfigName(inst.channel))

		handle, err := debouncer.Debounce("instance-key-"+inst.channel, 100*time.Millisecond, "hi")
		require.NoError(t, err, "failed to debounce on instance %q", inst.channel)

		result, err := handle.GetResult(WithHandlePollingInterval(50 * time.Millisecond))
		require.NoError(t, err, "failed to get result for instance %q", inst.channel)
		assert.Equal(t, inst.channel+": hi", result, "debounced workflow ran on the wrong instance")

		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, "NotifierWorkflow", status.Name)
		require.NotNil(t, status.ConfigName, "config name not recorded")
		assert.Equal(t, inst.channel, *status.ConfigName)
	}
}

func TestDebouncerClientWorkflowOptions(t *testing.T) {
	// Setup server context
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	// Create test queue
	testQueue, err := RegisterQueue(serverCtx, "debouncer-client-options-test-queue")
	require.NoError(t, err)

	// Register test workflow with a custom name
	debounceTestWorkflow := func(ctx Context, input string) (string, error) {
		return input, nil
	}
	RegisterWorkflow(serverCtx, debounceTestWorkflow, WithWorkflowName("DebounceTestWorkflow"))

	// Launch the server context
	err = Launch(serverCtx)
	require.NoError(t, err)

	// Setup client
	databaseURL := backendDatabaseURL(t)
	config := ClientConfig{
		DatabaseURL: databaseURL,
	}
	client, err := NewClient(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(func() {
		if client != nil {
			client.Shutdown(client, 30*time.Second)
		}
	})

	// Create debouncer client
	debouncer := NewDebouncerClient[string, string]("DebounceTestWorkflow", client,
		WithDebouncerTimeout(10*time.Second),
		WithDebouncerQueue(testQueue.GetName()),
		WithDebouncerClassName("DebounceTestClass"))

	// Test workflow options
	expectedWorkflowID := "test-workflow-id-12345"
	expectedAssumedRole := "test-assumed-role"
	expectedAuthenticatedUser := "test-user"
	expectedAuthenticatedRoles := []string{"role1", "role2", "role3"}
	testInput := "test-input-with-options"

	// Call Debounce with supported workflow options
	handle, err := debouncer.Debounce(
		"workflow-options-key",
		200*time.Millisecond,
		testInput,
		WithWorkflowID(expectedWorkflowID),
		WithAssumedRole(expectedAssumedRole),
		WithAuthenticatedUser(expectedAuthenticatedUser),
		WithAuthenticatedRoles(expectedAuthenticatedRoles...),
	)
	require.NoError(t, err, "failed to call Debounce with workflow options")

	// Verify the handle returns the expected workflow ID
	workflowID := handle.GetWorkflowID()
	assert.Equal(t, expectedWorkflowID, workflowID, "handle should return the expected workflow ID")

	// Wait for the workflow to execute
	result, err := handle.GetResult(WithHandlePollingInterval(50 * time.Millisecond))
	require.NoError(t, err, "failed to get result")
	assert.Equal(t, testInput, result, "result should match input")

	// List the workflow to verify all options are set correctly
	workflows, err := client.ListWorkflows(client, WithFilterWorkflowIDs(workflowID))
	require.NoError(t, err, "failed to list workflows")
	require.Len(t, workflows, 1, "should find exactly one workflow")

	workflow := workflows[0]

	// Verify all workflow options are set correctly
	assert.Equal(t, expectedWorkflowID, workflow.ID, "workflow ID should match")
	assert.Equal(t, testQueue.GetName(), workflow.QueueName, "queue name should match")
	assert.Equal(t, expectedAssumedRole, workflow.AssumedRole, "assumed role should match")
	assert.Equal(t, expectedAuthenticatedUser, workflow.AuthenticatedUser, "authenticated user should match")
	assert.Equal(t, expectedAuthenticatedRoles, workflow.AuthenticatedRoles, "authenticated roles should match")
	assert.Equal(t, "DebounceTestClass", workflow.ClassName, "class name should be recorded on the debounced workflow")
	assert.Equal(t, WorkflowStatusSuccess, workflow.Status, "workflow should have succeeded")

	// Options a debounce owns or cannot support are rejected
	for _, tc := range []struct {
		name string
		opt  WorkflowOption
	}{
		{"Queue", WithQueue(testQueue)},
		{"DeduplicationID", WithDeduplicationID("user-dedup")},
		{"Delay", WithDelay(time.Second)},
		{"Priority", WithPriority(5)},
		{"DeduplicationPolicy", WithDeduplicationPolicy(DeduplicationPolicyReturnExisting)},
	} {
		_, err := debouncer.Debounce("rejected-options-key", 200*time.Millisecond, testInput, tc.opt)
		assert.Error(t, err, "option %s should be rejected", tc.name)
	}
}

func TestClientEnqueueDelay(t *testing.T) {
	// Setup server context
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	queue, err := RegisterQueue(serverCtx, "client-delay-queue",
		WithQueueBasePollingInterval(50*time.Millisecond))
	require.NoError(t, err)

	delayWorkflow := func(ctx Context, _ string) (string, error) {
		return "delayed-done", nil
	}
	RegisterWorkflow(serverCtx, delayWorkflow, WithWorkflowName("DelayWorkflow"))

	err = Launch(serverCtx)
	require.NoError(t, err)

	// Setup client
	databaseURL := backendDatabaseURL(t)
	config := ClientConfig{DatabaseURL: databaseURL}
	client, err := NewClient(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })

	t.Run("ClientEnqueueWithDelay", func(t *testing.T) {
		delayDuration := 2 * time.Second
		tBefore := time.Now()

		handle, err := client.Enqueue(client, queue.GetName(), "DelayWorkflow", "",
			WithEnqueueDelay(delayDuration),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err)

		tAfter := time.Now()

		// Verify initial status is DELAYED
		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusDelayed, status.Status)
		assert.False(t, status.DelayUntil.IsZero(), "delay_until should be set")

		tolerance := 100 * time.Millisecond
		assert.True(t, status.DelayUntil.After(tBefore.Add(delayDuration).Add(-tolerance)),
			"delay_until should be >= tBefore + delay")
		assert.True(t, status.DelayUntil.Before(tAfter.Add(delayDuration).Add(tolerance)),
			"delay_until should be <= tAfter + delay")

		// Wait for result — should complete after delay
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Contains(t, fmt.Sprintf("%v", result), "delayed-done")
	})

	t.Run("ClientEnqueueDelayedCancelResume", func(t *testing.T) {
		tBefore := time.Now()
		// Cancel a delayed workflow
		cancelHandle, err := client.Enqueue(client, queue.GetName(), "DelayWorkflow", "",
			WithEnqueueDelay(60*time.Second),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err)

		status, err := cancelHandle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusDelayed, status.Status)

		err = client.CancelWorkflow(client, cancelHandle.GetWorkflowID())
		require.NoError(t, err)

		cancelledStatus, err := cancelHandle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusCancelled, cancelledStatus.Status)

		// Resume the cancelled workflow — should complete well before the 60s delay
		_, err = client.ResumeWorkflow(client, cancelHandle.GetWorkflowID())
		require.NoError(t, err)

		result, err := cancelHandle.GetResult()
		require.NoError(t, err)
		assert.Contains(t, fmt.Sprintf("%v", result), "delayed-done")
		assert.Less(t, time.Since(tBefore), 60*time.Second, "resume should bypass the delay")
	})

	t.Run("ClientSetWorkflowDelayDuration", func(t *testing.T) {
		handle, err := client.Enqueue(client, queue.GetName(), "DelayWorkflow", "",
			WithEnqueueDelay(600*time.Second),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err)

		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusDelayed, status.Status)

		err = client.SetWorkflowDelay(client, handle.GetWorkflowID(), WithDelayDuration(500*time.Millisecond))
		require.NoError(t, err)

		status, err = handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusDelayed, status.Status)
		assert.True(t, status.DelayUntil.Before(time.Now().Add(5*time.Second)),
			"delay should have been shortened")

		tStart := time.Now()
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Contains(t, fmt.Sprintf("%v", result), "delayed-done")
		assert.Less(t, time.Since(tStart), 30*time.Second, "workflow should complete shortly after shortened delay")
	})

	t.Run("ClientSetWorkflowDelayUntil", func(t *testing.T) {
		handle, err := client.Enqueue(client, queue.GetName(), "DelayWorkflow", "",
			WithEnqueueDelay(600*time.Second),
			WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
		require.NoError(t, err)

		status, err := handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusDelayed, status.Status)

		soon := time.Now().Add(500 * time.Millisecond)
		err = client.SetWorkflowDelay(client, handle.GetWorkflowID(), WithDelayUntil(soon))
		require.NoError(t, err)

		status, err = handle.GetStatus()
		require.NoError(t, err)
		assert.Equal(t, WorkflowStatusDelayed, status.Status)
		tolerance := 100 * time.Millisecond
		assert.True(t, status.DelayUntil.After(soon.Add(-tolerance)),
			"delay_until should be close to requested time (got=%v, expected~%v)", status.DelayUntil, soon)
		assert.True(t, status.DelayUntil.Before(soon.Add(tolerance)),
			"delay_until should be close to requested time (got=%v, expected~%v)", status.DelayUntil, soon)

		tStart := time.Now()
		result, err := handle.GetResult()
		require.NoError(t, err)
		assert.Contains(t, fmt.Sprintf("%v", result), "delayed-done")
		assert.Less(t, time.Since(tStart), 30*time.Second, "workflow should complete shortly after shortened delay")
	})
}

// TestClientSchedules exercises the happy path of each schedule method exposed
// on the Client. Functional coverage (scheduler behavior, cron/queue routing,
// backfill semantics) lives in schedule_test.go; this test just verifies the
// client wiring reaches the database.
func TestClientSchedules(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(serverCtx, testWorkflowForSchedule)
	require.NoError(t, Launch(serverCtx))

	c, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { c.Shutdown(c, 30*time.Second) })

	const workflowFQN = "github.com/dbos-inc/dbos-transact-golang/dbos.testWorkflowForSchedule"

	t.Run("CreateGetListPauseResumeDelete", func(t *testing.T) {
		const name = "client-schedule-lifecycle"
		require.NoError(t, c.CreateSchedule(c, ScheduleSpec{
			ScheduleName:      name,
			WorkflowName:      workflowFQN,
			WorkflowClassName: "MyClass",
			Schedule:          "0 0 * * * *",
		}))

		got, err := c.GetSchedule(c, name)
		require.NoError(t, err)
		require.NotZero(t, got)
		require.Equal(t, name, got.ScheduleName)
		require.Equal(t, workflowFQN, got.WorkflowName)
		require.Equal(t, "MyClass", got.WorkflowClassName)

		listed, err := c.ListSchedules(c, WithScheduleNamePrefixes(name))
		require.NoError(t, err)
		require.Len(t, listed, 1)
		require.Equal(t, name, listed[0].ScheduleName)

		require.NoError(t, c.PauseSchedule(c, name))
		got, err = c.GetSchedule(c, name)
		require.NoError(t, err)
		require.Equal(t, ScheduleStatusPaused, got.Status)

		require.NoError(t, c.ResumeSchedule(c, name))
		got, err = c.GetSchedule(c, name)
		require.NoError(t, err)
		require.Equal(t, ScheduleStatusActive, got.Status)

		require.NoError(t, c.DeleteSchedule(c, name))
		got, err = c.GetSchedule(c, name)
		require.ErrorIs(t, err, ErrScheduleNotFound)
		require.Zero(t, got)
	})

	t.Run("ApplySchedules", func(t *testing.T) {
		const nameA = "client-apply-a"
		const nameB = "client-apply-b"
		require.NoError(t, c.ApplySchedules(c, []ScheduleSpec{
			{ScheduleName: nameA, WorkflowName: workflowFQN, Schedule: "0 0 * * * *", Context: map[string]any{"region": "us"}},
			{ScheduleName: nameB, WorkflowName: workflowFQN, WorkflowClassName: "MyClass", Schedule: "0 0 * * * *"},
		}))
		t.Cleanup(func() {
			_ = c.DeleteSchedule(c, nameA)
			_ = c.DeleteSchedule(c, nameB)
		})

		a, err := c.GetSchedule(c, nameA)
		require.NoError(t, err)
		require.NotZero(t, a)
		require.Equal(t, models.InternalQueueName, a.QueueName, "QueueName should default to the internal queue")
		require.JSONEq(t, `{"region":"us"}`, string(a.Context))
		scheduleIDA := a.ScheduleID

		b, err := c.GetSchedule(c, nameB)
		require.NoError(t, err)
		require.NotZero(t, b)
		require.Equal(t, "MyClass", b.WorkflowClassName)

		// Re-apply updates definition in place and preserves schedule_id.
		require.NoError(t, c.ApplySchedules(c, []ScheduleSpec{
			{ScheduleName: nameA, WorkflowName: workflowFQN, Schedule: "0 0 0 * * *", Context: map[string]any{"region": "eu"}},
		}))
		a, err = c.GetSchedule(c, nameA)
		require.NoError(t, err)
		require.NotZero(t, a)
		require.Equal(t, scheduleIDA, a.ScheduleID, "client upsert must preserve schedule_id")
		require.Equal(t, "0 0 0 * * *", a.Schedule)
		require.JSONEq(t, `{"region":"eu"}`, string(a.Context))
	})

	t.Run("BackfillSchedule", func(t *testing.T) {
		const name = "client-backfill"
		require.NoError(t, c.CreateSchedule(c, ScheduleSpec{
			ScheduleName: name,
			WorkflowName: workflowFQN,
			Schedule:     "*/1 * * * * *",
		}))
		t.Cleanup(func() { _ = c.DeleteSchedule(c, name) })

		start := time.Now().Add(-5 * time.Second)
		end := time.Now()
		ids, err := c.BackfillSchedule(c, name, start, end)
		require.NoError(t, err)
		require.NotEmpty(t, ids)

		backfilled, err := ListWorkflows(serverCtx, WithFilterWorkflowIDPrefix("sched-"+name+"-"))
		require.NoError(t, err)
		require.Equal(t, len(ids), len(backfilled))
	})

	t.Run("TriggerSchedule", func(t *testing.T) {
		const name = "client-trigger"
		require.NoError(t, c.CreateSchedule(c, ScheduleSpec{
			ScheduleName: name,
			WorkflowName: workflowFQN,
			Schedule:     "0 0 * * * *",
		}))
		t.Cleanup(func() { _ = c.DeleteSchedule(c, name) })

		handle, err := c.TriggerSchedule(c, name)
		require.NoError(t, err)
		require.NotNil(t, handle)
		require.Contains(t, handle.GetWorkflowID(), name)

		// Server context should dequeue and execute the triggered workflow.
		result, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "completed", result)
	})

	t.Run("CronValidation", func(t *testing.T) {
		// CreateSchedule rejects garbage cron up-front.
		err := c.CreateSchedule(c, ScheduleSpec{
			ScheduleName: "client-bad-create",
			WorkflowName: workflowFQN,
			Schedule:     "not a cron",
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid cron schedule")
		got, err := c.GetSchedule(c, "client-bad-create")
		require.ErrorIs(t, err, ErrScheduleNotFound)
		require.Zero(t, got)

		// ApplySchedules validates every entry before writing any row.
		err = c.ApplySchedules(c, []ScheduleSpec{
			{ScheduleName: "client-apply-good", WorkflowName: workflowFQN, Schedule: "0 0 * * * *"},
			{ScheduleName: "client-apply-bad", WorkflowName: workflowFQN, Schedule: "garbage"},
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid cron schedule")
		for _, name := range []string{"client-apply-good", "client-apply-bad"} {
			s, err := c.GetSchedule(c, name)
			require.ErrorIs(t, err, ErrScheduleNotFound, "schedule %s should not have been created", name)
			require.Zero(t, s)
		}
	})
}

// countBinaryHashes counts the reads of the program file from here to the end of the test.
func countBinaryHashes(t *testing.T) *atomic.Int32 {
	t.Helper()
	var reads atomic.Int32
	hash := binaryHash
	binaryHash = func() (string, error) {
		reads.Add(1)
		return hash()
	}
	t.Cleanup(func() { binaryHash = hash })
	return &reads
}

func TestClientHashesItsProgramAtTheFirstUse(t *testing.T) {
	t.Setenv("DBOS__APPVERSION", "")

	// openClient opens a client of the application that setupDBOS runs.
	openClient := func(t *testing.T) Context {
		t.Helper()
		c, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t), AppName: "test-app"})
		require.NoError(t, err)
		t.Cleanup(func() { c.Shutdown(c, 30*time.Second) })
		return c.(Context)
	}

	t.Run("OpeningAndUsingAClientReadsNoProgram", func(t *testing.T) {
		setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
		reads := countBinaryHashes(t)

		c := openClient(t)
		_, err := c.Enqueue(c, "no-hash-queue", "RemoteWorkflow", "input")
		require.NoError(t, err)
		_, err = c.ListWorkflows(c)
		require.NoError(t, err)
		require.Zero(t, reads.Load())
	})

	t.Run("CopiesGetTheApplicationsVersionFromOneRead", func(t *testing.T) {
		app := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
		reads := countBinaryHashes(t)

		c := openClient(t)
		contexts := []Context{c, WithValue(c, "key", "value"), From(c, context.Background())}
		require.Zero(t, reads.Load())

		versions := make([]string, 4*len(contexts))
		var wg sync.WaitGroup
		for i := range versions {
			wg.Go(func() { versions[i] = contexts[i%len(contexts)].GetApplicationVersion() })
		}
		wg.Wait()

		require.NotEmpty(t, app.GetApplicationVersion())
		for _, version := range versions {
			require.Equal(t, app.GetApplicationVersion(), version)
		}
		require.Equal(t, int32(1), reads.Load())
	})

	t.Run("QueueRegistrationComparesTheVersion", func(t *testing.T) {
		app := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
		require.NoError(t, Launch(app))
		reads := countBinaryHashes(t)

		c := openClient(t)
		register := func(concurrency int) int {
			t.Helper()
			queue, err := RegisterQueue(c, "client-version-queue", WithGlobalConcurrency(concurrency))
			require.NoError(t, err)
			return *queue.GetGlobalConcurrency()
		}
		require.Zero(t, reads.Load())
		require.Equal(t, 1, register(1))
		require.Equal(t, 2, register(2), "the client has the latest version, so it updates the queue")

		require.NoError(t, app.(*dbosContext).systemDB.CreateApplicationVersion(app, "newer-version", app.(*dbosContext).requestedOwner("")))
		require.NoError(t, c.SetLatestApplicationVersion(c, "newer-version"))
		require.Equal(t, 2, register(3), "the client no longer has the latest version, so it keeps the queue")
		require.Equal(t, int32(1), reads.Load())
	})

	t.Run("TheEnvironmentVersionNeedsNoRead", func(t *testing.T) {
		t.Setenv("DBOS__APPVERSION", "from-environment")
		setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
		reads := countBinaryHashes(t)

		c := openClient(t)
		require.Equal(t, "from-environment", c.GetApplicationVersion())
		require.Zero(t, reads.Load())
	})

	t.Run("AnApplicationReadsItsProgramAtTheStart", func(t *testing.T) {
		reads := countBinaryHashes(t)
		setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
		require.Equal(t, int32(1), reads.Load())
	})
}

func TestClientApplicationVersions(t *testing.T) {
	t.Run("ListAndGetLatestReflectLaunch", func(t *testing.T) {
		serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
		require.NoError(t, Launch(serverCtx))

		c, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
		require.NoError(t, err)
		t.Cleanup(func() { c.Shutdown(c, 30*time.Second) })

		latest, err := c.GetLatestApplicationVersion(c)
		require.NoError(t, err)
		require.NotZero(t, latest)
		require.Equal(t, serverCtx.GetApplicationVersion(), latest.Name)

		versions, err := c.ListApplicationVersions(c)
		require.NoError(t, err)
		require.Len(t, versions, 1)
		require.Equal(t, latest.Name, versions[0].Name)
		require.Equal(t, latest.ID, versions[0].ID)
	})

	t.Run("SetLatestPromotesOlderVersion", func(t *testing.T) {
		serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
		require.NoError(t, Launch(serverCtx))

		c, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
		require.NoError(t, err)
		t.Cleanup(func() { c.Shutdown(c, 30*time.Second) })

		// Seed an older version directly so it sorts before the current one.
		sysDB := serverCtx.(*dbosContext).systemDB
		owner := serverCtx.(*dbosContext).requestedOwner("")
		require.NoError(t, sysDB.CreateApplicationVersion(serverCtx, "older-version", owner))
		require.NoError(t, sysDB.UpdateApplicationVersionTimestamp(serverCtx, "older-version", time.Now().Add(-time.Hour).UnixMilli(), owner))

		latest, err := c.GetLatestApplicationVersion(c)
		require.NoError(t, err)
		require.Equal(t, serverCtx.GetApplicationVersion(), latest.Name)

		require.NoError(t, c.SetLatestApplicationVersion(c, "older-version"))

		latest, err = c.GetLatestApplicationVersion(c)
		require.NoError(t, err)
		require.Equal(t, "older-version", latest.Name)

		versions, err := c.ListApplicationVersions(c)
		require.NoError(t, err)
		require.Len(t, versions, 2)
		require.Equal(t, "older-version", versions[0].Name)
	})

	t.Run("GetLatestReturnsErrWhenEmpty", func(t *testing.T) {
		serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
		require.NoError(t, Launch(serverCtx))

		c, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
		require.NoError(t, err)
		t.Cleanup(func() { c.Shutdown(c, 30*time.Second) })
		// Launch registers the current version; clear table to simulate empty state.
		s := serverCtx.(*dbosContext).systemDB.(*sysdb.SysDB)
		_, err = s.Pool().Exec(serverCtx, s.RenderSQL("DELETE FROM %sapplication_versions", s.Dialect().SchemaPrefix(s.Schema())))
		require.NoError(t, err)

		_, err = c.GetLatestApplicationVersion(c)
		require.Error(t, err)
		var dbosErr *Error
		require.True(t, errors.As(err, &dbosErr), "expected *Error, got %T: %v", err, err)
		require.Equal(t, ErrorCodeNoApplicationVersions, dbosErr.Code)
	})

	t.Run("SetLatestRequiresVersionName", func(t *testing.T) {
		serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
		require.NoError(t, Launch(serverCtx))

		c, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
		require.NoError(t, err)
		t.Cleanup(func() { c.Shutdown(c, 30*time.Second) })

		require.Error(t, c.SetLatestApplicationVersion(c, ""))
	})
}

// TestClientCustomSqliteDB verifies that NewClient accepts a caller-provided
// *sql.DB sqlite handle via ClientConfig.SQLiteSystemDB, mirroring the
// SystemDBPool path for pg/CRDB.
func TestClientCustomSqliteDB(t *testing.T) {
	if !useSqliteBackend() {
		t.Skip("sqlite-only: exercises ClientConfig.SQLiteSystemDB")
	}

	// Both handles carry DBOS's recommended pragmas (busy_timeout, WAL): on plain handles, the
	// client's writes fail with SQLITE_BUSY whenever they meet one of the server's polls.
	dbPath := filepath.Join(t.TempDir(), "dbos.db")
	serverDB, err := sysdb.OpenSQLitePool(context.Background(), "sqlite:"+dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { serverDB.Close() })
	serverCtx, err := NewContext(context.Background(), Config{
		AppName:        "test-client-custom-sqlite-db",
		SQLiteSystemDB: serverDB,
	})
	require.NoError(t, err)

	queue, err := RegisterQueue(serverCtx, "client-custom-sqlite-queue")
	require.NoError(t, err)

	type wfInput struct{ Input string }
	wf := func(ctx Context, in wfInput) (string, error) {
		return "processed: " + in.Input, nil
	}
	RegisterWorkflow(serverCtx, wf, WithWorkflowName("CustomSqliteClientWorkflow"))

	require.NoError(t, Launch(serverCtx))
	t.Cleanup(func() { Shutdown(serverCtx, 10*time.Second) })

	clientDB, err := sysdb.OpenSQLitePool(context.Background(), "sqlite:"+dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { clientDB.Close() })

	c, err := NewClient(context.Background(), ClientConfig{SQLiteSystemDB: clientDB})
	require.NoError(t, err)
	t.Cleanup(func() { c.Shutdown(c, 10*time.Second) })

	dbosCtx, ok := c.(*dbosContext)
	require.True(t, ok)
	sysDB, ok := dbosCtx.systemDB.(*sysdb.SysDB)
	require.True(t, ok)
	assert.Same(t, clientDB, SQLDB(sysDB.Pool()), "client should use the caller's sqlite *sql.DB")
	require.Equal(t, DialectSQLite, sysDB.Dialect().Name())

	handle, err := Enqueue[string, wfInput](c, queue.GetName(), "CustomSqliteClientWorkflow",
		wfInput{Input: "hello"},
		WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
	require.NoError(t, err)

	result, err := handle.GetResult()
	require.NoError(t, err)
	assert.Equal(t, "processed: hello", result)
}

// TestClientCustomPool is the pg-side counterpart to TestClientCustomSqliteDB:
// it verifies NewClient accepts a caller-provided *pgxpool.Pool via
// ClientConfig.SystemDBPool and that an enqueued workflow round-trips.
func TestClientCustomPool(t *testing.T) {
	skipIfSqlite(t, "pg-only: exercises ClientConfig.SystemDBPool")

	// setupDBOS handles dbos-database bootstrap and schema migrations; the
	// server uses the standard URL-based config.
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	queue, err := RegisterQueue(serverCtx, "client-custom-pool-queue")
	require.NoError(t, err)

	type wfInput struct{ Input string }
	wf := func(ctx Context, in wfInput) (string, error) {
		return "processed: " + in.Input, nil
	}
	RegisterWorkflow(serverCtx, wf, WithWorkflowName("CustomPoolClientWorkflow"))
	require.NoError(t, Launch(serverCtx))

	clientPoolConfig, err := pgxpool.ParseConfig(getDatabaseURL())
	require.NoError(t, err)
	clientPool, err := pgxpool.NewWithConfig(context.Background(), clientPoolConfig)
	require.NoError(t, err)
	t.Cleanup(clientPool.Close)

	c, err := NewClient(context.Background(), ClientConfig{SystemDBPool: clientPool})
	require.NoError(t, err)
	t.Cleanup(func() { c.Shutdown(c, 10*time.Second) })

	dbosCtx, ok := c.(*dbosContext)
	require.True(t, ok)
	sysDB, ok := dbosCtx.systemDB.(*sysdb.SysDB)
	require.True(t, ok)
	assert.Same(t, clientPool, PgxPool(sysDB.Pool()), "client should use the caller's *pgxpool.Pool")
	require.Contains(t, []DialectName{DialectPostgres, DialectCockroach}, sysDB.Dialect().Name())

	handle, err := Enqueue[string, wfInput](c, queue.GetName(), "CustomPoolClientWorkflow",
		wfInput{Input: "hello"},
		WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
	require.NoError(t, err)

	result, err := handle.GetResult()
	require.NoError(t, err)
	assert.Equal(t, "processed: hello", result)
}

func TestClientSend(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(serverCtx, receiveTwiceShortWorkflow)
	require.NoError(t, Launch(serverCtx))

	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })

	t.Run("WithIdempotencyKeyDeliversOnce", func(t *testing.T) {
		handle, err := RunWorkflow(serverCtx, receiveTwiceShortWorkflow, "client-idem-dup-topic")
		require.NoError(t, err, "failed to start receive workflow")

		// Two client Sends with the same idempotency key: only the first delivers.
		require.NoError(t, client.Send(client, handle.GetWorkflowID(), "client-once", "client-idem-dup-topic", WithIdempotencyKey("client-dup-key")), "first client send failed")
		require.NoError(t, client.Send(client, handle.GetWorkflowID(), "client-once", "client-idem-dup-topic", WithIdempotencyKey("client-dup-key")), "duplicate client send must not error")

		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from receive workflow")
		require.Equal(t, "client-once|<timeout>", result, "duplicate client send must be deduplicated")
	})

	t.Run("DistinctKeysDeliverEach", func(t *testing.T) {
		handle, err := RunWorkflow(serverCtx, receiveTwiceShortWorkflow, "client-idem-distinct-topic")
		require.NoError(t, err, "failed to start receive workflow")

		require.NoError(t, client.Send(client, handle.GetWorkflowID(), "c-a", "client-idem-distinct-topic", WithIdempotencyKey("client-key-a")), "send with client-key-a failed")
		require.NoError(t, client.Send(client, handle.GetWorkflowID(), "c-b", "client-idem-distinct-topic", WithIdempotencyKey("client-key-b")), "send with client-key-b failed")

		result, err := handle.GetResult()
		require.NoError(t, err, "failed to get result from receive workflow")
		require.NotContains(t, result, "<timeout>", "both distinct-key messages should be delivered")
		require.Contains(t, result, "c-a")
		require.Contains(t, result, "c-b")
	})

	t.Run("SendBulkDelivers", func(t *testing.T) {
		handle, err := RunWorkflow(serverCtx, receiveTwiceShortWorkflow, "client-bulk-topic")
		require.NoError(t, err)

		require.NoError(t, client.SendBulk(client, []SendMessage{
			{DestinationID: handle.GetWorkflowID(), Message: "bulk-a", Topic: "client-bulk-topic"},
			{DestinationID: handle.GetWorkflowID(), Message: "bulk-b", Topic: "client-bulk-topic"},
		}))

		result, err := handle.GetResult()
		require.NoError(t, err)
		require.Contains(t, []string{"bulk-a|bulk-b", "bulk-b|bulk-a"}, result)
	})
}

// TestClientGetEvent verifies ClientGetEvent decodes an event value into the
// requested type using the serialization recorded with the event.
func TestClientGetEvent(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	queue, err := RegisterQueue(serverCtx, "client-getevent-queue")
	require.NoError(t, err)

	type eventPayload struct {
		Label string
		Count int
	}

	eventWorkflow := func(ctx Context, _ string) (string, error) {
		if err := SetEvent(ctx, "struct-key", eventPayload{Label: "ready", Count: 7}); err != nil {
			return "", err
		}
		if err := SetEvent(ctx, "string-key", "hello-event"); err != nil {
			return "", err
		}
		return "done", nil
	}
	RegisterWorkflow(serverCtx, eventWorkflow, WithWorkflowName("EventWorkflow"))

	require.NoError(t, Launch(serverCtx))

	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })

	workflowID := "client-getevent-wf"
	handle, err := Enqueue[string, string](client, queue.GetName(), "EventWorkflow", "",
		WithEnqueueWorkflowID(workflowID),
		WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
	require.NoError(t, err)
	_, err = handle.GetResult()
	require.NoError(t, err)

	t.Run("DecodesStructEvent", func(t *testing.T) {
		val, err := GetEvent[eventPayload](client, workflowID, "struct-key", 5*time.Second)
		require.NoError(t, err)
		require.Equal(t, eventPayload{Label: "ready", Count: 7}, val)
	})

	t.Run("DecodesStringEvent", func(t *testing.T) {
		val, err := GetEvent[string](client, workflowID, "string-key", 5*time.Second)
		require.NoError(t, err)
		require.Equal(t, "hello-event", val)
	})

	t.Run("NilClient", func(t *testing.T) {
		_, err := GetEvent[string](nil, workflowID, "string-key", time.Second)
		require.Error(t, err)
	})

	require.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after get event test")
}

// TestClientHoldsNoListenerConnection verifies a client keeps no LISTEN
// connection checked out of its pool.
func TestClientHoldsNoListenerConnection(t *testing.T) {
	skipIfSqlite(t, "inspects the pgx pool")
	setupDBOS(t, setupDBOSOptions{dropDB: true}) // migrates the schema the client verifies

	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })

	// The listener is the only connection an idle client would hold.
	pool := PgxPool(client.(*dbosContext).systemDB.(*sysdb.SysDB).Pool())
	require.Never(t, func() bool {
		return pool.Stat().AcquiredConns() > 0
	}, 500*time.Millisecond, 10*time.Millisecond, "an idle client should hold no connection")
}

// TestClientTypedHandles verifies the typed handle helpers (ClientRetrieveWorkflow,
// ClientForkWorkflow, ClientResumeWorkflow, ClientResumeWorkflows) return handles
// whose GetResult decodes the workflow output into the requested type.
func TestClientTypedHandles(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	queue, err := RegisterQueue(serverCtx, "client-typed-handles-queue")
	require.NoError(t, err)

	type sumResult struct {
		Sum int
	}

	sumWorkflow := func(ctx Context, n int) (sumResult, error) {
		return RunAsStep(ctx, func(context.Context) (sumResult, error) {
			return sumResult{Sum: n * 2}, nil
		})
	}
	RegisterWorkflow(serverCtx, sumWorkflow, WithWorkflowName("SumWorkflow"))

	require.NoError(t, Launch(serverCtx))

	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })

	appVersion := WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion())

	t.Run("RetrieveWorkflowTyped", func(t *testing.T) {
		workflowID := "client-retrieve-typed"
		_, err := Enqueue[sumResult](client, queue.GetName(), "SumWorkflow", 21, WithEnqueueWorkflowID(workflowID), appVersion)
		require.NoError(t, err)

		handle, err := RetrieveWorkflow[sumResult](client, workflowID)
		require.NoError(t, err)
		res, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, sumResult{Sum: 42}, res)
	})

	t.Run("ForkWorkflowTyped", func(t *testing.T) {
		workflowID := "client-fork-typed"
		h, err := Enqueue[sumResult](client, queue.GetName(), "SumWorkflow", 5, WithEnqueueWorkflowID(workflowID), appVersion)
		require.NoError(t, err)
		_, err = h.GetResult()
		require.NoError(t, err)

		forkedHandle, err := ForkWorkflow[sumResult](client, ForkWorkflowInput{OriginalWorkflowID: workflowID})
		require.NoError(t, err)
		res, err := forkedHandle.GetResult()
		require.NoError(t, err)
		require.Equal(t, sumResult{Sum: 10}, res)
	})

	t.Run("ResumeWorkflowTyped", func(t *testing.T) {
		workflowID := "client-resume-typed"
		h, err := Enqueue[sumResult](client, queue.GetName(), "SumWorkflow", 8, WithEnqueueWorkflowID(workflowID), appVersion)
		require.NoError(t, err)
		_, err = h.GetResult()
		require.NoError(t, err)

		// Resuming a completed workflow returns a typed handle to the existing result.
		resumeHandle, err := ResumeWorkflow[sumResult](client, workflowID)
		require.NoError(t, err)
		res, err := resumeHandle.GetResult()
		require.NoError(t, err)
		require.Equal(t, sumResult{Sum: 16}, res)
	})

	t.Run("ResumeWorkflowsTyped", func(t *testing.T) {
		ids := make([]string, 0, 2)
		for i := range 2 {
			workflowID := fmt.Sprintf("client-resume-multi-%d", i)
			h, err := Enqueue[sumResult](client, queue.GetName(), "SumWorkflow", i+1, WithEnqueueWorkflowID(workflowID), appVersion)
			require.NoError(t, err)
			_, err = h.GetResult()
			require.NoError(t, err)
			ids = append(ids, workflowID)
		}

		handles, err := ResumeWorkflows[sumResult](client, ids)
		require.NoError(t, err)
		require.Len(t, handles, 2)
		// ResumeWorkflows does not guarantee handle order matches input order,
		// so verify each result against its own workflow ID.
		expected := map[string]sumResult{
			"client-resume-multi-0": {Sum: 2},
			"client-resume-multi-1": {Sum: 4},
		}
		for _, h := range handles {
			res, err := h.GetResult()
			require.NoError(t, err)
			require.Equal(t, expected[h.GetWorkflowID()], res)
		}
	})

	t.Run("NilClient", func(t *testing.T) {
		_, err := RetrieveWorkflow[sumResult](nil, "any")
		require.Error(t, err)
	})

	require.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after typed handles test")
}

// TestClientListAndSteps verifies ListWorkflows and GetWorkflowSteps
// do NOT load/decode input/output by default, and decode them when explicitly
// asked via the load options.
func TestClientListAndSteps(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	queue, err := RegisterQueue(serverCtx, "client-list-steps-queue")
	require.NoError(t, err)

	type wfInput struct {
		Name string
	}
	type wfOutput struct {
		Greeting string
	}

	listStepsWorkflow := func(ctx Context, input wfInput) (wfOutput, error) {
		out, err := RunAsStep(ctx, func(context.Context) (wfOutput, error) {
			return wfOutput{Greeting: "hi"}, nil
		}, WithStepName("GreetStep"))
		if err != nil {
			return wfOutput{}, err
		}
		out.Greeting = out.Greeting + " " + input.Name
		return out, nil
	}
	RegisterWorkflow(serverCtx, listStepsWorkflow, WithWorkflowName("ListStepsWorkflow"))

	require.NoError(t, Launch(serverCtx))

	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })

	workflowID := "client-list-steps-wf"
	handle, err := Enqueue[wfOutput](client, queue.GetName(), "ListStepsWorkflow", wfInput{Name: "max"},
		WithEnqueueWorkflowID(workflowID),
		WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion()))
	require.NoError(t, err)
	_, err = handle.GetResult()
	require.NoError(t, err)

	t.Run("ListWorkflowsLoadsByDefault", func(t *testing.T) {
		workflows, err := client.ListWorkflows(client, WithFilterWorkflowIDs(workflowID))
		require.NoError(t, err)
		require.Len(t, workflows, 1)
		assert.Equal(t, `{"Name":"max"}`, workflows[0].Input, "a client loads input by default")
		assert.Equal(t, `{"Greeting":"hi max"}`, workflows[0].Output, "a client loads output by default")

		workflows, err = client.ListWorkflows(client, WithFilterWorkflowIDs(workflowID), WithFilterLoadInput(false), WithFilterLoadOutput(false))
		require.NoError(t, err)
		require.Len(t, workflows, 1)
		assert.Nil(t, workflows[0].Input)
		assert.Nil(t, workflows[0].Output)
	})

	t.Run("ListWorkflowsLoadsWhenRequested", func(t *testing.T) {
		workflows, err := client.ListWorkflows(client, WithFilterWorkflowIDs(workflowID), WithFilterLoadInput(true), WithFilterLoadOutput(true))
		require.NoError(t, err)
		require.Len(t, workflows, 1)

		// With no serializer configured, payloads come back as raw JSON strings
		// (cross-language friendly), not Go-decoded values.
		input, ok := workflows[0].Input.(string)
		require.True(t, ok, "expected loaded input to be a string, got %T", workflows[0].Input)
		assert.JSONEq(t, `{"Name":"max"}`, input)

		output, ok := workflows[0].Output.(string)
		require.True(t, ok, "expected loaded output to be a string, got %T", workflows[0].Output)
		assert.JSONEq(t, `{"Greeting":"hi max"}`, output)
	})

	t.Run("GetWorkflowStepsLoadsByDefault", func(t *testing.T) {
		steps, err := client.GetWorkflowSteps(client, workflowID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
		assert.Equal(t, "GreetStep", steps[0].StepName)
		assert.Equal(t, `{"Greeting":"hi"}`, steps[0].Output, "a client loads step output by default")

		steps, err = client.GetWorkflowSteps(client, workflowID, WithStepsLoadOutput(false))
		require.NoError(t, err)
		require.Len(t, steps, 1)
		assert.Nil(t, steps[0].Output)
	})

	t.Run("GetWorkflowStepsLoadsWhenRequested", func(t *testing.T) {
		steps, err := client.GetWorkflowSteps(client, workflowID, WithStepsLoadOutput(true))
		require.NoError(t, err)
		require.Len(t, steps, 1)
		output, ok := steps[0].Output.(string)
		require.True(t, ok, "expected loaded step output to be a string, got %T", steps[0].Output)
		assert.JSONEq(t, `{"Greeting":"hi"}`, output)
	})

	require.True(t, queueEntriesAreCleanedUp(serverCtx), "expected queue entries to be cleaned up after list/steps test")
}

// TestClientTriggerScheduleTyped verifies ClientTriggerSchedule returns a typed
// handle whose GetResult decodes the triggered workflow's output.
func TestClientTriggerScheduleTyped(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(serverCtx, testWorkflowForSchedule)
	require.NoError(t, Launch(serverCtx))

	c, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { c.Shutdown(c, 30*time.Second) })

	const workflowFQN = "github.com/dbos-inc/dbos-transact-golang/dbos.testWorkflowForSchedule"
	const name = "client-trigger-typed"
	require.NoError(t, c.CreateSchedule(c, ScheduleSpec{
		ScheduleName: name,
		WorkflowName: workflowFQN,
		Schedule:     "0 0 * * * *",
	}))
	t.Cleanup(func() { _ = c.DeleteSchedule(c, name) })

	handle, err := TriggerSchedule[string](c, name)
	require.NoError(t, err)
	require.NotNil(t, handle)
	require.Contains(t, handle.GetWorkflowID(), name)

	result, err := handle.GetResult()
	require.NoError(t, err)
	require.Equal(t, "completed", result)
}

// txInWorkflowTopic is the topic the in-workflow rejection workflow sends to.
const txInWorkflowTopic = "client-tx-in-workflow-topic"

// enqueueInWorkflowWithTx tries both transactional client options from inside a
// workflow, where they are not allowed, and returns the two error messages.
func enqueueInWorkflowWithTx(ctx Context, queueName string) (string, error) {
	pool := ctx.(*dbosContext).systemDB.Pool()
	tx, err := pool.BeginTx(context.Background(), TxOptions{})
	if err != nil {
		return "", err
	}
	defer tx.Rollback(context.Background())

	_, enqueueErr := Enqueue[string](ctx, queueName, "TxClientWorkflow", "in-workflow", WithEnqueueTransaction(tx))
	if enqueueErr == nil {
		return "", errors.New("expected Enqueue with a transaction to be rejected within a workflow")
	}
	sendErr := Send(ctx, "some-workflow-id", "in-workflow", txInWorkflowTopic, WithSendTransaction(tx))
	if sendErr == nil {
		return "", errors.New("expected Send with a transaction to be rejected within a workflow")
	}
	sendBulkErr := SendBulk(ctx, []SendMessage{
		{DestinationID: "some-workflow-id", Message: "in-workflow", Topic: txInWorkflowTopic},
	}, WithSendTransaction(tx))
	if sendBulkErr == nil {
		return "", errors.New("expected SendBulk with a transaction to be rejected within a workflow")
	}
	return enqueueErr.Error() + "|" + sendErr.Error() + "|" + sendBulkErr.Error(), nil
}

func txClientWorkflow(ctx Context, input string) (string, error) {
	return "processed: " + input, nil
}

// TestClientTransactionalOps covers WithEnqueueTransaction and WithSendTransaction:
// the operation joins a transaction the caller owns, so it lands only if that
// transaction commits.
func TestClientTransactionalOps(t *testing.T) {
	serverCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})

	queue, err := RegisterQueue(serverCtx, "client-tx-queue")
	require.NoError(t, err)

	RegisterWorkflow(serverCtx, txClientWorkflow, WithWorkflowName("TxClientWorkflow"))
	RegisterWorkflow(serverCtx, receiveOneShortWorkflow)
	RegisterWorkflow(serverCtx, enqueueInWorkflowWithTx)
	require.NoError(t, Launch(serverCtx))

	client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
	require.NoError(t, err)
	t.Cleanup(func() { client.Shutdown(client, 30*time.Second) })

	pool := client.(*dbosContext).systemDB.Pool()
	ctx := context.Background()
	appVersion := WithEnqueueApplicationVersion(serverCtx.GetApplicationVersion())

	// Only pg backends expose a *pgxpool.Pool we can sniff; sqlite is never CRDB.
	isCockroach := false
	if pgxPool := PgxPool(pool); pgxPool != nil {
		conn, err := pgxPool.Acquire(ctx)
		require.NoError(t, err)
		isCockroach = sysdb.IsCockroachDB(conn.Conn())
		conn.Release()
	}

	t.Run("EnqueueCommits", func(t *testing.T) {
		tx, err := pool.BeginTx(ctx, TxOptions{})
		require.NoError(t, err)
		defer tx.Rollback(ctx)

		handle, err := Enqueue[string](client, queue.GetName(), "TxClientWorkflow", "committed",
			appVersion, WithEnqueueTransaction(tx))
		require.NoError(t, err)

		// sqlite runs in WAL mode, so this read is served from another
		// connection's snapshot instead of blocking on the open write. CRDB
		// instead parks the reader on the uncommitted row's write intent until
		// the transaction resolves, which never happens before the commit below.
		if !isCockroach {
			_, err = client.RetrieveWorkflow(client, handle.GetWorkflowID())
			require.ErrorIs(t, err, ErrNonExistentWorkflow, "workflow must not be visible before commit")
		}

		require.NoError(t, tx.Commit(ctx))

		result, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "processed: committed", result)
	})

	t.Run("EnqueueRollsBack", func(t *testing.T) {
		tx, err := pool.BeginTx(ctx, TxOptions{})
		require.NoError(t, err)

		handle, err := Enqueue[string](client, queue.GetName(), "TxClientWorkflow", "rolled-back",
			appVersion, WithEnqueueTransaction(tx))
		require.NoError(t, err)
		require.NoError(t, tx.Rollback(ctx))

		_, err = client.RetrieveWorkflow(client, handle.GetWorkflowID())
		require.ErrorIs(t, err, ErrNonExistentWorkflow, "rolled back workflow must not exist")
	})

	t.Run("EnqueueWithNativeDriverTransaction", func(t *testing.T) {
		var (
			handle WorkflowHandle[string]
			commit func() error
		)
		if pgxPool := PgxPool(pool); pgxPool != nil {
			pgxTx, err := pgxPool.Begin(ctx)
			require.NoError(t, err)
			defer pgxTx.Rollback(ctx)
			handle, err = Enqueue[string](client, queue.GetName(), "TxClientWorkflow", "native",
				appVersion, WithEnqueueTransaction(pgxTx))
			require.NoError(t, err)
			commit = func() error { return pgxTx.Commit(ctx) }
		} else {
			sqlTx, err := SQLDB(pool).Begin()
			require.NoError(t, err)
			defer sqlTx.Rollback()
			handle, err = Enqueue[string](client, queue.GetName(), "TxClientWorkflow", "native",
				appVersion, WithEnqueueTransaction(sqlTx))
			require.NoError(t, err)
			commit = sqlTx.Commit
		}

		require.NoError(t, commit())

		result, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "processed: native", result)
	})

	t.Run("SendCommits", func(t *testing.T) {
		receiver, err := RunWorkflow(serverCtx, receiveOneShortWorkflow, "client-tx-send-commit")
		require.NoError(t, err)

		tx, err := pool.BeginTx(ctx, TxOptions{})
		require.NoError(t, err)
		defer tx.Rollback(ctx)

		require.NoError(t, Send(client, receiver.GetWorkflowID(), "in-transaction", "client-tx-send-commit",
			WithSendTransaction(tx)))
		require.NoError(t, tx.Commit(ctx))

		result, err := receiver.GetResult()
		require.NoError(t, err)
		require.Equal(t, "in-transaction", result)
	})

	t.Run("SendRollsBack", func(t *testing.T) {
		receiver, err := RunWorkflow(serverCtx, receiveOneShortWorkflow, "client-tx-send-rollback")
		require.NoError(t, err)

		tx, err := pool.BeginTx(ctx, TxOptions{})
		require.NoError(t, err)

		require.NoError(t, Send(client, receiver.GetWorkflowID(), "never-delivered", "client-tx-send-rollback",
			WithSendTransaction(tx)))
		require.NoError(t, tx.Rollback(ctx))

		result, err := receiver.GetResult()
		require.NoError(t, err)
		require.Equal(t, "<timeout>", result, "rolled back message must not be delivered")
	})

	t.Run("SendBulkCommits", func(t *testing.T) {
		receiver, err := RunWorkflow(serverCtx, receiveOneShortWorkflow, "client-tx-bulk-commit")
		require.NoError(t, err)

		tx, err := pool.BeginTx(ctx, TxOptions{})
		require.NoError(t, err)
		defer tx.Rollback(ctx)

		require.NoError(t, SendBulk(client, []SendMessage{
			{DestinationID: receiver.GetWorkflowID(), Message: "in-transaction", Topic: "client-tx-bulk-commit"},
		}, WithSendTransaction(tx)))
		require.NoError(t, tx.Commit(ctx))

		result, err := receiver.GetResult()
		require.NoError(t, err)
		require.Equal(t, "in-transaction", result)
	})

	t.Run("SendBulkRollsBack", func(t *testing.T) {
		receiver, err := RunWorkflow(serverCtx, receiveOneShortWorkflow, "client-tx-bulk-rollback")
		require.NoError(t, err)

		tx, err := pool.BeginTx(ctx, TxOptions{})
		require.NoError(t, err)

		require.NoError(t, SendBulk(client, []SendMessage{
			{DestinationID: receiver.GetWorkflowID(), Message: "never-delivered", Topic: "client-tx-bulk-rollback"},
		}, WithSendTransaction(tx)))
		require.NoError(t, tx.Rollback(ctx))

		result, err := receiver.GetResult()
		require.NoError(t, err)
		require.Equal(t, "<timeout>", result, "rolled back message must not be delivered")
	})

	t.Run("RejectsReturnExistingDeduplication", func(t *testing.T) {
		tx, err := pool.BeginTx(ctx, TxOptions{})
		require.NoError(t, err)
		defer tx.Rollback(ctx)

		_, err = Enqueue[string](client, queue.GetName(), "TxClientWorkflow", "dedup",
			appVersion,
			WithEnqueueDeduplicationID("client-tx-dedup"),
			WithEnqueueDeduplicationPolicy(DeduplicationPolicyReturnExisting),
			WithEnqueueTransaction(tx))
		require.ErrorIs(t, err, ErrInvalidOption)
		require.Contains(t, err.Error(), "return-existing")
	})

	t.Run("RejectsUnsupportedTransaction", func(t *testing.T) {
		_, err := Enqueue[string](client, queue.GetName(), "TxClientWorkflow", "bad-tx",
			appVersion, WithEnqueueTransaction("not a transaction"))
		require.ErrorIs(t, err, ErrInvalidOption)

		err = Send(client, "some-workflow-id", "bad-tx", "client-tx-topic", WithSendTransaction(nil))
		require.ErrorIs(t, err, ErrInvalidOption)

		err = SendBulk(client, []SendMessage{
			{DestinationID: "some-workflow-id", Message: "bad-tx", Topic: "client-tx-topic"},
		}, WithSendTransaction(nil))
		require.ErrorIs(t, err, ErrInvalidOption)
	})

	t.Run("RejectsWithinWorkflow", func(t *testing.T) {
		handle, err := RunWorkflow(serverCtx, enqueueInWorkflowWithTx, queue.GetName())
		require.NoError(t, err)

		result, err := handle.GetResult()
		require.NoError(t, err)
		require.Contains(t, result, "WithEnqueueTransaction cannot be used within a workflow")
		require.Contains(t, result, "WithSendTransaction cannot be used within a workflow")
	})
}

// TestClientDoesNotMigrate: a client verifies the schema instead of creating it.
func TestClientDoesNotMigrate(t *testing.T) {
	skipIfSqlite(t, "pg schema semantics; sqlite has no schemas")
	databaseURL := getDatabaseURL()
	bg := context.Background()

	pool, err := pgxpool.New(bg, databaseURL)
	require.NoError(t, err)
	defer pool.Close()

	const schema = "client_unmigrated_schema"
	_, err = pool.Exec(bg, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pool.Exec(bg, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	})

	_, err = NewClient(bg, ClientConfig{
		DatabaseURL:    databaseURL,
		AppName:        "test-app",
		DatabaseSchema: schema,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is at schema version 0")

	var schemaExists bool
	require.NoError(t, pool.QueryRow(bg,
		`SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name = $1)`,
		schema).Scan(&schemaExists))
	assert.False(t, schemaExists, "a client must not create the schema")
}
