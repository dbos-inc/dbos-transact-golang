package sysdb

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The checks of WaitFirst and WaitAll return only workflows in a status known to be complete.
func TestWaitWorkflowChecks(t *testing.T) {
	s := openBatchTestSysDBIn(t, batchTestURL(t), fmt.Sprintf("dbos_wait_test_%d", rand.Int64N(1_000_000_000)))
	ctx := context.Background()
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := s.pool.Exec(ctx, s.RenderSQL(query, s.dialect.SchemaPrefix(s.schema)), args...)
		require.NoError(t, err)
	}
	if s.dialect.Name() != DialectSQLite {
		t.Cleanup(func() {
			_, err := s.pool.Exec(ctx, "DROP SCHEMA IF EXISTS "+s.schema+" CASCADE")
			assert.NoError(t, err)
		})
	}
	queueName := randomName("unpolled")
	insert := func(status models.WorkflowStatusType) string {
		id := randomName(string(status))
		enqueueRows(t, s, []models.WorkflowStatus{enqueuedRow(id, queueName, "")})
		exec(`UPDATE %sworkflow_status SET status = $1 WHERE workflow_uuid = $2`, status, id)
		return id
	}
	var complete, outstanding []string
	for _, status := range []models.WorkflowStatusType{models.WorkflowStatusSuccess, models.WorkflowStatusError, models.WorkflowStatusCancelled, models.WorkflowStatusMaxRecoveryAttemptsExceeded} {
		complete = append(complete, insert(status))
	}
	for _, status := range []models.WorkflowStatusType{models.WorkflowStatusPending, models.WorkflowStatusEnqueued, models.WorkflowStatusDelayed, models.WorkflowStatusSuspended, "A_LATER_STATUS"} {
		outstanding = append(outstanding, insert(status))
	}
	outstanding = append(outstanding, "missing")

	for _, id := range complete {
		winner, found, err := s.CheckFirstWorkflowID(ctx, CheckCompletedDBInput{WorkflowIDs: append(slices.Clone(outstanding), id)})
		require.NoError(t, err)
		assert.True(t, found)
		assert.Equal(t, id, winner)
	}
	for _, ids := range [][]string{outstanding, nil} {
		_, found, err := s.CheckFirstWorkflowID(ctx, CheckCompletedDBInput{WorkflowIDs: ids})
		require.NoError(t, err)
		assert.False(t, found)
		completed, err := s.CheckCompletedWorkflowIDs(ctx, CheckCompletedDBInput{WorkflowIDs: ids})
		require.NoError(t, err)
		assert.Empty(t, completed)
	}
	completed, err := s.CheckCompletedWorkflowIDs(ctx, CheckCompletedDBInput{WorkflowIDs: append(slices.Clone(complete), outstanding...)})
	require.NoError(t, err)
	assert.ElementsMatch(t, complete, completed)

	_, _, err = s.CheckFirstWorkflowID(ctx, CheckCompletedDBInput{WorkflowIDs: complete, ShardKey: "a"})
	assert.ErrorIs(t, err, errShardKeyUnsharded)

	// The sharded schema's key column, on this unsharded one: a check sees its key's workflows alone.
	exec(`ALTER TABLE %sworkflow_status ADD COLUMN shard_key TEXT`)
	exec(`UPDATE %sworkflow_status SET shard_key = $1`, "b")
	exec(`UPDATE %sworkflow_status SET shard_key = $1 WHERE workflow_uuid = $2`, "a", complete[2])
	s.sharded = true
	winner, found, err := s.CheckFirstWorkflowID(ctx, CheckCompletedDBInput{WorkflowIDs: complete, ShardKey: "a"})
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, complete[2], winner)
	completed, err = s.CheckCompletedWorkflowIDs(ctx, CheckCompletedDBInput{WorkflowIDs: complete, ShardKey: "b"})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{complete[0], complete[1], complete[3]}, completed)
	_, err = s.CheckCompletedWorkflowIDs(ctx, CheckCompletedDBInput{WorkflowIDs: complete})
	assert.ErrorContains(t, err, "No shard key for workflow "+complete[0])
}
