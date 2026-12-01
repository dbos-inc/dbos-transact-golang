package sysdb

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	sqlitelib "modernc.org/sqlite"
)

const batchTestSchema = "dbos_batch_enqueue_test"

var registerSQLiteOnce sync.Once

// batchTestURL is a file per test on SQLite, and "" on Postgres, where the tests use planTestPool's database.
func batchTestURL(t *testing.T) string {
	t.Helper()
	if os.Getenv("DBOS_TEST_BACKEND") != "sqlite" {
		return ""
	}
	registerSQLiteOnce.Do(func() {
		RegisterSQLiteDriver(SQLiteDriver{DriverName: "sqlite", ErrorCode: func(err error) int {
			var se *sqlitelib.Error
			if errors.As(err, &se) {
				return se.Code()
			}
			return -1
		}})
	})
	return "sqlite:" + filepath.Join(t.TempDir(), "batch.db")
}

// openBatchTestSysDB opens a system database with no cursors, as a process starting does.
func openBatchTestSysDB(t *testing.T, databaseURL string) *SysDB {
	t.Helper()
	ctx := context.Background()
	input := NewSystemDatabaseInput{
		DatabaseURL:    databaseURL,
		DatabaseSchema: batchTestSchema,
		Logger:         slog.New(slog.DiscardHandler),
		AppName:        "batch-test",
		StartupTimeout: time.Minute,
	}
	if databaseURL == "" {
		input.CustomPool = planTestPool(t)
	}
	db, err := NewSystemDatabase(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Shutdown(ctx, 10*time.Second) })
	return db.(*SysDB)
}

func randomName(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, rand.Int64N(1_000_000_000))
}

func enqueuedRow(id, queueName, partitionKey string) models.WorkflowStatus {
	input := `"` + id + `"`
	return models.WorkflowStatus{
		ID:                id,
		Status:            models.WorkflowStatusEnqueued,
		Name:              "batchWorkflow",
		QueueName:         queueName,
		QueuePartitionKey: partitionKey,
		Input:             &input,
		Serialization:     "DBOS_JSON",
	}
}

func enqueueRows(t *testing.T, s *SysDB, rows []models.WorkflowStatus) []string {
	t.Helper()
	inserted, err := s.EnqueueWorkflows(context.Background(), EnqueueWorkflowsDBInput{Workflows: rows})
	if err != nil {
		t.Fatal(err)
	}
	return inserted
}

func idsOf(prefix string, from, to int) []string {
	var ids []string
	for i := from; i < to; i++ {
		ids = append(ids, fmt.Sprintf("%s-%d", prefix, i))
	}
	slices.Sort(ids)
	return ids
}

type storedRow struct {
	createdAt, updatedAt int64
	queueName            string
	partitionKey         *string
}

func storedRows(t *testing.T, s *SysDB, prefix string) map[string]storedRow {
	t.Helper()
	rows, err := s.pool.Query(context.Background(), s.RenderSQL(`SELECT workflow_uuid, created_at, updated_at, queue_name, queue_partition_key
		FROM %sworkflow_status WHERE workflow_uuid LIKE $1`, s.dialect.SchemaPrefix(s.schema)), prefix+"-%")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	byID := make(map[string]storedRow)
	for rows.Next() {
		var id string
		var row storedRow
		if err := rows.Scan(&id, &row.createdAt, &row.updatedAt, &row.queueName, &row.partitionKey); err != nil {
			t.Fatal(err)
		}
		byID[id] = row
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return byID
}

// Redelivering a batch inserts nothing; a partly redelivered one inserts only its new rows.
func TestEnqueueWorkflowsIdempotent(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	queueName, prefix := randomName("unpolled"), randomName("batch")
	build := func() []models.WorkflowStatus {
		var rows []models.WorkflowStatus
		for i := range 5 {
			rows = append(rows, enqueuedRow(fmt.Sprintf("%s-%d", prefix, i), queueName, ""))
		}
		return rows
	}

	if got, want := enqueueRows(t, s, build()), idsOf(prefix, 0, 5); !slices.Equal(got, want) {
		t.Fatalf("inserted %v; want %v", got, want)
	}
	if got := enqueueRows(t, s, build()); len(got) != 0 {
		t.Fatalf("a redelivered batch inserted %v", got)
	}
	partial := build()
	partial[0].ID = prefix + "-new"
	if got := enqueueRows(t, s, partial); !slices.Equal(got, []string{prefix + "-new"}) {
		t.Fatalf("a partly redelivered batch inserted %v; want only %s-new", got, prefix)
	}
}

// An empty batch inserts nothing; a row that is not ENQUEUED, or has a deduplication ID, refuses the batch.
func TestEnqueueWorkflowsRefusals(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	ctx := context.Background()
	if got := enqueueRows(t, s, nil); len(got) != 0 {
		t.Fatalf("an empty batch inserted %v", got)
	}

	queueName, prefix := randomName("unpolled"), randomName("refused")
	notEnqueued := enqueuedRow(prefix+"-pending", queueName, "")
	notEnqueued.Status = models.WorkflowStatusPending
	deduplicated := enqueuedRow(prefix+"-dedup", queueName, "")
	deduplicated.DeduplicationID = "some-dedup-id"
	for _, tt := range []struct {
		row  models.WorkflowStatus
		want string
	}{
		{notEnqueued, "only accepts ENQUEUED"},
		{deduplicated, "does not support deduplication IDs"},
	} {
		// The good row is not inserted either.
		_, err := s.EnqueueWorkflows(ctx, EnqueueWorkflowsDBInput{Workflows: []models.WorkflowStatus{enqueuedRow(prefix+"-ok", queueName, ""), tt.row}})
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Fatalf("got %v; want an error containing %q", err, tt.want)
		}
	}
	if rows := storedRows(t, s, prefix); len(rows) != 0 {
		t.Fatalf("a refused batch left %d rows", len(rows))
	}
}

// A sharded system database refuses the batch enqueue.
func TestEnqueueWorkflowsRefusedWhenSharded(t *testing.T) {
	s := &SysDB{sharded: true}
	_, err := s.EnqueueWorkflows(context.Background(), EnqueueWorkflowsDBInput{Workflows: []models.WorkflowStatus{
		enqueuedRow("sharded-0", "queue", ""),
	}})
	if err == nil || !strings.Contains(err.Error(), "Batch-inserting workflows is not supported on a sharded system database") {
		t.Fatalf("got %v; want the sharded refusal", err)
	}
}
