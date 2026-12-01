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
	"sync/atomic"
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

func databaseNowMs(t *testing.T, s *SysDB) int64 {
	t.Helper()
	var now int64
	if err := s.pool.QueryRow(context.Background(), "SELECT "+s.dialect.NowMsSQL()).Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

// A database clock that runs ahead of, or behind, the process's.
type shiftedClock struct {
	Dialect
	shiftMs int64
}

func (d shiftedClock) NowMsSQL() string {
	return fmt.Sprintf("(%s + %d)", d.Dialect.NowMsSQL(), d.shiftMs)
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

// Counts the statements run on the pool outside a transaction.
type countingPool struct {
	Pool
	queries atomic.Int32
}

func (p *countingPool) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	p.queries.Add(1)
	return p.Pool.Query(ctx, q, args...)
}

func (p *countingPool) QueryRow(ctx context.Context, q string, args ...any) Row {
	p.queries.Add(1)
	return p.Pool.QueryRow(ctx, q, args...)
}

// Rows with no partition key get the database's time and a NULL partition key, touch no cursor,
// and make no read before the batch.
func TestEnqueueWorkflowsUnkeyedRows(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	if s.dialect.Name() == DialectSQLite {
		// The statement time is NowMsSQL on SQLite, so an hour ahead tells it from the process's clock.
		// Postgres's clock_timestamp() cannot be shifted.
		s.dialect = shiftedClock{Dialect: s.dialect, shiftMs: 3_600_000}
	}
	pool := &countingPool{Pool: s.pool}
	queueName, prefix := randomName("unpolled"), randomName("none")
	var rows []models.WorkflowStatus
	for i := range 3 {
		rows = append(rows, enqueuedRow(fmt.Sprintf("%s-%d", prefix, i), queueName, ""))
	}

	before := databaseNowMs(t, s)
	s.pool = pool
	if got, want := enqueueRows(t, s, rows), idsOf(prefix, 0, 3); !slices.Equal(got, want) {
		t.Fatalf("inserted %v; want %v", got, want)
	}
	s.pool = pool.Pool
	if reads := pool.queries.Load(); reads != 0 {
		t.Fatalf("an unkeyed batch made %d reads before its transaction; want none", reads)
	}
	after := databaseNowMs(t, s)

	stored := storedRows(t, s, prefix)
	if len(stored) != 3 {
		t.Fatalf("found %d rows; want 3", len(stored))
	}
	for id, row := range stored {
		if row.partitionKey != nil {
			t.Fatalf("%s has partition key %q; want NULL", id, *row.partitionKey)
		}
		if row.createdAt < before || row.createdAt > after {
			t.Fatalf("%s created_at %d is outside the database's clock [%d, %d]", id, row.createdAt, before, after)
		}
	}
	s.batchCursorsMu.Lock()
	defer s.batchCursorsMu.Unlock()
	if len(s.batchCursors) != 0 {
		t.Fatalf("unkeyed rows set cursors: %v", s.batchCursors)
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
