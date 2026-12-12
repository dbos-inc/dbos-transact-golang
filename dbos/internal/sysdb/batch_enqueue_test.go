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
	"strconv"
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
	return openBatchTestSysDBIn(t, databaseURL, batchTestSchema)
}

func openBatchTestSysDBIn(t *testing.T, databaseURL, schema string) *SysDB {
	t.Helper()
	ctx := context.Background()
	input := NewSystemDatabaseInput{
		DatabaseURL:    databaseURL,
		DatabaseSchema: schema,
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

func cursorOf(s *SysDB, queueName, partitionKey string) (int64, bool) {
	s.batchCursorsMu.Lock()
	defer s.batchCursorsMu.Unlock()
	cursor, ok := s.batchCursors[batchCursorKey{queueName, partitionKey}]
	return cursor, ok
}

func setCursor(s *SysDB, queueName, partitionKey string, value int64) {
	s.batchCursorsMu.Lock()
	defer s.batchCursorsMu.Unlock()
	if s.batchCursors == nil {
		s.batchCursors = make(map[batchCursorKey]int64)
	}
	s.batchCursors[batchCursorKey{queueName, partitionKey}] = value
}

func clearCursors(s *SysDB) {
	s.batchCursorsMu.Lock()
	defer s.batchCursorsMu.Unlock()
	clear(s.batchCursors)
}

// orderedCreatedAt returns the created_at of prefix-0 .. prefix-(n-1), checking they strictly increase.
func orderedCreatedAt(t *testing.T, s *SysDB, prefix string, n int) []int64 {
	t.Helper()
	byID := storedRows(t, s, prefix)
	if len(byID) != n {
		t.Fatalf("found %d rows; want %d", len(byID), n)
	}
	ordered := make([]int64, n)
	for i := range n {
		ordered[i] = byID[fmt.Sprintf("%s-%d", prefix, i)].createdAt
		if i > 0 && ordered[i] <= ordered[i-1] {
			t.Fatalf("created_at does not strictly increase in enqueue order: %v", ordered)
		}
	}
	return ordered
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

// An empty batch inserts nothing; a row that is not ENQUEUED, has a deduplication ID, names half a durable
// object, or a durable object with a class or config name, refuses the batch.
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
	objectNameOnly := enqueuedRow(prefix+"-object-name", queueName, "")
	objectNameOnly.ObjectName = "Agent"
	objectIDOnly := enqueuedRow(prefix+"-object-id", queueName, "")
	objectIDOnly.ObjectID = "a1"
	objectAndClass := enqueuedRow(prefix+"-object-class", queueName, "")
	objectAndClass.ObjectName, objectAndClass.ObjectID, objectAndClass.ClassName = "Agent", "a1", "Agent"
	objectAndConfig := enqueuedRow(prefix+"-object-config", queueName, "")
	objectAndConfig.ObjectName, objectAndConfig.ObjectID, objectAndConfig.ConfigName = "Agent", "a1", new("")
	for _, tt := range []struct {
		row  models.WorkflowStatus
		want string
	}{
		{notEnqueued, "only accepts ENQUEUED"},
		{deduplicated, "does not support deduplication IDs"},
		{objectNameOnly, "needs a durable object's name and ID together"},
		{objectIDOnly, "needs a durable object's name and ID together"},
		{objectAndClass, "does not combine a durable object with a class or config name"},
		{objectAndConfig, "does not combine a durable object with a class or config name"},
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

// Records the arguments of the statements run on the pool outside a transaction.
type recordingPool struct {
	Pool
	args [][]any
}

func (p *recordingPool) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	p.args = append(p.args, args)
	return p.Pool.Query(ctx, q, args...)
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

// Every column of a prepared row is written, created_at stamps updated_at and the input's
// retention_timestamp, and recovery_attempts is 0.
func TestEnqueueWorkflowsWritesEveryColumn(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	ctx := context.Background()
	prefix := randomName("columns")
	configName := "config"
	deadline := time.UnixMilli(time.Now().Add(time.Hour).UnixMilli())
	delayUntil := time.UnixMilli(time.Now().Add(time.Minute).UnixMilli())
	row := enqueuedRow(prefix+"-0", randomName("unpolled"), "pk")
	row.ClassName = "Class"
	row.ConfigName = &configName
	row.AuthenticatedUser = "alice"
	row.AssumedRole = "admin"
	row.AuthenticatedRoles = []string{"admin", "user"}
	row.ExecutorID = "executor"
	row.ApplicationVersion = "v1"
	row.ApplicationID = "app-id"
	row.Timeout = 5 * time.Second
	row.Deadline = deadline
	row.Priority = 7
	row.ParentWorkflowID = "parent"
	row.DelayUntil = delayUntil
	row.Attributes = map[string]any{"k": "v"}
	row.ScheduleName = "schedule"
	unowned := enqueuedRow(prefix+"-1", row.QueueName, "")
	unowned.ApplicationName = "other-app"
	onObject := enqueuedRow(prefix+"-2", row.QueueName, "")
	onObject.ObjectName, onObject.ObjectID = "Agent", "a1"
	enqueueRows(t, s, []models.WorkflowStatus{row, unowned, onObject})

	listed, err := s.ListWorkflows(ctx, ListWorkflowsDBInput{WorkflowIDs: []string{row.ID, unowned.ID, onObject.ID}, LoadInput: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 3 {
		t.Fatalf("listed %d workflows; want 3", len(listed))
	}
	byID := make(map[string]models.WorkflowStatus, len(listed))
	for _, wf := range listed {
		byID[wf.ID] = wf
	}
	got := byID[row.ID]
	checks := []struct {
		name      string
		got, want any
	}{
		{"status", got.Status, row.Status},
		{"name", got.Name, row.Name},
		{"class name", got.ClassName, row.ClassName},
		{"config name", *got.ConfigName, configName},
		{"queue name", got.QueueName, row.QueueName},
		{"partition key", got.QueuePartitionKey, row.QueuePartitionKey},
		{"authenticated user", got.AuthenticatedUser, row.AuthenticatedUser},
		{"assumed role", got.AssumedRole, row.AssumedRole},
		{"authenticated roles", strings.Join(got.AuthenticatedRoles, ","), "admin,user"},
		{"executor ID", got.ExecutorID, row.ExecutorID},
		{"application version", got.ApplicationVersion, row.ApplicationVersion},
		{"application ID", got.ApplicationID, row.ApplicationID},
		{"timeout", got.Timeout, row.Timeout},
		{"deadline", got.Deadline.UnixMilli(), deadline.UnixMilli()},
		{"priority", got.Priority, row.Priority},
		{"parent", got.ParentWorkflowID, row.ParentWorkflowID},
		{"serialization", got.Serialization, row.Serialization},
		{"delay until", got.DelayUntil.UnixMilli(), delayUntil.UnixMilli()},
		{"attributes", fmt.Sprint(got.Attributes), fmt.Sprint(row.Attributes)},
		{"schedule name", got.ScheduleName, row.ScheduleName},
		{"application name", got.ApplicationName, "batch-test"},
		{"attempts", got.Attempts, 0},
		{"input", fmt.Sprint(*got.Input.(*string)), *row.Input.(*string)},
		{"explicit application name", byID[unowned.ID].ApplicationName, "other-app"},
		{"object", byID[onObject.ID].ObjectName + "/" + byID[onObject.ID].ObjectID, "Agent/a1"},
		{"no object", got.ObjectName + "/" + got.ObjectID, "/"},
	}
	for _, c := range checks {
		if fmt.Sprint(c.got) != fmt.Sprint(c.want) {
			t.Errorf("%s = %v; want %v", c.name, c.got, c.want)
		}
	}

	var createdAt, updatedAt, retention int64
	var dedup *string
	if err := s.pool.QueryRow(ctx, s.RenderSQL(`SELECT ws.created_at, ws.updated_at, wi.retention_timestamp, ws.deduplication_id
		FROM %[1]sworkflow_status ws JOIN %[1]sworkflow_input wi ON wi.workflow_uuid = ws.workflow_uuid
		WHERE ws.workflow_uuid = $1`, s.dialect.SchemaPrefix(s.schema)), row.ID).Scan(&createdAt, &updatedAt, &retention, &dedup); err != nil {
		t.Fatal(err)
	}
	if updatedAt != createdAt || retention != createdAt || dedup != nil {
		t.Fatalf("created_at %d, updated_at %d, retention_timestamp %d, deduplication_id %v; want one time and no deduplication ID",
			createdAt, updatedAt, retention, dedup)
	}
}

// Past the 500-row statement, each key's created_at follows its enqueue order with no ties,
// and the keys share one window rather than one process-wide sequence.
func TestEnqueueWorkflowsLargeBatchPerKeyOrdering(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	queueName, prefix := randomName("unpolled"), randomName("bigbatch")
	const numKeys, perKey = 3, 400
	var rows []models.WorkflowStatus
	for i := range perKey {
		for k := range numKeys { // Interleaved, so each key's rows span the batch
			rows = append(rows, enqueuedRow(fmt.Sprintf("%s-%d-%d", prefix, k, i), queueName, fmt.Sprintf("%s-key-%d", prefix, k)))
		}
	}
	if got := enqueueRows(t, s, rows); len(got) != numKeys*perKey {
		t.Fatalf("inserted %d rows; want %d", len(got), numKeys*perKey)
	}

	stored := storedRows(t, s, prefix)
	if len(stored) != numKeys*perKey {
		t.Fatalf("found %d rows; want %d", len(stored), numKeys*perKey)
	}
	var lowest, highest int64 = 1 << 62, 0
	for k := range numKeys {
		var previous int64
		for i := range perKey {
			row := stored[fmt.Sprintf("%s-%d-%d", prefix, k, i)]
			if row.partitionKey == nil || *row.partitionKey != fmt.Sprintf("%s-key-%d", prefix, k) {
				t.Fatalf("row %d of key %d has partition key %v", i, k, row.partitionKey)
			}
			if i > 0 && row.createdAt <= previous {
				t.Fatalf("key %d: created_at %d of row %d is not above %d", k, row.createdAt, i, previous)
			}
			previous = row.createdAt
			lowest, highest = min(lowest, row.createdAt), max(highest, row.createdAt)
		}
	}
	if highest-lowest != perKey-1 {
		t.Fatalf("the rows span %d ms; want %d", highest-lowest, perKey-1)
	}
}

// After a restart, a key's cursor is seeded from the database: a backlog stamped an hour
// ahead still sorts before the rows enqueued after the restart.
func TestEnqueueWorkflowsCursorSurvivesRestart(t *testing.T) {
	databaseURL := batchTestURL(t)
	s := openBatchTestSysDB(t, databaseURL)
	queueName, prefix := randomName("unpolled"), randomName("restart")
	key := prefix + "-key"
	build := func(from, to int) []models.WorkflowStatus {
		var rows []models.WorkflowStatus
		for i := from; i < to; i++ {
			rows = append(rows, enqueuedRow(fmt.Sprintf("%s-%d", prefix, i), queueName, key))
		}
		return rows
	}

	setCursor(s, queueName, key, time.Now().UnixMilli()+3_600_000)
	if got := enqueueRows(t, s, build(0, 5)); len(got) != 5 {
		t.Fatalf("inserted %d rows; want 5", len(got))
	}
	// A new process holds no cursor.
	restarted := openBatchTestSysDB(t, databaseURL)
	if got := enqueueRows(t, restarted, build(5, 10)); len(got) != 5 {
		t.Fatalf("inserted %d rows; want 5", len(got))
	}

	ordered := orderedCreatedAt(t, restarted, prefix, 10)
	if slices.Min(ordered[5:]) <= slices.Max(ordered[:5]) {
		t.Fatalf("rows enqueued after the restart sort before the backlog: %v", ordered)
	}
}

// A cursor belongs to one (queue, partition key): the same key on another queue does not
// inherit the first queue's high-water mark.
func TestEnqueueWorkflowsCursorScopedPerQueue(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	prefix := randomName("perqueue")
	queueA, queueB := randomName("unpolled-a"), randomName("unpolled-b")
	key := prefix + "-shared-key"
	build := func(queueName string) []models.WorkflowStatus {
		var rows []models.WorkflowStatus
		for i := range 5 {
			rows = append(rows, enqueuedRow(fmt.Sprintf("%s-%s-%d", prefix, queueName, i), queueName, key))
		}
		return rows
	}

	setCursor(s, queueA, key, time.Now().UnixMilli()+3_600_000)
	enqueueRows(t, s, build(queueA))
	clearCursors(s)
	before := databaseNowMs(t, s)
	enqueueRows(t, s, build(queueB))

	byQueue := make(map[string][]int64)
	for _, row := range storedRows(t, s, prefix) {
		byQueue[row.queueName] = append(byQueue[row.queueName], row.createdAt)
	}
	if len(byQueue[queueA]) != 5 || len(byQueue[queueB]) != 5 {
		t.Fatalf("found %d and %d rows; want 5 per queue", len(byQueue[queueA]), len(byQueue[queueB]))
	}
	if slices.Min(byQueue[queueB]) < before {
		t.Fatalf("queue B starts at %d, before the database's clock %d", slices.Min(byQueue[queueB]), before)
	}
	if slices.Max(byQueue[queueB]) >= slices.Min(byQueue[queueA]) {
		t.Fatal("queue B was seeded from queue A's rows")
	}
	if _, ok := cursorOf(s, queueB, key); !ok {
		t.Fatal("queue B's cursor is not kept")
	}
	if _, ok := cursorOf(s, queueA, key); ok {
		t.Fatal("queue A's cursor was set by a batch on queue B")
	}
}

// Seeding reads PENDING rows too: recovery re-enqueues one at its original created_at.
func TestEnqueueWorkflowsSeedsFromPendingRows(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	ctx := context.Background()
	queueName, prefix := randomName("unpolled"), randomName("pendseed")
	key := prefix + "-key"
	build := func(from, to int) []models.WorkflowStatus {
		var rows []models.WorkflowStatus
		for i := from; i < to; i++ {
			rows = append(rows, enqueuedRow(fmt.Sprintf("%s-%d", prefix, i), queueName, key))
		}
		return rows
	}

	setCursor(s, queueName, key, time.Now().UnixMilli()+3_600_000)
	enqueueRows(t, s, build(0, 5))
	if _, err := s.pool.Exec(ctx, s.RenderSQL(`UPDATE %sworkflow_status SET status = $1, executor_id = $2 WHERE workflow_uuid LIKE $3`,
		s.dialect.SchemaPrefix(s.schema)), string(models.WorkflowStatusPending), randomName("other"), prefix+"-%"); err != nil {
		t.Fatal(err)
	}
	clearCursors(s)
	enqueueRows(t, s, build(5, 10))

	ordered := orderedCreatedAt(t, s, prefix, 10)
	if slices.Min(ordered[5:]) <= slices.Max(ordered[:5]) {
		t.Fatalf("new rows sort before the PENDING backlog: %v", ordered)
	}
}

// The seed query's IN lists cross, so it can return a (queue, key) pair the batch did not ask
// about; that pair gets no cursor and seeds nothing.
func TestEnqueueWorkflowsSeedsOnlyRequestedPairs(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	prefix := randomName("crossp")
	queueA, queueB := randomName("unpolled-a"), randomName("unpolled-b")
	keyA, keyB := prefix+"-key-a", prefix+"-key-b"

	future := time.Now().UnixMilli() + 3_600_000
	setCursor(s, queueA, keyB, future)
	enqueueRows(t, s, []models.WorkflowStatus{enqueuedRow(prefix+"-offdiag", queueA, keyB)})
	clearCursors(s)
	before := databaseNowMs(t, s)
	got := enqueueRows(t, s, []models.WorkflowStatus{
		enqueuedRow(prefix+"-diag-a", queueA, keyA),
		enqueuedRow(prefix+"-diag-b", queueB, keyB),
	})
	if !slices.Equal(got, []string{prefix + "-diag-a", prefix + "-diag-b"}) {
		t.Fatalf("inserted %v", got)
	}

	if _, ok := cursorOf(s, queueA, keyA); !ok {
		t.Fatal("no cursor for (queue A, key A)")
	}
	if _, ok := cursorOf(s, queueB, keyB); !ok {
		t.Fatal("no cursor for (queue B, key B)")
	}
	if _, ok := cursorOf(s, queueA, keyB); ok {
		t.Fatal("the unrequested pair (queue A, key B) got a cursor")
	}
	for id, row := range storedRows(t, s, prefix+"-diag") {
		if row.createdAt < before || row.createdAt >= future {
			t.Fatalf("%s created_at %d is not in [%d, %d)", id, row.createdAt, before, future)
		}
	}
}

// A keyed row is stamped from the database's clock, never the process's: with the database an
// hour ahead, the key's first row takes the database's time and the next ones follow it.
func TestEnqueueWorkflowsStampsFromDatabaseClock(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	const shift = 3_600_000
	s.dialect = shiftedClock{Dialect: s.dialect, shiftMs: shift}
	queueName, prefix := randomName("unpolled"), randomName("dbclock")
	key := prefix + "-key"
	var rows []models.WorkflowStatus
	for i := range 3 {
		rows = append(rows, enqueuedRow(fmt.Sprintf("%s-%d", prefix, i), queueName, key))
	}

	before := databaseNowMs(t, s)
	enqueueRows(t, s, rows)
	after := databaseNowMs(t, s)

	ordered := orderedCreatedAt(t, s, prefix, 3)
	if ordered[0] < before || ordered[0] > after {
		t.Fatalf("the first row's created_at %d is outside the database's clock [%d, %d] (process clock %d)",
			ordered[0], before, after, time.Now().UnixMilli())
	}
	for i, at := range ordered {
		if at != ordered[0]+int64(i) {
			t.Fatalf("created_at %v; want consecutive milliseconds", ordered)
		}
	}
}

// A batch moves its key's cursor past the range it stamped, and the next batch starts there
// even when the database's clock is behind it.
func TestEnqueueWorkflowsCursorMovesPastEachBatch(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	clock := shiftedClock{Dialect: s.dialect, shiftMs: 3_600_000}
	s.dialect = clock
	queueName, prefix := randomName("unpolled"), randomName("follow")
	key := prefix + "-key"
	build := func(from, to int) []models.WorkflowStatus {
		var rows []models.WorkflowStatus
		for i := from; i < to; i++ {
			rows = append(rows, enqueuedRow(fmt.Sprintf("%s-%d", prefix, i), queueName, key))
		}
		return rows
	}

	enqueueRows(t, s, build(0, 4))
	ordered := orderedCreatedAt(t, s, prefix, 4)
	cursor, ok := cursorOf(s, queueName, key)
	if !ok || cursor != ordered[3]+1 {
		t.Fatalf("cursor %d (set %v); want %d, past the batch's range", cursor, ok, ordered[3]+1)
	}

	// The database's clock falls back to the process's: the cursor, an hour ahead, wins.
	s.dialect = clock.Dialect
	enqueueRows(t, s, build(4, 6))
	ordered = orderedCreatedAt(t, s, prefix, 6)
	if ordered[4] != cursor || ordered[5] != cursor+1 {
		t.Fatalf("the next batch got %v; want %d, %d", ordered[4:], cursor, cursor+1)
	}
	if next, _ := cursorOf(s, queueName, key); next != ordered[5]+1 {
		t.Fatalf("cursor %d; want %d", next, ordered[5]+1)
	}
}

// A batch rolled back leaves a gap: its range stays reserved, and the retry reserves a new one past it.
func TestEnqueueWorkflowsFailedBatchLeavesGap(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	ctx := context.Background()
	queueName, prefix := randomName("unpolled"), randomName("rollback")
	key := prefix + "-key"
	enqueueRows(t, s, []models.WorkflowStatus{enqueuedRow(prefix+"-0", queueName, key)})
	cursor, ok := cursorOf(s, queueName, key)
	if !ok {
		t.Fatal("no cursor after the first batch")
	}

	// Fail the batch at its last statement, the inputs' insert.
	trigger := "batch_boom_" + strconv.FormatInt(rand.Int64N(1_000_000_000), 10)
	var create, drop []string
	switch s.dialect.Name() {
	case DialectSQLite:
		create = []string{fmt.Sprintf(`CREATE TRIGGER %s BEFORE INSERT ON workflow_input WHEN NEW.workflow_uuid = 'boom-%s'
			BEGIN SELECT RAISE(ABORT, 'boom'); END`, trigger, prefix)}
		drop = []string{"DROP TRIGGER " + trigger}
	default:
		schema := s.dialect.SchemaPrefix(s.schema)
		create = []string{
			fmt.Sprintf(`CREATE FUNCTION %s%s() RETURNS trigger AS $$ BEGIN
				IF NEW.workflow_uuid = 'boom-%s' THEN RAISE EXCEPTION 'boom'; END IF;
				RETURN NEW;
			END $$ LANGUAGE plpgsql`, schema, trigger, prefix),
			fmt.Sprintf(`CREATE TRIGGER %[2]s BEFORE INSERT ON %[1]sworkflow_input FOR EACH ROW EXECUTE FUNCTION %[1]s%[2]s()`, schema, trigger),
		}
		drop = []string{
			fmt.Sprintf(`DROP TRIGGER %s ON %sworkflow_input`, trigger, schema),
			fmt.Sprintf(`DROP FUNCTION %s%s`, schema, trigger),
		}
	}
	for _, statement := range create {
		if _, err := s.pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	dropped := false
	dropTrigger := func() {
		if dropped {
			return
		}
		dropped = true
		for _, statement := range drop {
			if _, err := s.pool.Exec(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Cleanup(dropTrigger)

	// An hour ahead, so the failed batch's range is far past the first one's.
	clock := shiftedClock{Dialect: s.dialect, shiftMs: 3_600_000}
	s.dialect = clock
	batch := []models.WorkflowStatus{
		enqueuedRow(prefix+"-1", queueName, key),
		enqueuedRow(prefix+"-2", queueName, key),
		enqueuedRow("boom-"+prefix, queueName, ""),
	}
	if _, err := s.EnqueueWorkflows(ctx, EnqueueWorkflowsDBInput{Workflows: batch}); err == nil {
		t.Fatal("the batch did not fail")
	}
	failedEnd, _ := cursorOf(s, queueName, key)
	if failedEnd < cursor+3_600_000 {
		t.Fatalf("the failed batch left the cursor at %d; want it past its range, an hour past %d", failedEnd, cursor)
	}
	if rows := storedRows(t, s, prefix); len(rows) != 1 {
		t.Fatalf("found %d rows after the rollback; want 1", len(rows))
	}

	// The retry, without the hour, reserves a new range past the failed one: a gap, never a reuse.
	s.dialect = clock.Dialect
	dropTrigger()
	if got := enqueueRows(t, s, batch); len(got) != 3 {
		t.Fatalf("the retry inserted %v", got)
	}
	ordered := orderedCreatedAt(t, s, prefix, 3)
	if ordered[1] != failedEnd || ordered[2] != failedEnd+1 {
		t.Fatalf("the retry got %v; want %d, %d, past the failed batch's range", ordered[1:], failedEnd, failedEnd+1)
	}
}

type lostAckPool struct {
	Pool
	lose bool
}

type lostAckTx struct{ Tx }

func (p *lostAckPool) BeginTx(ctx context.Context, opts TxOptions) (Tx, error) {
	tx, err := p.Pool.BeginTx(ctx, opts)
	if err != nil || !p.lose {
		return tx, err
	}
	return lostAckTx{tx}, nil
}

func (t lostAckTx) Commit(ctx context.Context) error {
	if err := t.Tx.Commit(ctx); err != nil {
		return err
	}
	return errors.New("connection reset: commit acknowledgement lost")
}

// A commit that lands but loses its acknowledgement leaves the cursor past the rows it wrote:
// the caller's retry inserts nothing, and the next batch still sorts after them, though the
// lost batch was stamped an hour ahead of the database's clock.
func TestEnqueueWorkflowsLostAckLeavesNoReuse(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	pool := &lostAckPool{Pool: s.pool}
	s.pool = pool
	queueName, prefix := randomName("unpolled"), randomName("lostack")
	key := prefix + "-key"
	n := 0
	build := func(count int) []models.WorkflowStatus {
		var rows []models.WorkflowStatus
		for range count {
			rows = append(rows, enqueuedRow(fmt.Sprintf("%s-%d", prefix, n), queueName, key))
			n++
		}
		return rows
	}
	enqueueRows(t, s, build(1))
	pool.lose = true
	clock := shiftedClock{Dialect: s.dialect, shiftMs: 3_600_000}
	s.dialect = clock
	lost := build(300)
	if _, err := s.EnqueueWorkflows(context.Background(), EnqueueWorkflowsDBInput{Workflows: lost}); err == nil {
		t.Fatal("the commit acknowledgement was not lost")
	}
	s.dialect = clock.Dialect
	pool.lose = false
	if got := enqueueRows(t, s, lost); len(got) != 0 {
		t.Fatalf("the retry inserted %d rows; want none", len(got))
	}
	enqueueRows(t, s, build(5))
	orderedCreatedAt(t, s, prefix, n)
}

// Holds each transaction at its start until both batches have begun theirs, for at most barrierTimeout.
type barrierPool struct {
	Pool
	arrived atomic.Int32
	both    chan struct{} // Closed when the second batch begins its transaction
}

const barrierTimeout = 10 * time.Second

func (p *barrierPool) BeginTx(ctx context.Context, opts TxOptions) (Tx, error) {
	if p.arrived.Add(1) == 2 {
		close(p.both)
	}
	select {
	case <-p.both:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(barrierTimeout):
		return nil, fmt.Errorf("the other batch did not begin its transaction within %s", barrierTimeout)
	}
	return p.Pool.BeginTx(ctx, opts)
}

// Two batches on one (queue, key) at once in one process get disjoint ranges, each in its own order.
func TestEnqueueWorkflowsConcurrentBatchesGetDisjointRanges(t *testing.T) {
	s := openBatchTestSysDB(t, batchTestURL(t))
	queueName, prefix := randomName("unpolled"), randomName("conc")
	key := prefix + "-key"
	enqueueRows(t, s, []models.WorkflowStatus{enqueuedRow(prefix+"-seed", queueName, key)})
	// The cursor, ahead of the database's clock, starts both batches unless one reserved first;
	// the barrier makes both read it before either inserts.
	setCursor(s, queueName, key, time.Now().UnixMilli()+3_600_000)
	pool := &barrierPool{Pool: s.pool, both: make(chan struct{})}
	s.pool = pool
	var wg sync.WaitGroup
	for b := range 2 {
		wg.Go(func() {
			var rows []models.WorkflowStatus
			for i := range 200 {
				rows = append(rows, enqueuedRow(fmt.Sprintf("%s-%d-%d", prefix, b, i), queueName, key))
			}
			if _, err := s.EnqueueWorkflows(context.Background(), EnqueueWorkflowsDBInput{Workflows: rows}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	s.pool = pool.Pool
	stored := storedRows(t, s, prefix)
	if len(stored) != 401 {
		t.Fatalf("found %d rows; want 401", len(stored))
	}
	seen := make(map[int64]string)
	for id, row := range stored {
		if other, ok := seen[row.createdAt]; ok {
			t.Fatalf("%s and %s share created_at %d", id, other, row.createdAt)
		}
		seen[row.createdAt] = id
	}
	for b := range 2 {
		for i := 1; i < 200; i++ {
			if stored[fmt.Sprintf("%s-%d-%d", prefix, b, i)].createdAt <= stored[fmt.Sprintf("%s-%d-%d", prefix, b, i-1)].createdAt {
				t.Fatalf("batch %d is out of order at row %d", b, i)
			}
		}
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

// On a sharded system database a reservation runs under a shard key, and seeds the cursor of a
// queue and partition key from that key's rows alone; the cursor is the queue and partition key's,
// whatever the shard key.
func TestReserveCreatedAtUnderAShardKey(t *testing.T) {
	// A schema of its own: the key column below marks a schema as sharded, which an unsharded handle refuses to open.
	s := openBatchTestSysDBIn(t, batchTestURL(t), fmt.Sprintf("dbos_sharded_cursor_test_%d", rand.Int64N(1_000_000_000)))
	ctx := context.Background()
	if s.dialect.Name() != DialectSQLite {
		t.Cleanup(func() {
			if _, err := s.pool.Exec(ctx, "DROP SCHEMA IF EXISTS "+s.schema+" CASCADE"); err != nil {
				t.Error(err)
			}
		})
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := s.pool.Exec(ctx, s.RenderSQL(query, s.dialect.SchemaPrefix(s.schema)), args...); err != nil {
			t.Fatal(err)
		}
	}
	// The sharded schema's key column, on this unsharded one.
	exec(`ALTER TABLE %sworkflow_status ADD COLUMN shard_key TEXT`)
	queueName, prefix := randomName("unpolled"), randomName("sharded")
	key := batchCursorKey{queueName: queueName, partitionKey: prefix + "-key"}
	enqueueRows(t, s, []models.WorkflowStatus{enqueuedRow(prefix+"-a", queueName, key.partitionKey), enqueuedRow(prefix+"-b", queueName, key.partitionKey)})
	seeded := databaseNowMs(t, s) + 3_600_000
	exec(`UPDATE %sworkflow_status SET shard_key = $1, created_at = $2 WHERE workflow_uuid = $3`, "a", seeded, prefix+"-a")
	exec(`UPDATE %sworkflow_status SET shard_key = $1, created_at = $2 WHERE workflow_uuid = $3`, "b", seeded+3_600_000, prefix+"-b")
	clearCursors(s)
	s.sharded = true

	keys, counts := []batchCursorKey{key}, map[batchCursorKey]int64{key: 3}
	if _, err := s.reserveCreatedAt(ctx, keys, counts); !errors.Is(err, errNoShardKeyScope) {
		t.Fatalf("a reservation with no shard key returned %v; want the refusal", err)
	}
	firsts, err := s.reserveCreatedAt(WithShardKeyScope(ctx, "a"), keys, counts)
	if err != nil {
		t.Fatal(err)
	}
	if firsts[key] != seeded+1 {
		t.Fatalf("under key a the first value is %d; want %d, past key a's row alone", firsts[key], seeded+1)
	}
	// Seen, the cursor is not seeded again: the read under key b is the clock's alone, and still names
	// the key, so a router sends it to the key's shard.
	pool := &recordingPool{Pool: s.pool}
	s.pool = pool
	firsts, err = s.reserveCreatedAt(WithShardKeyScope(ctx, "b"), keys, counts)
	s.pool = pool.Pool
	if err != nil {
		t.Fatal(err)
	}
	if firsts[key] != seeded+4 {
		t.Fatalf("under key b the first value is %d; want %d, after key a's range", firsts[key], seeded+4)
	}
	if len(pool.args) != 1 || !slices.Contains(pool.args[0], any("b")) {
		t.Fatalf("the clock read under key b had arguments %v; want one read that names key b", pool.args)
	}
}
