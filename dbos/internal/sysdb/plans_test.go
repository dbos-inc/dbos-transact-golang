package sysdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "modernc.org/sqlite"
)

type planNode struct {
	NodeType          string     `json:"Node Type"`
	ActualRows        float64    `json:"Actual Rows"`
	ActualLoops       float64    `json:"Actual Loops"`
	RowsRemovedFilter float64    `json:"Rows Removed by Filter"`
	SharedHitBlocks   float64    `json:"Shared Hit Blocks"`
	SharedReadBlocks  float64    `json:"Shared Read Blocks"`
	IndexName         string     `json:"Index Name"`
	Plans             []planNode `json:"Plans"`
}

func (n planNode) nodes() []planNode {
	out := []planNode{n}
	for _, child := range n.Plans {
		out = append(out, child.nodes()...)
	}
	return out
}

// planTestPool connects to a database of this package's own, created if missing. The dbos
// package's tests run at the same time as these and empty or drop every DBOS schema in theirs.
func planTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	databaseURL := os.Getenv("DBOS_SYSTEM_DATABASE_URL")
	if databaseURL == "" {
		password := os.Getenv("PGPASSWORD")
		if password == "" {
			password = "dbos"
		}
		databaseURL = fmt.Sprintf("postgres://postgres:%s@localhost:5432/dbos?sslmode=disable", url.QueryEscape(password))
	}
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.Database += "_sysdb_test"
	ctx := context.Background()
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := createDatabaseIfNotExists(ctx, pool, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	return pool
}

// TestLatestApplicationVersionUsesIndexes mirrors the TypeScript test: the
// newest third of the history belongs to a peer, so a timestamp scan filtered
// by owner would walk 10000 rows; the two-probe query must touch one row per
// probe through the 124/125 indexes.
func TestLatestApplicationVersionUsesIndexes(t *testing.T) {
	if os.Getenv("DBOS_TEST_BACKEND") == "sqlite" {
		t.Skip("Postgres plan test")
	}
	const schema = "dbos_versions_index_test"
	ctx := context.Background()
	pool := planTestPool(t)
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	crdb := IsCockroachDB(conn.Conn())
	conn.Release()
	if crdb {
		t.Skip("skipping on CockroachDB: EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) and the Postgres plan nodes it asserts on are not available")
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, schema)); err != nil {
		t.Fatal(err)
	}
	defer pool.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, schema)) //nolint:errcheck
	if err := RunMigrations(ctx, pool, schema, false, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %q.application_versions (version_id, version_name, version_timestamp, created_at, application_name)
		SELECT i::text, 'version-' || i, i, i,
		       CASE WHEN i <= 10000 THEN 'ours' WHEN i <= 20000 THEN NULL ELSE 'peer' END
		FROM generate_series(1, 30000) AS i`, schema)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf(`ANALYZE %q.application_versions`, schema)); err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct{ owner, want string }{
		{"ours", "version-20000"},
		{"absent", "version-20000"},
		{"peer", "version-30000"},
		{"", "version-30000"},
	} {
		s := &SysDB{pool: NewPgxPool(pool), dialect: PostgresDialect{}, schema: schema, appName: tt.owner}
		latest, err := s.GetLatestApplicationVersion(ctx, nil, "")
		if err != nil {
			t.Fatalf("owner %q: %v", tt.owner, err)
		}
		if latest.Name != tt.want {
			t.Fatalf("owner %q: got %s, want %s", tt.owner, latest.Name, tt.want)
		}

		query, args := s.latestApplicationVersionQuery(tt.owner)
		var plans []struct{ Plan planNode }
		if err := pool.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+query, args...).Scan(&plans); err != nil {
			t.Fatalf("owner %q: %v", tt.owner, err)
		}
		plan := plans[0].Plan
		if blocks := plan.SharedHitBlocks + plan.SharedReadBlocks; blocks >= 32 {
			t.Fatalf("owner %q: read %v blocks", tt.owner, blocks)
		}
		scans := 0
		for _, node := range plan.nodes() {
			if !strings.Contains(node.NodeType, "Scan") {
				continue
			}
			scans++
			if !strings.Contains(node.NodeType, "Index") {
				t.Fatalf("owner %q: %s is not an index scan", tt.owner, node.NodeType)
			}
			if rows := node.ActualRows * node.ActualLoops; rows > 1 {
				t.Fatalf("owner %q: %s returned %v rows", tt.owner, node.NodeType, rows)
			}
			if node.RowsRemovedFilter != 0 {
				t.Fatalf("owner %q: %s filtered %v rows", tt.owner, node.NodeType, node.RowsRemovedFilter)
			}
		}
		if scans == 0 {
			t.Fatalf("owner %q: no scan nodes in plan", tt.owner)
		}
	}

	// An empty scope keeps the public missing-version error.
	if _, err := pool.Exec(ctx, fmt.Sprintf(`DELETE FROM %q.application_versions WHERE application_name IS NULL`, schema)); err != nil {
		t.Fatal(err)
	}
	s := &SysDB{pool: NewPgxPool(pool), dialect: PostgresDialect{}, schema: schema, appName: "absent"}
	if _, err := s.GetLatestApplicationVersion(ctx, nil, ""); !errors.Is(err, &models.Error{Code: models.ErrorCodeNoApplicationVersions}) {
		t.Fatalf("expected missing-version error, got %v", err)
	}
}

// TestLatestApplicationVersionSqlite checks the two-probe query is valid SQLite
// and scopes the same way as on Postgres.
func TestLatestApplicationVersionSqlite(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE application_versions (version_id TEXT, version_name TEXT, version_timestamp INTEGER, created_at INTEGER, application_name TEXT)`); err != nil {
		t.Fatal(err)
	}
	for _, m := range BuildSqliteMigrations() {
		if m.Version == 124 || m.Version == 125 {
			if _, err := db.Exec(m.SQL); err != nil {
				t.Fatal(err)
			}
		}
	}
	for i, owner := range []any{"ours", nil, "peer"} {
		ts := (i + 1) * 100
		if _, err := db.Exec(`INSERT INTO application_versions VALUES (?, ?, ?, ?, ?)`, fmt.Sprint(ts), fmt.Sprintf("version-%d", ts), ts, ts, owner); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	for _, tt := range []struct{ owner, want string }{
		{"ours", "version-200"},
		{"absent", "version-200"},
		{"peer", "version-300"},
		{"", "version-300"},
	} {
		s := &SysDB{pool: NewSQLPool(db), dialect: SqliteDialect{}, appName: tt.owner}
		latest, err := s.GetLatestApplicationVersion(ctx, nil, "")
		if err != nil {
			t.Fatalf("owner %q: %v", tt.owner, err)
		}
		if latest.Name != tt.want {
			t.Fatalf("owner %q: got %s, want %s", tt.owner, latest.Name, tt.want)
		}
	}
}

// TestSendWakeUpdateProbesThePrimaryKey mirrors the Python test: every send runs the
// wake update, so planned with statistics that predate the parked rows it must probe
// the primary key and not scan idx_workflow_status_suspended.
func TestSendWakeUpdateProbesThePrimaryKey(t *testing.T) {
	if os.Getenv("DBOS_TEST_BACKEND") == "sqlite" {
		t.Skip("Postgres plan test")
	}
	const schema = "dbos_wake_plan_test"
	ctx := context.Background()
	pool := planTestPool(t)
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	crdb := IsCockroachDB(conn.Conn())
	conn.Release()
	if crdb {
		t.Skip("skipping on CockroachDB: the Postgres plan nodes this asserts on are not available")
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, schema)); err != nil {
		t.Fatal(err)
	}
	defer pool.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, schema)) //nolint:errcheck
	if err := RunMigrations(ctx, pool, schema, false, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	insert := fmt.Sprintf(`INSERT INTO %q.workflow_status (workflow_uuid, status, name, created_at, updated_at, suspend_key, delay_until_epoch_ms)
		SELECT 'wake-plan-' || i, $1, 'wake_plan_probe', 1, 1, $2, $3 FROM generate_series($4::int, $5::int) AS i`, schema)
	if _, err := pool.Exec(ctx, insert, models.WorkflowStatusPending, nil, nil, 0, 0); err != nil {
		t.Fatal(err)
	}
	// Analyzed before the rows are parked, the planner takes the suspended index for empty.
	if _, err := pool.Exec(ctx, fmt.Sprintf(`ANALYZE %q.workflow_status`, schema)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, insert, models.WorkflowStatusSuspended, "approve", int64(1)<<62, 1, 2000); err != nil {
		t.Fatal(err)
	}

	s := &SysDB{pool: NewPgxPool(pool), dialect: PostgresDialect{}, schema: schema}
	query, args, err := s.wakeReceiversQuery([]WorkflowSendRow{{DestinationID: "wake-plan-0", Topic: "approve"}}, "")
	if err != nil {
		t.Fatal(err)
	}
	var plans []struct{ Plan planNode }
	if err := pool.QueryRow(ctx, "EXPLAIN (FORMAT JSON) "+query, args...).Scan(&plans); err != nil {
		t.Fatal(err)
	}
	var indexes []string
	for _, node := range plans[0].Plan.nodes() {
		if node.IndexName != "" {
			indexes = append(indexes, node.IndexName)
		}
	}
	if len(indexes) != 1 || indexes[0] != "workflow_status_pkey" {
		t.Fatalf("the wake update reads %v, want only workflow_status_pkey", indexes)
	}
}

// TestResultWaiterWakeProbesThePrimaryKey mirrors the Python test: every completion runs the waiter wake, so
// planned custom or generic, with statistics that predate 5000 parked rows, it must probe the primary key.
func TestResultWaiterWakeProbesThePrimaryKey(t *testing.T) {
	if os.Getenv("DBOS_TEST_BACKEND") == "sqlite" {
		t.Skip("Postgres plan test")
	}
	const schema = "dbos_result_wake_plan_test"
	ctx := context.Background()
	pool := planTestPool(t)
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if IsCockroachDB(conn.Conn()) {
		t.Skip("skipping on CockroachDB: completions do not wake result waiters there")
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, schema)); err != nil {
		t.Fatal(err)
	}
	defer pool.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, schema)) //nolint:errcheck
	if err := RunMigrations(ctx, pool, schema, false, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %q.workflow_status (workflow_uuid, status, name, created_at, updated_at, suspend_key)
		VALUES ('waiter', $1, 'wake_plan_probe', 1, 1, $2)`, schema), models.WorkflowStatusSuspended, ResultSuspendKey("target")); err != nil {
		t.Fatal(err)
	}
	// Analyzed before the rows arrive, the planner takes the table for near-empty.
	if _, err := conn.Exec(ctx, fmt.Sprintf(`ANALYZE %q.workflow_status`, schema)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %q.workflow_status (workflow_uuid, status, name, created_at, updated_at, suspend_key, result_waiter_ids)
		SELECT 'wake-plan-' || i, $1, 'wake_plan_probe', 1, 1, CASE WHEN i %% 2 = 1 THEN $2 ELSE $3 END, ARRAY['other']
		FROM generate_series(1, 5000) AS i`, schema), models.WorkflowStatusSuspended, ResultSuspendKey("other"), WaitFirstSuspendKey); err != nil {
		t.Fatal(err)
	}

	s := &SysDB{pool: NewPgxPool(pool), dialect: PostgresDialect{}, schema: schema}
	query, args, err := s.wakeResultWaitersQuery("target", []string{"waiter"})
	if err != nil {
		t.Fatal(err)
	}
	var custom []struct{ Plan planNode }
	if err := conn.QueryRow(ctx, "EXPLAIN (FORMAT JSON) "+query, args...).Scan(&custom); err != nil {
		t.Fatal(err)
	}
	// The generic plan a prepared statement can switch to.
	if _, err := conn.Exec(ctx, "SET plan_cache_mode = force_generic_plan"); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(ctx, "RESET plan_cache_mode") //nolint:errcheck
	if _, err := conn.Exec(ctx, "PREPARE result_wake_plan(text[], text, text, text) AS "+query); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(ctx, "DEALLOCATE result_wake_plan") //nolint:errcheck
	var generic []struct{ Plan planNode }
	literal := func(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }
	execute := fmt.Sprintf("EXPLAIN (FORMAT JSON) EXECUTE result_wake_plan(ARRAY[%s]::text[], %s, %s, %s)",
		literal("waiter"), literal(string(models.WorkflowStatusSuspended)), literal(ResultSuspendKey("target")), literal(WaitFirstSuspendKey))
	if err := conn.QueryRow(ctx, execute).Scan(&generic); err != nil {
		t.Fatal(err)
	}
	for name, plan := range map[string]planNode{"custom": custom[0].Plan, "generic": generic[0].Plan} {
		var scans []string
		for _, node := range plan.nodes() {
			if node.NodeType == "ModifyTable" {
				continue
			}
			if strings.Contains(node.NodeType, "Scan") {
				scans = append(scans, node.NodeType+":"+node.IndexName)
			}
		}
		if len(scans) == 0 {
			t.Fatalf("the %s plan of the wake scans nothing", name)
		}
		for _, scan := range scans {
			// A Bitmap Heap Scan names no index: its Bitmap Index Scan child does.
			if strings.HasPrefix(scan, "Seq Scan") || !(strings.HasSuffix(scan, ":workflow_status_pkey") || strings.HasSuffix(scan, ":")) {
				t.Fatalf("the %s plan of the wake reads %v, want only workflow_status_pkey", name, scans)
			}
		}
	}
}

// TestListingByObjectIDUsesItsIndex checks that, with seq and bitmap scans off, listing
// workflows by object ID reads idx_workflow_status_object_id.
func TestListingByObjectIDUsesItsIndex(t *testing.T) {
	if os.Getenv("DBOS_TEST_BACKEND") == "sqlite" {
		t.Skip("Postgres plan test")
	}
	const schema = "dbos_object_id_plan_test"
	ctx := context.Background()
	pool := planTestPool(t)
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if IsCockroachDB(conn.Conn()) {
		t.Skip("skipping on CockroachDB: the Postgres plan nodes this asserts on are not available")
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, schema)); err != nil {
		t.Fatal(err)
	}
	defer pool.Exec(ctx, fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, schema)) //nolint:errcheck
	if err := RunMigrations(ctx, pool, schema, false, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %q.workflow_status (workflow_uuid, status, name, created_at, updated_at, priority, application_name, object_name, object_id)
		SELECT 'obj-' || i, 'SUCCESS', 'Inbox.receive', i, i, 0, 'app',
		       CASE WHEN i %% 2 = 1 THEN 'Inbox' END, CASE WHEN i %% 2 = 1 THEN 'id-' || i END
		FROM generate_series(0, 1999) AS i`, schema)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(`ANALYZE %q.workflow_status`, schema)); err != nil {
		t.Fatal(err)
	}

	s := &SysDB{pool: NewPgxPool(pool), dialect: PostgresDialect{}, schema: schema, appName: "app"}
	query, args, err := s.listWorkflowsQuery(ListWorkflowsDBInput{ObjectID: []string{"id-1"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	for _, setting := range []string{"SET LOCAL enable_seqscan = off", "SET LOCAL enable_bitmapscan = off"} {
		if _, err := tx.Exec(ctx, setting); err != nil {
			t.Fatal(err)
		}
	}
	var plans []struct{ Plan planNode }
	if err := tx.QueryRow(ctx, "EXPLAIN (FORMAT JSON) "+query, args...).Scan(&plans); err != nil {
		t.Fatal(err)
	}
	var indexes []string
	for _, node := range plans[0].Plan.nodes() {
		if node.IndexName != "" {
			indexes = append(indexes, node.IndexName)
		}
	}
	if !slices.Contains(indexes, "idx_workflow_status_object_id") {
		t.Fatalf("listing by object ID reads %v, want idx_workflow_status_object_id", indexes)
	}
}

// TestListingByObjectIDUsesItsIndexSqlite checks the same on SQLite's plan.
func TestListingByObjectIDUsesItsIndexSqlite(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "plan.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := RunSqliteMigrations(ctx, db, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 1999)
		INSERT INTO workflow_status (workflow_uuid, status, name, created_at, updated_at, priority, application_name, object_name, object_id)
		SELECT 'obj-' || i, 'SUCCESS', 'Inbox.receive', i, i, 0, 'app',
		       CASE WHEN i % 2 = 1 THEN 'Inbox' END, CASE WHEN i % 2 = 1 THEN 'id-' || i END
		FROM n`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `ANALYZE`); err != nil {
		t.Fatal(err)
	}

	s := &SysDB{pool: NewSQLPool(db), dialect: SqliteDialect{}, appName: "app"}
	query, args, err := s.listWorkflowsQuery(ListWorkflowsDBInput{ObjectID: []string{"id-1"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := db.QueryContext(ctx, "EXPLAIN QUERY PLAN "+query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var details []string
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
			t.Fatal(err)
		}
		details = append(details, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(details, func(d string) bool { return strings.Contains(d, "idx_workflow_status_object_id") }) {
		t.Fatalf("listing by object ID plans %v, want idx_workflow_status_object_id", details)
	}
}
