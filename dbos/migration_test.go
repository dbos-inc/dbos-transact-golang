package dbos

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// triggerExists reports whether a trigger of the given name is installed on a
// table in the dbos schema.
func triggerExists(t *testing.T, pool *pgxpool.Pool, table, trigger string) bool {
	t.Helper()
	var found bool
	err := pool.QueryRow(context.Background(), `
		SELECT EXISTS (
			SELECT 1 FROM pg_trigger tg
			JOIN pg_class cl ON tg.tgrelid = cl.oid
			JOIN pg_namespace ns ON cl.relnamespace = ns.oid
			WHERE ns.nspname = 'dbos' AND cl.relname = $1 AND tg.tgname = $2)`,
		table, trigger).Scan(&found)
	require.NoError(t, err)
	return found
}

// poolFromContext extracts the underlying pgxpool from a Context that was
// set up via setupDBOS.
func poolFromContext(t *testing.T, ctx Context) *pgxpool.Pool {
	t.Helper()
	c, ok := ctx.(*dbosContext)
	require.True(t, ok)
	s, ok := c.systemDB.(*sysdb.SysDB)
	require.True(t, ok)
	return PgxPool(s.Pool())
}

// detectCockroach reports whether the pool is connected to CockroachDB, so
// migration tests build and run the same SQL variant the production runner
// selects (some migrations, e.g. 38, emit Postgres-only DDL otherwise).
func detectCockroach(t *testing.T, pool *pgxpool.Pool) bool {
	t.Helper()
	conn, err := pool.Acquire(context.Background())
	require.NoError(t, err)
	defer conn.Release()
	return sysdb.IsCockroachDB(conn.Conn())
}

// TestShouldMigrate verifies the early-exit predicate used to skip the full
// migration pipeline when the schema is already at the latest version.
func TestShouldMigrate(t *testing.T) {
	skipIfSqlite(t, "pg migration pipeline; sqlite uses runSqliteMigrations")
	ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	pool := poolFromContext(t, ctx)
	bg := context.Background()
	migs := sysdb.BuildMigrations("dbos", false)
	latest := migs[len(migs)-1].Version

	// Freshly-migrated schema should report no migration needed.
	need, err := sysdb.ShouldMigrate(bg, pool, "dbos", false)
	require.NoError(t, err)
	assert.False(t, need, "fully migrated schema should not need migration")

	// Rewinding the version makes a migration pending again.
	_, err = pool.Exec(bg, "UPDATE dbos.dbos_migrations SET version = $1", latest-1)
	require.NoError(t, err)
	need, err = sysdb.ShouldMigrate(bg, pool, "dbos", false)
	require.NoError(t, err)
	assert.True(t, need, "rewound schema should need migration")

	// Restore, then drop the dbos_migrations table to simulate a partially
	// initialised schema. shouldMigrate must report True.
	_, err = pool.Exec(bg, "UPDATE dbos.dbos_migrations SET version = $1", latest)
	require.NoError(t, err)
	need, err = sysdb.ShouldMigrate(bg, pool, "dbos", false)
	require.NoError(t, err)
	assert.False(t, need)

	_, err = pool.Exec(bg, "DROP TABLE dbos.dbos_migrations")
	require.NoError(t, err)
	need, err = sysdb.ShouldMigrate(bg, pool, "dbos", false)
	require.NoError(t, err)
	assert.True(t, need, "missing migration table should need migration")

	// A schema that does not exist should also need migration.
	need, err = sysdb.ShouldMigrate(bg, pool, "nonexistent_schema_xyz", false)
	require.NoError(t, err)
	assert.True(t, need, "nonexistent schema should need migration")
}

// TestOnlineMigrationsAreIdempotent rewinds the migration version to just
// before the first online migration and re-runs the runner. Every online
// migration must include IF [NOT] EXISTS guards so that re-running them
// against an already-migrated schema succeeds.
func TestOnlineMigrationsAreIdempotent(t *testing.T) {
	skipIfSqlite(t, "pg online-migration semantics; sqlite migrations are all inline")
	ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	pool := poolFromContext(t, ctx)
	bg := context.Background()
	isCockroach := detectCockroach(t, pool)

	// First online migration is version 22 (drop forked_from index).
	const rewindTo = int64(21)
	migs := sysdb.BuildMigrations("dbos", isCockroach)
	latest := migs[len(migs)-1].Version

	_, err := pool.Exec(bg, "UPDATE dbos.dbos_migrations SET version = $1", rewindTo)
	require.NoError(t, err)

	logger := slog.Default()
	require.NoError(t, sysdb.RunMigrations(bg, pool, "dbos", isCockroach, logger))

	var version int64
	require.NoError(t, pool.QueryRow(bg, "SELECT version FROM dbos.dbos_migrations").Scan(&version))
	assert.Equal(t, latest, version)
}

// TestVersionNotBumpedOnMigrationFailure ensures that when a single migration
// fails mid-run, the dbos_migrations version counter stays at the prior value
// so the runner re-attempts it on next start.
func TestVersionNotBumpedOnMigrationFailure(t *testing.T) {
	skipIfSqlite(t, "pg-only migration failure semantics")
	ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	pool := poolFromContext(t, ctx)
	bg := context.Background()
	isCockroach := detectCockroach(t, pool)
	migs := sysdb.BuildMigrations("dbos", isCockroach)
	latest := migs[len(migs)-1].Version

	const rewindTo = int64(20)
	_, err := pool.Exec(bg, "UPDATE dbos.dbos_migrations SET version = $1", rewindTo)
	require.NoError(t, err)

	err = sysdb.RunMigrations(bg, pool, "dbos", isCockroach, slog.Default())
	require.Error(t, err, "migration 21 should fail because dbos.queues already exists")
	assert.Contains(t, err.Error(), "already exists")

	var version int64
	require.NoError(t, pool.QueryRow(bg, "SELECT version FROM dbos.dbos_migrations").Scan(&version))
	assert.Equal(t, rewindTo, version, "version should still be 20 (migration 21 failed inside its tx)")

	// Clear the conflict and re-run: the catalog tx now commits and the
	// later online migrations idempotently re-apply.
	_, err = pool.Exec(bg, "DROP TABLE dbos.queues")
	require.NoError(t, err)
	require.NoError(t, sysdb.RunMigrations(bg, pool, "dbos", isCockroach, slog.Default()))
	require.NoError(t, pool.QueryRow(bg, "SELECT version FROM dbos.dbos_migrations").Scan(&version))
	assert.Equal(t, latest, version)
}

// TestRunnerResumesAfterInvalidIndex simulates a CREATE INDEX CONCURRENTLY
// that crashed mid-build (leaving an INVALID index) and verifies the runner
// cleans it up and re-runs the migration on the next start.
func TestRunnerResumesAfterInvalidIndex(t *testing.T) {
	skipIfSqlite(t, "pg invalid-index recovery is pg-only")
	ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	pool := poolFromContext(t, ctx)
	bg := context.Background()

	// Postgres-only: CRDB blocks direct pg_index mutation, and its migrations
	// are not online so cleanupInvalidIndexes is never invoked on CRDB.
	conn, err := pool.Acquire(bg)
	require.NoError(t, err)
	if sysdb.IsCockroachDB(conn.Conn()) {
		conn.Release()
		t.Skip("invalid-index recovery is Postgres-only")
	}
	conn.Release()

	const targetIndex = "idx_workflow_status_in_flight_v2"
	const rewindTo = int64(114) // migration 115 builds the target index
	migs := sysdb.BuildMigrations("dbos", false)
	latest := migs[len(migs)-1].Version

	// Drop the valid index, then plant an invalid one of the same name.
	// Flipping pg_index.indisvalid mimics what Postgres leaves behind when
	// CREATE INDEX CONCURRENTLY aborts mid-build.
	_, err = pool.Exec(bg, fmt.Sprintf(`DROP INDEX IF EXISTS dbos.%q`, targetIndex))
	require.NoError(t, err)
	_, err = pool.Exec(bg, fmt.Sprintf(
		`CREATE INDEX %q ON dbos.workflow_status (queue_name, status, priority, created_at) INCLUDE (application_name) WHERE status IN ('ENQUEUED', 'PENDING')`,
		targetIndex))
	require.NoError(t, err)
	_, err = pool.Exec(bg, fmt.Sprintf(
		`UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'dbos.%s'::regclass`,
		targetIndex))
	require.NoError(t, err)

	// Confirm the planted index is INVALID.
	var valid bool
	require.NoError(t, pool.QueryRow(bg,
		fmt.Sprintf(`SELECT indisvalid FROM pg_index WHERE indexrelid = 'dbos.%s'::regclass`, targetIndex)).Scan(&valid))
	assert.False(t, valid)

	// Rewind so the runner re-applies migration 115.
	_, err = pool.Exec(bg, "UPDATE dbos.dbos_migrations SET version = $1", rewindTo)
	require.NoError(t, err)

	// Re-run migrations. cleanupInvalidIndexes should drop the invalid index,
	// then migration 115+ rebuild it.
	require.NoError(t, sysdb.RunMigrations(bg, pool, "dbos", false, slog.Default()))

	require.NoError(t, pool.QueryRow(bg,
		fmt.Sprintf(`SELECT indisvalid FROM pg_index WHERE indexrelid = 'dbos.%s'::regclass`, targetIndex)).Scan(&valid))
	assert.True(t, valid, "index should be valid after cleanup + rebuild")

	var version int64
	require.NoError(t, pool.QueryRow(bg, "SELECT version FROM dbos.dbos_migrations").Scan(&version))
	assert.Equal(t, latest, version)
}

// TestNewSystemDatabaseErrorPathNoDeadlock forces shouldMigrate to fail inside
// newSystemDatabase and verifies the error is returned instead of deadlocking.
// The error paths after the CockroachDB-detection Acquire call pool.Close()
// while that connection is still checked out; puddle's Close blocks until all
// resources are destroyed, and the deferred Release can only run after
// newSystemDatabase returns — a single-goroutine deadlock.
func TestNewSystemDatabaseErrorPathNoDeadlock(t *testing.T) {
	skipIfSqlite(t, "pg pool lifecycle; sqlite has no pgx pool to close")
	databaseURL := getDatabaseURL()
	bg := context.Background()

	pool, err := pgxpool.New(bg, databaseURL)
	require.NoError(t, err)
	defer pool.Close()

	// A migration table without a version column makes shouldMigrate fail
	// with a non-retryable error (undefined column).
	const schema = "deadlock_test_schema"
	_, err = pool.Exec(bg, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	require.NoError(t, err)
	_, err = pool.Exec(bg, fmt.Sprintf("CREATE SCHEMA %s", schema))
	require.NoError(t, err)
	_, err = pool.Exec(bg, fmt.Sprintf("CREATE TABLE %s.%s (bogus INT)", schema, sysdb.MigrationTable))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pool.Exec(bg, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	})

	done := make(chan error, 1)
	go func() {
		_, sdErr := sysdb.NewSystemDatabase(bg, sysdb.NewSystemDatabaseInput{
			DatabaseURL:    databaseURL,
			DatabaseSchema: schema,
			Logger:         slog.Default(),
		})
		done <- sdErr
	}()

	select {
	case sdErr := <-done:
		require.Error(t, sdErr)
		assert.Contains(t, sdErr.Error(), "failed to determine migration status")
	case <-time.After(30 * time.Second):
		t.Fatal("newSystemDatabase deadlocked on its error path: pool.Close() waits on the still-acquired CockroachDB-detection connection")
	}
}

// TestMigrationStatements verifies the printable migration SQL (used by
// `dbos migrate --print-migrations`) is complete: executing it on a fresh
// database leaves the schema fully migrated.
func TestMigrationStatements(t *testing.T) {
	skipIfSqlite(t, "printable migration SQL targets Postgres")
	skipIfCockroach(t, "printable migration SQL is built with isCockroach=false")
	ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	pool := poolFromContext(t, ctx)
	bg := context.Background()

	migs := sysdb.BuildMigrations("dbos", false)
	latest := migs[len(migs)-1].Version

	// Invalid migration numbers are rejected.
	_, err := MigrationStatements("", 0)
	require.Error(t, err)
	_, err = MigrationStatements("", int(latest)+1)
	require.Error(t, err)

	stmts, err := MigrationStatements("", 1)
	require.NoError(t, err)
	require.Greater(t, len(stmts), 2)
	assert.Equal(t, `CREATE SCHEMA IF NOT EXISTS "dbos";`, stmts[0])
	assert.Equal(t, `CREATE TABLE IF NOT EXISTS "dbos".dbos_migrations (version BIGINT NOT NULL PRIMARY KEY);`, stmts[1])
	assert.Contains(t, stmts, `INSERT INTO "dbos".dbos_migrations (version) VALUES (1);`)
	assert.Equal(t, fmt.Sprintf(`UPDATE "dbos".dbos_migrations SET version = %d;`, latest), stmts[len(stmts)-1])
	assert.Contains(t, stmts, "-- Migration 10 skipped: not applicable on fresh databases")
	for _, stmt := range stmts {
		assert.NotContains(t, stmt, "DO $$")
		assert.NotContains(t, stmt, "ADD PRIMARY KEY (message_uuid)")
	}

	// Starting mid-way omits the prelude and earlier migrations.
	mid, err := MigrationStatements("", 10)
	require.NoError(t, err)
	assert.Equal(t, "-- Migration 10 skipped: not applicable on fresh databases", mid[0])
	assert.Equal(t, `UPDATE "dbos".dbos_migrations SET version = 10;`, mid[1])
	assert.Contains(t, mid, "-- Migration 11")
	assert.NotContains(t, mid, stmts[0])
	assert.NotContains(t, mid, "-- Migration 9")

	// The unused versions between the Go history and the shared base emit no
	// bookkeeping, and a from inside the gap starts at the shared base.
	assert.Contains(t, stmts, "-- Migration 100")
	assert.Contains(t, stmts, fmt.Sprintf("-- Migration %d", latest))
	assert.NotContains(t, stmts, `UPDATE "dbos".dbos_migrations SET version = 48;`)
	gap, err := MigrationStatements("", int(sysdb.SharedMigrationBase)-1)
	require.NoError(t, err)
	assert.Equal(t, "-- Migration 100", gap[0])

	_, err = pool.Exec(bg, "DROP SCHEMA dbos CASCADE")
	require.NoError(t, err)

	for _, stmt := range stmts {
		_, err := pool.Exec(bg, stmt)
		require.NoError(t, err, "statement failed: %s", stmt)
	}

	need, err := sysdb.ShouldMigrate(bg, pool, "dbos", false)
	require.NoError(t, err)
	assert.False(t, need, "SQL from MigrationStatements should leave the schema fully migrated")
	var version int64
	require.NoError(t, pool.QueryRow(bg, "SELECT version FROM dbos.dbos_migrations").Scan(&version))
	assert.Equal(t, latest, version)

	// A notifying transaction takes a global lock, so the streams and
	// workflow_events triggers were replaced by coalesced notifications pushed off
	// the write path. The notifications trigger stays: DBOS.Send may run in a
	// process with no notifier loop to flush a notification for it.
	assert.False(t, triggerExists(t, pool, "streams", "dbos_streams_trigger"))
	assert.False(t, triggerExists(t, pool, "workflow_events", "dbos_workflow_events_trigger"))
	assert.True(t, triggerExists(t, pool, "notifications", "dbos_notifications_trigger"),
		"the notifications trigger must be kept for senders with no notifier loop")

	// A funny schema name is quoted throughout and applies cleanly.
	funny := "F8nny_sCHem@-n@m3"
	fstmts, err := MigrationStatements(funny, 1)
	require.NoError(t, err)
	assert.Equal(t, fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS "%s";`, funny), fstmts[0])
	for _, stmt := range fstmts {
		assert.NotContains(t, stmt, "CREATE TABLE "+funny+".")
	}
	for _, stmt := range fstmts {
		_, err := pool.Exec(bg, stmt)
		require.NoError(t, err, "statement failed: %s", stmt)
	}
	need, err = sysdb.ShouldMigrate(bg, pool, funny, false)
	require.NoError(t, err)
	assert.False(t, need)
	_, err = pool.Exec(bg, fmt.Sprintf(`DROP SCHEMA "%s" CASCADE`, funny))
	require.NoError(t, err)
}

// TestSkipMigrationsVerifiesMigratedDatabase launches against an already-migrated database.
func TestSkipMigrationsVerifiesMigratedDatabase(t *testing.T) {
	setupDBOS(t, setupDBOSOptions{dropDB: true})

	verifyingCtx, err := NewContext(context.Background(), Config{
		DatabaseURL:    backendDatabaseURL(t),
		AppName:        "test-app",
		SkipMigrations: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(verifyingCtx, 30*time.Second) })

	workflow := func(ctx Context, _ string) (string, error) { return "migrated", nil }
	RegisterWorkflow(verifyingCtx, workflow, WithWorkflowName("SkipMigrationsWorkflow"))
	require.NoError(t, verifyingCtx.Launch())

	handle, err := RunWorkflow(verifyingCtx, workflow, "")
	require.NoError(t, err)
	result, err := handle.GetResult()
	require.NoError(t, err)
	assert.Equal(t, "migrated", result)
}

// TestSkipMigrationsRejectsUnmigratedSchema fails launch on an unmigrated schema,
// without creating anything on the way past.
func TestSkipMigrationsRejectsUnmigratedSchema(t *testing.T) {
	skipIfSqlite(t, "pg schema semantics; sqlite has no schemas")
	databaseURL := getDatabaseURL()
	bg := context.Background()

	pool, err := pgxpool.New(bg, databaseURL)
	require.NoError(t, err)
	defer pool.Close()

	const schema = "skip_migrations_unmigrated"
	_, err = pool.Exec(bg, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pool.Exec(bg, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	})

	migs := sysdb.BuildMigrations(schema, detectCockroach(t, pool))
	latest := migs[len(migs)-1].Version

	_, err = NewContext(bg, Config{
		DatabaseURL:    databaseURL,
		AppName:        "test-app",
		DatabaseSchema: schema,
		SkipMigrations: true,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), fmt.Sprintf("is at schema version 0, but this version of DBOS requires %d", latest))

	var schemaExists bool
	require.NoError(t, pool.QueryRow(bg,
		`SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name = $1)`,
		schema).Scan(&schemaExists))
	assert.False(t, schemaExists, "verification must not create the schema")
}

// TestSkipMigrationsVersionComparison rejects a database behind this build and
// tolerates one ahead of it.
func TestSkipMigrationsVersionComparison(t *testing.T) {
	skipIfSqlite(t, "pg schema semantics; sqlite has no schemas")
	databaseURL := getDatabaseURL()
	bg := context.Background()

	pool, err := pgxpool.New(bg, databaseURL)
	require.NoError(t, err)
	defer pool.Close()

	const schema = "skip_migrations_versioned"
	_, err = pool.Exec(bg, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pool.Exec(bg, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	})

	isCockroach := detectCockroach(t, pool)
	require.NoError(t, sysdb.RunMigrations(bg, pool, schema, isCockroach, slog.Default()))
	migs := sysdb.BuildMigrations(schema, isCockroach)
	latest := migs[len(migs)-1].Version

	setVersion := func(version int64) {
		t.Helper()
		_, err := pool.Exec(bg, fmt.Sprintf("UPDATE %s.%s SET version = $1", schema, sysdb.MigrationTable), version)
		require.NoError(t, err)
	}
	newVerifyingContext := func() (Context, error) {
		return NewContext(bg, Config{
			DatabaseURL:    databaseURL,
			AppName:        "test-app",
			DatabaseSchema: schema,
			SkipMigrations: true,
		})
	}

	setVersion(latest - 1)
	_, err = newVerifyingContext()
	require.Error(t, err)
	assert.Contains(t, err.Error(), fmt.Sprintf("is at schema version %d, but this version of DBOS requires %d", latest-1, latest))

	setVersion(latest + 1)
	aheadCtx, err := newVerifyingContext()
	require.NoError(t, err, "a database ahead of this build belongs to a newer peer")
	require.NoError(t, Shutdown(aheadCtx, 30*time.Second))
}

// TestSkipMigrationsDoesNotCreateDatabase fails on a missing system database.
func TestSkipMigrationsDoesNotCreateDatabase(t *testing.T) {
	skipIfSqlite(t, "pg database creation; sqlite is covered by TestSkipMigrationsSqlite")
	bg := context.Background()
	parsedURL, err := url.Parse(getDatabaseURL())
	require.NoError(t, err)
	if parsedURL.Scheme == "" {
		t.Skip("DBOS_SYSTEM_DATABASE_URL is not in URL form")
	}

	const databaseName = "dbos_skip_migrations_missing"
	adminURL := *parsedURL
	adminURL.Path = "/postgres"
	adminConn, err := pgx.Connect(bg, adminURL.String())
	require.NoError(t, err)
	defer adminConn.Close(bg)
	require.NoError(t, sysdb.DropDatabaseIfExists(bg, adminConn, databaseName))

	missingURL := *parsedURL
	missingURL.Path = "/" + databaseName
	_, err = NewContext(bg, Config{
		DatabaseURL:    missingURL.String(),
		AppName:        "test-app",
		SkipMigrations: true,
	})
	require.Error(t, err)

	var exists bool
	require.NoError(t, adminConn.QueryRow(bg, "SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)", databaseName).Scan(&exists))
	assert.False(t, exists, "verification must not create the system database")
}

// TestSkipMigrationsSqlite covers the sqlite paths: a missing file and an unmigrated one.
func TestSkipMigrationsSqlite(t *testing.T) {
	bg := context.Background()
	migs := sysdb.BuildSqliteMigrations()
	latest := migs[len(migs)-1].Version

	missingPath := filepath.Join(t.TempDir(), "missing.db")
	_, err := NewContext(bg, Config{
		DatabaseURL:    "sqlite:" + missingPath,
		AppName:        "test-app",
		SkipMigrations: true,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "does not exist")
	_, statErr := os.Stat(missingPath)
	assert.True(t, os.IsNotExist(statErr), "verification must not create the database file")

	unmigratedPath := filepath.Join(t.TempDir(), "unmigrated.db")
	file, err := os.Create(unmigratedPath)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	_, err = NewContext(bg, Config{
		DatabaseURL:    "sqlite:" + unmigratedPath,
		AppName:        "test-app",
		SkipMigrations: true,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), fmt.Sprintf("is at schema version 0, but this version of DBOS requires %d", latest))
}

// TestMigrate prepares a system database for an application role that cannot
// run DDL, which then launches with SkipMigrations.
func TestMigrate(t *testing.T) {
	skipIfSqlite(t, "pg roles and schemas; sqlite is covered by TestMigrateSqlite")
	skipIfCockroach(t, "insecure-mode CRDB rejects password login roles")
	bg := context.Background()
	parsedURL, err := url.Parse(getDatabaseURL())
	require.NoError(t, err)
	if parsedURL.Scheme == "" {
		t.Skip("DBOS_SYSTEM_DATABASE_URL is not in URL form")
	}

	const schema = "programmatic_migrate"
	const role = "dbos_migrate_app_role"
	const rolePw = "migrate_pw"
	// The system database exists before the limited role connects to it.
	require.NoError(t, Migrate(bg, getDatabaseURL(), WithMigrateSchema(schema)))

	admin, err := pgxpool.New(bg, getDatabaseURL())
	require.NoError(t, err)
	defer admin.Close()
	dropRole := func() {
		_, _ = admin.Exec(bg, "DROP OWNED BY "+role)
		_, _ = admin.Exec(bg, "DROP ROLE IF EXISTS "+role)
	}
	dropRole()
	_, err = admin.Exec(bg, fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s' NOSUPERUSER NOCREATEDB NOCREATEROLE", role, rolePw))
	require.NoError(t, err)
	_, err = admin.Exec(bg, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	require.NoError(t, err)
	t.Cleanup(func() {
		dropRole()
		_, _ = admin.Exec(bg, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	})

	limitedURL := *parsedURL
	limitedURL.User = url.UserPassword(role, rolePw)
	newLimitedContext := func() (Context, error) {
		return NewContext(bg, Config{
			DatabaseURL:    limitedURL.String(),
			AppName:        "test-app",
			DatabaseSchema: schema,
			SkipMigrations: true,
		})
	}

	_, err = newLimitedContext()
	require.Error(t, err, "the schema is not migrated yet")

	require.NoError(t, Migrate(bg, getDatabaseURL(), WithMigrateSchema(schema), WithMigrateApplicationRole(role)))
	migs := sysdb.BuildMigrations(schema, false)
	var version int64
	require.NoError(t, admin.QueryRow(bg, fmt.Sprintf("SELECT version FROM %s.%s", schema, sysdb.MigrationTable)).Scan(&version))
	assert.Equal(t, migs[len(migs)-1].Version, version)
	// Already migrated: a no-op.
	require.NoError(t, Migrate(bg, getDatabaseURL(), WithMigrateSchema(schema)))

	limitedCtx, err := newLimitedContext()
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(limitedCtx, 30*time.Second) })
	workflow := func(ctx Context, _ string) (string, error) { return "migrated", nil }
	RegisterWorkflow(limitedCtx, workflow, WithWorkflowName("MigrateWorkflow"))
	require.NoError(t, limitedCtx.Launch())
	handle, err := RunWorkflow(limitedCtx, workflow, "")
	require.NoError(t, err)
	result, err := handle.GetResult()
	require.NoError(t, err)
	assert.Equal(t, "migrated", result)
}

// TestMigrateShardingNeedsTheEnterpriseModule: core's tests link no sharding backend.
func TestMigrateShardingNeedsTheEnterpriseModule(t *testing.T) {
	err := Migrate(context.Background(), getDatabaseURL(), WithMigrateSharding())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Using a sharded system database requires go.dbos.dev/dbos-enterprise-go")
	assert.Contains(t, err.Error(), `import _ "go.dbos.dev/dbos-enterprise-go"`)
}

// TestMigrateSqlite migrates a sqlite file that SkipMigrations then accepts.
func TestMigrateSqlite(t *testing.T) {
	bg := context.Background()
	databaseURL := "sqlite:" + filepath.Join(t.TempDir(), "migrated.db")

	err := Migrate(bg, databaseURL, WithMigrateApplicationRole("app"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not supported for SQLite")

	require.NoError(t, Migrate(bg, databaseURL))
	ctx, err := NewContext(bg, Config{
		DatabaseURL:    databaseURL,
		AppName:        "test-app",
		SkipMigrations: true,
	})
	require.NoError(t, err)
	require.NoError(t, Shutdown(ctx, 30*time.Second))
}

// TestMigrateSqliteConcurrent starts several migrations on one new sqlite file at once.
func TestMigrateSqliteConcurrent(t *testing.T) {
	bg := context.Background()
	databaseURL := "sqlite:" + filepath.Join(t.TempDir(), "concurrent.db")

	const openers = 6
	errs := make(chan error, openers)
	start := make(chan struct{})
	for range openers {
		go func() {
			<-start
			errs <- Migrate(bg, databaseURL)
		}()
	}
	close(start)
	for range openers {
		require.NoError(t, <-errs)
	}

	ctx, err := NewContext(bg, Config{
		DatabaseURL:    databaseURL,
		AppName:        "test-app",
		SkipMigrations: true,
	})
	require.NoError(t, err)
	require.NoError(t, Shutdown(ctx, 30*time.Second))
}

// newTestDatabaseURL returns the URL of a database that does not exist, and drops it at the end of the test.
func newTestDatabaseURL(t *testing.T, name string) string {
	t.Helper()
	bg := context.Background()
	parsedURL, err := url.Parse(getDatabaseURL())
	require.NoError(t, err)
	if parsedURL.Scheme == "" {
		t.Skip("DBOS_SYSTEM_DATABASE_URL is not in URL form")
	}
	adminURL := *parsedURL
	adminURL.Path = "/postgres"
	admin, err := pgx.Connect(bg, adminURL.String())
	require.NoError(t, err)
	require.NoError(t, sysdb.DropDatabaseIfExists(bg, admin, name))
	t.Cleanup(func() {
		assert.NoError(t, sysdb.DropDatabaseIfExists(bg, admin, name))
		admin.Close(bg)
	})
	parsedURL.Path = "/" + name
	return parsedURL.String()
}

// TestMigrateConcurrent starts several migrations on one new database at once.
func TestMigrateConcurrent(t *testing.T) {
	skipIfSqlite(t, "sqlite is covered by TestMigrateSqliteConcurrent")
	skipIfCockroach(t, "CockroachDB grants every advisory lock, so migrations run unserialized")
	bg, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	databaseURL := newTestDatabaseURL(t, "dbos_migrate_concurrent")

	const openers = 6
	errs := make(chan error, openers)
	start := make(chan struct{})
	for range openers {
		go func() {
			<-start
			errs <- Migrate(bg, databaseURL)
		}()
	}
	close(start)
	for range openers {
		assert.NoError(t, <-errs)
	}

	ctx, err := NewContext(bg, Config{
		DatabaseURL:    databaseURL,
		AppName:        "test-app",
		SkipMigrations: true,
	})
	require.NoError(t, err)
	require.NoError(t, Shutdown(ctx, 30*time.Second))
}

// TestMigrationLock covers the lock that lets one process at a time migrate a database.
func TestMigrationLock(t *testing.T) {
	skipIfSqlite(t, "sqlite migrations take the write lock of the file")
	skipIfCockroach(t, "CockroachDB grants every advisory lock")
	bg, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	databaseURL := newTestDatabaseURL(t, "dbos_migration_lock")
	require.NoError(t, Migrate(bg, databaseURL))

	other, err := pgx.Connect(bg, databaseURL)
	require.NoError(t, err)
	defer other.Close(bg)
	unlock := func(t *testing.T) {
		t.Helper()
		var released bool
		require.NoError(t, other.QueryRow(bg, "SELECT pg_advisory_unlock($1)", int64(sysdb.MigrationLockID)).Scan(&released))
		require.True(t, released)
	}
	watch, err := pgxpool.New(bg, databaseURL)
	require.NoError(t, err)
	defer watch.Close()
	count := func(t *testing.T, query string, args ...any) int {
		t.Helper()
		var n int
		require.NoError(t, watch.QueryRow(bg, query, args...).Scan(&n))
		return n
	}
	lockHolders := func(t *testing.T) int {
		t.Helper()
		return count(t, `SELECT count(*) FROM pg_locks l JOIN pg_database d ON d.oid = l.database
			WHERE d.datname = current_database() AND l.locktype = 'advisory' AND l.granted AND l.classid = 0 AND l.objid = $1`, int64(sysdb.MigrationLockID))
	}
	awaitWaiters := func(t *testing.T, waiters int) {
		t.Helper()
		require.Eventually(t, func() bool {
			return count(t, `SELECT count(*) FROM pg_stat_activity
				WHERE datname = current_database() AND state = 'idle' AND query LIKE 'SELECT pg_try_advisory_lock%'`) == waiters
		}, 30*time.Second, 10*time.Millisecond)
	}
	lock := func(t *testing.T) {
		t.Helper()
		awaitWaiters(t, 0) // The closed connection of an earlier subtest can stay visible for a moment.
		_, err := other.Exec(bg, "SELECT pg_advisory_lock($1)", int64(sysdb.MigrationLockID))
		require.NoError(t, err)
	}
	schemas := func(t *testing.T, schema string) int {
		t.Helper()
		return count(t, `SELECT count(*) FROM pg_namespace WHERE nspname = $1`, schema)
	}
	shortenTimeout := func(t *testing.T) {
		t.Helper()
		timeout := sysdb.MigrationLockTimeout
		sysdb.MigrationLockTimeout = 100 * time.Millisecond
		t.Cleanup(func() { sysdb.MigrationLockTimeout = timeout })
	}

	t.Run("WaitsForTheHolder", func(t *testing.T) {
		lock(t)
		done := make(chan error, 1)
		go func() { done <- Migrate(bg, databaseURL, WithMigrateSchema("lock_wait")) }()
		awaitWaiters(t, 1)
		assert.Zero(t, schemas(t, "lock_wait"), "the waiter must not migrate")
		unlock(t)
		require.NoError(t, <-done)
		assert.Equal(t, 1, schemas(t, "lock_wait"))
		assert.Zero(t, lockHolders(t))
	})

	t.Run("WaiterStopsAtTheNewestVersion", func(t *testing.T) {
		require.NoError(t, Migrate(bg, databaseURL, WithMigrateSchema("lock_done")))
		_, err := watch.Exec(bg, `UPDATE lock_done.dbos_migrations SET version = version - 1`)
		require.NoError(t, err)
		lock(t)
		defer unlock(t)
		done := make(chan error, 1)
		go func() { done <- Migrate(bg, databaseURL, WithMigrateSchema("lock_done")) }()
		// A second try shows that the waiter read the older version after the first one and did not go on.
		tries := map[time.Time]bool{}
		require.Eventually(t, func() bool {
			var try time.Time
			if watch.QueryRow(bg, `SELECT query_start FROM pg_stat_activity
				WHERE datname = current_database() AND query LIKE 'SELECT pg_try_advisory_lock%'`).Scan(&try) == nil {
				tries[try] = true
			}
			return len(tries) >= 2
		}, 30*time.Second, 10*time.Millisecond, "the waiter must not go on before the newest version")
		assert.Empty(t, done)
		_, err = watch.Exec(bg, `UPDATE lock_done.dbos_migrations SET version = version + 1`)
		require.NoError(t, err)
		require.NoError(t, <-done)
	})

	t.Run("MigrateFailsAtTheTimeout", func(t *testing.T) {
		shortenTimeout(t)
		lock(t)
		defer unlock(t)
		err := Migrate(bg, databaseURL, WithMigrateSchema("lock_timeout"))
		require.ErrorContains(t, err, "could not take the migration lock within 100ms")
		assert.Zero(t, schemas(t, "lock_timeout"))
	})

	t.Run("LaunchGoesOnAtTheTimeout", func(t *testing.T) {
		shortenTimeout(t)
		lock(t)
		defer unlock(t)
		ctx, err := NewContext(bg, Config{DatabaseURL: databaseURL, DatabaseSchema: "lock_launch", AppName: "test-app"})
		require.NoError(t, err)
		require.NoError(t, Shutdown(ctx, 30*time.Second))
		assert.Equal(t, 1, schemas(t, "lock_launch"))
	})

	t.Run("CancelEndsTheWait", func(t *testing.T) {
		lock(t)
		defer unlock(t)
		ctx, cancel := context.WithCancel(bg)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- Migrate(ctx, databaseURL, WithMigrateSchema("lock_cancel")) }()
		awaitWaiters(t, 1)
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		assert.Zero(t, schemas(t, "lock_cancel"))
	})

	t.Run("ReleasedAfterAnError", func(t *testing.T) {
		_, err := watch.Exec(bg, `CREATE SCHEMA lock_error; CREATE TABLE lock_error.workflow_status (id INT)`)
		require.NoError(t, err)
		require.ErrorContains(t, Migrate(bg, databaseURL, WithMigrateSchema("lock_error")), "failed to execute migration 1")
		assert.Zero(t, lockHolders(t))
	})

	t.Run("ReleasedAfterACancel", func(t *testing.T) {
		// An uncommitted schema of the same name blocks the migration while it holds the lock.
		tx, err := other.Begin(bg)
		require.NoError(t, err)
		defer tx.Rollback(bg)
		_, err = tx.Exec(bg, `CREATE SCHEMA lock_cancel_held`)
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(bg)
		defer cancel()
		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, nil))
		done := make(chan error, 1)
		go func() {
			done <- Migrate(ctx, databaseURL, WithMigrateSchema("lock_cancel_held"), WithMigrateLogger(logger))
		}()
		require.Eventually(t, func() bool {
			return lockHolders(t) == 1 && count(t, `SELECT count(*) FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE 'CREATE SCHEMA%'`) == 1
		}, 30*time.Second, 10*time.Millisecond)
		cancel()
		require.ErrorContains(t, <-done, "context canceled")
		assert.Zero(t, lockHolders(t))
		assert.NotContains(t, logs.String(), "Failed to release the migration lock")
	})
}

// migrationLockTracer records the connection of each try to take the migration lock.
type migrationLockTracer struct{ conns []*pgx.Conn }

func (tr *migrationLockTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "pg_try_advisory_lock") {
		tr.conns = append(tr.conns, conn)
	}
	return ctx
}

func (tr *migrationLockTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TestMigrateWithOneConnectionPool migrates through a custom pool that allows one connection.
// The connection of the lock must be closed, and a migrated database must take no lock.
func TestMigrateWithOneConnectionPool(t *testing.T) {
	skipIfSqlite(t, "pg pool; sqlite has no pgx pool")
	bg := context.Background()
	databaseURL := newTestDatabaseURL(t, "dbos_one_connection")
	require.NoError(t, Migrate(bg, databaseURL))

	config, err := pgxpool.ParseConfig(databaseURL)
	require.NoError(t, err)
	config.MaxConns = 1
	tracer := &migrationLockTracer{}
	config.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(bg, config)
	require.NoError(t, err)
	defer pool.Close()
	open := func() {
		ctx, err := NewContext(bg, Config{
			SystemDBPool:   pool,
			DatabaseSchema: "one_connection",
			AppName:        "test-app",
		})
		require.NoError(t, err)
		require.NoError(t, Shutdown(ctx, 30*time.Second))
	}
	open()
	require.Len(t, tracer.conns, 1)
	assert.True(t, tracer.conns[0].IsClosed(), "the connection of the lock must be closed")
	open()
	assert.Len(t, tracer.conns, 1, "a migrated database must take no lock")
}

// TestSharedMigrationsThrough142 checks the schema migrations 131 to 142 add, as every SDK has them, on a new
// database and on one upgraded from version 130.
func TestSharedMigrationsThrough142(t *testing.T) {
	ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
	sysDB := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)
	prefix := sysDB.Dialect().SchemaPrefix(sysDB.Schema())
	sqlite := sysDB.Dialect().Name() == DialectSQLite
	databaseURL := backendDatabaseURL(t)
	bg := context.Background()

	check := func(t *testing.T) {
		t.Helper()
		_, err := sysDB.Pool().Exec(bg, sysDB.RenderSQL(`DELETE FROM %sexternal_objects`, prefix))
		require.NoError(t, err)
		insertObject := sysDB.RenderSQL(`INSERT INTO %sexternal_objects (object_key, store_id, workflow_uuid, created_at) VALUES ($1, $2, $3, $4)`, prefix)
		_, err = sysDB.Pool().Exec(bg, insertObject, "key", "store", "owner", int64(1))
		require.NoError(t, err)
		_, err = sysDB.Pool().Exec(bg, insertObject, "key", "store", "other-owner", int64(2))
		require.Error(t, err)
		assert.True(t, sysDB.Dialect().IsUniqueViolation(err), "(store_id, object_key) is the primary key: %v", err)

		workflowID := insertSuspendedWorkflow(t, ctx, nil, 0, nil)
		var archivePending *bool
		require.NoError(t, sysDB.Pool().QueryRow(bg, sysDB.RenderSQL(`SELECT archive_pending FROM %sworkflow_status WHERE workflow_uuid = $1`, prefix), workflowID).Scan(&archivePending))
		assert.Nil(t, archivePending, "archive_pending defaults to NULL")
		var objectName, objectID *string
		require.NoError(t, sysDB.Pool().QueryRow(bg, sysDB.RenderSQL(`SELECT object_name, object_id FROM %sworkflow_status WHERE workflow_uuid = $1`, prefix), workflowID).Scan(&objectName, &objectID))
		assert.Nil(t, objectName, "object_name defaults to NULL")
		assert.Nil(t, objectID, "object_id defaults to NULL")
		rows, err := sysDB.Pool().Query(bg, sysDB.RenderSQL(`SELECT object_name, object_id, queue_partition_key FROM %sworkflow_schedules`, prefix))
		require.NoError(t, err, "migration 139 adds the schedule columns")
		rows.Close()

		_, err = sysDB.Pool().Exec(bg, sysDB.RenderSQL(`DELETE FROM %sdurable_object_state`, prefix))
		require.NoError(t, err)
		insertState := sysDB.RenderSQL(`INSERT INTO %sdurable_object_state (application_name, object_name, object_id, key, value) VALUES ($1, $2, $3, $4, $5)`, prefix)
		_, err = sysDB.Pool().Exec(bg, insertState, "app", "Agent", "a1", "key", "1")
		require.NoError(t, err)
		_, err = sysDB.Pool().Exec(bg, insertState, "app", "Agent", "a1", "key", "2")
		require.Error(t, err)
		assert.True(t, sysDB.Dialect().IsUniqueViolation(err), "(application_name, object_name, object_id, key) is the primary key: %v", err)
		_, err = sysDB.Pool().Exec(bg, insertState, "app", "Agent", "a2", "key", "2")
		require.NoError(t, err)
		var updatedAt int64
		require.NoError(t, sysDB.Pool().QueryRow(bg, sysDB.RenderSQL(`SELECT MIN(updated_at) FROM %sdurable_object_state`, prefix)).Scan(&updatedAt))
		assert.Greater(t, updatedAt, time.Now().Add(-time.Hour).UnixMilli(), "updated_at defaults to the database clock in milliseconds")

		if sqlite {
			var columnType string
			require.NoError(t, sysDB.Pool().QueryRow(bg, `SELECT type FROM pragma_table_info('workflow_status') WHERE name = 'archive_pending'`).Scan(&columnType))
			assert.Equal(t, "BOOLEAN", columnType)
			require.NoError(t, sysDB.Pool().QueryRow(bg, `SELECT type FROM pragma_table_info('workflow_status') WHERE name = 'result_waiter_ids'`).Scan(&columnType))
			assert.Equal(t, "TEXT", columnType, "migration 136 stores the waiter list as a JSON array in TEXT")
			for index, want := range map[string][]string{
				"idx_external_objects_store_created_at": {"store_id", "created_at"},
				"idx_workflow_status_archive_pending":   {"application_name", "completed_at", "workflow_uuid"},
				"idx_workflow_status_object":            {"object_name", "created_at", "application_name"},
				"idx_workflow_status_object_id":         {"object_id", "created_at", "application_name"},
			} {
				rows, err := sysDB.Pool().Query(bg, `SELECT name FROM pragma_index_info(?1) ORDER BY seqno`, index)
				require.NoError(t, err)
				var columns []string
				for rows.Next() {
					var column string
					require.NoError(t, rows.Scan(&column))
					columns = append(columns, column)
				}
				require.NoError(t, rows.Close())
				assert.Equal(t, want, columns, "index %s", index)
			}
			for index, where := range map[string]string{
				"idx_workflow_status_archive_pending": `WHERE "archive_pending" IS TRUE`,
				"idx_workflow_status_object":          `WHERE "object_name" IS NOT NULL`,
				"idx_workflow_status_object_id":       `WHERE "object_id" IS NOT NULL`,
			} {
				var definition string
				require.NoError(t, sysDB.Pool().QueryRow(bg, `SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?1`, index).Scan(&definition))
				assert.Contains(t, definition, where, "index %s", index)
			}
			return
		}

		var dataType string
		require.NoError(t, sysDB.Pool().QueryRow(bg, `SELECT data_type FROM information_schema.columns
			WHERE table_schema = $1 AND table_name = 'workflow_status' AND column_name = 'archive_pending'`, sysDB.Schema()).Scan(&dataType))
		assert.Equal(t, "boolean", dataType)
		var waitersType, waitersElement string
		require.NoError(t, sysDB.Pool().QueryRow(bg, `SELECT data_type, udt_name FROM information_schema.columns
			WHERE table_schema = $1 AND table_name = 'workflow_status' AND column_name = 'result_waiter_ids'`, sysDB.Schema()).Scan(&waitersType, &waitersElement))
		assert.Equal(t, "ARRAY", waitersType, "migration 136 adds result_waiter_ids as text[]")
		assert.Equal(t, "_text", waitersElement)
		// CockroachDB spells out each column's direction, lowercases the literal and names INCLUDE STORING.
		normalize := strings.NewReplacer(" ASC", "", "true", "TRUE", "STORING", "INCLUDE")
		for index, want := range map[string][]string{
			"idx_external_objects_store_created_at": {"(store_id, created_at)"},
			"idx_workflow_status_archive_pending":   {"(application_name, completed_at, workflow_uuid)", "WHERE (archive_pending IS TRUE)"},
			"idx_workflow_status_object":            {"(object_name, created_at) INCLUDE (application_name)", "WHERE (object_name IS NOT NULL)"},
			"idx_workflow_status_object_id":         {"(object_id, created_at) INCLUDE (application_name)", "WHERE (object_id IS NOT NULL)"},
		} {
			var definition string
			require.NoError(t, sysDB.Pool().QueryRow(bg, `SELECT indexdef FROM pg_indexes WHERE schemaname = $1 AND indexname = $2`, sysDB.Schema(), index).Scan(&definition), "index %s", index)
			for _, fragment := range want {
				assert.Contains(t, normalize.Replace(definition), fragment, "index %s", index)
			}
		}
		var statementTime int
		require.NoError(t, sysDB.Pool().QueryRow(bg, `SELECT count(*) FROM information_schema.columns WHERE table_schema = $1
			AND ((table_name = 'workflow_status' AND column_name IN ('created_at', 'updated_at'))
				OR (table_name = 'workflow_input' AND column_name = 'retention_timestamp'))
			AND column_default LIKE '%clock_timestamp()%'`, sysDB.Schema()).Scan(&statementTime))
		assert.Equal(t, 3, statementTime, "created_at, updated_at and retention_timestamp default to statement time")
	}

	t.Run("NewDatabase", check)

	t.Run("UpgradedFromVersion130", func(t *testing.T) {
		if !sqlite {
			// Version 130 has migration 113's enqueue_workflow. Migration 141's names the object columns,
			// and CockroachDB refuses to drop a column a function names.
			_, err := sysDB.Pool().Exec(bg, sysDB.RenderSQL(`DROP FUNCTION %senqueue_workflow(
				TEXT, TEXT, JSON[], JSON, TEXT, TEXT, TEXT, TEXT, BIGINT, BIGINT, TEXT, INT4, TEXT, TEXT, TEXT, BIGINT, TEXT, TEXT, TEXT)`, prefix))
			require.NoError(t, err)
			migrations := sysdb.BuildMigrations(sysDB.Schema(), sysDB.Dialect().Name() == DialectCockroach)
			idx := slices.IndexFunc(migrations, func(m sysdb.MigrationFile) bool { return m.Version == 113 })
			require.GreaterOrEqual(t, idx, 0)
			_, err = sysDB.Pool().Exec(bg, migrations[idx].SQL)
			require.NoError(t, err, "migration 113")
		}
		undo := []string{
			`DROP TABLE IF EXISTS %sexternal_objects`,
			`DROP INDEX IF EXISTS %sidx_workflow_status_archive_pending`,
			`ALTER TABLE %sworkflow_status DROP COLUMN archive_pending`,
			// Migrations 136 to 142 run again too, and SQLite's ADD COLUMN has no IF NOT EXISTS.
			`ALTER TABLE %sworkflow_status DROP COLUMN result_waiter_ids`,
			`DROP INDEX IF EXISTS %sidx_workflow_status_object`,
			`DROP INDEX IF EXISTS %sidx_workflow_status_object_id`,
			`ALTER TABLE %sworkflow_status DROP COLUMN object_name`,
			`ALTER TABLE %sworkflow_status DROP COLUMN object_id`,
			`DROP TABLE IF EXISTS %sdurable_object_state`,
			`ALTER TABLE %sworkflow_schedules DROP COLUMN object_name`,
			`ALTER TABLE %sworkflow_schedules DROP COLUMN object_id`,
			`ALTER TABLE %sworkflow_schedules DROP COLUMN queue_partition_key`,
		}
		if !sqlite {
			undo = append(undo,
				`ALTER TABLE %sworkflow_status ALTER COLUMN created_at SET DEFAULT (EXTRACT(epoch FROM now()) * 1000.0)::bigint`,
				`ALTER TABLE %sworkflow_status ALTER COLUMN updated_at SET DEFAULT (EXTRACT(epoch FROM now()) * 1000.0)::bigint`,
				`ALTER TABLE %sworkflow_input ALTER COLUMN retention_timestamp SET DEFAULT (EXTRACT(epoch FROM now()) * 1000.0)::bigint`)
		}
		undo = append(undo, `UPDATE %sdbos_migrations SET version = 130`)
		for _, statement := range undo {
			_, err := sysDB.Pool().Exec(bg, sysDB.RenderSQL(statement, prefix))
			require.NoError(t, err, statement)
		}
		require.NoError(t, Migrate(bg, databaseURL))
		check(t)
	})
}
