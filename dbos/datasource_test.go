package dbos

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/sysdb"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// userBackend abstracts the user-owned database for data source tests so the
// suite runs on every backend: a standalone sqlite file, or a pgx pool against
// the same server as the system database (Postgres/CockroachDB). The completion
// table lives in the user database — under the "dbos" schema on Postgres, schema-
// less on sqlite — so test SQL is written in canonical $N form and rewritten per
// dialect via rw()/completionTable().
type userBackend struct {
	pool    Pool
	dialect Dialect
	schema  string
}

// openUserBackend opens a user-owned database distinct from the DBOS system
// database (a separate sqlite file, or a separate pgx pool on the same server).
func openUserBackend(t *testing.T) *userBackend {
	t.Helper()
	if useSqliteBackend() {
		path := filepath.Join(t.TempDir(), "userapp.db")
		db, err := sql.Open("sqlite", path)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		return &userBackend{pool: sysdb.NewSQLPool(db), dialect: sysdb.SqliteDialect{}, schema: _DEFAULT_SYSTEM_DB_SCHEMA}
	}
	cfg, err := pgxpool.ParseConfig(backendDatabaseURL(t))
	require.NoError(t, err)
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return &userBackend{pool: sysdb.NewPgxPool(pool), dialect: sysdb.PostgresDialect{}, schema: _DEFAULT_SYSTEM_DB_SCHEMA}
}

// register creates a data source over this backend's engine, naming it via
// WithDataSourceName. The two concrete branches instantiate the generic
// NewDataSource with the real engine type. NewDataSource creates the completion
// table eagerly, so any failure is surfaced here.
func (u *userBackend) register(t *testing.T, ctx Client, name string, opts ...DataSourceOption) *DataSource {
	t.Helper()
	opts = append(opts, WithDataSourceName(name))
	var (
		ds  *DataSource
		err error
	)
	if db := SQLDB(u.pool); db != nil {
		ds, err = NewDataSource(ctx, db, opts...)
	} else {
		ds, err = NewDataSource(ctx, PgxPool(u.pool), opts...)
	}
	require.NoError(t, err)
	return ds
}

// dropCompletionTable removes the transaction_completion table and its version
// record for a clean slate before Launch. setupDBOS's dropDB resets the DBOS
// system tables but not these — they live in the user database — so a re-run
// would otherwise see a stale table. Drops only the tables (via the sanitized
// schema-qualified names), never the schema, so the system tables sharing
// "dbos" on Postgres survive. DROP TABLE IF EXISTS tolerates both a missing
// table and a missing schema.
func (u *userBackend) dropCompletionTable(t *testing.T) {
	t.Helper()
	for _, table := range []string{u.completionTable(), u.versionTable()} {
		_, err := u.pool.Exec(context.Background(), fmt.Sprintf(`DROP TABLE IF EXISTS %s`, table))
		require.NoError(t, err)
	}
}

// migrate runs MigrateDataSource over this backend's engine.
func (u *userBackend) migrate(t *testing.T, opts ...MigrateOption) error {
	t.Helper()
	opts = append(opts, WithMigrateSchema(u.schema))
	if db := SQLDB(u.pool); db != nil {
		return MigrateDataSource(context.Background(), db, opts...)
	}
	return MigrateDataSource(context.Background(), PgxPool(u.pool), opts...)
}

// versionTable returns the schema-qualified data source version table name.
func (u *userBackend) versionTable() string {
	return u.dialect.SchemaPrefix(u.schema) + dataSourceMigrationsTable
}

// schemaVersion reads the recorded data source schema version (0 when unrecorded).
func (u *userBackend) schemaVersion(t *testing.T) int64 {
	t.Helper()
	version, err := readDataSourceVersion(context.Background(), u.pool, u.dialect, u.schema)
	require.NoError(t, err)
	return version
}

// rw rewrites a canonical $N query into the backend's native placeholder form.
func (u *userBackend) rw(q string) string { return u.dialect.RewriteQuery(q) }

// completionTable returns the schema-qualified transaction_completion table name.
func (u *userBackend) completionTable() string {
	return u.dialect.SchemaPrefix(u.schema) + transactionCompletionTable
}

// createAppTable (re)creates the application's kv table, freshly per test.
func (u *userBackend) createAppTable(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	_, err := u.pool.Exec(ctx, `DROP TABLE IF EXISTS kv`)
	require.NoError(t, err)
	_, err = u.pool.Exec(ctx, `CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT)`)
	require.NoError(t, err)
}

// countRows runs a single-column count query (canonical $N) against the user DB.
func (u *userBackend) countRows(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, u.pool.QueryRow(context.Background(), u.rw(query), args...).Scan(&n))
	return n
}

// queryString scans a single text column from the user DB.
func (u *userBackend) queryString(t *testing.T, query string, args ...any) string {
	t.Helper()
	var s string
	require.NoError(t, u.pool.QueryRow(context.Background(), u.rw(query), args...).Scan(&s))
	return s
}

// completionCells returns the output and error columns of the durability row for
// (workflowID, stepID). Both are nullable: a success row has output set and error
// nil; a failure row has the reverse.
func (u *userBackend) completionCells(t *testing.T, wfID string, stepID int) (output, errStr *string) {
	t.Helper()
	require.NoError(t, u.pool.QueryRow(context.Background(),
		u.rw(fmt.Sprintf(`SELECT output, error FROM %s WHERE workflow_id = $1 AND step_id = $2`, u.completionTable())),
		wfID, stepID).Scan(&output, &errStr))
	return output, errStr
}

// insertCompletion writes a success row for (wfID, stepID) as another execution would.
func (u *userBackend) insertCompletion(t *testing.T, wfID string, stepID int, output *string, serialization string) {
	t.Helper()
	_, err := u.pool.Exec(context.Background(), u.rw(fmt.Sprintf(
		`INSERT INTO %s (workflow_id, step_id, output, error, serialization, created_at) VALUES ($1, $2, $3, $4, $5, %s)`,
		u.completionTable(), u.dialect.NowMsSQL())), wfID, stepID, output, (*string)(nil), serialization)
	require.NoError(t, err)
}

// writeThroughUnderlyingTx writes kv rows through tx and through the driver's
// transaction behind it, and returns how many once the driver's transaction
// sees them all. With duplicateKey, a driver statement repeats a key and fails.
func (u *userBackend) writeThroughUnderlyingTx(ctx context.Context, tx Tx, duplicateKey bool) (int, error) {
	const portableKey = "k_portable"
	if _, err := tx.Exec(ctx, u.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), portableKey, "v"); err != nil {
		return 0, err
	}
	written := 1
	secondKey := func(k string) string {
		if duplicateKey {
			return portableKey
		}
		return k
	}
	checkSeen := func(seen int) (int, error) {
		if seen != written {
			return 0, fmt.Errorf("the driver's transaction sees %d rows, expected the %d written", seen, written)
		}
		return written, nil
	}

	var seen int
	if u.dialect.Name() == DialectSQLite {
		if PgxTx(tx) != nil {
			return 0, errors.New("PgxTx returned a transaction on a database/sql data source")
		}
		sqlTx := SQLTx(tx)
		if sqlTx == nil {
			return 0, errors.New("SQLTx returned nil on a database/sql data source")
		}
		if err := sqlTx.Commit(); !errors.Is(err, sysdb.ErrTxOwned) {
			return 0, fmt.Errorf("Commit on the driver's transaction returned %v", err)
		}
		stmt, err := sqlTx.PrepareContext(ctx, `INSERT INTO kv (k, v) VALUES (?, ?)`)
		if err != nil {
			return 0, err
		}
		defer stmt.Close()
		for _, k := range []string{"k_prepared_1", secondKey("k_prepared_2")} {
			if _, err := stmt.ExecContext(ctx, k, "v"); err != nil {
				return 0, err
			}
			written++
		}
		if err := sqlTx.QueryRowContext(ctx, `SELECT count(*) FROM kv`).Scan(&seen); err != nil {
			return 0, err
		}
		return checkSeen(seen)
	}

	if SQLTx(tx) != nil {
		return 0, errors.New("SQLTx returned a transaction on a pgx data source")
	}
	pgxTx := PgxTx(tx)
	if pgxTx == nil {
		return 0, errors.New("PgxTx returned nil on a pgx data source")
	}
	if err := pgxTx.Commit(ctx); !errors.Is(err, sysdb.ErrTxOwned) {
		return 0, fmt.Errorf("Commit on the driver's transaction returned %v", err)
	}
	const insert = `INSERT INTO kv (k, v) VALUES ($1, $2)`
	batch := &pgx.Batch{}
	batch.Queue(insert, "k_batch_1", "v")
	batch.Queue(insert, secondKey("k_batch_2"), "v")
	if err := pgxTx.SendBatch(ctx, batch).Close(); err != nil {
		return 0, err
	}
	written += batch.Len()

	copyRows := [][]any{{"k_copy_1", "v"}, {"k_copy_2", "v"}}
	copied, err := pgxTx.CopyFrom(ctx, pgx.Identifier{"kv"}, []string{"k", "v"}, pgx.CopyFromRows(copyRows))
	if err != nil {
		return 0, err
	}
	if int(copied) != len(copyRows) {
		return 0, fmt.Errorf("COPY wrote %d rows, expected %d", copied, len(copyRows))
	}
	written += len(copyRows)

	// A nested transaction is a savepoint: rolling it back recovers from a failed statement.
	failed, err := pgxTx.Begin(ctx)
	if err != nil {
		return 0, err
	}
	if _, err := failed.Exec(ctx, insert, portableKey, "v"); err == nil {
		_ = failed.Rollback(ctx)
		return 0, errors.New("expected the insert of a key already written to fail")
	}
	if err := failed.Rollback(ctx); err != nil {
		return 0, err
	}
	nested, err := pgxTx.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer nested.Rollback(ctx)
	if _, err := nested.Exec(ctx, insert, "k_nested", "v"); err != nil {
		return 0, err
	}
	if err := nested.Commit(ctx); err != nil {
		return 0, err
	}
	written++

	if err := pgxTx.QueryRow(ctx, `SELECT count(*) FROM kv`).Scan(&seen); err != nil {
		return 0, err
	}
	return checkSeen(seen)
}

// runUnderlyingTxWorkflows runs writeThroughUnderlyingTx in three workflows: a
// statement fails, the function fails after its writes, and all succeeds. The
// failures must roll back and be recorded, and the success must commit. It
// returns the successful workflow's ID.
func runUnderlyingTxWorkflows(t *testing.T, ctx Context, ds *DataSource, ub *userBackend) string {
	t.Helper()
	const (
		succeed       = "succeed"
		failStatement = "fail a statement"
		failAfter     = "fail after the writes"
	)
	var runs atomic.Int32
	wf := func(dctx Context, outcome string) (int, error) {
		return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (int, error) {
			runs.Add(1)
			written, err := ub.writeThroughUnderlyingTx(c, tx, outcome == failStatement)
			if err != nil {
				return 0, err
			}
			if outcome != succeed {
				return 0, errors.New(outcome)
			}
			return written, nil
		})
	}
	RegisterWorkflow(ctx, wf)
	require.NoError(t, Launch(ctx))
	ub.createAppTable(t)

	run := func(outcome string) (string, int, error) {
		wfID := uuid.NewString()
		h, err := RunWorkflow(ctx, wf, outcome, WithWorkflowID(wfID))
		require.NoError(t, err)
		written, err := h.GetResult()
		return wfID, written, err
	}

	for i, outcome := range []string{failStatement, failAfter} {
		wfID, _, err := run(outcome)
		require.Error(t, err, outcome)
		if outcome == failAfter {
			require.ErrorContains(t, err, failAfter)
		}
		require.Equal(t, int32(i+1), runs.Load(), outcome)
		require.Equal(t, 0, ub.countRows(t, `SELECT count(*) FROM kv`), outcome)
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1, outcome)
		require.NotNil(t, steps[0].Error, outcome)
	}

	wfID, written, err := run(succeed)
	require.NoError(t, err)
	require.Positive(t, written)
	require.Equal(t, written, ub.countRows(t, `SELECT count(*) FROM kv`))
	steps, err := GetWorkflowSteps(ctx, wfID)
	require.NoError(t, err)
	require.Len(t, steps, 1)
	require.Nil(t, steps[0].Error)
	return wfID
}

// completionTableExists reports whether the transaction_completion table exists.
func (u *userBackend) completionTableExists(t *testing.T) bool {
	t.Helper()
	ctx := context.Background()
	if u.dialect.Name() == DialectSQLite {
		var name string
		err := u.pool.QueryRow(ctx,
			`SELECT name FROM sqlite_master WHERE type='table' AND name = ?`, transactionCompletionTable).Scan(&name)
		if errors.Is(err, ErrNoRows) {
			return false
		}
		require.NoError(t, err)
		return true
	}
	var exists bool
	require.NoError(t, u.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)`,
		u.schema, transactionCompletionTable).Scan(&exists))
	return exists
}

func TestNewDataSource(t *testing.T) {
	t.Run("CreatesCompletionTableEagerly", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)

		// Table must not exist until NewDataSource creates it.
		require.False(t, ub.completionTableExists(t))

		ds := ub.register(t, ctx, "app")
		require.NotNil(t, ds)
		require.Equal(t, "app", ds.Name())

		// Created eagerly at NewDataSource time, before Launch.
		require.True(t, ub.completionTableExists(t))
	})

	// A schema name full of characters that must be quoted to be a valid SQL
	// identifier (uppercase, digits, '@', '-') must survive the CREATE SCHEMA /
	// CREATE TABLE that NewDataSource runs — exercising pgx.Identifier escaping end
	// to end. No-op schema on SQLite, so this just confirms the table still lands.
	t.Run("CreatesCompletionTableInFunkySchema", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.schema = "F8nny_sCHem@-n@m3"
		ub.dropCompletionTable(t)

		require.False(t, ub.completionTableExists(t))

		ds := ub.register(t, ctx, "app", WithDataSourceSchema(ub.schema))
		require.NotNil(t, ds)

		require.True(t, ub.completionTableExists(t))
	})

	// Registration feeds RewindWorkflow, so it must be complete by Launch.
	t.Run("RefusedAfterLaunch", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		require.NoError(t, Launch(ctx))

		ub := openUserBackend(t)
		ub.dropCompletionTable(t)

		var err error
		if db := SQLDB(ub.pool); db != nil {
			_, err = NewDataSource(ctx, db)
		} else {
			_, err = NewDataSource(ctx, PgxPool(ub.pool))
		}
		require.ErrorContains(t, err, "before Launch")
		require.False(t, ub.completionTableExists(t))
	})

	// A Client is never launched and keeps no registry.
	t.Run("ClientDoesNotRegister", func(t *testing.T) {
		setupDBOS(t, setupDBOSOptions{dropDB: true})
		client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
		require.NoError(t, err)
		t.Cleanup(func() { client.Shutdown(client, 10*time.Second) })

		ub := openUserBackend(t)
		ub.dropCompletionTable(t)
		ds := ub.register(t, client, "app")
		require.NotNil(t, ds)
		require.True(t, ub.completionTableExists(t))
		require.Empty(t, client.(*dbosContext).registeredDataSources())
	})

	t.Run("DefaultsName", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)

		var (
			ds  *DataSource
			err error
		)
		if db := SQLDB(ub.pool); db != nil {
			ds, err = NewDataSource(ctx, db)
		} else {
			ds, err = NewDataSource(ctx, PgxPool(ub.pool))
		}
		require.NoError(t, err)
		require.Equal(t, defaultDataSourceName, ds.Name())
	})

	// A typed nil pointer satisfies the Engine constraint, so it reaches the
	// per-case nil check. (An untyped nil won't compile — type inference fails.)
	t.Run("ErrorsOnTypedNilEngine", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		if useSqliteBackend() {
			var nilDB *sql.DB
			_, err := NewDataSource(ctx, nilDB)
			require.Error(t, err)
		} else {
			var nilPool *pgxpool.Pool
			_, err := NewDataSource(ctx, nilPool)
			require.Error(t, err)
		}
	})

	// The recorded version drives the skip-DDL-when-migrated path: a role with
	// only DML rights works against a schema migrated ahead of time.
	t.Run("RecordsSchemaVersion", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)
		require.Equal(t, int64(0), ub.schemaVersion(t))

		ub.register(t, ctx, "app") // migrates
		require.Equal(t, int64(len(dataSourceMigrations(ub.dialect, ub.schema))), ub.schemaVersion(t))
	})
}

// TestNewDataSourceNoDDLPrivileges exercises the user-database permission model
// with a real role that lacks DDL rights (Postgres only — SQLite has no roles).
// It proves both halves of the TS-parity behavior: a missing table the role
// cannot create yields an actionable error, while a schema migrated ahead of time
// and reached with only DML grants works end to end (no DDL is attempted).
func TestNewDataSourceNoDDLPrivileges(t *testing.T) {
	skipIfSqlite(t, "Postgres role privileges; SQLite has no roles")
	skipIfCockroach(t, "insecure-mode CRDB rejects password login roles; no SUPERUSER attribute")

	const role = "dbos_noddl_role"
	const rolePw = "noddl_pw"

	// newAdmin connects as the (superuser) test role and (re)creates a fresh
	// login role that holds no DDL privileges: no CREATE on the database (so it
	// cannot CREATE SCHEMA) and no CREATE on any schema (so it cannot CREATE TABLE).
	newAdmin := func(t *testing.T) *pgxpool.Pool {
		t.Helper()
		admin, err := pgxpool.New(context.Background(), getDatabaseURL())
		require.NoError(t, err)
		t.Cleanup(admin.Close)
		bg := context.Background()
		// Fresh role: revoke anything previously granted to it, then recreate.
		_, _ = admin.Exec(bg, "DROP OWNED BY "+role)
		_, _ = admin.Exec(bg, "DROP ROLE IF EXISTS "+role)
		_, err = admin.Exec(bg, fmt.Sprintf(
			"CREATE ROLE %s LOGIN PASSWORD '%s' NOSUPERUSER NOCREATEDB NOCREATEROLE", role, rolePw))
		require.NoError(t, err)
		t.Cleanup(func() {
			_, _ = admin.Exec(context.Background(), "DROP OWNED BY "+role)
			_, _ = admin.Exec(context.Background(), "DROP ROLE IF EXISTS "+role)
		})
		return admin
	}

	// openLimited builds a pgx pool that authenticates as the no-DDL role.
	openLimited := func(t *testing.T) *pgxpool.Pool {
		t.Helper()
		cfg, err := pgxpool.ParseConfig(getDatabaseURL())
		require.NoError(t, err)
		cfg.ConnConfig.User = role
		cfg.ConnConfig.Password = rolePw
		limited, err := pgxpool.NewWithConfig(context.Background(), cfg)
		require.NoError(t, err)
		t.Cleanup(limited.Close)
		return limited
	}

	// A role without CREATE on the database/schema cannot migrate the missing
	// schema; NewDataSource must fail fast with the actionable error
	// (the permission error is non-retryable, so this does not hang).
	t.Run("ActionableErrorWhenCannotCreate", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		admin := newAdmin(t)
		const schema = "dbos_noddl_absent"
		_, err := admin.Exec(context.Background(), fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, schema))
		require.NoError(t, err)
		limited := openLimited(t)

		_, err = NewDataSource(ctx, limited, WithDataSourceSchema(schema))
		require.Error(t, err)
		msg := err.Error()
		// The failure is a migration failure...
		require.Contains(t, msg, "migrating the data source schema")
		// ...is genuinely a privilege denial (not some unrelated DDL error)...
		require.Contains(t, msg, "permission denied")
		// ...and points the user at migrating ahead of time.
		require.Contains(t, msg, "privileged role")
	})

	// A schema migrated ahead of time plus DML-only grants is enough: NewDataSource
	// finds the schema at the current version and attempts no DDL, and the role
	// runs a transaction end to end (app write + durability row, both via the user pool).
	t.Run("WorksWhenMigratedWithDMLOnly", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		admin := newAdmin(t)
		limited := openLimited(t)
		bg := context.Background()
		const schema = "dbos_noddl_present"

		mustExec := func(q string) { _, e := admin.Exec(bg, q); require.NoError(t, e) }
		mustExec(fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, schema))
		require.NoError(t, MigrateDataSource(bg, admin, WithMigrateSchema(schema), WithMigrateApplicationRole(role)))
		mustExec(fmt.Sprintf(`CREATE TABLE %q.kv (k TEXT PRIMARY KEY, v TEXT)`, schema))
		mustExec(fmt.Sprintf(`GRANT SELECT, INSERT, UPDATE ON %q.kv TO %s`, schema, role))
		t.Cleanup(func() {
			_, _ = admin.Exec(context.Background(), fmt.Sprintf(`DROP SCHEMA IF EXISTS %q CASCADE`, schema))
		})

		// The schema holds only the granted permissions and is verified, never migrated.
		ds, err := NewDataSource(ctx, limited, WithDataSourceSchema(schema), WithDataSourceSkipMigrations())
		require.NoError(t, err)
		require.NotNil(t, ds)

		wf := func(dctx Context, item string) (int64, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (int64, error) {
				_, e := tx.Exec(c, fmt.Sprintf(`INSERT INTO %q.kv (k, v) VALUES ($1, $2)`, schema), "k1", item)
				return 7, e
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))

		h, err := RunWorkflow(ctx, wf, "hello", WithWorkflowID(uuid.NewString()))
		require.NoError(t, err)
		res, err := h.GetResult()
		require.NoError(t, err)
		require.Equal(t, int64(7), res)

		// The DML-only role wrote both the application row and the durability row.
		var v string
		require.NoError(t, limited.QueryRow(bg,
			fmt.Sprintf(`SELECT v FROM %q.kv WHERE k = 'k1'`, schema)).Scan(&v))
		require.Equal(t, "hello", v)
		var n int
		require.NoError(t, limited.QueryRow(bg,
			fmt.Sprintf(`SELECT count(*) FROM %q.transaction_completion`, schema)).Scan(&n))
		require.Equal(t, 1, n)
	})
}

// TestDataSourceMigrations covers the versioned data source schema.
func TestDataSourceMigrations(t *testing.T) {
	// Every SDK derives the lock key from the same string, so migrators in
	// different languages contend on it.
	t.Run("LockKeyMatchesOtherSDKs", func(t *testing.T) {
		require.Equal(t, int64(-539682970964697559), dataSourceMigrationLockKey("dbos"))
	})

	// A transaction_completion table created before versioning is adopted as
	// version 1, keeping its rows.
	t.Run("AdoptsUnversionedTable", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)
		for _, stmt := range dataSourceMigrations(ub.dialect, ub.schema) {
			_, err := ub.pool.Exec(context.Background(), stmt)
			require.NoError(t, err)
		}
		output := "kept"
		ub.insertCompletion(t, "wf-adopted", 0, &output, "json")
		require.Equal(t, int64(0), ub.schemaVersion(t))

		ub.register(t, ctx, "app")
		require.Equal(t, int64(len(dataSourceMigrations(ub.dialect, ub.schema))), ub.schemaVersion(t))
		require.Equal(t, 1, ub.countRows(t, fmt.Sprintf(`SELECT count(*) FROM %s`, ub.completionTable())))
	})

	// A schema ahead of this build belongs to a newer peer: nothing is created.
	t.Run("AheadOfBuildIsNoOp", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)
		bg := context.Background()
		require.NoError(t, migrateDataSource(bg, ub.pool, ub.dialect, ub.schema, nil))
		_, err := ub.pool.Exec(bg, fmt.Sprintf(`DROP TABLE %s`, ub.completionTable()))
		require.NoError(t, err)
		_, err = ub.pool.Exec(bg, fmt.Sprintf(`UPDATE %s SET version = 999`, ub.versionTable()))
		require.NoError(t, err)

		ub.register(t, ctx, "app")
		require.Equal(t, int64(999), ub.schemaVersion(t))
		require.False(t, ub.completionTableExists(t))
	})

	t.Run("ConcurrentMigratorsRecordOnce", func(t *testing.T) {
		setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)

		const migrators = 8
		errs := make(chan error, migrators)
		for range migrators {
			go func() { errs <- migrateDataSource(context.Background(), ub.pool, ub.dialect, ub.schema, nil) }()
		}
		for range migrators {
			require.NoError(t, <-errs)
		}
		require.Equal(t, 1, ub.countRows(t, fmt.Sprintf(`SELECT count(*) FROM %s`, ub.versionTable())))
		require.Equal(t, int64(len(dataSourceMigrations(ub.dialect, ub.schema))), ub.schemaVersion(t))
	})

	// A migrator that freezes mid-migration loses the lock instead of blocking its peers.
	t.Run("FrozenMigratorReleasesLock", func(t *testing.T) {
		skipIfSqlite(t, "Postgres advisory locks")
		skipIfCockroach(t, "no advisory locks")
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)
		bg := context.Background()

		previous := dataSourceMigrationIdleTimeout
		dataSourceMigrationIdleTimeout = "1s"
		t.Cleanup(func() { dataSourceMigrationIdleTimeout = previous })

		// Takes the lock and migrates, then sits idle in its transaction.
		frozen, err := ub.pool.BeginTx(bg, TxOptions{})
		require.NoError(t, err)
		t.Cleanup(func() { _ = frozen.Rollback(bg) })
		require.NoError(t, migrateDataSourceTx(bg, frozen, ub.dialect, ub.schema))

		ub.register(t, ctx, "app")
		require.Equal(t, int64(len(dataSourceMigrations(ub.dialect, ub.schema))), ub.schemaVersion(t))

		// The server killed the frozen session, rolling back its migration.
		_, err = frozen.Exec(bg, `SELECT 1`)
		require.Error(t, err)
	})

	t.Run("SkipMigrationsRejectsUnmigrated", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)

		var err error
		if db := SQLDB(ub.pool); db != nil {
			_, err = NewDataSource(ctx, db, WithDataSourceSkipMigrations())
		} else {
			_, err = NewDataSource(ctx, PgxPool(ub.pool), WithDataSourceSkipMigrations())
		}
		require.Error(t, err)
		latest := len(dataSourceMigrations(ub.dialect, ub.schema))
		require.Contains(t, err.Error(), fmt.Sprintf("is at transaction schema version 0, but this version of DBOS requires %d", latest))
		require.Contains(t, err.Error(), "MigrateDataSource")
		// Verification creates nothing.
		require.False(t, ub.completionTableExists(t))
		require.Equal(t, int64(0), ub.schemaVersion(t))
	})

	// MigrateDataSource prepares the schema that WithDataSourceSkipMigrations
	// then accepts, as does a schema ahead of this build.
	t.Run("SkipMigrationsAcceptsMigrated", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)
		bg := context.Background()

		require.NoError(t, ub.migrate(t))
		require.Equal(t, int64(len(dataSourceMigrations(ub.dialect, ub.schema))), ub.schemaVersion(t))
		require.NoError(t, ub.migrate(t), "already migrated: a no-op")

		ds := ub.register(t, ctx, "app", WithDataSourceSkipMigrations())
		require.NotNil(t, ds)

		_, err := ub.pool.Exec(bg, fmt.Sprintf(`UPDATE %s SET version = 999`, ub.versionTable()))
		require.NoError(t, err)
		ub.register(t, ctx, "ahead", WithDataSourceSkipMigrations())
	})

	t.Run("MigrateRejectsRoleOnSqlite", func(t *testing.T) {
		if !useSqliteBackend() {
			t.Skip("sqlite only")
		}
		ub := openUserBackend(t)
		err := ub.migrate(t, WithMigrateApplicationRole("app"))
		require.ErrorContains(t, err, "not supported for SQLite")
	})

	t.Run("PermissionStatementsQuote", func(t *testing.T) {
		stmts := DataSourcePermissionStatements("F8nny_sCHem@-n@m3", "my-app-role")
		require.Len(t, stmts, 3)
		require.Equal(t, `GRANT USAGE ON SCHEMA "F8nny_sCHem@-n@m3" TO "my-app-role"`, stmts[0])
		require.Equal(t, `GRANT SELECT, INSERT, DELETE ON "F8nny_sCHem@-n@m3".transaction_completion TO "my-app-role"`, stmts[1])
		require.Equal(t, `GRANT SELECT ON "F8nny_sCHem@-n@m3".dbos_transaction_completion_migrations TO "my-app-role"`, stmts[2])
	})
}

func TestRunAsTransaction(t *testing.T) {
	t.Run("HappyPath", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")

		var runs atomic.Int32
		wf := func(dctx Context, item string) (int64, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (int64, error) {
				runs.Add(1)
				if _, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k1", item); err != nil {
					return 0, err
				}
				return 42, nil
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		wfID := uuid.NewString()
		handle, err := RunWorkflow(ctx, wf, "hello", WithWorkflowID(wfID))
		require.NoError(t, err)
		res, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, int64(42), res)
		require.Equal(t, int32(1), runs.Load())

		// Application write committed.
		require.Equal(t, "hello", ub.queryString(t, `SELECT v FROM kv WHERE k = 'k1'`))

		// Durability row in the user DB (txn1). The first step is step_id 0.
		require.Equal(t, 1, ub.countRows(t,
			fmt.Sprintf(`SELECT count(*) FROM %s WHERE workflow_id = $1 AND step_id = 0`, ub.completionTable()), wfID))

		// Checkpoint in the system DB (txn2).
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
		require.Equal(t, 0, steps[0].StepID)
	})

	// Writes through PgxTx or SQLTx commit with the completion row and roll back
	// with the function's error.
	t.Run("UnderlyingTx", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")

		wfID := runUnderlyingTxWorkflows(t, ctx, ds, ub)

		output, errStr := ub.completionCells(t, wfID, 0)
		require.NotNil(t, output)
		require.Nil(t, errStr)
	})

	t.Run("UserRetryThenSucceed", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")

		var runs atomic.Int32
		wf := func(dctx Context, _ string) (int64, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (int64, error) {
				n := runs.Add(1)
				// Insert on every attempt; failing attempts must roll back.
				if _, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k1", "v"); err != nil {
					return 0, err
				}
				if n < 3 {
					return 0, errors.New("transient app failure")
				}
				return int64(n), nil
			}, WithStepMaxRetries(3))
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		handle, err := RunWorkflow(ctx, wf, "", WithWorkflowID(uuid.NewString()))
		require.NoError(t, err)
		res, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, int64(3), res)
		require.Equal(t, int32(3), runs.Load()) // 2 rollbacks + 1 commit

		// Only the committed attempt persisted; rollbacks discarded.
		require.Equal(t, 1, ub.countRows(t, `SELECT count(*) FROM kv`))
		require.Equal(t, 1, ub.countRows(t, fmt.Sprintf(`SELECT count(*) FROM %s`, ub.completionTable())))
	})

	t.Run("CancelledTransactionNotCheckpointed", func(t *testing.T) {
		// A transaction interrupted by workflow cancellation must not checkpoint
		// its cancellation error — in the user DB or the system DB — so resume
		// re-executes it instead of replaying the error.
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")

		var attempts atomic.Int32
		started := NewEvent()
		wf := func(dctx Context, _ string) (string, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				if attempts.Add(1) == 1 {
					started.Set()
					<-c.Done()
					return "", c.Err()
				}
				if _, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k1", "v1"); err != nil {
					return "", err
				}
				return "completed", nil
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		cancelCtx, cancelFunc := WithCancel(ctx)
		defer cancelFunc()
		wfID := uuid.NewString()
		handle, err := RunWorkflow(cancelCtx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)

		started.Wait()
		cancelFunc()

		_, err = handle.GetResult()
		require.Error(t, err, "expected error from cancelled workflow")
		require.True(t, errors.Is(err, context.Canceled), "expected context.Canceled, got: %v", err)

		require.Eventually(t, func() bool {
			status, err := handle.GetStatus()
			require.NoError(t, err)
			return status.Status == WorkflowStatusCancelled
		}, 5*time.Second, 100*time.Millisecond, "workflow did not reach cancelled status in time")

		// Neither database recorded the interrupted transaction.
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 0, "transaction interrupted by cancellation must not be checkpointed in the system DB")
		require.Equal(t, 0, ub.countRows(t,
			fmt.Sprintf(`SELECT count(*) FROM %s WHERE workflow_id = $1`, ub.completionTable()), wfID),
			"transaction interrupted by cancellation must not be recorded in the user DB")

		resumedHandle, err := ResumeWorkflow[string](ctx, wfID)
		require.NoError(t, err)
		res, err := resumedHandle.GetResult()
		require.NoError(t, err, "resumed workflow should complete successfully")
		require.Equal(t, "completed", res)
		require.EqualValues(t, 2, attempts.Load(), "expected the transaction to re-execute on resume")

		require.Equal(t, "v1", ub.queryString(t, `SELECT v FROM kv WHERE k = 'k1'`))
		require.Equal(t, 1, ub.countRows(t,
			fmt.Sprintf(`SELECT count(*) FROM %s WHERE workflow_id = $1`, ub.completionTable()), wfID))
		steps, err = GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1, "expected the re-executed transaction to be checkpointed")
	})

	t.Run("Layer1ReplayOnRecovery", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")

		var runs atomic.Int32
		wf := func(dctx Context, _ string) (int64, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (int64, error) {
				runs.Add(1)
				_, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k1", "v")
				return 7, err
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		wfID := uuid.NewString()
		h, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		_, err = h.GetResult()
		require.NoError(t, err)
		require.Equal(t, int32(1), runs.Load())

		// Force recovery: operation_outputs is intact, so layer-1 replays.
		setWorkflowStatusPending(t, ctx, wfID)
		handles, err := recoverPendingWorkflows(ctx.(*dbosContext), []string{"local"})
		require.NoError(t, err)
		require.Len(t, handles, 1)
		res, err := handles[0].GetResult()
		require.NoError(t, err)
		require.EqualValues(t, 7, res)          // recovered handle is WorkflowHandle[any] → float64
		require.Equal(t, int32(1), runs.Load()) // fn NOT re-run
		require.Equal(t, 1, ub.countRows(t, `SELECT count(*) FROM kv`))
	})

	t.Run("Layer2CrashWindowReplay", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")

		var runs atomic.Int32
		wf := func(dctx Context, _ string) (int64, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (int64, error) {
				runs.Add(1)
				_, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k1", "v")
				return 9, err
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		wfID := uuid.NewString()
		h, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		_, err = h.GetResult()
		require.NoError(t, err)
		require.Equal(t, int32(1), runs.Load())

		// Simulate a crash between txn1 (user commit) and txn2 (system
		// checkpoint): drop the operation_outputs row but keep the
		// transaction_completion row.
		sys := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)
		delQ := sys.Dialect().RewriteQuery(fmt.Sprintf(
			`DELETE FROM %soperation_outputs WHERE workflow_uuid = $1 AND function_id = $2`,
			sys.Dialect().SchemaPrefix(sys.Schema())))
		_, err = sys.Pool().Exec(context.Background(), delQ, wfID, 0)
		require.NoError(t, err)
		require.Equal(t, 1, ub.countRows(t,
			fmt.Sprintf(`SELECT count(*) FROM %s WHERE workflow_id = $1 AND step_id = 0`, ub.completionTable()), wfID))

		// Recover: layer-1 misses, layer-2 replays the stored output without
		// re-running fn.
		setWorkflowStatusPending(t, ctx, wfID)
		handles, err := recoverPendingWorkflows(ctx.(*dbosContext), []string{"local"})
		require.NoError(t, err)
		require.Len(t, handles, 1)
		res, err := handles[0].GetResult()
		require.NoError(t, err)
		require.EqualValues(t, 9, res)                                  // recovered handle is WorkflowHandle[any] → float64
		require.Equal(t, int32(1), runs.Load())                         // fn NOT re-run
		require.Equal(t, 1, ub.countRows(t, `SELECT count(*) FROM kv`)) // no duplicate insert

		// txn2 re-applied: operation_outputs restored.
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
	})

	// Transactions and plain steps draw from the same per-workflow step counter.
	// Interleaving them (txn, step, txn, step) must assign sequential IDs 0..3 in
	// call order, with the transactions landing at 0 and 2.
	t.Run("InterleavedStepIDs", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")

		insert := func(k string) Txn[int64] {
			return func(c context.Context, tx Tx) (int64, error) {
				_, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), k, "v")
				return 0, err
			}
		}
		wf := func(dctx Context, _ string) (string, error) {
			if _, err := RunAsTransaction(dctx, ds, insert("a")); err != nil { // step 0
				return "", err
			}
			if _, err := RunAsStep(dctx, func(context.Context) (string, error) { return "s1", nil }); err != nil { // step 1
				return "", err
			}
			if _, err := RunAsTransaction(dctx, ds, insert("b")); err != nil { // step 2
				return "", err
			}
			if _, err := RunAsStep(dctx, func(context.Context) (string, error) { return "s2", nil }); err != nil { // step 3
				return "", err
			}
			return "done", nil
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		wfID := uuid.NewString()
		handle, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		res, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "done", res)

		// All four operations share one counter: sequential IDs 0..3 in order.
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		ids := make([]int, len(steps))
		for i, s := range steps {
			ids[i] = s.StepID
		}
		require.Equal(t, []int{0, 1, 2, 3}, ids)

		// Only the two transactions wrote durability rows, at positions 0 and 2.
		require.Equal(t, 2, ub.countRows(t, fmt.Sprintf(`SELECT count(*) FROM %s`, ub.completionTable())))
		require.Equal(t, 1, ub.countRows(t,
			fmt.Sprintf(`SELECT count(*) FROM %s WHERE step_id = 0`, ub.completionTable())))
		require.Equal(t, 1, ub.countRows(t,
			fmt.Sprintf(`SELECT count(*) FROM %s WHERE step_id = 2`, ub.completionTable())))
	})

	// One workflow exercises both ways a RunAsTransaction can be nested, and both
	// are rejected:
	//   - inside a RunAsStep: passing through would open a real transaction and
	//     commit its application write while recording no durability row, so the
	//     enclosing step would re-run the write on every replay. RunAsTransaction
	//     promises durable-transaction semantics; a position where it cannot
	//     deliver them is an error rather than a silent downgrade.
	//   - inside another RunAsTransaction: the inner would open a second
	//     connection on the same database — deadlocking SQLite's single writer,
	//     and committing independently of the outer elsewhere.
	// Both rejections happen before the inner writes anything, and neither
	// consumes a step ID. The workflow still has two durable steps (the RunAsStep
	// and the top-level transaction), and the user database holds a single
	// completion row (the top-level transaction's).
	t.Run("Nesting", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")

		insertTxn := func(dctx Context, key string) (string, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				if _, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), key, "inner"); err != nil {
					return "", err
				}
				return "inner-ok", nil
			})
		}
		wf := func(dctx Context, _ string) (string, error) {
			// Durable step 0: a RunAsStep whose body nests a transaction. The
			// nested call is rejected; the step reports the error and succeeds.
			stepRes, err := RunAsStep(dctx, func(c context.Context) (string, error) {
				if _, nerr := insertTxn(c.(Context), "k_step"); nerr != nil {
					return nerr.Error(), nil
				}
				return "unexpected", nil
			})
			if err != nil {
				return "", err
			}
			// Durable step 1: a top-level transaction whose fn nests another
			// transaction. The nested call is rejected; the outer reports the
			// error but still commits its own write.
			txnRes, err := RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				if _, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k_outer", "outer"); err != nil {
					return "", err
				}
				if _, nerr := insertTxn(c.(Context), "k_inner"); nerr != nil {
					return nerr.Error(), nil
				}
				return "unexpected", nil
			})
			if err != nil {
				return "", err
			}
			return stepRes + "|" + txnRes, nil
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		wfID := uuid.NewString()
		h, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		res, err := h.GetResult()
		require.NoError(t, err)
		require.Contains(t, res, "cannot call RunAsTransaction within a step")
		require.Contains(t, res, "cannot call RunAsTransaction within a transaction")

		// Only the top-level transaction committed; both rejected nested calls were
		// stopped before they could write.
		require.Equal(t, 0, ub.countRows(t, `SELECT count(*) FROM kv WHERE k = 'k_step'`))
		require.Equal(t, "outer", ub.queryString(t, `SELECT v FROM kv WHERE k = 'k_outer'`))
		require.Equal(t, 0, ub.countRows(t, `SELECT count(*) FROM kv WHERE k = 'k_inner'`))

		// Two durable steps (RunAsStep + top-level transaction); neither rejected
		// nested call consumed a step ID.
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 2)

		// Only the top-level transaction wrote a completion row in the user DB.
		require.Equal(t, 1, ub.countRows(t, fmt.Sprintf(`SELECT count(*) FROM %s`, ub.completionTable())))
	})

	// A transaction whose fn errors rolls back its application write in every
	// nesting position and on both data source flavors, but durability differs:
	//   - within a RunAsStep: the enclosing step owns durability, so the
	//     transaction records no row of its own in either table.
	//   - top-level on a data source sharing the system-DB pool: the savepoint
	//     discards the write and only the error checkpoint commits to
	//     operation_outputs (shared sources have no completion table).
	//   - top-level on a separate data source: the failure is recorded in BOTH
	//     durability tables — the user DB transaction_completion (error set,
	//     output null) and the system DB operation_outputs.
	// Uses setupSharedDBOS (unlike the sibling subtests) because a shared-pool
	// data source can only exist when the system pool is user-provided.
	t.Run("RollsBackOnError", func(t *testing.T) {
		ctx, sharedDS, sharedUB := setupSharedDBOS(t)
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")
		require.True(t, ds.setupDone)
		require.False(t, sharedDS.setupDone)

		const wantErr = "permanent app failure"
		wf := func(dctx Context, _ string) (string, error) {
			// Step 0: a within-step transaction that errors. It rolls back and,
			// because the enclosing step owns durability, records nothing itself.
			if _, err := RunAsStep(dctx, func(c context.Context) (string, error) {
				_, terr := RunAsTransaction(c.(Context), ds, func(c context.Context, tx Tx) (string, error) {
					if _, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k_step", "rollback"); err != nil {
						return "", err
					}
					return "", errors.New("within-step boom")
				})
				if terr == nil {
					return "", errors.New("expected within-step transaction to fail")
				}
				return "handled", nil
			}); err != nil {
				return "", err
			}
			// Step 1: a top-level transaction on the shared-pool data source that
			// errors. The savepoint discards its write; only the error checkpoint
			// commits.
			if _, err := RunAsTransaction(dctx, sharedDS, func(c context.Context, tx Tx) (string, error) {
				if _, err := tx.Exec(c, sharedUB.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k_shared", "rollback"); err != nil {
					return "", err
				}
				return "", errors.New("shared boom")
			}); err == nil {
				return "", errors.New("expected shared transaction to fail")
			}
			// Step 2: a top-level transaction on the separate data source that
			// errors. It rolls back too, but the failure is recorded in both
			// durability tables.
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				if _, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k_top", "rollback"); err != nil {
					return "", err
				}
				return "", errors.New(wantErr)
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		// Create the kv table on both backends: one physical table on Postgres
		// (both pools share the database), one per file on SQLite. Distinct keys
		// keep the writes tellable apart either way.
		ub.createAppTable(t)
		sharedUB.createAppTable(t)

		wfID := uuid.NewString()
		h, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		_, err = h.GetResult()
		require.ErrorContains(t, err, wantErr)

		// All three transactions rolled back their application writes.
		require.Equal(t, 0, ub.countRows(t, `SELECT count(*) FROM kv`))
		require.Equal(t, 0, sharedUB.countRows(t, `SELECT count(*) FROM kv`))

		// User DB: only the separate top-level transaction wrote a row — a failure
		// row at step 2 (the others recorded nothing): error set, output null.
		require.Equal(t, 1, ub.countRows(t, fmt.Sprintf(`SELECT count(*) FROM %s`, ub.completionTable())))
		output, errStr := ub.completionCells(t, wfID, 2)
		require.Nil(t, output)
		require.NotNil(t, errStr)
		require.Contains(t, *errStr, wantErr)

		// System DB: the RunAsStep (step 0) succeeded; both top-level transactions
		// are checkpointed with their errors.
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 3)
		require.Nil(t, steps[0].Error)
		require.NotNil(t, steps[1].Error)
		require.Contains(t, steps[1].Error.Error(), "shared boom")
		require.NotNil(t, steps[2].Error)
		require.Contains(t, steps[2].Error.Error(), wantErr)
	})

	// RunAsTransaction must be called from within a workflow: invoked at top level
	// (no workflow state in the context) the separate-DB path reaches
	// prepareStepExecution and returns an error instead of opening a transaction.
	t.Run("OutsideWorkflowReturnsError", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)
		require.True(t, ds.setupDone)

		_, err := RunAsTransaction(ctx, ds, func(c context.Context, tx Tx) (string, error) {
			_, e := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k1", "v1")
			return "unexpected", e
		})
		require.ErrorContains(t, err, "workflow state not found in context")

		// fn never ran, so nothing was written.
		require.Equal(t, 0, ub.countRows(t, `SELECT count(*) FROM kv`))
	})

	// A concurrent execution commits the step's completion row between this run's
	// layer-2 check and its own commit. Whose row it is depends on the ownership token.
	t.Run("RecordedRowWinsWhileOwner", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")

		recorded, err := resolveEncoder(ctx).Encode("theirs")
		require.NoError(t, err)
		var wfID string
		var runs atomic.Int32
		wf := func(dctx Context, _ string) (string, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				runs.Add(1)
				// A stale execution's txn1 lands now: its checkpoint fails the fence, so this run inherits the row.
				ub.insertCompletion(t, wfID, 0, recorded, resolveEncoder(ctx).Name())
				return "mine", nil
			}, WithStepMaxRetries(2))
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		wfID = uuid.NewString()
		h, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		res, err := h.GetResult()
		require.NoError(t, err)
		require.Equal(t, "theirs", res)
		require.Equal(t, int32(1), runs.Load(), "a recorded row is not a retryable failure")

		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
		output, _ := ub.completionCells(t, wfID, 0)
		require.Equal(t, *recorded, *output)
	})

	t.Run("RecordedRowParksStaleOwner", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")
		sys := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)

		recorded, err := resolveEncoder(ctx).Encode("theirs")
		require.NoError(t, err)
		var wfID, newOwner string
		stepErrs := make(chan error, 1)
		wf := func(dctx Context, _ string) (string, error) {
			res, err := RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				// The workflow changed hands and the new owner committed the step.
				newOwner = setWorkflowOwner(t, sys, wfID)
				ub.insertCompletion(t, wfID, 0, recorded, resolveEncoder(ctx).Name())
				return "mine", nil
			})
			stepErrs <- err
			return res, err
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		wfID = uuid.NewString()
		h, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		require.ErrorIs(t, <-stepErrs, ErrConflictingWorkflowID)

		// The stale run parks without checkpointing; the owner's outcome is what the handle reports.
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 0)
		ok, err := sys.UpdateWorkflowOutcome(context.Background(), sysdb.UpdateWorkflowOutcomeDBInput{WorkflowID: wfID, Status: WorkflowStatusSuccess, OwnerXID: newOwner})
		require.NoError(t, err)
		require.True(t, ok)
		_, err = h.GetResult()
		require.NoError(t, err)
	})

	t.Run("StaleOwnerRollsBackBeforeCommit", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")
		sys := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)

		var wfID, newOwner string
		var runs atomic.Int32
		stepErrs := make(chan error, 1)
		wf := func(dctx Context, _ string) (string, error) {
			res, err := RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				runs.Add(1)
				if _, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "stale", "write"); err != nil {
					return "", err
				}
				// The workflow changes hands while fn is running.
				newOwner = setWorkflowOwner(t, sys, wfID)
				return "mine", nil
			}, WithStepMaxRetries(2))
			stepErrs <- err
			return res, err
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		wfID = uuid.NewString()
		h, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		require.ErrorIs(t, <-stepErrs, ErrConflictingWorkflowID)

		// The stale run's transaction rolled back: no application write, no completion
		// row, no checkpoint, and no user retry of fn.
		require.EqualValues(t, 1, runs.Load())
		require.Equal(t, 0, ub.countRows(t, `SELECT COUNT(*) FROM kv`))
		require.Equal(t, 0, ub.countRows(t, `SELECT COUNT(*) FROM `+ub.completionTable()+` WHERE workflow_id = $1`, wfID))
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 0)
		ok, err := sys.UpdateWorkflowOutcome(context.Background(), sysdb.UpdateWorkflowOutcomeDBInput{WorkflowID: wfID, Status: WorkflowStatusSuccess, OwnerXID: newOwner})
		require.NoError(t, err)
		require.True(t, ok)
		_, err = h.GetResult()
		require.NoError(t, err)
	})

	// A stale run's failure must not become the step's outcome, or the owner would
	// replay it instead of running fn. The workflow changes hands while fn runs, or
	// just as the failure is being recorded.
	t.Run("StaleOwnerFailureNotRecorded", func(t *testing.T) {
		for _, takeoverAt := range []string{"body", "insert"} {
			t.Run(takeoverAt, func(t *testing.T) {
				ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
				ub := openUserBackend(t)
				ds := ub.register(t, ctx, "app")
				sys := ctx.(*dbosContext).systemDB.(*sysdb.SysDB)

				var wfID string
				takeover := func() { setWorkflowOwner(t, sys, wfID) }
				if takeoverAt == "insert" {
					// Installed before Launch, while no goroutine reads the field.
					ds.pool = &completionInsertHookPool{Pool: ds.pool, table: ub.completionTable(), hook: func() error { takeover(); return nil }}
				}
				var runs atomic.Int32
				stepErrs := make(chan error, 2)
				wf := func(dctx Context, _ string) (string, error) {
					res, err := RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
						if runs.Add(1) > 1 {
							return "fresh", nil
						}
						if takeoverAt == "body" {
							takeover()
						}
						return "", errors.New("stale execution failed")
					})
					stepErrs <- err
					return res, err
				}
				RegisterWorkflow(ctx, wf)
				require.NoError(t, Launch(ctx))

				wfID = uuid.NewString()
				h, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
				require.NoError(t, err)
				require.ErrorIs(t, <-stepErrs, ErrConflictingWorkflowID)

				// The stale run parks without recording its failure: no completion row, no checkpoint.
				require.Equal(t, 0, ub.countRows(t, `SELECT COUNT(*) FROM `+ub.completionTable()+` WHERE workflow_id = $1`, wfID))
				steps, err := GetWorkflowSteps(ctx, wfID)
				require.NoError(t, err)
				require.Len(t, steps, 0)

				// The owner then runs fn itself, and the parked run reports its outcome.
				owner := startDuplicateExecution(t, ctx, wf, "", wfID)
				require.NoError(t, <-stepErrs)
				res, err := owner.GetResult()
				require.NoError(t, err)
				require.Equal(t, "fresh", res)
				require.EqualValues(t, 2, runs.Load())
				res, err = h.GetResult()
				require.NoError(t, err)
				require.Equal(t, "fresh", res)
			})
		}
	})

	// A serialization failure while recording the failure row aborts that transaction,
	// and CockroachDB cannot retry it server-side, so DBOS retries it with a fresh one.
	t.Run("FailureRecordRetriesSerializationFailure", func(t *testing.T) {
		if useSqliteBackend() {
			t.Skip("SQLite's transaction conflicts (busy/locked) are already retried as transient errors")
		}
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ds := ub.register(t, ctx, "app")
		hook := &completionInsertHookPool{Pool: ds.pool, table: ub.completionTable(), hook: func() error {
			return &pgconn.PgError{Code: pgerrcode.SerializationFailure}
		}}
		// Installed before Launch, while no goroutine reads the field.
		ds.pool = hook

		wf := func(dctx Context, _ string) (string, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				return "", errors.New("transaction failed")
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))

		wfID := uuid.NewString()
		h, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		_, err = h.GetResult()
		require.ErrorContains(t, err, "transaction failed")
		require.True(t, hook.fired.Load(), "the failure row insert was not intercepted")

		// The retried transaction recorded the failure in both databases.
		output, errStr := ub.completionCells(t, wfID, 0)
		require.Nil(t, output)
		require.NotNil(t, errStr)
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
		require.NotNil(t, steps[0].Error)
	})
}

// completionInsertHookPool wraps a data source's pool and runs hook just before the
// first completion row insert, on the pool or in a transaction. A hook that hands
// the workflow to another execution is a takeover landing right after an ownership
// check; a hook that returns an error fails that insert instead of running it.
type completionInsertHookPool struct {
	Pool
	table string
	hook  func() error
	fired atomic.Bool
}

func (p *completionInsertHookPool) beforeExec(query string) error {
	if strings.HasPrefix(query, "INSERT INTO "+p.table+" ") && p.fired.CompareAndSwap(false, true) {
		return p.hook()
	}
	return nil
}

func (p *completionInsertHookPool) Exec(ctx context.Context, query string, args ...any) (Result, error) {
	if err := p.beforeExec(query); err != nil {
		return nil, err
	}
	return p.Pool.Exec(ctx, query, args...)
}

func (p *completionInsertHookPool) BeginTx(ctx context.Context, opts TxOptions) (Tx, error) {
	tx, err := p.Pool.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &completionInsertHookTx{Tx: tx, p: p}, nil
}

type completionInsertHookTx struct {
	Tx
	p *completionInsertHookPool
}

func (t *completionInsertHookTx) Exec(ctx context.Context, query string, args ...any) (Result, error) {
	if err := t.p.beforeExec(query); err != nil {
		return nil, err
	}
	return t.Tx.Exec(ctx, query, args...)
}

// setupSharedDBOS builds a DBOS context whose system-database pool is ALSO the
// engine handed to RegisterDataSource, so the data source and the system DB
// share one pool. This is the single-transaction path: no transaction_completion
// table, application writes and the operation_outputs checkpoint commit together.
// Returns the context, the registered data source, and a userBackend over the
// shared pool for assertions. The context is unlaunched (caller registers
// workflows then calls Launch).
func setupSharedDBOS(t *testing.T) (Context, *DataSource, *userBackend) {
	t.Helper()
	var (
		config Config
		ub     *userBackend
	)
	if useSqliteBackend() {
		// Open the shared handle with DBOS's recommended pragmas (busy_timeout,
		// WAL, immediate txlock) so the data source's DDL/writes coexist with the
		// system DB's background loops on one *sql.DB without SQLITE_BUSY.
		path := filepath.Join(t.TempDir(), "shared.db")
		db, err := sysdb.OpenSQLitePool(context.Background(), "sqlite:"+path)
		require.NoError(t, err)
		t.Cleanup(func() { db.Close() })
		config = Config{AppName: "test-app", SQLiteSystemDB: db}
		ub = &userBackend{pool: sysdb.NewSQLPool(db), dialect: sysdb.SqliteDialect{}, schema: _DEFAULT_SYSTEM_DB_SCHEMA}
	} else {
		url := getDatabaseURL()
		resetTestDatabase(t, url)
		cfg, err := pgxpool.ParseConfig(url)
		require.NoError(t, err)
		pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		config = Config{AppName: "test-app", SystemDBPool: pool}
		ub = &userBackend{pool: sysdb.NewPgxPool(pool), dialect: sysdb.PostgresDialect{}, schema: _DEFAULT_SYSTEM_DB_SCHEMA}
	}

	ctx, err := NewContext(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(func() { Shutdown(ctx, 30*time.Second) })

	// A leftover completion table from a prior two-table test (reset clears rows,
	// not tables) would mask the optimization. Start clean.
	ub.dropCompletionTable(t)

	ds := ub.register(t, ctx, "app")
	return ctx, ds, ub
}

// RunAsTransaction on a data source that shares the system database's pool: the
// same-database optimization collapses onto the single-transaction path. Each
// subtest gets its own shared-pool DBOS context via setupSharedDBOS.
func TestRunAsTransactionSharedSystemDB(t *testing.T) {
	// The base case: RunAsTransaction collapses onto the single-transaction path —
	// no transaction_completion table is created, and the application write commits
	// atomically with the operation_outputs checkpoint (recovery then replays from
	// layer 1 alone).
	t.Run("HappyPath", func(t *testing.T) {
		ctx, ds, ub := setupSharedDBOS(t)

		var runs atomic.Int32
		wf := func(dctx Context, item string) (int64, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (int64, error) {
				runs.Add(1)
				if _, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k1", item); err != nil {
					return 0, err
				}
				return 99, nil
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		// The optimization is detected at NewDataSource and skips the durability table.
		require.False(t, ds.setupDone)
		require.False(t, ub.completionTableExists(t))

		wfID := uuid.NewString()
		h, err := RunWorkflow(ctx, wf, "hello", WithWorkflowID(wfID))
		require.NoError(t, err)
		res, err := h.GetResult()
		require.NoError(t, err)
		require.Equal(t, int64(99), res)
		require.Equal(t, int32(1), runs.Load())

		// Application write committed, and the step checkpointed to operation_outputs
		// in the same transaction.
		require.Equal(t, "hello", ub.queryString(t, `SELECT v FROM kv WHERE k = 'k1'`))
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
		require.Equal(t, 0, steps[0].StepID)

		// Recovery replays from operation_outputs (layer 1) without re-running fn.
		setWorkflowStatusPending(t, ctx, wfID)
		handles, err := recoverPendingWorkflows(ctx.(*dbosContext), []string{"local"})
		require.NoError(t, err)
		require.Len(t, handles, 1)
		rres, err := handles[0].GetResult()
		require.NoError(t, err)
		require.EqualValues(t, 99, rres)
		require.Equal(t, int32(1), runs.Load())
		require.Equal(t, 1, ub.countRows(t, `SELECT count(*) FROM kv`))
	})

	// PgxTx and SQLTx give the system transaction: writes commit with the
	// checkpoint and roll back to the step's savepoint.
	t.Run("UnderlyingTx", func(t *testing.T) {
		ctx, ds, ub := setupSharedDBOS(t)

		runUnderlyingTxWorkflows(t, ctx, ds, ub)

		require.False(t, ub.completionTableExists(t))
	})

	// A shared-pool data source's RunAsTransaction invoked inside an enclosing step
	// is rejected, like the non-shared path. It used to route through runAsTxn's
	// within-step path, which gave the user fn a real transaction but recorded no
	// durability row, so the enclosing step re-ran the application write on every
	// replay. The user fn never runs, so nothing is written and no step is
	// recorded beyond the enclosing one. Runs on every backend.
	t.Run("WithinStepRejected", func(t *testing.T) {
		ctx, ds, ub := setupSharedDBOS(t)

		var txRuns atomic.Int32
		wf := func(dctx Context, _ string) (string, error) {
			return RunAsStep(dctx, func(c context.Context) (string, error) {
				_, nerr := RunAsTransaction(c.(Context), ds, func(c context.Context, tx Tx) (string, error) {
					txRuns.Add(1)
					if _, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k1", "inner"); err != nil {
						return "", err
					}
					return "ok", nil
				})
				if nerr != nil {
					return nerr.Error(), nil
				}
				return "unexpected", nil
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)
		require.False(t, ds.setupDone)

		wfID := uuid.NewString()
		h, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		res, err := h.GetResult()
		require.NoError(t, err)
		require.Contains(t, res, "cannot call RunAsTransaction within a step")

		// The guard fires before the transaction is opened: the user fn never ran
		// and nothing was written.
		require.Equal(t, int32(0), txRuns.Load())
		require.Equal(t, 0, ub.countRows(t, `SELECT count(*) FROM kv WHERE k = 'k1'`))

		// Only the enclosing RunAsStep is durable; the rejected call recorded none.
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
	})

	// A transaction nested inside another transaction is rejected on the shared-pool
	// path too. The guard runs before the same-database optimization, so the inner
	// never reaches runAsTxn to open a second connection on the shared pool (which
	// would deadlock SQLite's single writer). Runs on every backend.
	t.Run("RejectsNested", func(t *testing.T) {
		ctx, ds, ub := setupSharedDBOS(t)

		wf := func(dctx Context, _ string) (string, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				if _, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k_outer", "outer"); err != nil {
					return "", err
				}
				_, nerr := RunAsTransaction(c.(Context), ds, func(c context.Context, tx Tx) (string, error) {
					_, e := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k_inner", "inner")
					return "", e
				})
				if nerr != nil {
					return nerr.Error(), nil
				}
				return "unexpected", nil
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)
		require.False(t, ds.setupDone)

		wfID := uuid.NewString()
		h, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		res, err := h.GetResult()
		require.NoError(t, err)
		require.Contains(t, res, "cannot call RunAsTransaction within a transaction")

		// The outer transaction committed; the rejected inner never wrote.
		require.Equal(t, "outer", ub.queryString(t, `SELECT v FROM kv WHERE k = 'k_outer'`))
		require.Equal(t, 0, ub.countRows(t, `SELECT count(*) FROM kv WHERE k = 'k_inner'`))

		// Just the one durable step (the outer transaction).
		steps, err := GetWorkflowSteps(ctx, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
	})

	// The same-database decision is per call, against the system database of the
	// context RunAsTransaction runs with — not cached from the constructing
	// context (issue #429). A data source built sharing ctx1's system pool, when
	// used in a workflow on ctx2 (different engine), must take the two-database
	// path: fn runs on the data source's own engine, the completion table is
	// created lazily there, and the checkpoint lands in ctx2's system DB.
	t.Run("RecomputedPerContext", func(t *testing.T) {
		_, ds, ub := setupSharedDBOS(t) // ctx1: constructs ds over its own system pool; never launched
		ctx2 := setupDBOS(t, setupDBOSOptions{dropDB: true})

		wf := func(dctx Context, item string) (int64, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (int64, error) {
				if _, err := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k1", item); err != nil {
					return 0, err
				}
				return 7, nil
			})
		}
		RegisterWorkflow(ctx2, wf)
		require.NoError(t, Launch(ctx2))
		ub.createAppTable(t)

		// Construction skipped setup: shared with ctx1's system database.
		require.False(t, ds.setupDone)
		require.False(t, ub.completionTableExists(t))

		wfID := uuid.NewString()
		h, err := RunWorkflow(ctx2, wf, "hello", WithWorkflowID(wfID))
		require.NoError(t, err)
		res, err := h.GetResult()
		require.NoError(t, err)
		require.EqualValues(t, 7, res)

		// Two-database path under ctx2: the write went through ds's engine and a
		// completion row was recorded in a lazily created table beside it.
		require.Equal(t, "hello", ub.queryString(t, `SELECT v FROM kv WHERE k = 'k1'`))
		require.True(t, ds.setupDone)
		require.True(t, ub.completionTableExists(t))
		output, errStr := ub.completionCells(t, wfID, 0)
		require.NotNil(t, output)
		require.Nil(t, errStr)

		// And the checkpoint landed in ctx2's system database.
		steps, err := GetWorkflowSteps(ctx2, wfID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
		require.Equal(t, 0, steps[0].StepID)
	})

	// On the shared-pool path too, RunAsTransaction must be called from within a
	// workflow. The same-database optimization routes to runAsTxn, which reaches
	// prepareStepExecution and returns the same error when no workflow state is in
	// the context. Runs on every backend.
	t.Run("OutsideWorkflow", func(t *testing.T) {
		ctx, ds, ub := setupSharedDBOS(t)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)
		require.False(t, ds.setupDone)

		_, err := RunAsTransaction(ctx, ds, func(c context.Context, tx Tx) (string, error) {
			_, e := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k1", "v1")
			return "unexpected", e
		})
		require.ErrorContains(t, err, "workflow state not found in context")

		// fn never ran, so nothing was written.
		require.Equal(t, 0, ub.countRows(t, `SELECT count(*) FROM kv`))
	})
}

// TestRewindDropsDataSourceCheckpoints covers the half of a rewind that lives outside
// the system database: a transaction's durability row in the USER's database. The
// system rewind deletes the step from operation_outputs, but the completion row is
// what RunAsTransaction consults first, so a row left behind would be replayed as the
// transaction's result and the transaction would never re-run.
func TestRewindDropsDataSourceCheckpoints(t *testing.T) {
	t.Run("DropsCheckpointsPastTheCut", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)
		ds := ub.register(t, ctx, "app")

		var firstRuns, secondRuns atomic.Int32
		// Two transactions, so a cut between them shows that the rewind drops exactly
		// the checkpoints past it and leaves the earlier one to be replayed.
		wf := func(dctx Context, _ string) (string, error) {
			if _, err := RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				firstRuns.Add(1)
				_, e := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "first", "v")
				return "first", e
			}); err != nil {
				return "", err
			}
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				n := secondRuns.Add(1)
				_, e := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), fmt.Sprintf("second-%d", n), "v")
				return fmt.Sprintf("second-%d", n), e
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		wfID := uuid.NewString()
		handle, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		res, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "second-1", res)
		require.Equal(t, int32(1), firstRuns.Load())
		require.Equal(t, int32(1), secondRuns.Load())
		require.Equal(t, 2, ub.countRows(t,
			fmt.Sprintf(`SELECT count(*) FROM %s WHERE workflow_id = $1`, ub.completionTable()), wfID))

		// Cut at the second transaction.
		rewound, err := RewindWorkflow[string](ctx, wfID, WithRewindStartStep(1))
		require.NoError(t, err)
		res, err = rewound.GetResult()
		require.NoError(t, err)

		// The second transaction re-ran and produced a new value; the first did not,
		// because its checkpoint survived the cut and was replayed.
		require.Equal(t, "second-2", res)
		require.Equal(t, int32(1), firstRuns.Load(), "a transaction below the cut must be replayed, not re-run")
		require.Equal(t, int32(2), secondRuns.Load(), "a transaction past the cut must re-run")

		// One row per step again: the dropped checkpoint was rewritten by the replay.
		require.Equal(t, 2, ub.countRows(t,
			fmt.Sprintf(`SELECT count(*) FROM %s WHERE workflow_id = $1`, ub.completionTable()), wfID))
		// And the application saw the second transaction's write twice, once per run.
		require.Equal(t, 1, ub.countRows(t, `SELECT count(*) FROM kv WHERE k = 'second-1'`))
		require.Equal(t, 1, ub.countRows(t, `SELECT count(*) FROM kv WHERE k = 'second-2'`))
	})

	t.Run("RetriesAfterAConcurrentUpdate", func(t *testing.T) {
		skipIfSqlite(t, "sqlite locks the whole database for a write, so it has no row conflict")
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)
		ds := ub.register(t, ctx, "app")

		var runs atomic.Int32
		wf := func(dctx Context, _ string) (string, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				n := runs.Add(1)
				_, e := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), fmt.Sprintf("run-%d", n), "v")
				return fmt.Sprintf("run-%d", n), e
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		wfID := uuid.NewString()
		handle, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		_, err = handle.GetResult()
		require.NoError(t, err)
		countCheckpoints := fmt.Sprintf(`SELECT count(*) FROM %s WHERE workflow_id = $1`, ub.completionTable())

		// The first try drops the checkpoint and then meets the conflict, so the
		// second try finds none left to drop. CockroachDB blocks the status read, which
		// comes before the drop.
		errs := callsBlockedOnRow(t, ctx, updateToSuccess, wfID, func(cockroach bool) {
			if !cockroach {
				require.Equal(t, 0, ub.countRows(t, countCheckpoints, wfID))
			}
		}, func() error {
			_, err := RewindWorkflow[string](ctx, wfID)
			return err
		})
		require.NoError(t, errs[0])

		rewound, err := RetrieveWorkflow[string](ctx, wfID)
		require.NoError(t, err)
		res, err := rewound.GetResult()
		require.NoError(t, err)
		require.Equal(t, "run-2", res)
		require.Equal(t, int32(2), runs.Load())
		require.Equal(t, 1, ub.countRows(t, countCheckpoints, wfID))
	})

	t.Run("RefusesActiveWorkflowBeforeDeleting", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)
		ds := ub.register(t, ctx, "app")

		// The checkpoint deletes run before the system rewind, so without a pre-check a
		// running workflow would lose its live checkpoints and only then be refused.
		checkpointed := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		wf := func(dctx Context, _ string) (string, error) {
			out, err := RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				_, e := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), "k1", "v1")
				return "done", e
			})
			if err != nil {
				return "", err
			}
			once.Do(func() { close(checkpointed) })
			<-release
			return out, nil
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		wfID := uuid.NewString()
		handle, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		<-checkpointed

		_, err = RewindWorkflow[string](ctx, wfID)
		require.Error(t, err)
		require.Contains(t, err.Error(), "terminal state")

		// The refusal came before any delete, so the running workflow's checkpoint
		// is still there for it to finish on.
		require.Equal(t, 1, ub.countRows(t,
			fmt.Sprintf(`SELECT count(*) FROM %s WHERE workflow_id = $1`, ub.completionTable()), wfID))

		close(release)
		out, err := handle.GetResult()
		require.NoError(t, err)
		require.Equal(t, "done", out)
	})

	t.Run("ClientDropsOnlyListedDataSources", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)
		ds := ub.register(t, ctx, "app")

		var runs atomic.Int32
		wf := func(dctx Context, _ string) (string, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				n := runs.Add(1)
				_, e := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), fmt.Sprintf("run-%d", n), "v")
				return fmt.Sprintf("run-%d", n), e
			})
		}
		RegisterWorkflow(ctx, wf)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		client, err := NewClient(context.Background(), ClientConfig{DatabaseURL: backendDatabaseURL(t)})
		require.NoError(t, err)
		t.Cleanup(func() { client.Shutdown(client, 10*time.Second) })
		clientDS := ub.register(t, client, "app")

		wfID := uuid.NewString()
		h, err := RunWorkflow(ctx, wf, "", WithWorkflowID(wfID))
		require.NoError(t, err)
		_, err = h.GetResult()
		require.NoError(t, err)

		// Without the option the client does not know the data source, so the
		// replay finds the old checkpoint and returns the first run's result.
		rewound, err := RewindWorkflow[string](client, wfID)
		require.NoError(t, err)
		res, err := rewound.GetResult()
		require.NoError(t, err)
		require.Equal(t, "run-1", res)
		require.Equal(t, int32(1), runs.Load())

		rewound, err = RewindWorkflow[string](client, wfID, WithRewindDataSources(clientDS))
		require.NoError(t, err)
		res, err = rewound.GetResult()
		require.NoError(t, err)
		require.Equal(t, "run-2", res)
		require.Equal(t, int32(2), runs.Load())
	})

	t.Run("RecoveredCallerDoesNotRedeleteCheckpoints", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)
		ds := ub.register(t, ctx, "app")

		var targetRuns atomic.Int32
		target := func(dctx Context, _ string) (string, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (string, error) {
				n := targetRuns.Add(1)
				_, e := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), fmt.Sprintf("target-%d", n), "v")
				return fmt.Sprintf("target-%d", n), e
			})
		}
		caller := func(dctx Context, targetID string) (string, error) {
			if _, err := RewindWorkflow[string](dctx, targetID); err != nil {
				return "", err
			}
			return "rewound", nil
		}
		RegisterWorkflow(ctx, target)
		RegisterWorkflow(ctx, caller)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		targetID := uuid.NewString()
		th, err := RunWorkflow(ctx, target, "", WithWorkflowID(targetID))
		require.NoError(t, err)
		_, err = th.GetResult()
		require.NoError(t, err)

		callerID := uuid.NewString()
		ch, err := RunWorkflow(ctx, caller, targetID, WithWorkflowID(callerID))
		require.NoError(t, err)
		_, err = ch.GetResult()
		require.NoError(t, err)

		// Let the target's replay finish, writing a fresh checkpoint.
		rh, err := RetrieveWorkflow[string](ctx, targetID)
		require.NoError(t, err)
		res, err := rh.GetResult()
		require.NoError(t, err)
		require.Equal(t, "target-2", res)
		countTarget := fmt.Sprintf(`SELECT count(*) FROM %s WHERE workflow_id = $1`, ub.completionTable())
		require.Equal(t, 1, ub.countRows(t, countTarget, targetID))

		// Recovering the caller replays its recorded rewind step, which must not
		// touch the target's data sources again.
		setWorkflowStatusPending(t, ctx, callerID)
		handles, err := recoverPendingWorkflows(ctx.(*dbosContext), []string{"local"})
		require.NoError(t, err)
		require.Len(t, handles, 1)
		_, err = handles[0].GetResult()
		require.NoError(t, err)

		require.Equal(t, int32(2), targetRuns.Load())
		require.Equal(t, 1, ub.countRows(t, countTarget, targetID),
			"the replayed rewind step dropped the target's fresh checkpoint")
	})

	t.Run("BatchChecksEveryWorkflowBeforeDeleting", func(t *testing.T) {
		ctx := setupDBOS(t, setupDBOSOptions{dropDB: true})
		ub := openUserBackend(t)
		ub.dropCompletionTable(t)
		ds := ub.register(t, ctx, "app")

		runs := map[string]*atomic.Int32{"finished": {}, "unfinished": {}}
		writer := func(dctx Context, name string) (int32, error) {
			return RunAsTransaction(dctx, ds, func(c context.Context, tx Tx) (int32, error) {
				n := runs[name].Add(1)
				_, e := tx.Exec(c, ub.rw(`INSERT INTO kv (k, v) VALUES ($1, $2)`), fmt.Sprintf("%s-%d", name, n), "v")
				return n, e
			})
		}
		RegisterWorkflow(ctx, writer)
		require.NoError(t, Launch(ctx))
		ub.createAppTable(t)

		// The batch goes in ID order, so the finished workflow comes first.
		finishedID, unfinishedID := "a-"+uuid.NewString(), "z-"+uuid.NewString()
		for id, name := range map[string]string{finishedID: "finished", unfinishedID: "unfinished"} {
			h, err := RunWorkflow(ctx, writer, name, WithWorkflowID(id))
			require.NoError(t, err)
			_, err = h.GetResult()
			require.NoError(t, err)
		}
		setWorkflowStatusPending(t, ctx, unfinishedID)
		rewind := func(workflowIDs ...string) error {
			return ctx.(*dbosContext).RewindWorkflows(sysdb.RewindWorkflowsDBInput{
				WorkflowIDs: workflowIDs,
				StartSteps:  make([]int, len(workflowIDs)),
			})
		}
		checkpoints := func(workflowID string) int {
			return ub.countRows(t, fmt.Sprintf(`SELECT count(*) FROM %s WHERE workflow_id = $1`, ub.completionTable()), workflowID)
		}

		// The checkpoint deletes can't be rolled back, so a batch that will be refused
		// deletes none, even those of a workflow it reaches before the one refusing it.
		require.ErrorContains(t, rewind(finishedID, unfinishedID), "cannot rewind workflow "+unfinishedID)
		require.Equal(t, 1, checkpoints(finishedID))
		require.Equal(t, 1, checkpoints(unfinishedID))

		missingID := "z-" + uuid.NewString()
		var dbosErr *Error
		require.ErrorAs(t, rewind(finishedID, missingID), &dbosErr)
		require.Equal(t, ErrorCodeNonExistentWorkflow, dbosErr.Code)
		require.Equal(t, 1, checkpoints(finishedID))

		// Once both are finished, the batch drops their checkpoints, so each
		// transaction runs again rather than replaying its checkpoint.
		rawExec(t, ctx, `UPDATE %sworkflow_status SET status = $1 WHERE workflow_uuid = $2`, WorkflowStatusError, unfinishedID)
		require.NoError(t, rewind(finishedID, unfinishedID))
		for id, name := range map[string]string{finishedID: "finished", unfinishedID: "unfinished"} {
			h, err := RetrieveWorkflow[int32](ctx, id)
			require.NoError(t, err)
			_, err = h.GetResult()
			require.NoError(t, err)
			require.Equal(t, 2, ub.countRows(t, `SELECT count(*) FROM kv WHERE k LIKE $1`, name+"-%"))
		}
	})
}
