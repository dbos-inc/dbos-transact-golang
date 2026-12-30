package dbos_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	_ "github.com/dbos-inc/dbos-transact-golang/dbos/driver/sqlite"
	"github.com/stretchr/testify/require"
)

type appDialect struct{ dbos.SQLiteDialect }

func (appDialect) Name() dbos.DialectName { return "external" }

var errAborted = errors.New("transaction aborted")

func (d appDialect) IsRetryableTransaction(err error, logger *slog.Logger) bool {
	return errors.Is(err, errAborted) || d.SQLiteDialect.IsRetryableTransaction(err, logger)
}

type systemBackend struct {
	pool dbos.Pool
	path string
}

func (b systemBackend) Pool() dbos.Pool       { return b.pool }
func (b systemBackend) Dialect() dbos.Dialect { return appDialect{} }
func (b systemBackend) Migrate(ctx context.Context, _ string) error {
	return dbos.Migrate(ctx, "sqlite:"+b.path)
}
func (b systemBackend) VerifyMigrations(ctx context.Context, _ string) error {
	var n int
	return b.pool.QueryRow(ctx, "SELECT count(*) FROM operation_outputs").Scan(&n)
}

// A custom pool must be recognized by identity even when it hides its driver.
type appPool struct {
	dbos.Pool
	failSavepoint atomic.Bool
	loseAck       atomic.Bool
	abort         atomic.Bool
	unknown       atomic.Bool
}

func (p *appPool) BeginTx(ctx context.Context, opts dbos.TxOptions) (dbos.Tx, error) {
	tx, err := p.Pool.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &appTx{Tx: tx, pool: p}, nil
}

type appTx struct {
	dbos.Tx
	pool    *appPool
	changed bool
}

const insertEffect = "INSERT INTO effects VALUES (?)"

func (tx *appTx) Exec(ctx context.Context, q string, args ...any) (dbos.Result, error) {
	if tx.changed && (q == "ROLLBACK TO SAVEPOINT dbos_step" || q == "RELEASE SAVEPOINT dbos_step") && tx.pool.failSavepoint.Swap(false) {
		return nil, errors.New("savepoint failed")
	}
	if q == insertEffect {
		tx.changed = true
	}
	return tx.Tx.Exec(ctx, q, args...)
}

func (tx *appTx) Commit(ctx context.Context) error {
	if tx.changed && (tx.pool.abort.Load() || tx.pool.unknown.Load()) {
		if err := tx.Tx.Rollback(ctx); err != nil {
			return err
		}
		if tx.pool.abort.Swap(false) {
			return errAborted
		}
		tx.pool.unknown.Store(false)
		return errors.New("connection lost during commit")
	}
	if err := tx.Tx.Commit(ctx); err != nil {
		return err
	}
	if tx.changed && tx.pool.loseAck.Swap(false) {
		return errors.New("commit acknowledgement lost")
	}
	return nil
}

func openAppDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path+"?_txlock=immediate&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)")
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, db.Ping())
		require.NoError(t, db.Close())
	})
	return db
}

func TestCustomDataSource(t *testing.T) {
	for _, mode := range []string{"shared", "second-pool", "separate-database"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "system.db")
			systemPath := path
			system := openAppDB(t, path)
			systemPool := &appPool{Pool: dbos.NewSQLPool(system)}
			app, pool := system, systemPool
			if mode != "shared" {
				if mode == "separate-database" {
					path = filepath.Join(t.TempDir(), "business.db")
				}
				app = openAppDB(t, path)
				pool = &appPool{Pool: dbos.NewSQLPool(app)}
			}
			worker, err := dbos.NewContext(ctx, dbos.Config{AppName: "orders", SystemDatabaseBackend: systemBackend{systemPool, systemPath}})
			require.NoError(t, err)
			defer dbos.Shutdown(worker, 5*time.Second)
			exec := func(db *sql.DB, q string) {
				t.Helper()
				_, err := db.Exec(q)
				require.NoError(t, err)
			}
			count := func(db *sql.DB, q string) int {
				t.Helper()
				var n int
				require.NoError(t, db.QueryRow(q).Scan(&n))
				return n
			}
			exec(app, "CREATE TABLE effects (name TEXT)")
			engine := &dbos.DataSourceBackend{Pool: pool, Dialect: appDialect{}}
			var opts []dbos.DataSourceOption
			if mode != "shared" {
				engine.Migrate = func(ctx context.Context, schema string) error {
					if schema != "orders" {
						return fmt.Errorf("unexpected schema %s", schema)
					}
					_, err := pool.Exec(ctx, "CREATE TABLE transaction_completion (workflow_id TEXT, step_id INTEGER, output TEXT, error TEXT, serialization TEXT, created_at INTEGER, PRIMARY KEY (workflow_id, step_id))")
					return err
				}
				engine.VerifyMigrations = func(ctx context.Context, schema string) error {
					if schema != "orders" {
						return fmt.Errorf("unexpected schema %s", schema)
					}
					var n int
					return pool.QueryRow(ctx, "SELECT count(*) FROM transaction_completion").Scan(&n)
				}
				opts = []dbos.DataSourceOption{dbos.WithDataSourceSchema("orders"), dbos.WithDataSourceSkipMigrations()}
				_, err = dbos.NewDataSource(worker, engine, opts...)
				require.Error(t, err)
				require.NoError(t, dbos.MigrateDataSource(ctx, engine, dbos.WithMigrateSchema("orders")))
			}
			ds, err := dbos.NewDataSource(worker, engine, opts...)
			require.NoError(t, err)
			var calls atomic.Int32
			var first, restarted dbos.Tx
			wf := func(c dbos.Context, name string) (string, error) {
				budget := 1
				if name == "restart" {
					budget = 0
				}
				return dbos.RunAsTransaction(c, ds, func(step context.Context, tx dbos.Tx) (string, error) {
					calls.Add(1)
					if tx.Commit(step) == nil || tx.Rollback(step) == nil {
						return "", errors.New("callback ended transaction")
					}
					if _, err := tx.Exec(step, insertEffect, name); err != nil {
						return "", err
					}
					switch name {
					case "restart":
						if restarted == tx {
							return "", errors.New("reused aborted transaction")
						}
						restarted = tx
					case "rollback", "rollback-savepoint":
						return "", errors.New("business failure")
					case "retry":
						if first == nil {
							first = tx
							return "", errors.New("retry me")
						}
						if mode != "shared" && tx == first {
							return "", errors.New("reused a rolled back transaction")
						}
					}
					return name, nil
				}, dbos.WithStepMaxRetries(budget), dbos.WithStepBaseInterval(time.Millisecond))
			}
			dbos.RegisterWorkflow(worker, wf)
			require.NoError(t, dbos.Launch(worker))
			_, err = dbos.NewDataSource(worker, engine)
			require.ErrorContains(t, err, "before Launch")
			run := func(name string) error {
				t.Helper()
				h, err := dbos.RunWorkflow(worker, wf, name, dbos.WithWorkflowID(name))
				require.NoError(t, err)
				value, err := h.GetResult(dbos.WithHandleTimeout(10 * time.Second))
				if err == nil {
					require.Equal(t, name, value)
				}
				return err
			}
			require.ErrorContains(t, run("rollback"), "business failure")
			require.EqualValues(t, 2, calls.Swap(0))
			require.Zero(t, count(app, "SELECT count(*) FROM effects"))
			if mode == "shared" {
				for _, name := range []string{"rollback-savepoint", "release-savepoint"} {
					pool.failSavepoint.Store(true)
					require.ErrorContains(t, run(name), "savepoint failed")
					require.EqualValues(t, 1, calls.Swap(0))
					require.Zero(t, count(app, "SELECT count(*) FROM effects"))
				}
			}
			require.NoError(t, run("retry"))
			require.EqualValues(t, 2, calls.Swap(0))
			require.Equal(t, 1, count(app, "SELECT count(*) FROM effects WHERE name='retry'"))
			pool.abort.Store(true)
			require.NoError(t, run("restart"))
			require.EqualValues(t, 2, calls.Swap(0))
			require.Equal(t, 1, count(app, "SELECT count(*) FROM effects WHERE name='restart'"))
			pool.unknown.Store(true)
			require.ErrorContains(t, run("unknown"), "commit outcome unknown")
			require.EqualValues(t, 1, calls.Swap(0))
			require.Zero(t, count(app, "SELECT count(*) FROM effects WHERE name='unknown'"))
			require.Zero(t, count(system, "SELECT count(*) FROM operation_outputs WHERE workflow_uuid='unknown'"))
			if mode != "shared" {
				require.Zero(t, count(app, "SELECT count(*) FROM transaction_completion WHERE workflow_id='unknown'"))
			}
			pool.loseAck.Store(true)
			require.NoError(t, run("lost"))
			require.False(t, pool.loseAck.Load())
			require.EqualValues(t, 1, calls.Swap(0))
			require.Equal(t, 1, count(app, "SELECT count(*) FROM effects WHERE name='lost'"))

			// Fail the system checkpoint after the callback has written business data.
			exec(system, "CREATE TRIGGER refuse_checkpoint BEFORE INSERT ON operation_outputs WHEN NEW.workflow_uuid='recover' BEGIN SELECT RAISE(ABORT,'checkpoint failed'); END")
			require.ErrorContains(t, run("recover"), "checkpoint failed")
			exec(system, "DROP TRIGGER refuse_checkpoint")
			require.Zero(t, count(system, "SELECT count(*) FROM operation_outputs WHERE workflow_uuid='recover'"))
			if mode == "shared" {
				require.Zero(t, count(app, "SELECT count(*) FROM effects WHERE name='recover'"))
				require.Zero(t, count(app, "SELECT count(*) FROM sqlite_master WHERE name='transaction_completion'"))
			} else {
				require.Equal(t, 1, count(app, "SELECT count(*) FROM effects WHERE name='recover'"))
				require.Equal(t, 1, count(app, "SELECT count(*) FROM transaction_completion WHERE workflow_id='recover'"))
			}
			calls.Store(0)
			exec(system, "UPDATE workflow_status SET status='PENDING', executor_id='dead', output=NULL, error=NULL, started_at_epoch_ms=NULL WHERE workflow_uuid='recover'")
			recovered, err := dbos.RecoverWorkflows[string](worker, []string{"dead"})
			require.NoError(t, err)
			require.Len(t, recovered, 1)
			value, err := recovered[0].GetResult(dbos.WithHandleTimeout(10 * time.Second))
			require.NoError(t, err)
			require.Equal(t, "recover", value)
			if mode == "shared" {
				require.EqualValues(t, 1, calls.Load())
			} else {
				require.Zero(t, calls.Load())
			}
			require.Equal(t, 1, count(app, "SELECT count(*) FROM effects WHERE name='recover'"))
			require.Equal(t, 1, count(system, "SELECT count(*) FROM operation_outputs WHERE workflow_uuid='recover'"))
			rewound, err := dbos.RewindWorkflow[string](worker, "recover", dbos.WithRewindStartStep(0))
			require.NoError(t, err)
			_, err = rewound.GetResult(dbos.WithHandleTimeout(10 * time.Second))
			require.NoError(t, err)
			require.Equal(t, 2, count(app, "SELECT count(*) FROM effects WHERE name='recover'"))

			var wg sync.WaitGroup
			errs := make(chan error, 4)
			for range 4 {
				wg.Go(func() {
					h, err := dbos.RunWorkflow(worker, wf, "concurrent", dbos.WithWorkflowID("concurrent"))
					if err == nil {
						_, err = h.GetResult(dbos.WithHandleTimeout(10 * time.Second))
					}
					errs <- err
				})
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err)
			}
			require.Equal(t, 1, count(app, "SELECT count(*) FROM effects WHERE name='concurrent'"))
		})
	}
}

func TestCustomDataSourceValidation(t *testing.T) {
	var missing *appPool
	pool := &appPool{}
	for _, engine := range []*dbos.DataSourceBackend{nil, {}, {Pool: missing, Dialect: appDialect{}}, {Pool: pool, Dialect: (*appDialect)(nil)}, {Pool: pool, Dialect: appDialect{}}} {
		require.Error(t, dbos.MigrateDataSource(t.Context(), engine))
	}
	engine := &dbos.DataSourceBackend{Pool: pool, Dialect: appDialect{}, Migrate: func(context.Context, string) error { t.Fatal("unexpected DDL"); return nil }}
	require.ErrorContains(t, dbos.MigrateDataSource(t.Context(), engine, dbos.WithMigrateApplicationRole("orders")), "application roles")
}
