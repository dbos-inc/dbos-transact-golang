package dbos_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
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

var (
	errAborted    = errors.New("transaction aborted")
	errLostCommit = errors.New("connection lost while commit is in flight")
)

func (d appDialect) IsRetryable(err error, logger *slog.Logger) bool {
	return errors.Is(err, errLostCommit) || d.SQLiteDialect.IsRetryable(err, logger)
}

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

	late    *deferredCommit
	commits atomic.Int32
}

type deferredCommit struct {
	started    atomic.Bool
	release    chan struct{}
	probe      chan struct{}
	probeOnce  sync.Once
	done       chan error
	abort      bool
	recovery   bool
	checkpoint bool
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
	pool       *appPool
	changed    bool
	checkpoint bool
	inFlight   bool
}

const insertEffect = "INSERT INTO effects VALUES (?)"

func (tx *appTx) Exec(ctx context.Context, q string, args ...any) (dbos.Result, error) {
	if tx.changed && (q == "ROLLBACK TO SAVEPOINT dbos_step" || q == "RELEASE SAVEPOINT dbos_step") && tx.pool.failSavepoint.Swap(false) {
		return nil, errors.New("savepoint failed")
	}
	if q == insertEffect {
		tx.changed = true
	}
	if strings.HasPrefix(q, "INSERT INTO ") && strings.Contains(q, "operation_outputs (") {
		tx.checkpoint = true
	}
	if late := tx.pool.late; late != nil && late.started.Load() && strings.HasPrefix(q, "INSERT INTO ") &&
		(strings.Contains(q, "transaction_completion ") || strings.Contains(q, "operation_outputs (")) &&
		len(args) > 0 && args[0] == "uncertain" {
		var fail bool
		late.probeOnce.Do(func() {
			close(late.probe)
			fail = late.recovery
		})
		if fail {
			return nil, errors.New("reconciliation database unavailable")
		}
	}
	return tx.Tx.Exec(ctx, q, args...)
}

func (tx *appTx) Commit(ctx context.Context) error {
	if late := tx.pool.late; late != nil && ((late.checkpoint && tx.checkpoint) || (!late.checkpoint && tx.changed)) &&
		late.started.CompareAndSwap(false, true) {
		tx.inFlight = true
		// Simulate a server finishing COMMIT after its connection has dropped.
		// Losing the connection also prevents the caller's deferred rollback.
		go func() {
			<-late.release
			if late.abort {
				late.done <- tx.Tx.Rollback(context.WithoutCancel(ctx))
			} else {
				late.done <- tx.commit(context.WithoutCancel(ctx))
			}
		}()
		return errLostCommit
	}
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
	if err := tx.commit(ctx); err != nil {
		return err
	}
	if tx.changed && tx.pool.loseAck.Swap(false) {
		return errors.New("commit acknowledgement lost")
	}
	return nil
}

func (tx *appTx) commit(ctx context.Context) error {
	if err := tx.Tx.Commit(ctx); err != nil {
		return err
	}
	if tx.changed || tx.checkpoint {
		tx.pool.commits.Add(1)
	}
	return nil
}

func (tx *appTx) Rollback(ctx context.Context) error {
	if tx.inFlight {
		return errLostCommit
	}
	return tx.Tx.Rollback(ctx)
}

func openAppDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	return openAppDBWithTxLock(t, path, "immediate")
}

func openAppDBWithTxLock(t *testing.T, path, txLock string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path+"?_txlock="+txLock+"&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)")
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
			require.ErrorContains(t, run("unknown"), "transaction aborted during commit")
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

// Hold the original transaction open after reporting the lost connection. A
// reader can see no checkpoint while the writer still has an in-flight COMMIT.
func TestResolveInFlightCommit(t *testing.T) {
	for _, mode := range []string{"shared", "second-pool", "separate-database"} {
		outcomes := []string{"late-commit", "late-abort", "recover"}
		if mode != "shared" {
			outcomes = append(outcomes, "checkpoint-late-commit", "checkpoint-late-abort", "checkpoint-recover")
		}
		for _, outcome := range outcomes {
			t.Run(mode+"/"+outcome, func(t *testing.T) {
				ctx := t.Context()
				systemPath := filepath.Join(t.TempDir(), "system.db")
				system := openAppDBWithTxLock(t, systemPath, "deferred")
				systemPool := &appPool{Pool: dbos.NewSQLPool(system)}
				app, applicationPool := system, systemPool
				if mode != "shared" {
					path := systemPath
					if mode == "separate-database" {
						path = filepath.Join(t.TempDir(), "app.db")
					}
					app = openAppDBWithTxLock(t, path, "deferred")
					applicationPool = &appPool{Pool: dbos.NewSQLPool(app)}
				}
				late := &deferredCommit{
					release: make(chan struct{}), probe: make(chan struct{}), done: make(chan error, 1),
					abort: strings.HasSuffix(outcome, "late-abort"), recovery: strings.HasSuffix(outcome, "recover"),
					checkpoint: strings.HasPrefix(outcome, "checkpoint-"),
				}
				if late.checkpoint {
					systemPool.late = late
				} else {
					applicationPool.late = late
				}

				worker, err := dbos.NewContext(ctx, dbos.Config{
					AppName: "orders", ExecutorID: "worker", SystemDatabaseBackend: systemBackend{systemPool, systemPath},
				})
				require.NoError(t, err)
				defer dbos.Shutdown(worker, 5*time.Second)
				release := sync.OnceFunc(func() { close(late.release) })
				defer release()

				_, err = app.Exec("PRAGMA journal_mode=WAL")
				require.NoError(t, err)
				_, err = app.Exec("CREATE TABLE effects (name TEXT)")
				require.NoError(t, err)
				ds, err := dbos.NewDataSource(worker, &dbos.DataSourceBackend{
					Pool: applicationPool, Dialect: appDialect{},
					Migrate: func(ctx context.Context, _ string) error {
						_, err := app.ExecContext(ctx, "CREATE TABLE transaction_completion (workflow_id TEXT, step_id INTEGER, output TEXT, error TEXT, serialization TEXT, created_at INTEGER, PRIMARY KEY (workflow_id, step_id))")
						return err
					},
				})
				require.NoError(t, err)

				var calls atomic.Int32
				wf := func(c dbos.Context, order string) (string, error) {
					out, err := dbos.RunAsTransaction(c, ds, func(ctx context.Context, tx dbos.Tx) (string, error) {
						if _, err := tx.Exec(ctx, insertEffect, order); err != nil {
							return "", err
						}
						calls.Add(1)
						return order, nil
					})
					if late.recovery && err != nil {
						// A workflow's handling of a step error must not hide an
						// unresolved commit from the durable outcome recorder.
						return "caught", nil
					}
					return out, err
				}
				dbos.RegisterWorkflow(worker, wf)
				require.NoError(t, dbos.Launch(worker))
				h, err := dbos.RunWorkflow(worker, wf, "order", dbos.WithWorkflowID("uncertain"))
				require.NoError(t, err)

				select {
				case <-late.probe:
				case <-time.After(5 * time.Second):
					t.Fatal("the executor did not attempt to acquire the checkpoint key")
				}
				if late.recovery {
					_, err := h.GetResult(dbos.WithHandleTimeout(5 * time.Second))
					require.ErrorContains(t, err, "commit outcome unknown")
				}
				status, err := h.GetStatus()
				require.NoError(t, err)
				require.Equal(t, dbos.WorkflowStatusPending, status.Status)
				var visible int
				require.NoError(t, app.QueryRow("SELECT count(*) FROM effects").Scan(&visible))
				if late.checkpoint {
					require.Equal(t, 1, visible)
				} else {
					require.Zero(t, visible)
				}
				require.EqualValues(t, 1, calls.Load())

				release()
				select {
				case err := <-late.done:
					require.NoError(t, err)
				case <-time.After(5 * time.Second):
					t.Fatal("the held transaction did not finish")
				}
				if late.recovery {
					recovered, err := dbos.RecoverWorkflows[string](worker, []string{"worker"})
					require.NoError(t, err)
					require.Len(t, recovered, 1)
					h = recovered[0]
				}
				value, err := h.GetResult(dbos.WithHandleTimeout(10 * time.Second))
				require.NoError(t, err)
				require.Equal(t, "order", value)
				require.NoError(t, app.QueryRow("SELECT count(*) FROM effects").Scan(&visible))
				require.Equal(t, 1, visible)
				require.NoError(t, system.QueryRow("SELECT count(*) FROM operation_outputs WHERE workflow_uuid='uncertain'").Scan(&visible))
				require.Equal(t, 1, visible)
				wantCalls := 1
				if late.abort && !late.checkpoint {
					wantCalls = 2
				}
				require.EqualValues(t, wantCalls, calls.Load())
				if mode == "shared" {
					require.EqualValues(t, 1, systemPool.commits.Load())
				} else {
					require.EqualValues(t, 1, applicationPool.commits.Load())
					require.EqualValues(t, 1, systemPool.commits.Load())
				}
			})
		}
	}
}
