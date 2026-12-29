package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	_ "github.com/dbos-inc/dbos-transact-golang/dbos/driver/sqlite"
	"github.com/stretchr/testify/require"
)

var transient = errors.New("temporary backend failure")

// A failed claim must leave the job available to another poller.
type claimPool struct {
	dbos.Pool
	commits atomic.Int32
}

func (p *claimPool) BeginTx(ctx context.Context, opts dbos.TxOptions) (dbos.Tx, error) {
	tx, err := p.Pool.BeginTx(ctx, opts)
	if err != nil || opts.IsoLevel != dbos.IsoLevelSerializable {
		return tx, err
	}
	return &claimTx{Tx: tx, pool: p}, nil
}

type claimTx struct {
	dbos.Tx
	pool *claimPool
}

func (tx *claimTx) Commit(ctx context.Context) error {
	if tx.pool.commits.Add(1) == 1 {
		if err := tx.Rollback(ctx); err != nil {
			return err
		}
		return transient
	}
	return tx.Tx.Commit(ctx)
}

// Use a distinct dialect name to exercise paths that cannot assume a pgx pool.
type dialect struct {
	dbos.SQLiteDialect
	retried atomic.Int32
}

func (d *dialect) IsRetryable(err error, logger *slog.Logger) bool {
	if errors.Is(err, transient) {
		d.retried.Add(1)
		return true
	}
	return d.SQLiteDialect.IsRetryable(err, logger)
}

func (*dialect) Name() dbos.DialectName { return "test-sql" }

func (d *dialect) QueueDequeueIsolation(b dbos.DequeueBudget) dbos.IsoLevel {
	if b == dbos.DequeueBudgetShared {
		return dbos.IsoLevelSerializable
	}
	return d.SQLiteDialect.QueueDequeueIsolation(b)
}

type backend struct {
	pool               dbos.Pool
	dialect            dbos.Dialect
	url                string
	migrated, verified string
}

var _ dbos.SystemDatabaseBackend = (*backend)(nil)

func (b *backend) Pool() dbos.Pool       { return b.pool }
func (b *backend) Dialect() dbos.Dialect { return b.dialect }

func (b *backend) Migrate(ctx context.Context, schema string) error {
	if b.migrated == "" {
		b.migrated = schema
		return transient
	}
	return dbos.Migrate(ctx, b.url)
}

func (b *backend) VerifyMigrations(ctx context.Context, schema string) error {
	b.verified = schema
	var n int
	return b.pool.QueryRow(ctx, "SELECT COUNT(*) FROM workflow_status").Scan(&n)
}

func TestSystemDatabaseBackend(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "system.db")
	db, err := sql.Open("sqlite", path+"?_txlock=immediate&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)")
	require.NoError(t, err)
	t.Cleanup(func() {
		defer db.Close()
		require.NoError(t, db.Ping())
	})
	d := new(dialect)
	pool := &claimPool{Pool: dbos.NewSQLPool(db)}
	b := &backend{pool: pool, dialect: d, url: "sqlite:" + path}
	config := dbos.Config{AppName: "backend", DatabaseSchema: "custom", SystemDatabaseBackend: b, ExecutorID: "one"}
	clientConfig := dbos.ClientConfig{AppName: config.AppName, DatabaseSchema: config.DatabaseSchema, SystemDatabaseBackend: b}
	_, err = dbos.NewClient(ctx, clientConfig)
	require.ErrorContains(t, err, "verifying system database migrations")
	require.Empty(t, b.migrated)
	require.NoError(t, db.Ping())
	b.verified = ""

	var steps, runs atomic.Int32
	workflow := func(c dbos.Context, input int) (int, error) {
		runs.Add(1)
		return dbos.RunAsStep(c, func(context.Context) (int, error) {
			steps.Add(1)
			return input + 1, nil
		})
	}
	worker := func(cfg dbos.Config) dbos.Context {
		c, err := dbos.NewContext(ctx, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, dbos.Shutdown(c, 5*time.Second)) })
		dbos.RegisterWorkflow(c, workflow, dbos.WithWorkflowName("increment"))
		_, err = dbos.RegisterQueue(c, "jobs", dbos.WithGlobalConcurrency(1), dbos.WithQueueBasePollingInterval(50*time.Millisecond))
		require.NoError(t, err)
		require.NoError(t, dbos.Launch(c))
		return c
	}
	first := worker(config)
	require.Equal(t, "custom", b.migrated)
	config.ExecutorID = "two"
	config.SkipMigrations = true
	second := worker(config)
	require.Equal(t, "custom", b.verified)
	b.verified = ""
	client, err := dbos.NewClient(ctx, clientConfig)
	require.NoError(t, err)
	defer dbos.Shutdown(client, 5*time.Second)
	require.Equal(t, "custom", b.verified)

	tx, err := b.pool.BeginTx(ctx, dbos.TxOptions{})
	require.NoError(t, err)
	_, err = dbos.Enqueue[int](client, "jobs", "increment", 3, dbos.WithEnqueueWorkflowID("aborted"), dbos.WithEnqueueTransaction(tx))
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(ctx))
	var n int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM workflow_status WHERE workflow_uuid='aborted'").Scan(&n))
	require.Zero(t, n)

	handle, err := dbos.Enqueue[int](client, "jobs", "increment", 41, dbos.WithEnqueueWorkflowID("job"))
	require.NoError(t, err)
	result, err := handle.GetResult(dbos.WithHandleTimeout(10 * time.Second))
	require.NoError(t, err)
	require.Equal(t, 42, result)
	require.EqualValues(t, 2, pool.commits.Load())
	require.EqualValues(t, 2, d.retried.Load())
	require.EqualValues(t, 1, runs.Load())

	// Simulate a lost executor after its step checkpoint but before its final write.
	_, err = db.Exec("UPDATE workflow_status SET status='PENDING', output=NULL, executor_id='lost', started_at_epoch_ms=NULL WHERE workflow_uuid='job'")
	require.NoError(t, err)
	wrong, err := dbos.RecoverWorkflows[int](first, []string{"other"})
	require.NoError(t, err)
	require.Empty(t, wrong)
	recovered, err := dbos.RecoverWorkflows[int](second, []string{"lost"})
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	result, err = recovered[0].GetResult(dbos.WithHandleTimeout(10 * time.Second))
	require.NoError(t, err)
	require.Equal(t, 42, result)
	require.EqualValues(t, 2, runs.Load())
	require.EqualValues(t, 1, steps.Load())
}

func TestInvalidBackend(t *testing.T) {
	var missing *backend
	_, err := dbos.NewContext(t.Context(), dbos.Config{AppName: "test", SystemDatabaseBackend: missing})
	require.ErrorContains(t, err, "backend cannot be nil")
	b := &backend{pool: dbos.NewSQLPool(nil)}
	for _, cfg := range []dbos.Config{{DatabaseURL: "sqlite::memory:"}, {SQLiteSystemDB: new(sql.DB)}, {Sharding: true}} {
		cfg.AppName = "test"
		cfg.SystemDatabaseBackend = b
		_, err := dbos.NewContext(t.Context(), cfg)
		require.ErrorContains(t, err, "cannot be combined")
	}
	_, err = dbos.NewContext(t.Context(), dbos.Config{AppName: "test", SystemDatabaseBackend: b})
	require.ErrorContains(t, err, "requires a pool")
	_, err = dbos.NewClient(t.Context(), dbos.ClientConfig{ConductorAPIKey: "test", SystemDatabaseBackend: b})
	require.ErrorContains(t, err, "not both")
}
