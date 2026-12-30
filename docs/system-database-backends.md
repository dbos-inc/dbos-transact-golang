# Implementing a system database backend

An adapter in another Go module can implement `dbos.SystemDatabaseBackend`.
Pass an instance to each executor or client that uses the database.
No global driver registration with DBOS or URL scheme is required.

```go
func open(ctx context.Context, backend dbos.SystemDatabaseBackend) (dbos.Context, error) {
    return dbos.NewContext(ctx, dbos.Config{
        AppName:               "orders",
        SystemDatabaseBackend: backend,
    })
}
```

Create a client for the same backend with
`dbos.NewClientWithSystemDatabaseBackend(ctx, dbos.ClientConfig{AppName: "orders"}, backend)`.
Leave the database, Conductor, and sharding settings unset. Using a separate
constructor preserves the existing `NewClient` signature and `ClientConfig`
layout. Keep the pool open until every executor and client has shut down.
The caller closes it, including after failed startup.

## Adapter responsibilities

- **Pool() dbos.Pool** returns a concurrency-safe pool. Use `dbos.NewSQLPool`
  for a compatible `*sql.DB`, or implement `dbos.Pool` and `dbos.Tx` to translate
  both statements and arguments. Preserve repeated and out-of-order binds,
  affected-row counts, and row order. Map missing rows to `dbos.ErrNoRows`.
  Honor cancellation and keep all statements in a transaction on one connection.
- **Dialect() dbos.Dialect** supplies a stable name, quoted schema prefix,
  database clock in epoch milliseconds, locking clauses, isolation levels,
  JSON operations, and driver error classification. Give new engines a stable
  name. When adapting CockroachDB, preserve `dbos.DialectCockroach` so DBOS
  applies its CockroachDB-specific workflow behavior. Return false from
  `SupportsListenNotify` to use polling. Classify wrapped errors. A transaction conflict that requires a fresh transaction belongs
  in `IsRetryableTransaction`. Reserve `IsRetryable` for safe retries and
  exclude cancellation and expired deadlines.
- **Migrate(ctx, schema)** creates or upgrades the schema. Serialize concurrent
  migrations, make retries safe, and persist the version only after success.
  **VerifyMigrations(ctx, schema)** must reject missing or incompatible schemas
  without changing them. Clients and executors with `SkipMigrations` use this
  path. Both hooks and the final ping share the startup deadline. The standalone
  `dbos.Migrate` command accepts built-in database URLs only.

## Transactions and recovery

DBOS reads queue limits, selects candidates and conditionally updates eligible
rows in one transaction. Report only the IDs actually claimed. No work may
escape a failed commit. Choose `QueueDequeueIsolation` for local, shared and
cross-partition budgets. When row locks are unavailable, provide equivalent
serialization, including for readers competing for the last available slot.

Preserve uniqueness of workflow IDs and operation checkpoints, ownership
checks, and atomic writes of results and associated state. Recovery changes
eligible pending workflows back to enqueued and clears the previous owner.
It must respect application, version and executor filters and retain completed
steps for replay. A stale executor must be unable to overwrite a new outcome.

## Application transactions

Choose the system database and the application database independently.
For example, a service can keep its workflows in PostgreSQL and write orders
through a custom data source, or use a custom system database with a built-in
data source. Passing a bare `*sql.DB` to `NewDataSource` selects SQLite.
For other drivers, pass a `*dbos.DataSourceBackend` with a pool and dialect.

In this example, the illustrative `persistence` package exposes the same pool
through `SystemDatabaseBackend.Pool()` and its own `DataSourceBackend()` helper.
The adapter accepts `?` parameters and the application owns the orders table.

```go
type orders struct{ ds *dbos.DataSource }

func (o orders) Save(ctx dbos.Context, id string) (int64, error) {
    return dbos.RunAsTransaction(ctx, o.ds, func(ctx context.Context, tx dbos.Tx) (int64, error) {
        result, err := tx.Exec(ctx, "INSERT INTO orders (id) VALUES (?)", id)
        if err != nil {
            return 0, err
        }
        return result.RowsAffected()
    })
}

func serve(ctx context.Context, dsn string) error {
    db := persistence.NewBackend(dsn)
    defer db.Close()
    worker, err := dbos.NewContext(ctx, dbos.Config{
        AppName:               "orders",
        SystemDatabaseBackend: db,
    })
    if err != nil {
        return err
    }
    defer dbos.Shutdown(worker, 5*time.Second)
    ds, err := dbos.NewDataSource(worker, db.DataSourceBackend())
    if err != nil {
        return err
    }
    dbos.RegisterWorkflow(worker, orders{ds}.Save)
    if err := dbos.Launch(worker); err != nil {
        return err
    }
    <-ctx.Done()
    return nil
}
```

Register the data source before launch. DBOS leaves both pools open.
A shared pool lets DBOS commit the order and its `operation_outputs` checkpoint
in one transaction. DBOS compares the underlying `*pgxpool.Pool` or `*sql.DB`
handle for built-in wrappers. For other pools, pass the same pointer.
The system dialect governs this transaction, including savepoints. Neither
data source migration hook runs in this case.

### Separate pools

To keep orders in a separate database, leave the worker configuration unchanged
and open the application pool before creating the worker. Replace the original
`NewDataSource` call with the one below.

```go
app := persistence.NewBackend(appDSN)
defer app.Close()

// After creating the worker and deferring its shutdown:
ds, err := dbos.NewDataSource(worker, app.DataSourceBackend())
```

Two pools use two transactions even if they connect to the same database.
The first commits application writes and a `transaction_completion` row.
The second checkpoints the result in the system database. Recovery reads
the committed result if the second transaction failed. There is no distributed
commit. Rewinding a workflow removes the affected checkpoints and can repeat
business operations. It does not undo previous writes.

For separate pools, supply a `Migrate` function that creates or upgrades
`transaction_completion` in the requested schema. Use a primary key on
`(workflow_id, step_id)`, nullable text columns `output`, `error`, and
`serialization`, and a default creation time in epoch milliseconds for
`created_at`. For out-of-band migrations, run `dbos.MigrateDataSource(ctx, admin)`
with a privileged descriptor, then pass `dbos.WithDataSourceSkipMigrations()`
to `NewDataSource`. Supply `VerifyMigrations` to check compatibility without DDL.
Manage grants in the adapter. Custom migrations do not support
`WithMigrateApplicationRole` or sharding.

Return errors to roll back. Never commit or roll back the callback transaction
manually. DBOS can invoke the callback again, so keep external effects outside
it. Only classify a commit error as a retryable transaction conflict when the
driver guarantees the transaction aborted. Classify a transient connection
failure in `IsRetryable`. After an ambiguous commit, DBOS synchronizes on the
checkpoint's unique key before replaying the result or retrying the callback.
A successful insert at that key in a new transaction proves the earlier
transaction aborted. Use immediate uniqueness enforcement: an insert must wait
for an in-flight write of the same checkpoint key before returning. A connection
for a failed commit must either remain usable for rollback or be discarded by
the adapter. If the live execution cannot resolve
the outcome, the workflow remains eligible for recovery.
Transactional enqueue and send require a transaction that can execute the
system database SQL against the system tables.

The [data source test](../integration/datasource_test.go) uses only public APIs.
Run `go test -race integration/datasource_test.go` from the repository root.

## SQL compatibility and testing

The runtime generates SQL with numbered `$N` parameters. Its queries include
`ON CONFLICT`, writes with `RETURNING`, and array or JSON membership tests.
Implement `RewriteQuery` for canonical SQL, including final pagination clauses.
SQLite-compatible adapters that embed `dbos.SQLiteDialect` inherit its literal
prefix matching and pagination even when they provide a different name.
Drivers with anonymous placeholders can reorder arguments in the pool and
transaction methods. Engines without writable statements returning rows
need equivalent atomic operations in the adapter. SQL text and schema details
can change across SDK versions. Test the adapter against each version you deploy.

The [external-package test](../dbos/driver/sqlite/backend_test.go) uses the
public API and a file-backed SQLite database. It exercises schema verification,
transaction rollback, competing workers, a failed queue claim, and recovery
from a durable step. Run `go test -race ./dbos/driver/sqlite` to try it.
Also test concurrent migrations, process termination and recovery, conflicting
claims, and queue limits on the target engine before deploying an adapter.
This extension does not provide a MySQL or OceanBase driver.
