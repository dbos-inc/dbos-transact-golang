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

Set the same field on `dbos.ClientConfig` for `dbos.NewClient`. Leave
`DatabaseURL`, `SystemDBPool`, `SQLiteSystemDB`, and `Sharding` unset.
A client using Conductor cannot also specify a backend. Keep the pool open
until every executor and client has shut down. The caller closes it, including
after failed startup.

A custom backend applies only to the DBOS system database. It does not extend
`dbos.NewDataSource` or add support for new application databases in
`dbos.RunAsTransaction`. Existing data sources are unchanged.

## Adapter responsibilities

- **Pool() dbos.Pool** returns a concurrency-safe pool. Use `dbos.NewSQLPool`
  for a compatible `*sql.DB`, or implement `dbos.Pool` and `dbos.Tx` to translate
  both statements and arguments. Preserve repeated and out-of-order binds,
  affected-row counts, and row order. Map missing rows to `dbos.ErrNoRows`.
  Honor cancellation and keep all statements in a transaction on one connection.
- **Dialect() dbos.Dialect** supplies a stable name, quoted schema prefix,
  database clock in epoch milliseconds, locking clauses, isolation levels,
  JSON operations, and driver error classification. Use a distinct name and
  return false from `SupportsListenNotify` to use polling. Classify wrapped
  errors. A transaction conflict that requires a fresh transaction belongs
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

## SQL compatibility and testing

The runtime generates SQL with numbered `$N` parameters. Its queries include
`ON CONFLICT`, writes with `RETURNING`, and array or JSON membership tests.
Make `RewriteQuery` idempotent because some statements are assembled in stages.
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
