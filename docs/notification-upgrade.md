# Upgrading Go notification writers

**Stop all legacy writers before enabling the first new writer.** This includes
clients, workers, scheduled jobs and relays writing to the same system tables.
A rolling upgrade or downgrade can deliver a message twice. An old binary
cannot see a new key and can still silently drop a colliding send.

## Cutover

1. Stop admission, drain transactions, stop writers and take a backup. Disable
   old credentials and terminate remaining sessions, or isolate the SQLite file
   from old processes. Include every shard and schema. Keep old jobs and
   autoscaling from restarting.
2. Before the first upgrade, check the reserved ID namespace. Substitute your
   schema for `dbos` and omit the prefix on SQLite.

   ```sql
   SELECT destination_uuid, message_uuid FROM dbos.notifications
   WHERE message_uuid LIKE 'dbos-v2:%' AND message_uuid NOT LIKE '%::%';
   ```

   Expect zero rows. Otherwise stop and identify the writer or partial
   deployment. Reconcile against sender records before proceeding. SQL
   `send_message` accepts opaque IDs. Reserve `dbos-v2:` for this SDK and
   audit external IDs of the form `key::destination` with that exact
   destination. Such IDs are indistinguishable from legacy Go sends.
3. Fence off old keyed inserts and verify the fence before resuming traffic.
   The examples below reject **all** new IDs containing `::`, including
   explicit SQL client IDs. If other clients need those IDs, enforce the
   cutover by credentials or file access instead and verify that an old
   client can no longer write. Custom backends must enforce equivalent
   exclusion. The SDK does not install these operational triggers automatically.
4. Start only upgraded writers. Retry a known pending key and a known
   consumed key. Verify unchanged counts and consumption state, then send
   a fresh keyed message twice and verify a single notification. Keep the
   fence until old writers cannot return. After the first new keyed write,
   do not roll back binaries alone. Stop writes and reconcile any changes
   since the backup before restoring a consistent database and writer set.

## Example insert fences

PostgreSQL and CockroachDB with PL/pgSQL trigger support, in the system database:

```sql
CREATE FUNCTION dbos.reject_legacy_send() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.message_uuid LIKE '%::%' THEN
        RAISE EXCEPTION 'legacy notification ID';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER reject_legacy_send BEFORE INSERT ON dbos.notifications
    FOR EACH ROW EXECUTE FUNCTION dbos.reject_legacy_send();
```

SQLite:

```sql
CREATE TRIGGER reject_legacy_send BEFORE INSERT ON notifications
WHEN NEW.message_uuid LIKE '%::%'
BEGIN
    SELECT RAISE(ABORT, 'legacy notification ID');
END;
```

Use a valid destination and run the probe inside a transaction. Require
the specific error `legacy notification ID` even with conflict suppression.
Roll back the probe on both success and failure. If it succeeds, stop the upgrade.

```sql
BEGIN;
INSERT INTO dbos.notifications (destination_uuid, message_uuid, message, topic)
VALUES ('probe', 'old::probe', 'test', 'test')
ON CONFLICT (message_uuid) DO NOTHING;
ROLLBACK;
```

## Existing data and retries

No schema version change or backfill is required. The Go SDK recognizes old
IDs in place. Each keyed batch looks up both forms in the send transaction,
after fork expansion and within the destination shard. The exact stored
destination identifies the owner of an old ID. For example, `a::b::c` stored
for `b::c` suppresses a retry of key `a` there. Key `a::b` for `c` remains
eligible. Verify missing deliveries against sender records. Previously
suppressed messages cannot be reconstructed from the notification table.

New keyed IDs are `dbos-v2:` followed by lowercase SHA-256 hex over the
8-byte big-endian byte length of the key, the key bytes and the destination
bytes. The unique constraint serializes concurrent inserts. Empty keys still
generate fresh UUIDs. A new ID owned by a different destination, or both
formats present for the same pair, fails the send before inserting a batch.
Roll back caller-owned transactions on error and reconcile those rows.

Consumed notifications still suppress retries. Deletion by rewind, workflow
deletion or retention releases the identity with the row. Custom adapters
need exact string matching, the existing unique constraint and transactional
reads of the same notification table, including in caller-supplied transactions.
