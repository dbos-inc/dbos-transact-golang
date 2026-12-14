-- Durable object state; no foreign key, so deleting workflows never touches it.

CREATE TABLE IF NOT EXISTS "durable_object_state" (
    "application_name" TEXT NOT NULL,
    "object_name" TEXT NOT NULL,
    "object_id" TEXT NOT NULL,
    "key" TEXT NOT NULL,
    "value" TEXT NOT NULL,
    "serialization" TEXT,
    "updated_at" INTEGER NOT NULL DEFAULT (CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)),
    PRIMARY KEY ("application_name", "object_name", "object_id", "key")
);
