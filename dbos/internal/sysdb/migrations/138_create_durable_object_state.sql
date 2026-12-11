-- Migration 138: Durable object state; no foreign key, so deleting workflows
-- never touches it.

CREATE TABLE IF NOT EXISTS %s."durable_object_state" (
    "application_name" TEXT NOT NULL,
    "object_name" TEXT NOT NULL,
    "object_id" TEXT NOT NULL,
    "key" TEXT NOT NULL,
    "value" TEXT NOT NULL,
    "serialization" TEXT,
    "updated_at" BIGINT NOT NULL DEFAULT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000.0)::bigint,
    PRIMARY KEY ("application_name", "object_name", "object_id", "key")
);
