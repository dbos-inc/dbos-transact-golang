-- Migration 133: Statement time, as inputs follow their status row: never
-- stamped before its created_at.

ALTER TABLE %s."workflow_input"
    ALTER COLUMN "retention_timestamp" SET DEFAULT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000.0)::bigint;
