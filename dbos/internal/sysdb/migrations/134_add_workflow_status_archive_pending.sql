-- Migration 134: Set with completed_at while workflow archiving is configured;
-- cleared once archived.

ALTER TABLE %s."workflow_status"
    ADD COLUMN IF NOT EXISTS "archive_pending" BOOLEAN DEFAULT NULL;
