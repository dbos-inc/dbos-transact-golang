-- Empty unless archiving is configured; each application's archiver scans its own rows in completion order.

CREATE INDEX IF NOT EXISTS "idx_workflow_status_archive_pending" ON "workflow_status" ("application_name", "completed_at", "workflow_uuid") WHERE "archive_pending" IS TRUE;
