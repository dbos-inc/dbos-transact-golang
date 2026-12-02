-- Set with completed_at while workflow archiving is configured; cleared once archived.

ALTER TABLE workflow_status ADD COLUMN "archive_pending" BOOLEAN DEFAULT NULL;
