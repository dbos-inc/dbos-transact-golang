-- Durable object a workflow method runs on.

ALTER TABLE workflow_status ADD COLUMN "object_name" TEXT DEFAULT NULL;
ALTER TABLE workflow_status ADD COLUMN "object_id" TEXT DEFAULT NULL;
