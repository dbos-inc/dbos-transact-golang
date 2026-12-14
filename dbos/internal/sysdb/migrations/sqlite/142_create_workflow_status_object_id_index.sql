-- Lists workflows by object ID, with or without the object's type.

CREATE INDEX IF NOT EXISTS "idx_workflow_status_object_id" ON "workflow_status" ("object_id", "created_at", "application_name") WHERE "object_id" IS NOT NULL;
