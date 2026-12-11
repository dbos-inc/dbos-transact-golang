-- Lists one type of durable object's workflows by date; ordinary workflows add no entries.

CREATE INDEX IF NOT EXISTS "idx_workflow_status_object" ON "workflow_status" ("object_name", "created_at", "application_name") WHERE "object_name" IS NOT NULL;
