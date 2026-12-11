-- Migration 140: Lists one type of durable object's workflows by date;
-- ordinary workflows add no entries.

CREATE INDEX %s IF NOT EXISTS "idx_workflow_status_object" ON %s."workflow_status" ("object_name", "created_at") INCLUDE ("application_name") WHERE "object_name" IS NOT NULL;
