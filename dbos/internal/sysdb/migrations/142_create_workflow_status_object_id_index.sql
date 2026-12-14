-- Migration 142: Lists workflows by object ID, with or without the object's type.

CREATE INDEX %s IF NOT EXISTS "idx_workflow_status_object_id" ON %s."workflow_status" ("object_id", "created_at") INCLUDE ("application_name") WHERE "object_id" IS NOT NULL;
