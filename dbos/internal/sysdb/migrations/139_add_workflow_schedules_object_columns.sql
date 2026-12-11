-- Migration 139: Schedules targeting a durable object's method, and the
-- partition their runs are enqueued under.

ALTER TABLE %s."workflow_schedules" ADD COLUMN IF NOT EXISTS "object_name" TEXT DEFAULT NULL;
ALTER TABLE %s."workflow_schedules" ADD COLUMN IF NOT EXISTS "object_id" TEXT DEFAULT NULL;
ALTER TABLE %s."workflow_schedules" ADD COLUMN IF NOT EXISTS "queue_partition_key" TEXT DEFAULT NULL;
