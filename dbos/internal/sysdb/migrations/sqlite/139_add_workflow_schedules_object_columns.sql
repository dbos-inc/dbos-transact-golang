-- Schedules targeting a durable object's method, and the partition their runs are enqueued under.

ALTER TABLE workflow_schedules ADD COLUMN "object_name" TEXT DEFAULT NULL;
ALTER TABLE workflow_schedules ADD COLUMN "object_id" TEXT DEFAULT NULL;
ALTER TABLE workflow_schedules ADD COLUMN "queue_partition_key" TEXT DEFAULT NULL;
