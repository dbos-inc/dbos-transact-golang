-- Workflows SUSPENDED awaiting this one's result, as a JSON array; woken when it completes.

ALTER TABLE workflow_status ADD COLUMN "result_waiter_ids" TEXT DEFAULT NULL;
