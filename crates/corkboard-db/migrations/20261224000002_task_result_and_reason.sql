-- Persist complete result and fail reason on the task row.
--
-- PR #12 stored those values only on outbox event payloads. Published outbox
-- rows can be deleted after retention, so later readers recover them from
-- `tasks.result` and `tasks.reason`. Complete and fail still write the same
-- values into the matching outbox payload in the same transaction.
--
-- Both columns stay NULL until a successful complete or fail. A lost claim
-- updates zero rows and must not write either column.

ALTER TABLE tasks
    ADD COLUMN result jsonb,
    ADD COLUMN reason text;

COMMENT ON COLUMN tasks.result IS
    'Completion result from complete_task. NULL until the task is marked done.';

COMMENT ON COLUMN tasks.reason IS
    'Failure reason from fail_task. NULL until the task is marked failed.';
