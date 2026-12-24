-- Record tokens spent against a task budget.
--
-- `tasks.token_budget` is set at create time and may be NULL (no budget).
-- Nothing previously recorded usage. `tokens_spent` starts at 0 and only
-- increases. The claim holder reports usage through `record_usage`.
--
-- When `token_budget` is not NULL and `tokens_spent` exceeds that budget,
-- `record_usage` marks the task `failed` with reason `token budget exceeded`
-- in the same transaction as the usage update.

ALTER TABLE tasks
    ADD COLUMN tokens_spent int NOT NULL DEFAULT 0;

ALTER TABLE tasks
    ADD CONSTRAINT tasks_tokens_spent_nonneg CHECK (tokens_spent >= 0);

COMMENT ON COLUMN tasks.tokens_spent IS
    'Tokens recorded against this task. Starts at 0. Compared with token_budget when a budget is set.';
