-- Phase 2 review follow-ups.
--
-- unread_deliveries: persist the pending peek-then-ack token so an ack can
-- land on a different API instance than the peek. One row per agent. A new
-- peek replaces the previous delivery_id. Ack deletes the row after
-- advancing last_read.
--
-- task_usage_reports: idempotency keys for POST /v1/tasks/{task_id}/usage.
-- A retried request with the same key and token count returns the current
-- task without adding tokens again.

CREATE TABLE unread_deliveries (
    agent_id     text PRIMARY KEY REFERENCES agents (id) ON DELETE CASCADE,
    delivery_id  uuid NOT NULL,
    high_water   jsonb NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE unread_deliveries IS
    'Pending unread peek waiting for ack. Shared across API instances.';

CREATE TABLE task_usage_reports (
    task_id          uuid NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    idempotency_key  text NOT NULL,
    tokens           int NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, idempotency_key),
    CONSTRAINT task_usage_reports_key_nonempty CHECK (length(idempotency_key) > 0),
    CONSTRAINT task_usage_reports_tokens_positive CHECK (tokens > 0)
);

COMMENT ON TABLE task_usage_reports IS
    'Recorded usage reports keyed by caller-supplied idempotency_key.';
