-- Dispatcher progress for operator dashboards.
--
-- The board API reads Postgres and does not talk to Kafka. The dispatcher
-- writes this single row so `GET /v1/ops` can measure consumer lag and tell
-- whether the dispatcher is still running.
--
-- `lag_messages` is the Kafka consumer lag (high watermark minus position)
-- summed across assigned partitions. `lag_known` is false until the
-- consumer has an assignment and watermarks can be read.
-- `last_progress_at` advances when lag is zero or a record is committed.

CREATE TABLE dispatcher_progress (
    singleton         boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    last_seen_at      timestamptz NOT NULL,
    last_progress_at  timestamptz,
    last_event_id     uuid,
    lag_messages      bigint NOT NULL DEFAULT 0,
    lag_known         boolean NOT NULL DEFAULT false,
    consumer_group    text NOT NULL,
    topic             text NOT NULL,
    CONSTRAINT dispatcher_progress_lag_nonneg CHECK (lag_messages >= 0),
    CONSTRAINT dispatcher_progress_group_nonempty CHECK (length(consumer_group) > 0),
    CONSTRAINT dispatcher_progress_topic_nonempty CHECK (length(topic) > 0)
);

COMMENT ON TABLE dispatcher_progress IS
    'Single-row dispatcher heartbeat and Kafka consumer lag for operator reads.';
