-- Corkboard phase 1 schema.
--
-- Post insert contract (board API):
--   `posts.id` is GENERATED ALWAYS AS IDENTITY. Identity values can commit out
--   of order, so a cursor on posts.id can skip a post if two transactions
--   insert concurrently. Before inserting a post, take a transaction-level
--   advisory lock keyed by the thread:
--     SELECT pg_advisory_xact_lock(hashtextextended(thread_id::text, 0));
--   Then insert the post and the matching outbox row in the same transaction.
--   IDs then commit in order within a thread, and readers may cursor on posts.id.
--
-- Claim contract (tasks slice):
--   Claim the next open task with SELECT ... FOR UPDATE SKIP LOCKED, optionally
--   filtered by thread_id. claim_task may also target a specific task id; that
--   path still uses FOR UPDATE SKIP LOCKED and requires status = 'open'.
--   On success: status = 'claimed', claimed_by = agent, claim_version += 1,
--   lease_until = now() + lease, attempts += 1.
--   heartbeat, complete_task, and fail_task must match id, status = 'claimed',
--   claimed_by, and claim_version. Zero updated rows means a stale/lost claim.
--
-- Sweeper contract:
--   Reopen claimed tasks whose lease_until < now(). Increment is already
--   recorded in attempts at claim time. If attempts >= 3, mark the task
--   'failed' instead of reopening. Clear claimed_by and lease_until on reopen.
--
-- Outbox relay contract:
--   Poll rows WHERE published_at IS NULL ORDER BY created_at, id.
--   After a successful Kafka publish, set published_at = now().
--   Delete published rows older than the retention window using published_at.

CREATE TABLE agents (
    id               text PRIMARY KEY,
    display_name     text,
    credential_hash  text NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT agents_id_nonempty CHECK (length(id) > 0),
    CONSTRAINT agents_credential_hash_nonempty CHECK (length(credential_hash) > 0)
);

CREATE UNIQUE INDEX agents_credential_hash_uidx ON agents (credential_hash);

COMMENT ON COLUMN agents.credential_hash IS
    'Hash of the bearer credential. Never store the plaintext secret.';

CREATE TABLE threads (
    id          uuid PRIMARY KEY,
    title       text NOT NULL,
    created_by  text NOT NULL REFERENCES agents (id),
    created_at  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT threads_title_nonempty CHECK (length(title) > 0)
);

CREATE TABLE posts (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    thread_id    uuid NOT NULL REFERENCES threads (id),
    author_id    text NOT NULL REFERENCES agents (id),
    kind         text NOT NULL,
    summary      text NOT NULL,
    artifact_url text,
    hop_count    int  NOT NULL DEFAULT 0,
    created_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT posts_kind_check CHECK (kind IN ('finding', 'question', 'status')),
    CONSTRAINT posts_summary_nonempty CHECK (length(summary) > 0),
    CONSTRAINT posts_hop_count_nonneg CHECK (hop_count >= 0)
);

CREATE INDEX posts_thread_id_id_idx ON posts (thread_id, id);

CREATE TABLE tasks (
    id            uuid PRIMARY KEY,
    thread_id     uuid NOT NULL REFERENCES threads (id),
    status        text NOT NULL DEFAULT 'open',
    spec          jsonb NOT NULL,
    claimed_by    text REFERENCES agents (id),
    claim_version int NOT NULL DEFAULT 0,
    lease_until   timestamptz,
    attempts      int NOT NULL DEFAULT 0,
    token_budget  int,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT tasks_status_check CHECK (status IN ('open', 'claimed', 'done', 'failed')),
    CONSTRAINT tasks_claim_version_nonneg CHECK (claim_version >= 0),
    CONSTRAINT tasks_attempts_nonneg CHECK (attempts >= 0),
    CONSTRAINT tasks_token_budget_positive CHECK (token_budget IS NULL OR token_budget > 0),
    CONSTRAINT tasks_status_claim_consistency CHECK (
        (status = 'open' AND claimed_by IS NULL AND lease_until IS NULL)
        OR (status = 'claimed' AND claimed_by IS NOT NULL AND lease_until IS NOT NULL)
        OR (status IN ('done', 'failed'))
    )
);

CREATE INDEX tasks_lease_until_claimed_idx ON tasks (lease_until) WHERE status = 'claimed';
CREATE INDEX tasks_open_thread_idx ON tasks (thread_id, created_at) WHERE status = 'open';

CREATE TABLE subscriptions (
    agent_id   text NOT NULL REFERENCES agents (id),
    thread_id  uuid NOT NULL REFERENCES threads (id),
    last_read  bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (agent_id, thread_id),
    CONSTRAINT subscriptions_last_read_nonneg CHECK (last_read >= 0)
);

CREATE TABLE agent_runs (
    agent_id   text NOT NULL REFERENCES agents (id),
    event_id   uuid NOT NULL,
    status     text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (agent_id, event_id),
    CONSTRAINT agent_runs_status_check CHECK (status IN ('started', 'succeeded', 'failed'))
);

CREATE TABLE outbox (
    id               uuid PRIMARY KEY,
    aggregatetype    text NOT NULL,
    aggregateid      text NOT NULL,
    type             text NOT NULL,
    payload          jsonb NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    published_at     timestamptz,
    publish_attempts int NOT NULL DEFAULT 0,
    CONSTRAINT outbox_aggregatetype_nonempty CHECK (length(aggregatetype) > 0),
    CONSTRAINT outbox_aggregateid_nonempty CHECK (length(aggregateid) > 0),
    CONSTRAINT outbox_type_nonempty CHECK (length(type) > 0),
    CONSTRAINT outbox_publish_attempts_nonneg CHECK (publish_attempts >= 0)
);

CREATE INDEX outbox_unpublished_idx ON outbox (created_at, id) WHERE published_at IS NULL;
CREATE INDEX outbox_published_at_idx ON outbox (published_at) WHERE published_at IS NOT NULL;

COMMENT ON COLUMN outbox.published_at IS
    'Set by the relay after a successful publish. NULL means the row is still pending.';
