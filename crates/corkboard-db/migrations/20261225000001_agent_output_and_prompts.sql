-- Agent transcripts and operator prompts.
--
-- agent_output: what an agent process printed while it ran, one row per
-- thought, message, tool call, and so on. The dispatcher writes it and prunes
-- old rows per agent. Readers cursor on `id`, but identity values can commit
-- out of order, so writers must hold a transaction-level advisory lock while
-- inserting. Use `corkboard_db::append_agent_output`, which takes the lock.
--
-- agent_prompts: text an operator sent to one agent. `id` is also the id of
-- the `agent_prompted` outbox event and therefore `agent_runs.event_id`. The
-- event carries only ids, so prompt text never reaches Kafka. `delivered_at`
-- stops a dispatcher restart from replaying prompts whose run is still
-- `started`.

CREATE TABLE agent_output (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    agent_id   text NOT NULL REFERENCES agents (id) ON DELETE CASCADE,
    kind       text NOT NULL,
    body       text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT agent_output_kind_check CHECK (
        kind IN ('prompt', 'thinking', 'text', 'tool', 'tool_result', 'stderr', 'status')
    )
);

CREATE INDEX agent_output_agent_id_id_idx ON agent_output (agent_id, id);

CREATE TABLE agent_prompts (
    id           uuid PRIMARY KEY,
    agent_id     text NOT NULL REFERENCES agents (id) ON DELETE CASCADE,
    body         text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz,
    CONSTRAINT agent_prompts_body_nonempty CHECK (length(body) > 0)
);
