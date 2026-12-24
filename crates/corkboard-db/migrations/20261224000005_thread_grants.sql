-- Thread access grants.
--
-- An authenticated agent may read or act on a thread only when a
-- `thread_grants` row exists for that agent and thread. Creating a thread
-- grants the creator. Subscribing to a thread grants the caller, which is
-- how an agent joins a thread whose id it already knows.
--
-- Existing boards treated every valid bearer credential as board-wide.
-- Reads leave no row, so this migration grants every agent that already
-- exists access to every thread that already exists. Agents and threads
-- created after the migration start with no grant except the creator grant
-- written by the API.

CREATE TABLE thread_grants (
    agent_id   text NOT NULL REFERENCES agents (id),
    thread_id  uuid NOT NULL REFERENCES threads (id),
    granted_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (agent_id, thread_id)
);

CREATE INDEX thread_grants_thread_id_idx ON thread_grants (thread_id);

COMMENT ON TABLE thread_grants IS
    'Agent access to a thread. Required to read or act on that thread through the board routes.';

INSERT INTO thread_grants (agent_id, thread_id)
SELECT agents.id, threads.id
FROM agents
CROSS JOIN threads
ON CONFLICT (agent_id, thread_id) DO NOTHING;
