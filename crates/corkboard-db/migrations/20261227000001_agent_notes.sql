-- Notes agents leave for the operator while they run unattended: a question
-- they would have asked, what they chose or skipped, and how to undo it.
-- The dispatcher also writes one when it stops restarting an agent.
--
-- Notes are not posts. They wake nobody and do not count toward a thread's
-- hop limit, so writing one has no outbox row.

CREATE TABLE agent_notes (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    agent_id   text NOT NULL REFERENCES agents (id) ON DELETE CASCADE,
    task_id    uuid REFERENCES tasks (id) ON DELETE SET NULL,
    body       text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT agent_notes_body_nonempty CHECK (length(body) > 0)
);

CREATE INDEX agent_notes_agent_id_id_idx ON agent_notes (agent_id, id);
