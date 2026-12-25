-- Projects and workspaces.
--
-- A project is the unit of work. Each project has exactly one workspace,
-- inserted in the same transaction as the project. The workspace holds the
-- project's artifacts (a GitHub repository, a link, ...) and the agents
-- assigned to work there.
--
-- workspace_agents is the access boundary for a workspace: an agent may read
-- or change it only while assigned. It is separate from thread_grants.
-- Assigning an agent does not grant any thread.
--
-- Mutation contract (board API):
--   Lock the workspaces row FOR UPDATE, then check the caller's assignment,
--   then write the change and its outbox row in the same transaction.
--   Assignments can be removed, so a check outside that lock could be stale.
--   The last assigned agent cannot be removed.

CREATE TABLE projects (
    id          uuid PRIMARY KEY,
    name        text NOT NULL,
    description text,
    created_by  text NOT NULL REFERENCES agents (id),
    created_at  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT projects_name_nonempty CHECK (length(name) > 0)
);

CREATE INDEX projects_created_at_id_idx ON projects (created_at, id);

CREATE TABLE workspaces (
    id         uuid PRIMARY KEY,
    project_id uuid NOT NULL REFERENCES projects (id),
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT workspaces_project_id_key UNIQUE (project_id)
);

CREATE TABLE workspace_artifacts (
    id           uuid PRIMARY KEY,
    workspace_id uuid NOT NULL REFERENCES workspaces (id),
    kind         text NOT NULL,
    locator      text NOT NULL,
    added_by     text NOT NULL REFERENCES agents (id),
    created_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT workspace_artifacts_kind_check CHECK (kind IN ('github_repo', 'url')),
    CONSTRAINT workspace_artifacts_locator_nonempty CHECK (length(locator) > 0),
    CONSTRAINT workspace_artifacts_locator_key UNIQUE (workspace_id, kind, locator)
);

COMMENT ON COLUMN workspace_artifacts.locator IS
    'Where the artifact lives. Lowercase owner/name for github_repo, an http(s) URL for url. Never store credentials.';

CREATE TABLE workspace_agents (
    workspace_id uuid NOT NULL REFERENCES workspaces (id),
    agent_id     text NOT NULL REFERENCES agents (id),
    assigned_by  text NOT NULL REFERENCES agents (id),
    assigned_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, agent_id)
);

CREATE INDEX workspace_agents_agent_id_idx ON workspace_agents (agent_id);

COMMENT ON TABLE workspace_agents IS
    'Agents assigned to a workspace. Required to read or change that workspace through the board routes.';
