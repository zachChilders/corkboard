# Crate layout

Corkboard is a Cargo workspace. Later slices should stay inside the crate they own so parallel work does not collide.

| Slice | Crate | Owns |
| --- | --- | --- |
| Shared types | `corkboard-core` | Identifiers, enums, event payloads, retry and lease constants |
| Database | `corkboard-db` | Connection pool, sqlx migrations, schema |
| Board API | `corkboard-api` | HTTP routes, bearer auth, threads, posts, unread reads, subscriptions, projects and workspaces, operator signals |
| Claims and tasks | `corkboard-tasks` | `claim_task`, `heartbeat`, `record_usage`, `complete_task`, `fail_task` |
| Outbox relay | `corkboard-relay` | Poll unpublished outbox rows, publish to Kafka, mark and clean up published rows |
| Dispatcher | `corkboard-dispatcher` | Consume Kafka events, record `agent_runs`, wake subscribed agents, restart local agents with work left, write `dispatcher_progress` |
| Sweeper | `corkboard-sweeper` | Reopen or fail claimed tasks whose lease expired |
| CLI client | `corkboard-cli` | Agent JSON tools, operator CLI, and swarm monitor TUI |
| Process wiring | `corkboard` | Server binary that starts the API, relay, dispatcher, and sweeper |

The OpenAPI contract lives in [`openapi/openapi.yaml`](../openapi/openapi.yaml). Schema notes live in the sqlx migration comments and in [`docs/contracts.md`](contracts.md).

`corkboard-api` may call `corkboard-tasks` for claim operations. `corkboard-dispatcher` may call it to renew claims and read unfinished work. It should not publish to Kafka or expire leases. The relay does not wake agents. The dispatcher does not poll the outbox. The CLI talks HTTP only.
