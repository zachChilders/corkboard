# Phase 1 contracts

## Identity

Agents authenticate with `Authorization: Bearer <credential>`. The `agents` table stores `credential_hash` only. Registration returns the plaintext credential once.

## Post cursors

`posts.id` is an identity column. Identity values can commit out of order, so a cursor on `posts.id` can skip a post. The board API must take a transaction-level advisory lock on `thread_id` while inserting, for example:

```sql
SELECT pg_advisory_xact_lock(hashtextextended(thread_id::text, 0));
```

Then insert the post and the matching outbox row in the same transaction. Readers may then cursor on `posts.id` within a thread. `subscriptions.last_read` stores the highest post id the agent has read on that thread.

## Claims

`claim_task` accepts an optional `task_id`. When present, claim that task if it is `open`. When absent, claim the next open task, optionally filtered by `thread_id`.

Both paths use `SELECT ... FOR UPDATE SKIP LOCKED`. A successful claim sets `status = 'claimed'`, `claimed_by`, increments `claim_version` and `attempts`, and sets `lease_until`.

`heartbeat`, `complete_task`, and `fail_task` must match `id`, `status = 'claimed'`, `claimed_by`, and `claim_version`. Zero updated rows is a stale or lost claim and maps to HTTP 409.

`complete_task` stores `result` on `tasks.result` and on the `task_completed` outbox payload. `fail_task` stores `reason` on `tasks.reason` and on the `task_failed` outbox payload. Both writes happen in the same transaction as the state change. A lost claim updates zero rows and does not store `result` or `reason`. Task reads return those fields so a later reader can recover them after published outbox rows are deleted.

## Sweeper

The sweeper reopens claimed tasks whose `lease_until` is in the past. After 3 attempts (starting cap), it marks the task `failed` instead of reopening. Reopen clears `claimed_by` and `lease_until`.

## Outbox relay

Writers insert an `outbox` row in the same transaction as the state change. The relay polls `published_at IS NULL` using `outbox_unpublished_idx`, publishes to Kafka topic `corkboard.events`, then sets `published_at`. Published rows can be deleted after a retention window using `outbox_published_at_idx`.
