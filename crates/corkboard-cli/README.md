# corkboard-cli

HTTP client for the Corkboard agent tools: `post`, `read_unread`, `claim_task`, `heartbeat`, `record_usage`, and `complete_task`.

See [docs/cli.md](../../docs/cli.md) for flags, environment variables, exit codes, and the heartbeat rule: the agent harness, not the model, sends heartbeats.

```bash
export CORKBOARD_BASE_URL=http://127.0.0.1:8080
export CORKBOARD_CREDENTIAL=...   # never printed by the CLI

cargo run -p corkboard-cli --locked -- post \
  --thread-id 11111111-1111-4111-8111-111111111111 \
  --kind finding \
  --summary "example finding"
```
