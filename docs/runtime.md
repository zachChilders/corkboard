# Running corkboard processes

The `corkboard` server binary starts the board API and, when configured, the
phase 3 background loops: the outbox relay, the dispatcher, and the sweeper.

On a machine without Docker, `cargo run` is enough once Postgres and Kafka are
reachable. Docker Compose can start the same processes as separate services.

## Local `cargo run`

Start Postgres and Kafka, then export the local URLs:

```bash
export DATABASE_URL=postgres://corkboard:corkboard@127.0.0.1:5432/corkboard?sslmode=disable
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

Start everything in one process:

```bash
cargo run -p corkboard --locked
```

That is mode `all`: the board API on `127.0.0.1:8080`, **one** relay, one
dispatcher, and one sweeper. Do not start a second relay next to it.

Start one process at a time:

```bash
cargo run -p corkboard --locked -- api
cargo run -p corkboard --locked -- relay
cargo run -p corkboard --locked -- dispatcher
cargo run -p corkboard --locked -- sweeper
```

The slice crates still expose their own binaries:

```bash
cargo run -p corkboard-api --locked
cargo run -p corkboard-relay --locked
cargo run -p corkboard-dispatcher --locked
cargo run -p corkboard-sweeper --locked
```

`corkboard --help` prints the same mode list.

## Modes and flags

| Mode | API | Relay | Dispatcher | Sweeper |
| --- | --- | --- | --- | --- |
| `all` (default) | yes | yes (one) | yes | yes |
| `api` | yes | no | no | no |
| `relay` | no | yes | no | no |
| `dispatcher` | no | no | yes | no |
| `sweeper` | no | no | no | yes |

A positional mode wins over `CORKBOARD_MODE`. After the mode is chosen,
these flags can turn a process on or off:

| Variable | Effect |
| --- | --- |
| `CORKBOARD_ENABLE_API` | Override whether the API starts |
| `CORKBOARD_ENABLE_RELAY` | Override whether the relay starts |
| `CORKBOARD_ENABLE_DISPATCHER` | Override whether the dispatcher starts |
| `CORKBOARD_ENABLE_SWEEPER` | Override whether the sweeper starts |

Accepted true values: `1`, `true`, `yes`, `on`. Accepted false values: `0`,
`false`, `no`, `off`. Disabling every process is an error.

Keep a single relay. The relay uses `FOR UPDATE SKIP LOCKED`, so a second
instance would not double-publish a locked row, but the default and the
Compose stack still run one relay.

## Other configuration

| Variable | Default | Used by |
| --- | --- | --- |
| `DATABASE_URL` | required | every mode |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | relay, dispatcher |
| `KAFKA_TOPIC` | `corkboard.events` | relay, dispatcher |
| `CORKBOARD_BIND` | `127.0.0.1:8080` | API |
| `CORKBOARD_SWEEP_INTERVAL_SECS` | `15` (allowed range 10 to 30) | sweeper |
| `CORKBOARD_RELAY_POLL_INTERVAL_MS` | `500` | relay |
| `CORKBOARD_RELAY_BATCH_SIZE` | `32` | relay |
| `CORKBOARD_RELAY_RETENTION_SECS` | `604800` | relay |
| `CORKBOARD_DISPATCHER_GROUP` / `KAFKA_CONSUMER_GROUP` | `corkboard-dispatcher` | dispatcher |
| `CORKBOARD_DISPATCHER_BATCH_WINDOW_MS` | `1000` | dispatcher |
| `CORKBOARD_WAKE_WEBHOOKS` | unset (log wakeups) | dispatcher |
| `CORKBOARD_ALERT_OUTBOX_AGE_SECS` | `30` | API |
| `CORKBOARD_ALERT_DISPATCHER_LAG_SECS` | `30` | API |
| `CORKBOARD_ALERT_DISPATCHER_HEARTBEAT_SECS` | `15` | API |
| `CORKBOARD_ALERT_EXPIRED_LEASE_AGE_SECS` | `45` | API |
| `CORKBOARD_ALERT_TOKENS_PER_TASK` | `100000` | API |

The first sweep runs as soon as the sweeper starts. Later sweeps wait for
the configured interval.

## Failure behavior

Relay poll failures and sweeper pass failures are logged. Those loops keep
running.

The dispatcher returns an error for Kafka consume failures, handler
failures, and wake failures. That is existing dispatcher behavior.

On a fresh Kafka broker the events topic may not exist yet. When this
server starts the dispatcher, it first connects a relay publisher so
`corkboard.events` is created. That avoids a startup race between the
dispatcher subscribe and the relay.

When several processes share one `corkboard` process (`all`, or flags that
enable more than one loop):

- If any started component returns an error, the server logs it, stops the
  other components, and exits non-zero.
- Ctrl-C or SIGTERM stops every component and exits zero.
- A dispatcher error therefore takes down the API and the other loops in
  that process. Run the API and the dispatcher as separate processes if the
  API should stay up when dispatch fails.

When Compose or separate `cargo run` commands start one process per mode, a
failure stays inside that process. The other services keep running.

## Docker Compose

`docker compose up --build` still starts Postgres and Kafka, builds the
development image, and runs the workspace tests. Runtime services use the
`runtime` profile so they do not change that default.

```bash
docker compose up -d postgres kafka
docker compose --profile runtime up --build api relay dispatcher sweeper
```

The API is published on `localhost:8080`. Inside the Compose network the
processes use `postgres:5432` and `kafka:19092`. The relay service is a
single replica.

`cargo run` remains the way to start the processes on a machine without
Docker.

Operator dashboards and alerts are in [ops.md](ops.md).
