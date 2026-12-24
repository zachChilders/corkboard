# Contributing

Corkboard is built by agents working in parallel. Keep changes small, isolated, and reviewable.

## Workflow

1. Create a branch from the latest `main` for one change. Do not commit to `main`.
2. Make the change, including tests when behavior changes.
3. Run the same checks CI runs (see below).
4. Open a pull request against `main`.
5. Merge only after every required CI check has passed.

Stay inside the crate your slice owns. See [docs/layout.md](docs/layout.md).

## Local checks

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --locked
docker compose build
```

Database constraint tests need Postgres:

```bash
docker compose up -d postgres kafka
export DATABASE_URL=postgres://corkboard:corkboard@127.0.0.1:5432/corkboard?sslmode=disable
cargo test --workspace --locked
```

Or bring the stack up with one command:

```bash
docker compose up --build
```

That starts Postgres and Kafka, builds the Rust image, and runs the workspace tests. To run the API, relay, dispatcher, and sweeper instead, see [docs/runtime.md](docs/runtime.md).

## CI

Pull requests targeting `main`, and pushes to `main`, run:

- `cargo fmt`
- `cargo clippy`
- `cargo test`
- `docker compose build`

A pull request is not ready to merge until those checks pass. Branch protection on `main` should require those four check names.

## Layout

This repository is a Cargo workspace. Add new crates under `crates/` and list them in the root `Cargo.toml` `members` array. Schema changes go in `crates/corkboard-db/migrations`. The board HTTP contract lives in `openapi/openapi.yaml`.
