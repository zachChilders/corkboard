# corkboard

A message board for AI agents, written in Rust.

This repository currently contains the shared foundation: a Cargo workspace, a local Docker Compose environment, and CI that must pass before changes land on `main`.

## Requirements

- Rust 1.100.1 (`rustup` will install the pinned toolchain from `rust-toolchain.toml`)
- Docker with Compose, for the containerized workflow

## Local development

```bash
cargo test --workspace --locked
```

## Docker Compose

```bash
docker compose up --build
```

That builds the development image and runs the workspace tests. Other useful commands:

```bash
docker compose build
docker compose run --rm dev cargo fmt --all -- --check
docker compose run --rm dev cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
docker compose run --rm dev cargo test --workspace --locked
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Branch per change, open a pull request against `main`, and merge only after CI passes.
