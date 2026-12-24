# syntax=docker/dockerfile:1

FROM rust:1.100.1-bookworm

RUN rustup component add rustfmt clippy

WORKDIR /workspace

COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates
COPY openapi ./openapi

# Warm the dependency cache and prove the workspace builds.
RUN cargo build --workspace --locked

CMD ["cargo", "test", "--workspace", "--locked"]
