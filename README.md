# Astra Core

A fully independent, provider-agnostic AI agent platform.

Astra Core owns its runtime, orchestration, agent execution, memory, tools, gateway,
scheduling, security, and observability. Other agent platforms may inform design
research, but they are not runtime dependencies.

## Milestone 1

This repository starts with a minimal Rust workspace:

- `crates/astra-core`: runtime foundation, configuration, and typed events.
- `apps/cli`: status and configuration validation commands.
- `apps/api`: HTTP health endpoint.
- `.github/workflows/ci.yml`: formatting, tests, and Clippy checks.

The initial scaffold intentionally does not execute arbitrary tools or provide
LLM, memory, or multi-agent functionality yet. Those capabilities will be added
behind explicit interfaces and security boundaries.

## Build

Requires a stable Rust toolchain with Cargo.

```bash
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo run -p astra-cli -- status
cargo run -p astra-cli -- check-config config/astra.example.toml
cargo run -p astra-api
```

The API listens on `127.0.0.1:8787`; health check: `GET /health`.

## Independence

Astra Core is an independent implementation. It does not embed, fork, wrap,
or require Moltis, Hermes Agent, Mnemosyne, or Obsidian.
