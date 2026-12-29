# Astra Core

A fully independent, provider-agnostic AI agent platform.

Astra Core owns its runtime, orchestration, agent execution, memory, tools, gateway,
scheduling, security, and observability. Other agent platforms may inform design
research, but they are not runtime dependencies.

## Milestone 1 — Core foundation

This workspace currently provides:

- `crates/astra-core`: validated configuration, lifecycle state, and typed events.
- `apps/cli`: runtime status and configuration validation.
- `apps/api`: HTTP health endpoint backed by the core runtime.
- `.github/workflows/ci.yml`: format, test, and Clippy checks.

This milestone intentionally does not provide LLM integration, autonomous agents,
memory, arbitrary tool execution, scheduling, or sandboxing yet. Those capabilities
will be added behind explicit interfaces and security boundaries.

## Requirements

- Rust stable toolchain (minimum version declared in the workspace manifest).
- Cargo.

## Validate locally

Run these commands from the repository root:

```bash
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo run -p astra-cli -- status
cargo run -p astra-cli -- check-config config/astra.example.toml
```

## Run the API

```bash
cargo run -p astra-api
```

The API listens on `127.0.0.1:8787` by default. Health check:

```text
GET http://127.0.0.1:8787/health
```

Optional environment variables:

- `ASTRA_CONFIG_PATH`: path to a TOML configuration file.
- `ASTRA_BIND_ADDR`: override the configured API bind address.
- `RUST_LOG`: override the configured tracing filter.

## Independence

Astra Core is an independent implementation. It does not embed, fork, wrap,
or require Moltis, Hermes Agent, Mnemosyne, or Obsidian.
