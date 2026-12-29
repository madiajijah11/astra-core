# Milestone 1 — Core Bootstrap

## Scope
- Rust workspace
- Configuration loading
- Structured logging
- Typed internal event bus
- CLI status and config validation
- HTTP health endpoint
- Automated unit tests

## Acceptance criteria
1. `cargo test --workspace` passes.
2. `cargo run -p astra-cli -- status` prints version, runtime name, environment, and initialized status.
3. `cargo run -p astra-cli -- check-config config/astra.example.toml` validates the example config.
4. `cargo run -p astra-api` starts on `127.0.0.1:8787`.
5. `GET /health` returns JSON with `status=ok` and `service=astra-core`.
6. No Moltis, Hermes, Mnemosyne, or Obsidian dependency or configuration is introduced.

## Deferred
LLM integration, agents, memory, tools, scheduler, sandbox, distributed execution, and dashboard.
