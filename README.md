# Astra Core

A fully independent, provider-agnostic AI agent platform.

Astra Core owns its runtime, orchestration, agent execution, memory, tools, gateway,
scheduling, security, and observability. Other agent platforms may inform design
research, but they are not runtime dependencies.

## Current foundation

- \`crates/astra-core\`: runtime lifecycle, configuration validation, typed events,
  native Agent Engine, and provider-neutral model contracts.
- \`apps/cli\`: runtime status and configuration validation.
- \`apps/api\`: HTTP health endpoint backed by the core runtime.
- \`.github/workflows/ci.yml\`: format, test, and Clippy checks.

## Native Agent Engine — Milestone 2A

The first vertical slice implements:

- Declarative agent profiles with TOML loading and validation.
- An in-memory registry for agents and provider adapters.
- An asynchronous provider-neutral \`ModelProvider\` contract.
- Normalized system/user message requests and model responses.
- Per-agent execution timeout.
- Execution results with finish reason, optional usage, and elapsed time.
- Mock-provider tests, with no external API credentials required.

The engine currently performs one non-streaming model generation per run.
Streaming, persistent sessions, memory, tool-use loops, provider adapters, and
multi-agent orchestration are separate future milestones.

## Requirements

- Rust stable toolchain (minimum version declared in the workspace manifest).
- Cargo.

## Validate locally

Run from repository root:

\`\`\`powershell
.\\scripts\\validate.ps1
\`\`\`

Equivalent individual commands:

\`\`\`bash
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo run -p astra-cli -- status
cargo run -p astra-cli -- check-config config/astra.example.toml
\`\`\`

## Run the API

\`\`\`bash
cargo run -p astra-api
\`\`\`

The API listens on \`127.0.0.1:8787\` by default. Health check:

\`\`\`text
GET http://127.0.0.1:8787/health
\`\`\`

Optional environment variables:

- \`ASTRA_CONFIG_PATH\`: path to a TOML configuration file.
- \`ASTRA_BIND_ADDR\`: override the configured API bind address.
- \`RUST_LOG\`: override the configured tracing filter.

## Independence

Astra Core is an independent implementation. It does not embed, fork, wrap,
or require Moltis, Hermes Agent, Mnemosyne, or Obsidian.
