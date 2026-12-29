# Astra Core

A fully independent, provider-agnostic AI agent platform.

Astra Core owns its runtime, orchestration, agent execution, memory, tools, gateway,
scheduling, security, and observability. Other agent platforms may inform design
research, but they are not runtime dependencies.

## Current foundation

- `crates/astra-core`: runtime lifecycle, configuration validation, typed events,
  native Agent Engine, and provider-neutral model contracts.
- `crates/provider-openai-compatible`: separate HTTP adapter implementing the
  core ModelProvider contract for Chat Completions-compatible endpoints.
- `crates/storage-sqlite`: SQLx-backed durable SQLite adapter for the core
  SessionStore contract.
- `apps/cli`: runtime status and configuration validation.
- `apps/api`: HTTP health endpoint backed by the core runtime.
- `.github/workflows/ci.yml`: format, test, and Clippy checks.

## Native Agent Engine — Milestone 2A

The first vertical slice implements:

- Declarative agent profiles with TOML loading and validation.
- An in-memory registry for agents and provider adapters.
- An asynchronous provider-neutral `ModelProvider` contract.
- Normalized system/user message requests and model responses.
- Per-agent execution timeout.
- Execution results with finish reason, optional usage, and elapsed time.
- Mock-provider tests, with no external API credentials required.

## Provider adapter — Milestone 2B.1

The first external adapter is intentionally a separate workspace crate. It supports
the non-streaming Chat Completions request/response shape and can be registered
directly with AgentEngine.

Configuration example: `config/providers/openai-compatible.example.toml`.

Set the configured API key environment variable before running an application.
For example, PowerShell:

~~~powershell
$env:ASTRA_OPENAI_API_KEY = "your-api-key"
~~~

The key is read at adapter construction and is never stored in TOML or source
control. Use HTTPS for remote providers. Local HTTP endpoints are useful for
development and mock testing, but must not carry production credentials.

The adapter supports both non-streaming and streaming Chat Completions requests.
Streaming emits normalized text deltas followed by completion metadata. The Agent
Engine enforces one deadline across connection setup and stream consumption. The
SSE parser handles split transport chunks and CRLF/LF framing, with a 1 MiB limit
per event. Provider-specific request variants, retries, persistent sessions, memory,
tool-use loops, and multi-agent orchestration remain separate milestones.

## Requirements

- Rust stable toolchain (minimum version declared in the workspace manifest).
- Cargo.

## Validate locally

Run from repository root:

~~~powershell
.\scripts\validate.ps1
~~~

Equivalent individual commands:

~~~bash
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo run -p astra-cli -- status
cargo run -p astra-cli -- check-config config/astra.example.toml
~~~

## Run the API

~~~bash
cargo run -p astra-api
~~~

The API listens on `127.0.0.1:8787` by default. Health check:

~~~text
GET http://127.0.0.1:8787/health
~~~

Optional environment variables:

- `ASTRA_CONFIG_PATH`: path to a TOML configuration file.
- `ASTRA_BIND_ADDR`: override the configured API bind address.
- `RUST_LOG`: override the configured tracing filter.

## Independence

Astra Core is an independent implementation. It does not embed, fork, wrap,
or require Moltis, Hermes Agent, Mnemosyne, or Obsidian.

## Native Tool Engine — Milestone 2C.4.1

The first native Tool Engine slice provides:

- Validated tool and tool-call identifiers.
- Provider-neutral tool definitions and an asynchronous handler contract.
- An in-memory registry with duplicate-registration protection.
- JSON Schema Draft 2020-12 validation with input-size limits.
- Local schema references while blocking external file and network references.

This slice registers, discovers, and validates tools but does not execute them.
The governed dispatcher, authorization policy, timeout enforcement, and audit
boundary are separate implementation work. Tool registration never grants
execution permission.

### 2C.4.2 — Governed tool dispatch

The Tool Engine now includes policy-gated execution with:

- Deny-by-default and explicit per-agent/tool allowlisting.
- Explicit denial and approval-required outcomes; approval-required never executes.
- Per-tool concurrency permits and execution deadlines.
- Input and output size limits.
- Sanitized audit events; a successful `Started` audit write is required before
  handler execution.
- Safe failure codes and explicit indication when execution has started and a
  side effect may therefore be uncertain.

Handler cancellation drops the in-process future. A `Started` event without a
terminal event records an interrupted or unknown outcome, not a success.
