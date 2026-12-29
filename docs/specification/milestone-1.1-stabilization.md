# Milestone 1.1 — Stabilization Patch

This patch hardens the initial Milestone 1 foundation without adding agent or memory features.

## Changes

- Reject unknown TOML keys and validate required semantic values.
- Validate socket address syntax before startup.
- Add explicit runtime states: Created, Running, Stopping, Stopped.
- Reject invalid or repeated lifecycle transitions.
- Add RuntimeStopped event and report event receiver counts.
- Make the API consume the core runtime and configuration.
- Honor the configured API bind address, with an environment override.
- Add Ctrl+C graceful shutdown with a configurable timeout.
- Add API endpoint, configuration, event bus, and runtime lifecycle tests.
- Add a PowerShell validation script for Windows development.

## Validation evidence

The user verified locally on Windows:
- `cargo fmt --all -- --check` passed.
- `cargo test --workspace` passed: 11 tests, 0 failures.
- `cargo clippy --workspace --all-targets -- -D warnings` passed.
- CLI status and example configuration validation passed.
- API started successfully and `GET /health` returned `ok`, service `astra-core`, runtime state `running`.

Ctrl+C shutdown behavior remains an additional manual check.

## Not included

LLM providers, Agent Engine, multi-agent orchestration, Memory Engine, Tool Engine,
sandbox, scheduler, browser automation, and gateway integrations remain out of scope.

## Validation

The repository CI runs formatting, tests, and Clippy. The same checks can be run locally with:

```powershell
.\scripts\validate.ps1
```
