# Milestone 2 — Native Agent Engine

## Milestone 2A: execution contract and first vertical slice

### Scope
- Agent profile data model and TOML loader.
- Profile validation.
- Provider-neutral message, request, response, finish-reason, and usage types.
- Async ModelProvider trait.
- In-memory provider and agent registries.
- Single-cycle agent execution.
- Execution timeout.
- Unit tests using a mock provider.
- Architecture and security documentation.

### Acceptance criteria
1. Agent profiles reject blank identifiers, names, system prompts, provider IDs,
   model IDs, zero timeouts, zero output-token limits, and non-finite temperatures.
2. Unknown profile TOML keys are rejected.
3. Duplicate agent IDs and provider IDs are rejected.
4. Missing agents and missing providers fail before provider invocation.
5. A registered agent sends system and user messages through the selected provider.
6. Provider responses are normalized into AgentRunResult.
7. Execution timeout is enforced.
8. Registry locks are not held while awaiting provider execution.
9. No credentials are stored in profiles or request structures.
10. No arbitrary tool execution is introduced.

### Deferred milestones
- 2B.1: external non-streaming provider adapter.
- 2C: persistent sessions and conversation state.
- 2D: bounded tool-call loop and policy integration.
- 3: multi-agent orchestration, delegation, and parallel execution.
- 4: native Memory Engine and context retrieval.

## Local validation record

Windows local validation completed successfully using Rust/Cargo 1.100.1:

- Formatting: passed.
- Workspace tests: passed, 19 total (18 core tests and 1 API test).
- Clippy with warnings denied: passed.
- CLI status: passed.
- Example configuration validation: passed.

The API health endpoint was started manually and returned `status=ok`,
`service=astra-core`, and `runtime_state=running`. Graceful shutdown with Ctrl+C
was also confirmed.

This is local validation evidence only; GitHub Actions has not yet been restored.

## Milestone 2B.1 Windows validation record

Validated using Rust/Cargo 1.100.1:

- Formatting: passed.
- Workspace tests: passed, 24 tests total (18 astra-core, 5 provider adapter, 1 API).
- Clippy with warnings denied: passed.
- CLI status: passed.
- Example configuration validation: passed.

The local validation script reported all commands passed.

## Milestone 2B.2 Windows validation record

Validated locally on Windows using Rust/Cargo 1.100.1:

- Formatting: passed.
- Workspace tests: passed, 30 tests total (22 astra-core, 7 provider adapter, 1 API).
- Clippy with warnings denied: passed.
- CLI status: passed; runtime configuration reported valid.
- Example configuration validation: passed.
- Validation script result: `All local validation commands passed.`

The tests include provider-neutral streaming, unsupported-provider behavior,
stream timeout enforcement, cancellation on drop, SSE chunk-boundary and CRLF
handling, provider response normalization, and credential redaction.

Milestone 2B.2 is complete based on this local Windows validation. GitHub Actions
verification remains separate and is not claimed by this record.

## Validation

Run from repository root:

~~~powershell
.\scripts\validate.ps1
~~~

Milestone 2A is complete after local compilation, tests, formatting, Clippy, and
the API startup/shutdown smoke test pass on Windows. CI verification remains pending
until GitHub Actions access is restored.
