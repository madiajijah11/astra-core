# Milestone 2B.2 — Native streaming engine

## Objective

Provide a provider-neutral streaming contract and integrate it into AgentEngine
without introducing HTTP or SSE dependencies into astra-core.

## Scope

- ModelStreamEvent with TextDelta and Completed variants.
- Owned ModelEventStream type.
- Optional stream method on ModelProvider; default implementation reports unsupported.
- AgentEngine::run_stream uses the same profile/provider routing as run.
- One agent deadline spans provider connection setup and stream consumption.
- Dropping the returned stream drops the underlying provider stream.
- OpenAI-compatible Chat Completions requests set stream=true.
- Incremental SSE parsing handles LF, CRLF, arbitrary transport chunk boundaries,
  comments, multiple data lines, and trailing frames at EOF.
- SSE event payload limit is 1 MiB.
- Normalize text deltas, finish reason, and optional token usage.
- Errors during transport or parsing are emitted through the stream.

## Event model

- TextDelta(String): partial assistant text; chunk boundaries are provider-defined.
- Completed { finish_reason, usage }: emitted once after normal stream termination.
- Stream errors: provider transport, malformed frame, invalid UTF-8, size-limit, or timeout.

## Acceptance criteria

1. Existing non-streaming providers remain compatible without implementing stream.
2. Core streaming contracts remain independent from reqwest and SSE.
3. OpenAI-compatible adapter emits ordered text deltas and completion metadata.
4. AgentEngine timeout covers initial response and ongoing stream consumption.
5. Dropping the stream cancels provider work.
6. Invalid and oversized SSE frames fail as stream errors.
7. Workspace format, tests, and Clippy pass with warnings denied on Windows.

## Deferred

- Stream resume/replay and retry semantics.
- Tool-call delta events and structured tool arguments.
- Multimodal/audio chunk types.
- Persistent session integration and WebSocket API exposure.


## Windows validation record

Validated locally on Windows using Rust/Cargo 1.100.1:

- Formatting: passed.
- Workspace tests: passed, 30 tests total (22 astra-core, 7 provider adapter, 1 API).
- Clippy with warnings denied: passed.
- CLI status: passed.
- Example configuration validation: passed.
- The validation script ended with: `All local validation commands passed.`

This completes the Milestone 2B.2 local acceptance criteria. GitHub Actions status
is tracked separately and is not represented as passing here.
