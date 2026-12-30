# Milestone 2C.8 — Streaming Tool Execution & Recovery

## Objective

Add provider-neutral streaming model/tool/model orchestration to the existing
ConversationService ToolEngine opt-in. The implementation must assemble full
provider tool calls before dispatch, preserve bounded sequential ReadOnly
execution, surface transient tool status, and prevent automatic replay when
durable execution records show that a tool may already have run.

## Scope

- Provider-neutral streaming tool-call fragment events.
- OpenAI-compatible SSE mapping for streamed function-call fragments.
- Bounded per-index ID/name/argument assembly.
- Dispatch only after terminal model-stream completion and full-batch validation.
- ReadOnly-only discovery and sequential ToolEngine dispatch.
- Model/tool/model continuation with structured tool exchanges.
- ConversationService streaming status events and atomic final response completion.
- In-flight handler cancellation/timeout transition to Unknown via Interrupted.
- Durable lookup of prior call IDs and a fail-closed turn recovery decision.
- Cross-platform tests for provider framing, orchestration, conversation persistence,
  SQLite interruption transitions, and replay prevention.

## Explicit non-goals

- Model-discovered SideEffecting tools or model-directed external side effects.
- Reuse of the 2C.7 approval flow for model-generated tool calls.
- Parallel dispatch of tool calls.
- Automatic retries after any tool execution record exists.
- Durable checkpoints for intermediate tool outputs/exchanges.
- Exactly-once external effects across SQLite and third-party systems.
- Automatic reconciliation of Unknown or interrupted Started rows.
- Multi-agent delegation.

## Provider-neutral streaming contract

ModelToolCallDelta contains:
- A zero-based call index.
- Optional stable provider call ID.
- Optional function name.
- An incremental JSON arguments fragment.

The provider adapter maps protocol-specific events into these fragments.
It does not parse or execute the full tool invocation. The orchestrator holds
fragments in memory by index, requires stable ID/name metadata, limits the
argument buffer to 1 MiB per call, and waits for terminal ModelStreamEvent
Completed before parsing arguments.

A completed batch is rejected if:
- The stream ended without terminal completion.
- Any argument string is incomplete or invalid JSON.
- Arguments are not a JSON object.
- Indexes are not contiguous from zero.
- Call IDs are invalid or duplicated.
- The function alias was not advertised in the current discovery set.
- The configured per-round, total call, round, or execution-time bound is exceeded.

No tool handler is invoked until the entire batch passes validation. This
prevents partially streamed JSON or truncated transport input from becoming
an executable native invocation.

## Orchestration and policy

AgentToolUseService obtains only policy-approved ReadOnly definitions and maps
them to stable per-response aliases. Every call passes through ToolEngine,
which validates input schema and policy again. Calls execute sequentially.
Results return to the next model step as structured tool exchanges.

The model-driven path never requests or executes SideEffecting tools. The 2C.7
human approval system remains a trusted-host path, separate from model tool
discovery and streaming orchestration.

The loop remains bounded by configured maximum rounds, calls per response,
total calls, exposed definitions, and the agent's total timeout. Only the final
assistant response is returned to ConversationService for durable completion.

## ConversationService events and persistence

When ConversationService is constructed with ToolEngine, run_stream can
forward:
- TextDelta for model text.
- ToolExecutionStarted immediately before dispatch is attempted.
- ToolExecutionCompleted after ToolEngine returns success.
- ToolExecutionFailed with a safe error code and execution_started flag.
- Completed after the final assistant message and turn are atomically persisted.

The ToolExecutionStarted notification is transient and precedes the ToolEngine
call; it is not a durable ledger receipt. The durable execution ledger remains
authoritative.

Provider fragments, partial model text, and intermediate tool exchanges are
not durably checkpointed. ConversationService persists only the user message
when the turn begins and the final assistant response on terminal completion.
A stream without a terminal completion fails the turn through the existing safe
failure-code path and does not store a partial assistant message.

The plain ConversationService constructor remains text-only. Tool streaming is
explicitly opt-in through with_tool_engine.

## Interruption and replay policy

The durable ToolExecutionLedger Started event is committed before a handler is
invoked. ToolEngine arms an in-flight guard immediately afterward. If the
handler future is cancelled or times out before a terminal execution outcome
is recorded, the guard attempts an Interrupted audit event. SQLite transitions
Started to Unknown; the handler may already have performed an external action.

The guard writes asynchronously during Drop. If the process crashes or runtime
shuts down before the write completes, the durable row remains Started and
must be handled by the explicit 2C.6 recovery process. The code never assumes
that cancellation means an external action did not occur.

Conversation tool-call IDs use deterministic one-based ordinals scoped to the
durable TurnId. Before a pending tool-use turn resumes, the service queries
the audit sink for every possible CallId in the configured range. The SQLite
and in-memory sinks implement this lookup. A custom sink that leaves lookup
unsupported fails closed before provider generation.

If any record exists—Started, Completed, Failed, Denied, Unknown, or
reconciled—the pending turn is not replayed. ConversationService marks it
tool_recovery_required and returns an error. The tool result might have been
completed but not yet checkpointed into the turn's tool exchange. Re-running
the model could repeat an operation or produce an inconsistent conversation.

A pending turn with no tool execution record remains resumable by the same
TurnId and message IDs. Repeating model generation before tool dispatch is
allowed; any future tool dispatch reuses the same deterministic call IDs.

This provides fail-closed replay prevention, not durable step-by-step resume.
A later milestone must add atomic tool-result checkpoints before automatic
continuation after a completed tool call can be implemented safely.

## Audit sink requirements

Streaming tool-use startup checks every deterministic CallId through
ToolAuditSink.lookup_execution. The default trait implementation returns
unsupported and therefore fails closed. SQLite is the durable production
adapter. InMemoryToolAuditSink supports tests and process-local use only; it
does not survive restart.

A handler's cancellation after Started attempts to record Interrupted with
execution_started=true and no failure code. SQLite accepts only a matching
Started row and transitions it to Unknown. The CallId remains consumed.

## Acceptance criteria

1. Provider adapters emit neutral call fragments without dispatching them.
2. Tool calls are assembled by index with stable IDs and names.
3. Invalid, oversized, partial, duplicate, or non-object arguments fail before
   the first handler dispatch.
4. No call is dispatched before terminal model-stream completion.
5. Only currently advertised ReadOnly aliases are accepted for model orchestration.
6. Tool calls execute sequentially through ToolEngine and are re-authorized.
7. Round, per-round call, total call, and total execution timeout bounds hold.
8. ConversationService streams text and transient tool status events.
9. The final assistant message is persisted only with atomic turn completion.
10. A cancelled/uncertain handler transitions Started to Unknown when the guard
    audit write succeeds.
11. A hard crash before the Interrupted write leaves Started for explicit 2C.6 recovery.
12. A pending turn with any execution record is blocked from automatic replay.
13. A pending turn with no tool execution record can resume without duplicate user message.
14. SideEffecting tools remain absent from model discovery and the 2C.7 approval path
    remains host-initiated.
15. Ubuntu and Windows CI pass formatting, workspace tests, and Clippy with warnings denied.

## Validation

The CI workflow runs:

\`\`\`bash
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
\`\`\`

## Validation record

Validated on Ubuntu latest and Windows Server 2022 with Rust 1.100.1:

- Formatting: passed on both platforms.
- Workspace tests: **122 passed, 0 failed** on each platform:
  - API: 1
  - astra-core: 82
  - provider adapter: 9
  - SQLite adapter: 30
- Clippy with warnings denied: passed on both platforms.
- GitHub Actions run #159: [Linux + Windows CI](https://github.com/madiajijah11/astra-core/actions/runs/52665665456).

## Follow-on milestone

Milestone 2C.9 adds durable batch and result checkpoints to the 2C.8 streaming
path. See the 2C.9 specification for transactional persistence and resume.
