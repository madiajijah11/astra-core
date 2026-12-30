# Milestone 2C.6 — Durable Tool Execution & Recovery

## Objective

Persist tool execution state before a handler can run, reject duplicate
execution identities, and provide explicit recovery for calls interrupted by a
process crash, cancellation, timeout, or uncertain storage response.

This milestone does not claim exactly-once behavior for external systems.

## Architecture

The existing ToolAuditSink boundary is the durable execution gate. The SQLite
session store implements both ToolAuditSink and ToolExecutionLedger, allowing
conversation turns and native-tool execution records to share a database.

ToolEngine writes Started through the configured audit sink before invoking the
handler. When the sink is durable, this write is committed before control reaches
the handler. A unique primary key on ToolCallId prevents the same logical call
from crossing this boundary a second time.

Tool-use orchestration creates stable call IDs from the durable conversation
TurnId and the one-based tool-call ordinal. Provider-generated function-call IDs
remain protocol correlation IDs and are not used as the global durable identity.

## Ledger record

The SQLite schema v3 table stores:

- ToolCallId (primary key), ToolId, agent ID, and optional session ID.
- Lifecycle status, first-seen and updated timestamps.
- Optional duration and sanitized ToolErrorCode.
- Whether the execution boundary was crossed.
- Optional operator reconciliation result.

The ledger deliberately excludes raw input, output, credentials, and handler
diagnostics. It is a state record, not a complete payload archive.

## State transitions

| Event | Previous state | New state | Handler may run? |
|---|---|---|---|
| Started | no record | Started | Yes, after durable write |
| Completed | Started | Completed | Already ran |
| Failed after start | Started | Failed | Already started |
| Failed before start | no record | Failed | No |
| Denied / approval required | no record | Denied | No |
| Explicit interruption marking | Started | Unknown | Never by recovery |
| Confirmed external completion | Unknown | ReconciledCompleted | No replay |
| Confirmed external failure | Unknown | ReconciledFailed | No replay |
| Confirmed not executed | Unknown | ReconciledNotExecuted | No replay |

A call ID remains consumed in every terminal and reconciled state. A new logical
operation requires a new execution scope and call ID.

## Crash and retry semantics

1. Input validation, policy checks, and concurrency admission happen before the
   durable Started boundary.
2. ToolEngine writes Started. If that write fails or times out, the handler is
   not invoked.
3. After Started commits, ToolEngine invokes the handler.
4. On normal success or failure, a terminal event updates the ledger.
5. If the process stops after Started, the record remains Started. Its external
   outcome is unknown, even if the handler may not have started yet.
6. The service does not automatically reclaim, retry, or replay Started records.
7. Recovery must first ensure the prior worker is no longer active. Only then
   may an operator call mark_interrupted to convert Started to Unknown.
8. An operator investigates the downstream system and calls reconcile_unknown
   with ConfirmedCompleted, ConfirmedFailed, or ConfirmedNotExecuted.
9. Reconciliation records the external assessment; it does not trigger another
   handler call. The original call ID remains permanently consumed.

If the durable terminal write returns an uncertain error, the ledger may already
contain the terminal state. Repeating the exact same terminal event is accepted
idempotently; a conflicting terminal event is rejected.

## Identity and conversation integration

AgentToolUseRequest requires an execution_scope. ConversationService passes the
durable TurnId. Each tool call ID is derived from this scope plus its ordinal,
making retries of the same pending turn reuse the same execution identities.

Standalone ToolEngine callers must provide a stable, globally unique ToolCallId
for each logical operation. Reusing an ID intentionally fails closed.

## Explicit limitations

- The ledger does not make a remote side effect transactional with SQLite.
- It does not promise exactly-once execution in an external system.
- Started records may require manual reconciliation even when the handler never
  reached the external system.
- There is no automatic retry or lease-based takeover.
- There is no automated startup sweep, because another process may still own a
  Started call.
- Tool input and output payloads are not stored.
- Side-effecting tools remain unavailable in model discovery. The ledger is a
  prerequisite for future approval/exposure work, not permission to expose them.

## Acceptance criteria

1. SQLite schema v2 migrates transactionally to v3 without loss of sessions,
   messages, or turns.
2. The SQLite store implements the ToolAuditSink and ToolExecutionLedger ports.
3. Started is durably inserted before handler execution.
4. A duplicate Started event for the same ToolCallId fails closed.
5. Completed, Failed, and Denied states are durably represented.
6. A Started record survives close/reopen and can be marked Unknown explicitly.
7. An Interrupted audit event transitions Started to Unknown when a cancelled
   handler is still running under the process runtime.
8. Unknown records can be reconciled to one of the three explicit outcomes.
8. Reconciled IDs cannot be re-used.
9. Exact terminal event retries are idempotent; conflicting transitions fail.
10. Ledger rows contain no raw tool input/output or secrets.
11. Conversation execution identities are scoped to TurnId and ordinal.
12. Windows and Linux CI pass formatting, workspace tests, and Clippy with
    warnings denied.

## Validation

Run locally on Windows:

\`\`\`powershell
.\\scripts\\validate.ps1
\`\`\`

CI also runs the equivalent format, workspace test, and Clippy checks on
Ubuntu latest and Windows Server 2022.

## Validation record

Validated on Ubuntu latest and Windows Server 2022 using Rust 1.100.1:

- Formatting: passed on both platforms.
- Workspace tests: **110 passed, 0 failed** on each platform:
  - API: 1
  - astra-core: 76
  - provider adapter: 8
  - SQLite adapter: 25
- Clippy with warnings denied: passed on both platforms.
- The durable replay-protection integration test verifies that a second ToolEngine
  invocation using an already-consumed call ID is rejected before the handler
  can run a second time.
- GitHub Actions run #112: [Linux + Windows CI](https://github.com/madiajijah11/astra-core/actions/runs/52654152424).

## Milestone 2C.8 recovery extension

Streaming ToolEngine execution may cancel or time out after a durable Started
write. Because the handler may already have reached an external system, the
in-flight guard attempts an Interrupted audit event, which SQLite records as
Started to Unknown. A process crash before that asynchronous update completes
leaves Started for the normal 2C.6 recovery operator.

Conversation-level replay is even more conservative: if a pending tool-use turn
has any execution record in its deterministic CallId range, it is failed with
tool_recovery_required. It is not replayed because 2C.8 does not persist
intermediate tool results as turn checkpoints.
