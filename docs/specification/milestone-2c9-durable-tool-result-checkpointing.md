# Milestone 2C.9 — Durable Tool Result Checkpointing & Resume

## Objective

Make streaming model/tool/model orchestration resumable after process or
consumer interruption by durably storing the validated tool-call batch and
each successful tool result. Resume must reconstruct the prior model/tool
exchanges and dispatch only calls that have not crossed the execution boundary.

## Scope

- SQLite schema v5 with immutable tool batch checkpoints and per-call result checkpoints.
- Transactional v4-to-v5 migration, included in migration paths from versions 0–3.
- Provider-neutral checkpoint domain types and validation in astra-core.
- ToolAuditSink APIs for saving batches, listing checkpoints, and atomically
  recording successful execution completion with its result.
- ToolEngine checkpoint-aware execution that stores the tool output and
  Completed ledger transition in one audit operation.
- AgentToolUseService resume from saved batches and results.
- ConversationService resume of a pending turn using its stable TurnId and message IDs.
- Tests for migration, persistence across reopen, interrupted multi-call batches,
  result reuse, and no duplicate handler execution.

## Persistence model

ToolBatchCheckpoint is stored before the first handler in a validated
assistant response is dispatched. It contains:
- TurnId, agent ID, optional session ID, and one-based model/tool round index.
- Assistant text preceding the tool calls, finish reason, optional token usage,
  and the checkpoint creation timestamp.
- Each validated provider ModelToolCall plus its registered ToolId, a global
  one-based execution ordinal, and deterministic TurnId-tool-ordinal CallId.

A batch is immutable. Saving the same batch again is idempotent; attempting to
replace it with different content fails. Batch validation checks identifier
format, TurnId/ordinal binding, contiguous ordinals, unique provider/execution
call IDs, JSON object arguments, and size bounds. A batch contains at most
eight calls and each argument object is bounded to 1 MiB.

ToolResultCheckpoint stores the structured ModelToolResult content for one
call, with batch round, ordinal, stable execution CallId, and checkpoint time.
The result content must be valid JSON and is bounded to 4 MiB.

## Atomic completion

ToolEngine's checkpoint-aware execution route still validates the tool schema
and authorization, writes Started before handler execution, and applies the
existing execution timeout and output limits.

After a successful handler return, ToolEngine submits the sanitized Completed
audit event and result checkpoint together. SQLite performs both writes in one
transaction:
1. Update the matching tool_execution_ledger row from Started to Completed.
2. Insert the matching tool_execution_results row referencing both the
   execution ledger and its immutable batch.
3. Commit both changes together.

A transaction failure leaves neither a Completed ledger transition nor a
visible result checkpoint. The execution may nevertheless have reached an
external system before that transaction failed; an unresolved Started/Unknown
record is therefore not eligible for automatic replay.

Exact retries of the same Completed event and checkpoint are idempotent.
Conflicting results, mismatched CallId/ToolId/agent/session/ordinal, missing
Started rows, or missing batch records are rejected.

## Resume state machine

When a pending ConversationService tool-use turn resumes, AgentToolUseService
loads all batches for the stable TurnId and validates ordering, ownership,
current tool alias-to-ToolId bindings, call ID uniqueness, and ledger/result
consistency.

For each stored call:
- **Result exists + ledger Completed:** restore the saved ModelToolResult;
  do not invoke the handler again.
- **No result + no execution record:** invoke the handler with the original
  validated tool ID and arguments, then atomically checkpoint its result.
- **No result + any execution record:** stop with tool_recovery_required.
  The handler may have executed, timed out, or been interrupted.
- **Result exists + no matching Completed ledger row:** stop with
  tool_recovery_required; durable state is inconsistent.

After restoring or finishing all calls in a batch, the service reconstructs the
ModelToolExchange using the original assistant content, tool calls, and
checkpointed results, then asks the model for the next step. This repeats for
all saved rounds before generating any new model response.

New tool batches are fully validated and persisted before dispatch. This allows
a restart in the middle of a multi-call batch to reuse completed calls and run
only calls that never acquired an execution record.

ConversationService still stores the user message when the turn begins and
stores the final assistant message atomically with turn completion. Partial
assistant text and intermediate exchanges are not separate conversation
messages. They are recoverable through batch checkpoints and tool result
records; the terminal response reconstructs the accumulated assistant text.

## Security and data retention

Checkpoint batches store validated model arguments and per-tool JSON output.
These values may contain user data. This implementation does not encrypt
checkpoint fields at the application layer. The SQLite database and its
backups must be protected through filesystem permissions, disk/backup
encryption, access controls, and an explicit retention policy. Tool handlers
should never return credentials or unnecessary sensitive data in their output.

The in-memory audit sink supports the checkpoint API for deterministic tests,
but it is process-local and is not suitable for restart recovery. SQLite is the
durable adapter.

Only ReadOnly tools are exposed to model-directed execution. SideEffecting
tools remain host-initiated through the existing 2C.7 human approval path.
This milestone does not add exactly-once guarantees for arbitrary external
systems. If a handler may have run but no result checkpoint committed, Astra
fails closed rather than replaying it.

## Acceptance criteria

1. Schema v4 migrates transactionally to v5 without loss of sessions, messages,
   turns, tool ledger entries, or approvals.
2. Batch checkpoint save is immutable and idempotent for identical content.
3. A complete validated batch is committed before the first tool dispatch.
4. A successful tool result and its ledger Completed state are committed in
   one SQLite transaction.
5. A database reopen restores batches, results, and matching execution ledger state.
6. Resume restores completed results without invoking their handlers again.
7. Resume executes only calls with no result checkpoint and no execution record.
8. A ledger record without a result checkpoint fails closed.
9. A result checkpoint without a matching Completed ledger row fails closed.
10. Multi-call batch interruption resumes without repeating completed calls.
11. ConversationService completes a resumed pending turn without duplicate user
    messages or assistant messages.
12. ReadOnly model discovery and the 2C.7 host approval boundary remain unchanged.
13. Ubuntu and Windows CI pass formatting, workspace tests, and Clippy with
    warnings denied.

## Validation

cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

## Validation record

Validated on Ubuntu latest and Windows Server 2022 using Rust 1.100.1:

- Formatting: passed on both platforms.
- Workspace tests: **124 passed, 0 failed** on each platform:
  - API: 1
  - astra-core: 83
  - provider adapter: 9
  - SQLite adapter: 31
- Clippy with warnings denied: passed on both platforms.
- GitHub Actions run: [Linux + Windows CI](https://github.com/madiajijah11/astra-core/actions/runs/52691686916).
