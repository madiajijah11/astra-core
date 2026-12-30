# Milestone 2C.10 — Conversation Worker Leases, Fencing & Recovery

## Objective

Make a durable conversation turn single-writer across processes and restarts.
A worker must hold a current lease before it can persist tool execution state
or complete/fail the turn. A worker that loses its lease must not be able to
write a new execution state or overwrite the state written by its successor.

Recovery must classify uncertain execution as Unknown and remain fail-closed.
It must never infer that a missing terminal event means a tool did not run.

## Scope

- Provider- and storage-neutral `ConversationTurnLease` domain contract.
- `ConversationTurnStore` lease claim, lookup, release, and recoverable-turn
  listing operations.
- SQLite schema v6 with durable conversation turn leases and fencing tokens
  on tool batch/result checkpoints.
- Lease acquisition in both `ConversationService::run` and
  `ConversationService::run_stream`.
- Lease-bound conversation completion and failure.
- Turn/fencing-token propagation through AgentToolUseService,
  ToolExecutionContext, and ToolAuditEvent.
- Transactional SQLite fence checks for Started, terminal ledger events, and
  checkpoint writes, including turn agent/session ownership.
- `ConversationRecoveryCoordinator` for listing and preparing expired turns.
- CLI commands to inspect, prepare, and explicitly reconcile recovery records.
- Regression tests for stale workers, owner mismatch, deterministic call-ID
  binding, v5-to-v6 migration, and Started-to-Unknown recovery.

## Lease contract

`ConversationTurnLease` contains:

- `turn_id`: the durable conversation turn identity.
- `owner_id`: a bounded label for the worker holding the lease.
- `fencing_token`: a positive, monotonically increasing integer for one
  lease generation.
- `acquired_at_ms` and `expires_at_ms`: the lease validity interval.

The storage contract enforces these rules:

1. Only a pending turn can be leased.
2. The first lease uses fencing token 1.
3. The same owner may renew an active lease without changing its token.
4. A different owner cannot claim an active lease.
5. A claim after expiry increments the fencing token.
6. Lease release matches TurnId, owner ID, and fencing token; an old owner
   cannot release a successor's lease.
7. Lease TTL must be positive and cannot exceed 24 hours. The CLI default is
   30 seconds.
8. A lease is active only while `now_ms < expires_at_ms`.

The owner ID is diagnostic identity, not authentication. Access to the database
and to the CLI remains the host application's security boundary.

## Conversation execution

ConversationService claims a lease after it creates or resumes the pending
turn. Both non-streaming and streaming paths pass the lease to durable
completion/failure operations. The per-service session guard remains useful
for in-process coordination, while the SQLite lease is authoritative across
processes.

For model-mediated tool calls, the current TurnId and fencing token flow through
AgentToolUseRequest into every ToolExecutionContext and ToolAuditEvent. A
conversation-owned tool call must use the deterministic identity
`<TurnId>-tool-<ordinal>`. The turn ID and fencing token must either both be
present or both be absent.

SQLite validates, within the write transaction:

- The current lease exists, has the supplied fencing token, and has not expired.
- The event's ToolCallId belongs to the supplied TurnId.
- The event's agent and session match the pending turn's immutable owner.
- The turn is still pending.

The same fence is required for Started and terminal ledger updates. Tool batch
checkpoints and result checkpoints are also bound to the active worker fence.
The writer reservation and lease check share the transaction with the ledger
write, so lease takeover cannot race between validation and persistence.

A stale worker may still have an in-flight task or network request. Fencing
prevents its later durable writes; it does not forcibly terminate the process,
cancel every remote operation, or roll back external work. The model-mediated
tool path remains ReadOnly-only. SideEffecting tools remain host-initiated
through the separate human-approval path.

## Recovery coordinator

`ConversationRecoveryCoordinator::list_recoverable` lists pending turns with
no lease or an expired lease and includes the prior lease and deterministic
execution records.

`prepare_turn`:

1. Claims a new lease generation for the pending turn.
2. Reads the execution ledger for that turn's deterministic call-ID range.
3. Changes each remaining Started execution to Unknown in a transaction that
   verifies the new recovery lease and fencing token.
4. Re-reads the ledger and reports the resulting execution state.
5. Flags operator attention whenever an execution is not Completed.
6. Releases the recovery lease after the inspection is complete.

A stale worker's Started, Completed, Failed, Interrupted, or checkpoint write
is rejected once a newer fencing token is current. A Started row left by a hard
process crash is still recoverable through the same explicit Unknown path.

Unknown must not be automatically retried. The operator must inspect the
external system and reconcile the record as one of:

- `ConfirmedCompleted`
- `ConfirmedFailed`
- `ConfirmedNotExecuted`

Reconciliation records the operator's confirmed resolution but does not free
or recycle the ToolCallId. Replaying the same logical call is prohibited. A
new logical operation must use a new turn/call identity after the external
state has been reviewed.

## CLI

The recovery commands require an explicit SQLite database path; no implicit
database path is selected.

List recoverable pending turns:

```powershell
cargo run -p astra-cli -- recovery list --database-path .\data\astra.sqlite --limit 50
```

Claim an expired turn and classify leftover Started calls as Unknown:

```powershell
cargo run -p astra-cli -- recovery prepare --database-path .\data\astra.sqlite <TURN_ID> --lease-ttl-ms 30000
```

Reconcile an Unknown execution after investigating the external result:

```powershell
cargo run -p astra-cli -- recovery reconcile --database-path .\data\astra.sqlite <CALL_ID> --resolution confirmed-not-executed --confirm
```

The CLI does not restart a conversation or invoke a tool. `prepare` only
establishes a new recovery fence and reports what requires attention.
`reconcile` changes an Unknown ledger state only after explicit confirmation.

## SQLite schema v6

The migration from schema v5 to v6 is transactional and:

- Adds nullable `fencing_token` columns to `tool_execution_batches` and
  `tool_execution_results`.
- Creates `conversation_turn_leases`, keyed by TurnId and foreign-keyed to
  `conversation_turns`.
- Stores owner ID, fencing token, acquisition/expiry timestamps, and update
  timestamp.
- Adds an expiry lookup index.
- Preserves existing sessions, messages, turns, approvals, tool ledger rows,
  batches, and results.

Migration paths from schema versions 0 through 4 continue through the required
intermediate migrations and then schema v6. Existing v5 checkpoint rows remain
readable; newly written conversation-owned checkpoints carry the active fence.

## Security and operational limits

- The SQLite database and checkpoint payloads remain subject to the existing
  filesystem, backup-encryption, access-control, and retention requirements.
- Lease owner IDs are not credentials and do not authenticate a worker.
- A fencing token protects Astra's durable writes; third-party systems must
  separately support idempotency or their own fencing if they need protection
  against duplicate external effects.
- Unknown and reconciled call IDs remain consumed.
- No exactly-once guarantee is made for arbitrary external systems.
- No shell, browser, unrestricted filesystem, or model-directed side-effecting
  tool is introduced by this milestone.

## Acceptance criteria

1. Schema v5 migrates transactionally to v6 without losing existing records.
2. A lease is acquired only for a pending turn and has a positive fencing token.
3. An active lease cannot be taken by another owner.
4. An expired lease can be taken over with an increased fencing token.
5. Lease renewal and release require the matching owner/fence.
6. Conversation completion and failure reject stale leases.
7. Tool Started and terminal audit writes reject stale leases.
8. Tool audit events must bind call ID, TurnId, agent, and session consistently.
9. Batch and result checkpoints require the active conversation fence.
10. A stale worker cannot write Started, Completed, or Interrupted after takeover.
11. Recovery transitions leftover Started rows to Unknown under the new lease.
12. Unknown is not replayed automatically and reconciliation does not recycle IDs.
13. CLI list, prepare, and reconcile commands require an explicit database path.
14. Ubuntu and Windows CI pass formatting, workspace tests, and Clippy with
    warnings denied.

## Validation commands

```bash
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

## Validation record

Validated on Ubuntu latest and Windows Server 2022 using Rust 1.100.1:

- Formatting: passed on both platforms.
- Workspace tests: **127 passed, 0 failed** on each platform:
  - API: 1
  - astra-core: 83
  - provider adapter: 9
  - SQLite adapter: 34
- Clippy with warnings denied: passed on both platforms.
- GitHub Actions run #52711903461: [Linux + Windows CI](https://github.com/madiajijah11/astra-core/actions/runs/52711903461).
