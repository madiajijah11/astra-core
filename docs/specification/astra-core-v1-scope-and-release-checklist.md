# Astra Core V1 — Scope, Gap Audit, and Release Checklist

**Audit baseline:** `main` at `a3b33665118b4f0df415175ad378e12f8976307ca8982131dcaeffcce272848a`
**Audit date:** 2027-01-02
**Status:** 2D.16 is merged with post-merge Ubuntu/Windows CI green; 2D.17 implementation and Ubuntu/Windows CI are green on PR #13, with a P1 cross-agent cursor finding fixed and its review thread resolved; refreshed security review and merge are pending.

## 1. V1 finish line

Astra Core V1 is a **local-first, single-operator backend agent runtime** that can be configured, started, used through authenticated HTTP, retain conversations and memory, execute explicitly allowlisted read-only native tools, recover interrupted work safely, and be backed up and restored by an operator.

V1 intentionally supports one host-selected agent profile per API process and one configured OpenAI-compatible provider route. The trusted host selects the agent identity and memory namespace. A deployment-level bearer token represents the single trusted operator.

This is a deliberately useful first release, not the final multi-agent platform.

### Included in V1

- Rust Agent Engine with a separately packaged OpenAI-compatible provider adapter.
- Authenticated REST conversation API and POST-based SSE streaming.
- Durable SQLite sessions, messages, turns, worker leases, and turn recovery.
- Deterministic memory-context snapshots across interrupted turn retries.
- Native SQLite memory, bounded retrieval, and the existing source governance, lineage, import/export, lifecycle review, and maintenance workflows.
- Explicitly allowlisted **read-only** native tool use, integrated into the actual API host.
- CLI recovery, memory import/export, source governance, and lifecycle-operator workflows.
- Tested database backup/restore, deployment/configuration runbook, and release smoke tests.
- Ubuntu and Windows format, workspace test, and Clippy CI; security checks on every PR.

### Explicitly outside V1

- Multi-user accounts, RBAC, per-user tokens, tenant isolation, and shared remote hosting.
- Multi-agent delegation, planning, parallel agents, and cross-agent orchestration.
- Dynamic third-party plugin marketplace, MCP connector ecosystem, or arbitrary code loading.
- Model-directed side-effecting tools. The core has approval/ledger primitives, but V1 keeps model-discovered tools read-only.
- Web dashboard, mobile clients, or a general-purpose end-user UI.
- Distributed database, horizontal API scaling, or cloud-managed memory.
- SSE event-log replay by `Last-Event-ID`; reconnect is turn-level using stable IDs and the durable turn/memory snapshot.

Any item outside this list requires an explicit post-V1 scope decision. It must not silently enter the release path.

## 2. Baseline audit — what exists on main

| Area | Verified implementation | V1 status |
|---|---|---|
| Agent Engine | Provider-neutral requests/responses, profile validation, multiple in-memory registrations, timeout, non-streaming and streaming model contracts. | Implemented |
| Provider | Separate OpenAI-compatible adapter; non-streaming, SSE parsing, streamed tool-call fragments, credential redaction, timeout and mock HTTP tests. | Implemented; one configured provider route is the V1 limit |
| Conversation core | Durable sessions/turns/messages, bounded history, leases, fencing, recovery coordinator, tool checkpoints and atomic turn completion. | Implemented |
| API conversation | Opt-in authenticated session creation, turn execution, message pagination, and POST SSE endpoint. | Implemented |
| Memory | SQLite persistence, retrieval, hybrid/vector contracts, relationships, review/consolidation, import journal, source governance/lineage/lifecycle, and context snapshots. | Core implemented |
| Memory operations | CLI supports import/export, trust administration, lineage inspection and lifecycle workflows; 2D.17 adds authenticated private-agent memory search. | Core workflows implemented; operator HTTP inspection implemented in 2D.17 |
| Tool Engine | Registry, schema validation, deny-by-default policy, allowlist discovery, time/concurrency bounds, audit ledger, checkpoints and approval primitives exist in core/SQLite. | Library implemented; API host is not wired |
| API tool wiring | The API host constructs ToolRegistry, explicit per-agent read-only allowlist, ToolEngine, AgentToolUseService, and SQLite audit/checkpoint adapters for the host-defined `memory.search` tool. The default allowlist remains empty. | **Implemented and merged — PR #12; post-merge CI green** |
| Auth boundary | Environment-sourced bearer token, constant-time comparison, fixed-window peer-IP quotas, bounded tracker, host-selected agent. | Implemented for one trusted operator |
| Multi-tenant boundary | API loads one profile and uses one deployment token; no principal or per-user ownership model. | Explicitly excluded from V1 |
| Runtime/maintenance | Optional durable memory-maintenance worker with lifecycle automation; config validation requires the conversation and maintenance paths to resolve to the same SQLite file when both are enabled. | Implemented in 2D.16 |
| CLI | Status/config validation, turn recovery/reconciliation, memory interchange and source/lifecycle commands. | Implemented; no CLI session chat surface |
| Operations | Graceful API shutdown, tracing filter, bounded request/turn/rate limits, schema migration through SQLite v18. | Partial |
| Deployment | No Dockerfile, compose file, systemd unit, Windows service wrapper, deployment runbook, or backup/restore command/script is present in the repository. | **Gap — V1 blocker** |
| Readiness/diagnostics | 2D.17 adds public dependency-aware `/ready`, authenticated session/turn/recovery inspection, private memory search, stable safe error codes, and `X-Request-Id`. | Implemented on PR #13 branch; Ubuntu/Windows CI green; security re-review pending |
| Release verification | GitHub Actions runs formatting, full workspace tests, and Clippy on Ubuntu/Windows. PR #10 passed GitGuardian and Greptile Security; post-merge run #53289555186 passed both OS jobs. | Baseline green |

### Verified limitations to address

1. **Tool runtime integration is now complete.** PR #12 wires the governed read-only Tool Engine to REST and SSE conversations. The configured `memory.search` tool is private-agent scoped and deny-by-default.
2. **The API is a single-operator interface.** One configured agent profile and one bearer token protect all conversations. This is acceptable for V1 only when deployment and documentation clearly state the trust boundary.
3. **Memory administration remains intentionally conservative.** 2D.17 adds bounded read-only private-agent search; import/export, source trust, lineage, and lifecycle decisions remain operator-controlled through CLI. No memory mutation route is in V1.
4. **Conversation and maintenance storage consistency is enforced.** When both are enabled, 2D.16 configuration validation requires their normalized SQLite paths to match.
5. **Operational recovery is not release-ready yet.** Core recovery primitives and CLI commands exist, but there is no documented, tested end-to-end operator procedure for backup, restore, upgrade, interrupted SSE turn recovery, and tool uncertainty.
6. **README onboarding is stale.** The current-foundation section still describes the API as health-only and the provider section says later-completed streaming/memory work is deferred. The default example disables the conversation API; startup instructions must explain opt-in configuration.

## 3. Remaining V1 milestones

Each item below is one independent PR created directly from the latest `main`. No stacked PRs. Merge only after Ubuntu, Windows, security checks, and any new release-specific tests are green.

### 2D.16 — API Tool Runtime Integration

**Goal:** Make the already-built governed read-only Tool Engine available to real API conversations without granting model-discovered side effects.

**Implementation status:** **Complete.** PR #12 merged directly to `main`; post-merge CI run #53299262755 passed Ubuntu and Windows.

Acceptance criteria:

- API host constructs and wires `ToolRegistry`, `ToolEngine`, and `AgentToolUseService` into both non-streaming and streaming ConversationService paths.
- Register a small, explicit set of native read-only tools (start with a useful memory-search/read capability); do not add shell, arbitrary file, unrestricted network, or dynamic-code tools.
- Discovery and execution are both deny-by-default and require an explicit host allowlist bound to the configured agent.
- Durable SQLite audit, tool-batch checkpoints, and tool-result checkpoints are used by the API host.
- Model-visible tool inputs/outputs and per-turn limits remain bounded; side-effecting tools remain excluded.
- Integration tests exercise tool discovery, authorization denial, successful read-only execution, streamed status events, and resume after a completed checkpoint.
- If conversation and maintenance are both enabled, startup rejects different effective SQLite database paths, or both subsystems are explicitly wired to one shared store.
- Existing text-only turns and API contracts remain backward-compatible.

**Exit condition:** a real API request can use an allowlisted read-only native tool, with durable audit/checkpoint behaviour, and cannot invoke a side-effecting handler.

### 2D.17 — Operator Surface and Readiness

**Goal:** Give the single trusted operator enough visibility to diagnose and control a running V1 instance without direct database inspection.

**Implementation status:** In progress on branch `feat/2d17-operator-readiness-surface`; count it complete only after merge and post-merge CI passes.

Acceptance criteria:

- Add a dependency-aware `/ready` endpoint distinct from public process `/health`.
- Add bounded session listing/detail and turn-status/recovery inspection endpoints, all behind the existing bearer boundary.
- Add bounded read-only memory search/inspection scoped to the host-selected agent; Shared memory is excluded from the V1 operator endpoint.
- Return stable safe error codes and request/turn correlation IDs without leaking prompts, keys, raw provider errors, or database paths.
- Expose current config mode and dependency status without disclosing secrets.
- Document the single-operator security model and the limits of in-memory IP rate tracking behind reverse proxies.
- Add integration tests for readiness failure, session/turn inspection, memory namespace isolation, and error redaction.

**Exit condition:** an operator can tell whether the API is ready, inspect sessions/turns, and verify retrieved memory through authenticated bounded endpoints.

### 2D.18 — Data Operations and Deployment Runbook

**Goal:** Make an existing installation recoverable and repeatably deployable.

Acceptance criteria:

- Add a tested SQLite backup operation that safely handles the configured journal/WAL mode; add restore/verification instructions or a CLI command.
- Verify backup/restore against populated data including sessions, messages, pending turns, memory, source governance, lifecycle records, snapshots, and tool checkpoints.
- Document schema upgrade from supported legacy schema versions through current schema v18, including pre-upgrade backup and rollback boundaries.
- Provide a supported deployment recipe for the chosen V1 host target, plus local Windows start/stop instructions. Include secret injection, file permissions, TLS reverse proxy, bind address, logs, and graceful shutdown.
- Document data directory, database file, backup locations, retention, and what data is not encrypted by the application.
- Ensure conversation and maintenance services use the same database when sharing memory.
- Add a first-run configuration check that rejects placeholder model IDs and unsafe or conflicting settings.

**Exit condition:** a clean machine can be configured and started from the runbook, and a populated database can be backed up and restored with integrity checks passing.

### 2D.19 — V1 End-to-End Acceptance and Release Hardening

**Goal:** Verify the complete V1 workflow at process boundaries, not only isolated unit adapters.

Acceptance criteria:

- Process-level smoke test: start API, authenticate, create session, run normal turn, stream turn, list history, restart process, and confirm persistence.
- Interrupt an SSE stream, wait for the worker lease/recovery boundary, retry with the same turn/message IDs, and verify the durable memory snapshot is reused.
- Run a read-only tool turn and verify authorization, audit/checkpoint records, and recovery semantics.
- Verify memory import preview versus explicit apply, source-trust enforcement, and memory lifecycle review/decision behaviour.
- Verify backup/restore and schema migration on realistic populated fixtures.
- Add bounded load/resource tests for concurrent turns, large inputs, slow providers, rate limits, disconnects, and shutdown.
- Review all security findings; no unresolved high/medium findings and no unresolved review threads.
- CI green on Ubuntu and Windows; GitGuardian and Greptile Security pass.
- Update README, architecture, config examples, release notes, and a concise V1 operator runbook.

**Exit condition:** every checklist item in section 4 is checked, the end-to-end smoke suite passes, and the release commit is tagged as V1.

## 4. V1 release checklist

### Functional

- [ ] Fresh install validates configuration and starts the API with one configured agent/provider.
- [ ] Authenticated session create, normal turn, SSE turn, and bounded history all work.
- [ ] Model uses only host-allowlisted read-only tools.
- [ ] Tool audit/checkpoints persist and recover without duplicate execution.
- [ ] Memory context is agent-scoped, bounded, labeled untrusted, and snapshotted per turn.
- [ ] Memory import requires preview/trust/explicit confirmation; lifecycle decisions remain explicit.
- [ ] Pending turn recovery and stable-ID retry are documented and tested.
- [ ] Conversation and maintenance use the intended same SQLite file.

### Security

- [ ] No secret in source, logs, example TOML, or checked-in fixtures.
- [ ] Remote providers use HTTPS; redirects cannot forward credentials to an untrusted host.
- [ ] Conversation endpoints require authentication; agent/namespace is host-selected.
- [ ] Model-discovered tools are read-only, allowlisted, schema-validated, bounded, and audited.
- [ ] Request, body, memory, tool, history, and rate limits have tests.
- [ ] Reverse proxy/TLS and SQLite file/backup permissions are documented.
- [ ] Security checks have no unresolved high/medium findings.

### Data and recovery

- [ ] Backup and restore are exercised on a populated v18 database.
- [ ] Migration tests cover supported old schemas through v18.
- [ ] Interrupted turn, stale worker, tool checkpoint, and unknown execution procedures are tested/documented.
- [ ] No automatic replay of uncertain external side effects.
- [ ] Memory snapshot content is protected with conversation data.

### Operations and release

- [ ] `/health` and `/ready` have clear, tested semantics.
- [ ] Startup, shutdown, logs, configuration, secrets, backup, restore, and upgrade runbooks are complete.
- [ ] Ubuntu and Windows formatting, workspace tests, and Clippy pass.
- [ ] GitGuardian and Greptile Security pass.
- [ ] No unresolved PR review threads or required checks.
- [ ] README matches the actual API/CLI behaviour.
- [ ] V1 version/tag and release notes are published.

## 5. Estimate and confidence

**Remaining planning estimate: approximately 1.5–3 weeks of part-time implementation** for 2D.17–2D.19, assuming each PR stays within the defined scope and does not uncover a major backup/restore or recovery redesign. The original 2–4 week range for 2D.16–2D.19 was the baseline estimate; 2D.16 is now merged.

Confidence remains medium-low until backup/restore and process-level recovery are exercised. This is a planning range, not a delivery commitment. See `docs/roadmap/astra-core-v1-progress.md` for the milestone timeline.

A milestone is complete only when its PR is merged to `main` and the post-merge Ubuntu/Windows CI run passes. Do not count work on an open branch as completed V1 scope.

## 6. Current repository state

- Main: `a3b33665118b4f0df415175ad378e12f8976307ca8982131dcaeffcce272848a` (2D.16 merge commit).
- Last merged feature: PR #12, API Tool Runtime Integration (2D.16), merged 2027-01-02.
- Post-merge CI: run #53299262755 — completed successfully on Ubuntu and Windows.
- Open PR: #13 — Operator Surface and Readiness (2D.17), base `main`, branch `feat/2d17-operator-readiness-surface`.
- 2D.17 CI run #53306078460 passed on Ubuntu and Windows; GitGuardian passed. A P1 cross-agent cursor finding was fixed, regression-tested, replied to, and its review thread resolved; refreshed Greptile security review is pending.
- SQLite schema version: 18.
- Current implementation milestone: 2D.17 — Operator Surface and Readiness (implementation and CI green on PR #13; security refresh/merge pending).
- Current timeline: `docs/roadmap/astra-core-v1-progress.md` (1 of 4 final V1 milestones complete; 2D.17 in progress).
