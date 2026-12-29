# Milestone 2C.4 — Native Tool Engine and Governed Execution

## Objective

Introduce an Astra-owned, provider-neutral tool execution subsystem. It defines
how tools are described, registered, validated, authorized, invoked, bounded,
and audited. The subsystem must be usable by native Astra components and future
adapters without requiring an external agent framework.

This milestone establishes a safe execution boundary. It does **not** yet allow
the model to request tools automatically, and it does not ship arbitrary command,
browser, filesystem, or network access.

## Position in the roadmap

The existing Agent Engine owns model execution. The ConversationService owns
durable conversation turns. The Tool Engine is a separate core subsystem that
owns tool discovery and governed execution.

The separation is intentional:

- A provider adapter translates model protocols; it does not execute tools.
- The Agent Engine executes model requests; it does not own tool permissions.
- The ConversationService persists conversation turns; it does not grant tool
  authority.
- The Tool Engine receives an explicit invocation and decides whether that
  invocation may run.
- A later bounded tool-use orchestration milestone will connect model-produced
  tool calls to this engine.

## Scope and non-goals

### In scope

- Validated tool and tool-call identifiers.
- Provider-neutral tool definitions and JSON input contracts.
- An in-memory native tool registry with duplicate-registration protection.
- An asynchronous handler contract and dispatcher.
- JSON input validation before a handler is invoked.
- Agent-aware policy evaluation with deny-by-default behavior.
- Explicit allow, deny, and approval-required policy outcomes.
- Execution deadlines, input/output size limits, and bounded concurrency.
- Sanitized execution outcomes and an audit-sink port.
- Cancellation and side-effect semantics documented and tested.
- Unit tests with in-process mock handlers and policy implementations.

### Explicitly out of scope

- Model tool-call protocol changes or automatic model-to-tool loops.
- Built-in shell, PowerShell, terminal, arbitrary code, filesystem, browser,
  scraper, or unrestricted network tools.
- MCP, plugin, or third-party connector adapters.
- Human approval UI, approval inbox, or remote approval service.
- Durable tool execution ledger, cross-process locking, exactly-once execution,
  automatic retries, and scheduled tool jobs.
- Multi-agent delegation, parallel agent planning, or memory retrieval.
- A sandbox for untrusted native code. A policy decision is not a process or
  operating-system sandbox.

## Core contracts

The implementation belongs in `crates/astra-core`, initially as a dedicated
`tools` module. It must not introduce a dependency from astra-core to a provider
crate, storage adapter, operating-system command runner, or external agent
runtime.

### Identifiers and definitions

- `ToolId`: validated, stable tool identifier.
- `ToolCallId`: validated identifier for one requested invocation. Callers must
  reuse it when they are deliberately retrying the same logical call.
- `ToolDefinition`: immutable registration metadata containing the tool ID,
  display name, concise description, input JSON Schema, execution classification,
  timeout, input-size limit, output-size limit, and per-tool concurrency limit.
- The initial input contract is a JSON object. The schema must be a valid object
  schema and must be checked by the engine before dispatch. Unknown fields should
  be rejected unless a definition explicitly permits them.
- Definitions contain no credentials, environment values, filesystem paths,
  or ambient capabilities.

Execution classification distinguishes at least read-only operations from
side-effecting operations. It is metadata for policy and audit; it is not proof
that a handler is harmless.

### Handler contract

A native handler implements an asynchronous, provider-neutral contract:

- Exposes one validated `ToolDefinition`.
- Receives a `ToolExecutionContext` containing the agent ID, optional session
  context, and stable tool-call ID.
- Receives validated JSON input.
- Returns structured JSON output or an internal error.
- Does not log input, output, credentials, or secret-bearing diagnostics by
  default.
- Must not spawn untracked background work. It should propagate cancellation
  to its underlying operation where possible.
- A side-effecting handler should use the stable call ID as an idempotency key
  wherever the downstream system supports one.

The engine normalizes handler errors to bounded safe failure categories. Raw
handler diagnostics are not returned as model-visible tool output and are not
written to the audit record.

### Registry

The first registry is in-memory and process-local.

- Duplicate ToolIds are rejected.
- The definition and handler are registered as one unit.
- Registry locks are held only while resolving/cloning a handler; no registry
  lock is held during policy evaluation or handler execution.
- A registered definition is immutable for the lifetime of that registration.
- Missing tools fail before policy evaluation or handler invocation.
- Tool discovery returns definitions only; it never executes a handler.

### Policy and authorization

Every invocation passes through a policy port before execution. Policy receives
the tool definition and the minimum invocation context needed to make a decision,
including the requesting agent identity and execution classification.

The policy result is one of:

- `Allow`: proceed to execution.
- `Deny`: reject without invoking the handler.
- `RequireApproval`: reject as approval-required in this milestone. It must
  never be silently downgraded to Allow.

The default policy denies every tool. An explicit allowlist policy may be used
for tests and trusted local configurations. Policy evaluation errors fail closed.
There is no implicit trust based solely on a tool being registered or on an
agent being authenticated.

Human approval is a future workflow. Until it exists, `RequireApproval` means
the invocation is not executed.

### Dispatch and execution bounds

The dispatcher follows this order:

1. Validate the invocation identifiers and requesting agent.
2. Resolve the registered tool.
3. Validate that the input is a JSON object and conforms to its declared schema.
4. Enforce the input byte limit.
5. Evaluate policy; only `Allow` may continue.
6. Acquire the tool's bounded-concurrency permit.
7. Record a sanitized `Started` audit event. If the audit sink cannot record
   the start, fail closed and do not invoke the handler.
8. Execute the handler under the definition's deadline.
9. Enforce the serialized output byte limit and normalize the result.
10. Record a sanitized terminal audit event.

The engine does not retry a handler automatically. A timeout drops the handler
future; handlers must propagate cancellation to external work. For side-effecting
operations, a timeout or caller cancellation can leave the external outcome
unknown. The engine must not claim that a timed-out side effect was rolled back.

The first version provides process-local concurrency limits only. It does not
claim cross-process admission control or durable exactly-once semantics.

### Audit contract

The audit sink is an Astra-defined port. The initial implementation may be
in-memory for tests, while keeping the contract suitable for a durable adapter
later.

Audit records contain only bounded metadata such as:

- Tool-call ID, tool ID, requesting agent ID, and optional session ID.
- Started/completed/denied/failed outcome.
- Sanitized failure category and elapsed duration where available.
- Timestamp.

Raw input, output, prompt content, credentials, environment variables, and
unredacted handler errors are excluded by default. A started record without a
terminal record represents an interrupted or unknown outcome; it must never be
interpreted as successful completion.

## Security requirements

1. Deny by default; no execution path may bypass policy.
2. Policy evaluation errors and audit-start failures fail closed.
3. Registration alone never grants permission.
4. Enforce schema, input-size, output-size, timeout, and concurrency limits
   before returning a successful result.
5. Never expose raw handler errors or secret-bearing diagnostics to the model.
6. Do not add built-in shell, browser, filesystem, or unrestricted network
   handlers in this milestone.
7. Do not treat the policy layer as a sandbox. Only trusted native handlers may
   be registered until a separate sandbox design exists.
8. Do not promise exactly-once side effects. The call ID is an idempotency hint
   for handlers and downstream systems, not a durable engine guarantee.
9. Keep provider credentials and tool secrets outside tool definitions, audit
   records, and model-visible outputs.

## Implementation slices

### 2C.4.1 — Tool domain, schema contract, and registry

- Validated ToolId and ToolCallId.
- ToolDefinition and execution classification.
- JSON Schema input validation.
- Async native handler contract.
- In-memory registry with duplicate protection and definition listing.
- Tests for identifier/definition validation, invalid schemas and inputs,
  duplicate registration, unknown tools, and registry concurrency.

### 2C.4.2 — Policy-gated dispatcher

- Tool policy port and explicit Allow/Deny/RequireApproval outcomes.
- Default-deny and allowlist policy implementations.
- Bounded dispatcher with per-tool concurrency and execution timeout.
- Input/output size enforcement.
- Sanitized normalized execution results and failure categories.
- Audit sink port with fail-closed start recording.
- Tests for policy denial, approval-required behavior, policy errors, audit errors,
  timeout, cancellation, output limits, concurrent calls, and safe audit records.

### 2C.4.3 — Agent-facing tool context preparation

This slice may expose authorized tool definitions to an orchestration layer,
but it does not yet execute model-requested tool calls. Model protocol mapping
and the bounded model/tool/model loop remain a separate milestone.

## Acceptance criteria

1. A tool cannot execute unless it is registered and policy returns Allow.
2. Default policy rejects all tools.
3. Invalid identifiers, definitions, schemas, and input payloads are rejected
   before handler invocation.
4. Duplicate tool IDs cannot overwrite an existing handler.
5. Approval-required invocations are not executed.
6. Tool execution respects timeout, input/output limits, and per-tool concurrency.
7. Registry locks are not held across asynchronous handler execution.
8. Raw handler errors and invocation payloads do not leak into audit records or
   normalized failure responses.
9. A failed audit-start write prevents handler invocation.
10. Handler cancellation and side-effect uncertainty are documented and tested.
11. No shell, browser, arbitrary filesystem, MCP, or external framework dependency
    is introduced.
12. The workspace remains provider-agnostic and validates on Windows and Linux.

## Validation

Run the repository validation script on Windows:

```powershell
.\scripts\validate.ps1
```

CI must also pass formatting, the complete workspace test suite, and Clippy with
warnings denied on the pinned Rust toolchain.

## 2C.4.1 implementation status

Implemented in `crates/astra-core/src/tools.rs`:

- Validated `ToolId` and `ToolCallId` values with bounded ASCII identifiers.
- Immutable `ToolDefinition` metadata and `ToolExecutionClass` classification.
- JSON Schema Draft 2020-12 compilation and validation using the `boon` validator.
- Schema compilation uses an in-memory resource and a loader with no external
  schemes registered. In-document references are supported; file and network
  references are rejected.
- The schema is compiled at registration and reused for input validation.
- `ToolExecutionContext` and the async `ToolHandler` contract are provider-neutral.
- `ToolRegistry` stores definition, compiled schema, and handler as one
  registration; duplicate IDs are rejected.
- Registry discovery returns cloned definitions only. It does not expose handlers
  for direct execution.
- Input must be a JSON object, match the declared schema, and stay within the
  definition's byte limit.

The registry does not dispatch handler calls. Policy authorization, output-size
enforcement, timeout, concurrency permits, and audit events remain in 2C.4.2.

### 2C.4.1 GitHub Actions validation record

Validated on Linux using Rust 1.100.1:

- Formatting: passed.
- Workspace tests: passed, **87 tests total**:
  - API: 1
  - astra-core: 59
  - provider adapter: 7
  - SQLite adapter: 20
- Clippy with warnings denied: passed.
- Workflow run #75: [CI run](https://github.com/madiajijah11/astra-core/actions/runs/52543753136).

Windows local validation is pending for this slice.

## 2C.4.2 implementation status

Implemented in `crates/astra-core/src/tools.rs`:

- `ToolPolicy` contract with explicit `Allow`, `Deny`, and
  `RequireApproval` decisions.
- `DefaultDenyToolPolicy` denies every invocation.
- `ToolAllowlistPolicy` grants only explicit agent/tool pairs.
- Policy failures and policy deadlines fail closed.
- `ToolEngine` dispatch validates the invocation and input, applies policy,
  acquires a bounded per-tool semaphore, records audit `Started`, and invokes
  the handler under the tool deadline.
- `RequireApproval` is rejected as approval-required in this milestone; it is
  never treated as approval.
- Input and output byte limits are enforced. Tool definitions also have bounded
  timeout, size, and concurrency values.
- Handler, policy, and audit diagnostics are normalized to safe error codes.
  Raw inputs, outputs, credentials, and handler diagnostics are excluded from
  audit events.
- Audit start failure prevents handler invocation. Completion-audit failure
  reports that execution has already started.
- Handler timeout and caller cancellation drop the in-process handler future.
  A started side effect may still have an unknown external outcome; no rollback
  or exactly-once guarantee is claimed.
- Per-tool concurrency is process-local. The in-memory audit sink is a testing
  and local-development implementation, not a durable ledger.

### 2C.4.2 GitHub Actions validation record

Validated on Linux using Rust 1.100.1:

- Formatting: passed.
- Workspace tests: passed, **99 tests total**:
  - API: 1
  - astra-core: 71
  - provider adapter: 7
  - SQLite adapter: 20
- Clippy with warnings denied: passed.
- Caller-cancellation coverage verifies that cancelling after handler start
  drops the handler future and leaves a `Started` audit event without a false
  terminal success.
- Workflow run #86: [CI run](https://github.com/madiajijah11/astra-core/actions/runs/52546423455)
  passed formatting, all **99 workspace tests**, and Clippy with warnings
  denied using Rust 1.100.1.

Windows local validation is pending for 2C.4.1 and 2C.4.2.
