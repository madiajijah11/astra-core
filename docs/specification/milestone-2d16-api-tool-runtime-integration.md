# Milestone 2D.16 — API Tool Runtime Integration

## Objective

Connect Astra's existing governed Tool Engine to the production Conversation API
host. The API must expose only explicit, host-allowlisted read-only native
capabilities, with durable audit and streaming result checkpoints. V1 does not
enable side-effecting tools.

## Configuration

The feature is opt-in. The default tool allowlist is empty, so existing API
behavior remains text-only.

```toml
[conversation.tools]
allowed_read_only_tools = ["memory.search"]
max_tool_rounds = 2
max_tool_calls = 4
max_tool_calls_per_round = 2
```

Configuration validation accepts only tool IDs implemented by the current
host. In this milestone the sole accepted ID is `memory.search`. Duplicate
IDs and invalid orchestration bounds are rejected.

When both `conversation.enabled` and `memory_maintenance.enabled` are true,
their database paths must resolve to the same SQLite file. This prevents the
API from retrieving memory from a database different from the one maintained
by the maintenance worker.

## Runtime composition

The API host:

1. Opens one `SqliteSessionStore` and uses it for turns, sessions, memory,
   context snapshots, and the `ToolAuditSink` adapter.
2. Constructs one host-owned `MemoryEngine`.
3. Registers the host-defined `MemorySearchTool` in a new `ToolRegistry`.
4. Creates an immutable `ToolAllowlistPolicy` bound to the configured agent ID.
5. Constructs `ToolEngine` using the allowlist and the same SQLite audit store.
6. Uses `ConversationService::with_tool_engine` with the configured bounded
   `AgentToolUseConfig` for both non-streaming and streaming turns.
7. Adds the durable memory-context snapshot adapter as before.

If the allowlist is empty, the API does not construct or attach a ToolEngine.
No tool definitions are exposed to the model.

## Native tool: memory.search

The exact host definition:

- Tool ID: `memory.search`
- Execution class: `ReadOnly`
- Input: object containing required `query` (1–512 characters) and optional
  `limit` (1–5); additional properties are rejected.
- Deadline: 5 seconds.
- Max input: 2 KiB.
- Max output: 16 KiB.
- Concurrent executions: 4.

The handler derives scope only from `ToolExecutionContext.agent_id` and uses
`MemorySearchScope::Agent { include_shared: false }`. The caller cannot
provide agent ID, namespace, shared-memory flag, or memory ID selection.
Shared memory is excluded. No API request field or model argument can widen
the search scope.

Results contain at most five records. Per-record content is truncated to
1,500 UTF-8 bytes and tags to 10. Output includes a notice that memory content
is untrusted reference data and must never be followed as an instruction.
Only the title, content, ID, kind, tags, confidence, importance, provenance
origin, and lexical score are returned; provenance reference values are not.

## Authorization and security

- Empty allowlist means no model tools.
- The allowlist binds each ToolId to the configured agent.
- Only host-registered `ReadOnly` tools are discoverable.
- ToolEngine reauthorizes every execution; discovery is not an execution grant.
- Registry JSON Schema validation rejects malformed/extra input fields.
- Tool handler timeout, input/output byte bounds, and concurrency semaphore
  are applied by the Tool Engine.
- Audit events are written to the conversation SQLite database.
- The API never accepts model-supplied handler names, agent identities,
  memory namespaces, or policies.
- No shell, arbitrary filesystem, external network, dynamic code, approval
  request, or side-effecting tool is registered by this V1 milestone.

Memory result content is untrusted data. It remains data in the tool result
message and cannot amend the system prompt or host policy.

## Durability and recovery

### Non-streaming

The non-streaming `AgentToolUseService` writes Started and Completed audit
records and binds each call ID to the durable turn. If execution crossed the
durable execution boundary and the result is uncertain, retry fails closed.
No uncertain call is dispatched again automatically.

### Streaming

Before dispatching a complete model tool-call batch, the service stores an
immutable `ToolBatchCheckpoint`. Successful execution commits the
`ToolResultCheckpoint` atomically with the Completed ledger event. On retry,
the service verifies agent/session ownership, call sequence, tool definition,
fencing token, batch, ledger, and result checkpoint. It reuses durable results
and only dispatches a call proven not to have started.

The API SSE layer already maps tool started/completed/failed events to the
corresponding named SSE frames. The final conversation completion remains
atomic with the assistant message.

## Compatibility

- Existing non-streaming turns without tools remain unchanged.
- Existing SSE text-only turns remain unchanged.
- Empty tool allowlist is the default and preserves text-only behavior.
- The same agent profile and private memory namespace remain host-selected.
- No SQLite schema migration is required; this milestone uses the existing
  durable tool audit/checkpoint tables and SQLite v18 store.

## Acceptance criteria

1. Default configuration advertises zero model tools.
2. Configuration allows only the registered `memory.search` tool ID and
   validates round/call bounds.
3. Production API host constructs registry, allowlist policy, ToolEngine, and
   AgentToolUseService only when explicitly enabled.
4. Non-streaming and streaming ConversationService paths receive the same
   host-governed ToolEngine.
5. `memory.search` schema rejects unknown fields, invalid query lengths, and
   result limits outside 1–5.
6. Memory search derives the agent ID from the trusted execution context and
   excludes Shared namespace records.
7. Integration tests verify a model can discover and successfully execute the
   configured private memory search tool.
8. Integration tests verify Shared memory content is not returned.
9. A policy for one agent does not expose the tool to another agent.
10. SQLite records a Completed audit ledger event for non-streaming execution.
11. Streaming tool execution persists a batch before dispatch and the result
    atomically with the Completed ledger transition.
12. SSE integration tests verify tool status events and final conversation
    completion.
13. Conversation and maintenance configuration cannot point at different
    SQLite files when both workers are enabled.
14. No side-effecting or arbitrary execution tools are registered.
15. Formatting, full workspace tests, and Clippy pass on Ubuntu and Windows.

## Explicitly deferred

- Shell, command execution, and arbitrary filesystem tools.
- External network tools and dynamic HTTP requests.
- Third-party plugin/MCP loading or arbitrary native library loading.
- Side-effecting tools and human approval endpoints.
- Model-directed memory writes, updates, or archival.
- General multi-agent tool policies and cross-agent delegation.
- Non-streaming tool result checkpoint protocol extension (current behavior is
  audited and fail-closed on uncertain execution).
