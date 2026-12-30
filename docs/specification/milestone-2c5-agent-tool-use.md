# Milestone 2C.5 — Bounded Agent Tool-Use Orchestration

## Objective

Connect the native Agent Engine to the governed Tool Engine through a bounded,
provider-neutral, sequential model/tool/model loop. A model must never gain tool
execution authority merely because a handler is registered or its definition is
visible. Side-effecting tools remain unavailable to model discovery after 2C.7;
approval is only a trusted-host execution path.

## Scope

- Provider-neutral function definition, function call, tool result, and completed
  tool-exchange contracts.
- Policy-aware tool discovery that exposes only explicitly approved read-only
  definitions to the model.
- Provider-facing alias mapping that keeps Astra ToolIds internal.
- Strict validation of model-returned call identifiers, aliases, and JSON object
  arguments before dispatch.
- Sequential execution through ToolEngine, including a fresh policy check for
  every invocation.
- Bounded loop rounds, total calls, calls per response, exposed definitions, and
  total execution time.
- Non-streaming Chat Completions function-tool mapping in the OpenAI-compatible
  adapter.
- Optional ConversationService integration for durable non-streaming turns.
- Mock provider and native handler tests; provider request/response mapping tests.

## Explicit non-goals

- Streaming tool calls.
- Parallel tool execution.
- Side-effecting tools exposed to the model.
- Human approval UI or remote approval services.
- Durable tool execution ledger, exactly-once effects, or cross-process recovery.
- Automatic retries.
- MCP or third-party connector adapters.
- Multi-agent planning, delegation, or memory retrieval.

## Architecture

`AgentToolUseService` is an orchestration layer, not a second agent runtime.
The Agent Engine remains responsible for one provider request at a time. The Tool
Engine remains the only execution gateway for native handlers.

The service flow is:

1. Resolve the agent and its total profile timeout.
2. Ask ToolEngine for read-only definitions that the current policy explicitly
   permits the agent to discover.
3. Assign stable provider-safe aliases for that run and keep the alias-to-ToolId
   mapping private to the orchestrator.
4. Send the current request, bounded conversation history, tool definitions,
   and completed prior tool exchanges to the provider through ModelProvider.
5. If the response contains no tool calls, require non-empty final assistant text.
6. If it contains calls, validate the entire batch before executing the first:
   call IDs must be valid and unique, aliases must have been advertised, and
   arguments must be JSON objects.
7. Execute calls sequentially through ToolEngine. ToolEngine rechecks policy,
   schema, input size, concurrency, deadline, and audit-start requirements.
8. Return normalized results to the model as a completed tool exchange and
   continue until a final response or a bound/failure is reached.

The OpenAI-compatible provider translates the neutral contracts to function
definitions, assistant tool-call messages, and tool result messages. It parses
function arguments as JSON objects and rejects unsupported tool-call variants.
Streaming requests containing tool definitions/exchanges fail explicitly rather
than silently dropping the tool context.

## Bounds

Default configuration and absolute ceilings:

| Bound | Default | Maximum |
|---|---:|---:|
| Tool rounds | 4 | 8 |
| Total tool calls | 8 | 32 |
| Calls per model response | 4 | 8 |
| Exposed tool definitions | 32 | 32 |

The outer service timeout is the registered agent profile's timeout. Each
ToolEngine invocation has its own timeout, input/output byte caps, concurrency
limit, authorization check, and audit requirements.

## Authorization and safety

- ToolPolicy discovery defaults to false (deny).
- The allowlist policy exposes a definition only for an explicit agent/tool pair.
- Discovery does not grant execution authority; ToolEngine re-authorizes calls.
- Only tools classified ReadOnly are offered. SideEffecting definitions are
  filtered even when explicitly allowlisted.
- The first implementation executes calls sequentially.
- No automatic retry is performed. A failure after execution starts aborts the
  loop because an external outcome may be uncertain.
- Safe denials and invalid inputs that have not started execution may be returned
  as bounded normalized JSON tool errors.
- Provider/model-visible errors never contain raw handler or policy diagnostics.
- The service does not add shell, browser, file, or unrestricted network tools.

## ConversationService integration

The existing `ConversationService::with_config` remains text-only.
`ConversationService::with_tool_engine` is an explicit opt-in that installs
AgentToolUseService for the non-streaming `run()` path. The final assistant
response is committed through the existing atomic durable turn completion
operation. Failures mark the pending turn failed through the existing safe failure
code path.

At the completion of Milestone 2C.5, the `run_stream()` path was text-only.
Milestone 2C.8 later adds an explicit streaming tool-use path when the
ConversationService is constructed with ToolEngine. The plain constructor and
the text-only provider path remain unchanged. See the 2C.8 specification for
fragment assembly, cancellation, and fail-closed replay semantics.

## Acceptance criteria

1. Model tool contracts are provider-neutral and include tool definitions,
   function calls, tool results, and completed exchanges.
2. A tool definition is exposed only when discovery policy explicitly permits it.
3. Only ReadOnly tools are exposed to the model.
4. Tool call IDs are valid and unique across one orchestration run.
5. The complete batch is validated before the first dispatch.
6. Only aliases advertised to the model are accepted.
7. Every execution goes through ToolEngine and is re-authorized.
8. Tool calls execute sequentially and respect the configured total timeout.
9. Round/call/definition bounds are enforced before additional calls are dispatched.
10. The provider adapter maps function schemas, assistant tool calls, and tool
    results correctly; malformed argument JSON and unsupported call types fail.
11. Existing ConversationService construction and text-only streaming semantics
    remain unchanged.
12. The optional ConversationService tool-use path persists only the final
    assistant response through atomic durable turn completion.
13. No automatic retry, parallel tool execution, side-effect tools, or unbounded
    model/tool loop is introduced.
14. Linux and Windows CI pass formatting, workspace tests, and Clippy with warnings
    denied on the pinned toolchain.

## Validation

The CI workflow executes the same checks on Ubuntu latest and Windows Server 2022:

```bash
cargo fmt --all -- --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

