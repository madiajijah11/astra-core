# Milestone 2D.14 — Authenticated Conversation HTTP API

## Objective

Make Astra's durable conversation engine usable through the API host. Compose
the configured agent profile, OpenAI-compatible provider, SQLite session store,
read-only memory context engine, and 2D.13 durable memory-context snapshot
adapter into one authenticated HTTP service.

The API is opt-in and remains disabled by default. The configured profile is
selected by the trusted host, not by request JSON.

## Configuration

Add `[conversation]` to `config/astra.example.toml`:

```toml
[conversation]
enabled = true
database_path = "data/astra.sqlite"
agent_profile_path = "config/agents/assistant.example.toml"
provider_config_path = "config/providers/openai-compatible.example.toml"
api_token_env = "ASTRA_API_TOKEN"
history_turn_limit = 20
```

- `enabled`: explicit opt-in; default false.
- `database_path`: SQLite database for sessions, turns, messages, memories,
  and memory-context snapshots. Hosts may point this at the same file used by
  memory maintenance.
- `agent_profile_path`: one host-selected agent profile.
- `provider_config_path`: non-secret OpenAI-compatible provider configuration.
- `api_token_env`: environment variable holding a deployment Bearer token.
  The token must contain at least 32 printable ASCII bytes.
- `history_turn_limit`: number of recent completed turns included in the next
  model request, from 1 to 100.

The agent profile's `model.provider` must exactly match the provider config's
`provider_id`. Provider API keys remain in the environment under the provider
config's `api_key_env`; they are never stored in Astra TOML or returned from
the API.

## Runtime composition

When enabled, startup:

1. Loads and validates the configured agent profile and provider config.
2. Verifies that the profile provider ID matches the provider configuration.
3. Loads the provider API key from its configured environment variable and
   registers the provider/profile in `AgentEngine`.
4. Opens the configured SQLite store.
5. Uses that same store for `SessionStore`, `ConversationTurnStore`,
   `MemoryStore`, and `ConversationMemoryContextSnapshotStore`.
6. Builds `MemoryContextEngine` with the existing conservative default bounds.
7. Constructs `ConversationService` with the configured history limit and
   `with_durable_memory_context`.

Startup fails rather than silently disabling the conversation service when a
required profile, provider key, SQLite store, or token is unavailable.

## HTTP contract

All conversation routes require:

```http
Authorization: Bearer <ASTRA_API_TOKEN>
```

`GET /health` remains public and does not reveal whether a conversation token
or provider key is configured.

### Create a session

```http
POST /v1/sessions
Content-Type: application/json
Authorization: Bearer <token>

{
  "session_id": "session-20270102-001",
  "title": "Astra project"
}
```

The host assigns the configured agent ID. The request does not accept an
agent ID, namespace, memory filter, or provider selection. The response is the
durable session record (HTTP 201). Duplicate session IDs return HTTP 409.

### Execute a turn

```http
POST /v1/sessions/session-20270102-001/turns
Content-Type: application/json
Authorization: Bearer <token>

{
  "turn_id": "turn-20270102-001",
  "user_message_id": "message-user-20270102-001",
  "assistant_message_id": "message-assistant-20270102-001",
  "input": "Summarize my Astra architecture."
}
```

The server owns the timestamp and fixed agent identity. The response includes
the persisted completed turn, assistant output, provider/model IDs, finish
reason, optional token usage, and duration.

The caller supplies stable IDs. When the same turn is still Pending, the API
reuses its durable creation timestamp and the core/store verify the exact
existing user-message identity/content. A different session, agent, or user
message ID is rejected. Completed and Failed turns are terminal; the API
returns HTTP 409 and clients can inspect the durable message history instead
of attempting to execute the same turn again.

### Read message history

```http
GET /v1/sessions/session-20270102-001/messages?limit=50&after_sequence=0
Authorization: Bearer <token>
```

- `limit` defaults to 50 and is bounded from 1 to 100.
- `after_sequence` is an optional exclusive cursor.
- The response includes `messages` and `next_after_sequence`.
- Session IDs belonging to a different configured agent are returned as
  Not Found.

## Security boundaries

- Conversation endpoints are deployment-token protected. `/health` remains
  public.
- Bearer token values must come from environment variables and are never logged.
- Provider keys remain in the provider adapter's configured environment variable.
- Agent identity and private memory namespace are host-selected.
- Request bodies are limited to 64 KiB; user input is limited to 32 KiB.
- Fixed-window per-TCP-peer limits: 120 total requests/minute, 10 failed
  authentication attempts/minute, and 20 model turns/minute.
- The in-memory limiter tracks at most 4,096 peer IPs and fails closed when
  that bounded tracker is exhausted.
- Client-supplied forwarded-IP headers are not trusted. When behind a reverse
  proxy, enforce per-client limits at the trusted proxy because all proxied
  requests otherwise share the proxy's socket address.
- Message pagination is capped at 100 entries.
- API error responses do not return raw provider errors, database paths,
  prompts, or credentials.
- The default bind address remains loopback. A deployment exposing the API on
  an untrusted network must terminate TLS at a trusted reverse proxy and
  protect the deployment token.

This is a single-agent, deployment-token boundary, not a per-user authorization
system. It must not be presented as multi-tenant isolation.

## Persistence and recovery

No schema migration is required by this milestone. The API uses the SQLite
schema v18 added in 2D.13. Because the same store implements the turn and
snapshot ports, the service persists the exact memory system message before
the provider call. A pending turn resumed after process interruption uses the
same memory snapshot. Session messages and turn completion retain their
existing atomic store guarantees.

## Acceptance criteria

1. Conversation API is disabled by default and validation bounds enabled config.
2. Agent profile and provider IDs must match.
3. Missing provider API key or bearer token fails startup without exposing the value.
4. Health remains public.
5. Every conversation endpoint rejects missing/incorrect bearer tokens.
6. Session creation always uses the configured host-selected agent.
7. The API never accepts agent ID, memory namespace, or provider selection from
   client request JSON.
8. Turn execution uses stable caller-supplied turn and message IDs.
9. A pending retry reuses its stored turn timestamp and 2D.13 memory snapshot.
10. Completed and Failed turns cannot be executed again.
11. Message history supports bounded exclusive sequence pagination.
12. Body and input sizes are bounded.
13. Errors do not expose prompts, provider diagnostics, or credentials.
14. Per-IP total requests, failed authentication, and model turn limits return
    HTTP 429 when their fixed-window quotas are exhausted.
15. Rate-limit tracking is bounded, per-peer isolated, and does not trust
    forwarded-IP headers.
16. Unit/integration tests cover auth, disabled mode, rate limits, session
    creation, turn execution, and message pagination.
17. Formatting, workspace tests, and Clippy pass on Ubuntu and Windows.

## Explicitly deferred

- Streaming/SSE turn endpoints and client disconnect semantics.
- User accounts, principal IDs, per-user API tokens, RBAC, and multi-tenant
  session/memory namespaces.
- Session listing, archival, sharing, and administration endpoints.
- Tool execution endpoints and client-supplied tool policies.
- Host-authorized memory write or memory management endpoints.
- Provider-specific request fields, model routing, and multiple registered
  agents per API process.
- TLS termination and rate limiting inside the Astra API binary; deployments
  must supply a trusted network boundary.
