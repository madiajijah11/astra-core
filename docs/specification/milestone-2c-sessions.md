# Milestone 2C — Persistent Sessions & Conversation State

## Objective

Add durable, ordered conversation sessions to Astra Core so an agent conversation
can survive application restarts and be resumed without coupling the Agent Engine
to a specific database or provider.

Astra Core continues to own the session domain and orchestration contracts.
Persistence backends are adapters behind an Astra-defined storage interface.

## Design principles

1. **Core-owned contracts:** session and message types plus storage interfaces live
   in `astra-core`; concrete database dependencies stay outside that crate.
2. **Provider agnostic:** persisted conversation state uses normalized roles and
   metadata, never provider-specific request or response objects.
3. **Local-first, portable:** SQLite is the proposed first durable backend for
   single-node Windows and Linux deployments. A future PostgreSQL adapter can
   implement the same storage contract for multi-node deployments.
4. **Explicit conversation ownership:** each session is bound to one registered
   agent ID. A request cannot silently switch the session to another agent.
5. **Ordered and recoverable:** message order is stable and append operations are
   transactional. Reads support pagination rather than requiring the full history.
6. **No secret persistence:** API keys, provider credentials, and environment
   values are never stored in sessions or messages.
7. **No hidden dependency:** Moltis, Hermes Agent, Mnemosyne, and Obsidian remain
   research or migration references only; none is a runtime dependency.

## Proposed architecture

- **Session domain (`astra-core`):** opaque session/message identifiers, session
  metadata, message roles, message sequence, timestamps, and normalized assistant
  execution metadata.
- **SessionStore port (`astra-core`):** asynchronous create/read/list/archive,
  append, and paginated message-read operations. It exposes domain values only.
- **SQLite adapter (separate crate):** schema migrations, transactions, foreign
  keys, WAL mode, bounded busy timeout, and parameterized queries.
- **Conversation service (core-owned):** validates session ownership, loads the
  relevant ordered history, constructs provider-neutral model messages, delegates
  generation to AgentEngine, and persists completed assistant output.
- **API integration:** expose session lifecycle and message-history operations
  only after the store and conversation-service contracts are stable.

The first backend is not allowed to leak SQL rows, SQLite connection types, or
SQLite error types through public `astra-core` interfaces.

## Proposed data model

### Session

- `id`: opaque stable identifier.
- `agent_id`: owning AgentProfile ID.
- `title`: optional user-facing title.
- `status`: active or archived.
- `created_at`, `updated_at`: UTC timestamps.
- `version`: monotonically increasing state version for concurrency checks.

### Conversation message

- `id`: opaque stable identifier.
- `session_id`: owning session.
- `sequence`: monotonically increasing position within the session.
- `role`: initially user or assistant; system instructions are assembled from
  the current AgentProfile and are not copied into every stored turn.
- `content`: normalized text content.
- `created_at`: UTC timestamp.
- Optional assistant execution metadata: provider ID, model ID, finish reason,
  and token usage.

The initial milestone does not persist tool calls, multimodal payloads, hidden
chain-of-thought, or provider-specific raw responses. Those require later explicit
contracts and security review.

## Persistence and consistency requirements

- Creating a session validates that its agent ID is non-empty; service-level
  creation also verifies that the agent is registered.
- A message must reference an existing session.
- Message sequence allocation and insertion happen atomically.
- Concurrent appends to the same session must not produce duplicate sequence values.
- Archived sessions are read-only for new conversation turns.
- Message listing is ordered by sequence and supports cursor/limit pagination.
- Database migrations are versioned and run deterministically.
- Reopening the database after process restart preserves sessions and messages.
- SQLite foreign keys are enabled on every connection; write contention is bounded
  by a configured busy timeout.
- Database paths and configuration are explicit; no credentials are written to
  TOML, source control, logs, or database metadata.

## Execution semantics

A conversation turn must not be reported as successful until its assistant response
has been persisted. The user input and assistant output need a durable turn boundary
so a process interruption or provider failure cannot create a misleading completed
turn. The implementation should choose and document one transactional lifecycle
(pending, completed, failed) before integrating streaming.

For non-streaming execution, the conversation service loads persisted messages,
adds the current user input, invokes AgentEngine, and persists the normalized
assistant result. The system prompt remains sourced from the current profile.

For streaming execution, text deltas are transport events, not separate durable
messages. A completed assistant message is committed only after a valid terminal
completion event. An interrupted stream must leave an explicitly recoverable
incomplete turn, not a falsely completed assistant message.

History loading must be bounded and deterministic. The implementation must not
blindly send an unlimited session transcript to a model. A simple configurable
message window is acceptable for this milestone; advanced token-budgeting and
summarization belong to the future Context/Memory Engine.

## 2C.1 Windows validation record

Validated locally on Windows with Rust/Cargo 1.100.1:

- Formatting: passed.
- Workspace tests: passed, 38 tests total (30 astra-core, 7 provider adapter, 1 API).
- Clippy with warnings denied: passed.
- CLI status: passed; configuration reported valid.
- Example configuration validation: passed.
- Validation script result: `All local validation commands passed.`

This closes the 2C.1 domain and storage-contract slice. The SQLite adapter
(2C.2) is the next implementation slice; it is not included in this validation.

## 2C.1 implementation status

The initial provider-neutral domain and storage port are committed in
`crates/astra-core/src/sessions.rs`:

- Validated `SessionId` and `MessageId` value types.
- Active/archived session metadata with timestamps and a version counter.
- Persistable user/assistant message roles and normalized assistant execution metadata.
- Append inputs with store-assigned, one-based message sequence numbers.
- Bounded session and message pagination (maximum 100 records per page).
- An asynchronous `SessionStore` contract with create, get, list, archive,
  append, and ordered history operations.
- Unit tests using a test-only in-memory implementation, including concurrent
  appends and archival behavior.

This is the storage contract only. No SQLite backend, conversation execution
service, streaming turn recovery, or session HTTP API is implemented yet.
Windows local validation passed; see the 2C.1 validation record above.

## Suggested implementation slices

### 2C.1 — Domain and storage contract

- Session/message identifiers and validated domain types.
- Async SessionStore trait in `astra-core`.
- Session lifecycle and pagination semantics.
- In-memory test implementation.
- Contract tests reusable by every storage adapter.

### 2C.2 — SQLite persistence adapter

- Separate `astra-storage-sqlite` crate using SQLx 0.8.6 to preserve the workspace Rust 1.78 MSRV.
- Versioned schema migration and SQLite WAL configuration.
- Foreign-key enforcement on every pooled connection and configurable busy timeout.
- Transactional message sequencing: reserve the active session row before reading the next sequence and inserting the message.
- Persistence/reopen, metadata round-trip, foreign-key, pagination, archive, and concurrent-append tests.
- File-backed database paths with automatic parent-directory creation.

Implementation is committed and Windows local validation passed; see the 2C.2 record below.

### 2C.2 Windows validation record

Validated locally on Windows using Rust/Cargo 1.100.1:

- Formatting: passed.
- Workspace tests: passed, 47 tests total (30 astra-core, 7 provider adapter, 9 SQLite adapter, 1 API).
- Clippy with warnings denied: passed.
- CLI status: passed; configuration reported valid.
- Example configuration validation: passed.
- Validation script result: `All local validation commands passed.`

SQLite-specific tests verified persistence after close/reopen, nested database directory
creation, schema migration, per-connection foreign-key enforcement, duplicate IDs,
stable session filters, idempotent archival, assistant metadata round-trip, exclusive
message pagination, concurrent sequence allocation, and invalid-option handling.

This completes the 2C.2 local Windows acceptance slice. GitHub Actions is tracked
separately and is not claimed as passing by this record.

## 2C.3 — Conversation-aware execution

- Conversation service connecting SessionStore and AgentEngine.
- Session-to-agent ownership enforcement.
- Bounded history assembly and normalized assistant metadata.
- Durable turn lifecycle for success, failure, and interrupted streaming.
- Tests for end-to-end session execution and restart/resume behavior.

### 2C.4 — HTTP API

- Session create/list/get/archive operations.
- Message history pagination.
- Conversation run and streaming endpoints.
- Request validation, bounded payload sizes, and clear error mapping.
- API tests using a temporary database.

## Acceptance criteria

1. Session domain and storage contracts have no concrete database dependency.
2. SQLite adapter can create, read, archive, and persist sessions across reopen.
3. Messages are append-only, correctly ordered, and transactionally sequenced.
4. Concurrent appends cannot duplicate a session sequence number.
5. History pagination is stable and bounded.
6. Sessions cannot be used with a different agent ID.
7. Failed or interrupted generation is not marked as a completed assistant turn.
8. Streaming completion is persisted only after the terminal completion event.
9. Provider credentials and secrets never enter persistent conversation data.
10. Workspace formatting, tests, and Clippy pass with warnings denied on Windows.
11. API-level tests prove session lifecycle and conversation history behavior.

## Explicitly out of scope

- Multi-agent shared sessions and delegation.
- Cross-device synchronization and multi-node locking.
- PostgreSQL adapter (the storage contract must leave room for it).
- Semantic memory, embeddings, retrieval, and summarization.
- Tool execution history and tool-call loops.
- Audio, image, video, and other multimodal message payloads.
- End-user authentication and multi-tenant authorization.


## Session persistence adapter

The first durable backend is a separate `astra-storage-sqlite` crate implementing
the `SessionStore` port. The core crate must remain database-agnostic.

The workspace declares Rust 1.78 as its minimum. SQLx 0.8.x is selected for this
adapter because its documented MSRV is Rust 1.78; SQLx 0.9.1 raises the MSRV to
Rust 1.94 and would silently violate the workspace compatibility promise.
