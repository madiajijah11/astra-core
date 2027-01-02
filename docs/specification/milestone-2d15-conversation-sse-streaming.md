# Milestone 2D.15 — Conversation SSE Streaming

## Objective

Expose the already implemented provider-neutral `ConversationService::run_stream`
through the authenticated HTTP API. Preserve the non-streaming endpoint and
reuse the same durable session, turn, memory snapshot, authentication, and
rate-limit boundaries.

## Endpoint

```http
POST /v1/sessions/{session_id}/turns/stream
Authorization: Bearer <ASTRA_API_TOKEN>
Content-Type: application/json
Accept: text/event-stream

{
  "turn_id": "turn-20270102-001",
  "user_message_id": "message-user-20270102-001",
  "assistant_message_id": "message-assistant-20270102-001",
  "input": "Explain the Astra Core architecture."
}
```

The body and input limits match the non-streaming endpoint. The configured
agent remains host-selected. A new turn uses a server timestamp; a Pending
turn retry uses the original persisted creation timestamp. Terminal turns are
not streamable again.

The response is `text/event-stream` with:
- `Cache-Control: no-cache, no-transform`
- `X-Accel-Buffering: no`
- Keepalive comments every 15 seconds.

This is a POST response stream for Fetch/readable-stream clients. Browser-native
EventSource is not suitable because it cannot send the required JSON request
body. The non-streaming `POST /turns` endpoint is unchanged.

## SSE event contract

| Event | Data |
|---|---|
| `text_delta` | `{"delta":"..." }` incremental assistant text |
| `tool_execution_started` | Tool ID and display name |
| `tool_execution_completed` | Tool ID, display name, and duration |
| `tool_execution_failed` | Tool ID, display name, safe error code, and execution-started flag |
| `completed` | Persisted turn, full assistant output, provider/model IDs, finish reason, usage, duration |
| `error` | Constant safe error code; never raw provider diagnostics |

The `completed` event is emitted only after the assistant message and turn
have been committed atomically by the existing core/SQLite path. Transient
text/tool events are not durable database records.

## Interruption and recovery

The SSE body owns the core conversation stream. When a client disconnects or
drops the body, the HTTP stream is dropped, which drops the provider stream and
the core's per-session execution guard. If the turn has not emitted terminal
completion, the durable turn remains Pending under its existing fencing lease.

The client may retry by submitting the exact same request again, using the
same turn ID, user-message ID, assistant-message ID, and input. The core reuses
the original turn timestamp and the 2D.13 memory-context snapshot. The existing
worker lease is not bypassed: another worker can claim the turn after the
previous lease expires (agent timeout plus the existing lease safety margin).
Clients should use bounded exponential backoff if a retry initially cannot
claim the Pending turn.

This endpoint does not persist intermediate frames, issue replayable SSE event
IDs, or implement `Last-Event-ID`. It provides deterministic turn-level
recovery, not byte-for-byte replay of partial output. Clients must discard the
partial text from a disconnected attempt before consuming the retry.

If the provider stream itself fails, `ConversationService` records the safe
terminal turn failure and the API sends `error`. Terminal Failed turns are
not automatically replayed. Existing 2C.6/2C.8 tool execution ledger policy
continues to block replay if a tool may already have executed.

## Security and resource controls

- The endpoint calls the same bearer-token authentication and fixed-window
  peer-IP request/failed-auth limits as other conversation routes.
- It also uses the shared 20 model turns/minute peer-IP limit.
- The body remains capped at 64 KiB and input at 32 KiB.
- The session must belong to the configured host-selected agent.
- No arbitrary forwarding headers are trusted for client IP identity.
- Tool status uses safe IDs, display names, bounded durations, and enum error
  codes; it never includes handler diagnostics.
- SSE errors never include raw provider messages, prompt content, API keys,
  or database details.

## Acceptance criteria

1. The authenticated POST streaming route returns `text/event-stream`.
2. Missing or invalid bearer tokens are rejected before touching conversation
   state.
3. Request body and user input use the existing bounds and rate limits.
4. Text deltas are delivered incrementally with stable named SSE events.
5. Tool execution status events are mapped to distinct safe SSE events.
6. The completed event is emitted after durable turn completion.
7. Provider/stream failures emit a constant safe error event; no internal
   provider diagnostics reach the client.
8. Dropping the HTTP response body drops the core/provider stream and does not
   persist a partial assistant response.
9. A Pending turn retry uses the same stable IDs, original creation timestamp,
   and durable memory snapshot after its worker lease expires.
10. Existing fail-closed tool recovery behavior is unchanged.
11. The non-streaming conversation endpoint remains backward-compatible.
12. Integration tests cover auth rejection, text-delta framing, completion,
    and persisted assistant-message/turn state.
13. Formatting, workspace tests, and Clippy pass on Ubuntu and Windows.

## Explicitly deferred

- Persistent SSE event log, replay by event ID, and `Last-Event-ID`.
- Native EventSource GET protocol or WebSocket transport.
- Multi-tenant identities, per-user authorization, and per-session credentials.
- Durable partial assistant text or mid-provider token checkpoints.
- Exactly-once continuation after an uncertain tool execution.
- Web UI/client implementation.
