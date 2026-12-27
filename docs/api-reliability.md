# API execution and recovery

`apiapp` composes the API module's `Middleware.Protect`; CORS and request logging
remain outer wrappers. It preserves the server configuration schema. See the
launcher `docs/API.md` for product routes and the API module's
`docs/reliability.md` for transport limits and journal compatibility.

## Deliverable downloads

WebSocket and history attachments for direct regular files under the agent's
`workspace/deliverables` include `file_id`, the stored filename including its
extension. `file_name` remains the display name and may be shared by several
files. Pass `file_id` as `deliverable` to `POST /api/v1/deliverables/links`
and match it against `links[].deliverable` in `GET /api/v1/deliverables`.
Uploads, nested files and external URLs do not identify staged deliverables.
An existing channel-specific `file_id` on such an attachment is preserved.

For each new share action the client can generate a UUID and send it as
`Idempotency-Key` on the POST. Reuse that UUID when retrying an uncertain
request. A successful creation consumes the key across concurrent requests,
server restarts, expiry and revocation. A repeated key returns 409 and the
client should check `GET /api/v1/deliverables`. Only the initial 201 response
contains the raw token. A malformed or repeated header returns 400. Clients
that omit the header continue to create a new link for each successful POST.

The returned `url` is a bearer credential. A recipient can use the exact
`GET /api/v1/deliverables/links/{token}` URL without a server API key.
The download still passes through admission, rate limits and request checks.
Revoked or expired links return 410. Listing, staging, bundling, creating and
revoking links retain the normal API authentication policy. Revoke via
`DELETE /api/v1/deliverables/links/{id}`.

Share the URL over HTTPS and keep it private. The application masks the
link path before request logging and tracing. Noncanonical link paths are
rejected without redirecting to the token URL. Configure reverse proxies to
redact the same path in their own logs.

## HTTP chat

`POST /api/v1/chat/complete` asks the current chat provider once and returns
`{"response":"..."}`. It does not create a session, append messages, or send a
tool schema. An empty message is 400. A provider error is 500. A tool call or
blank completion is 502. This is not a chat turn and has no `session_id`.

Both chat endpoints reject an explicit unknown session with 404 before invoking
the Agent. Omitting a session ID creates a session, and a successful synchronous
response belongs to that actual saved session. JSON is limited to 2 MiB and
must contain one complete value. Explicit `max_iterations` accepts 0 through
300, with zero selecting the configured default.

SSE retains existing event type and content fields, adding `run_id`, `event_id`,
the SSE `id:` line, creation time and usage when present. Errors contain a
string plus `error_code` and `status=failed`; an error is never followed by a
successful `complete`. Cancellation produces `type=cancelled,status=cancelled`
when the connection is still writable. A channel closing without a done event
is a failure. Heartbeats, rolling write deadlines and disconnect cancellation
remain enabled.

These SSE IDs identify a live response; this HTTP endpoint does not persist an
SSE event replay cursor. Reposting a chat request can execute another turn.
Use WebSocket request IDs and reconnect cursors when retryable durable delivery
is required. A client must distinguish completed, failed and cancelled states.

## WebSocket chat

The client chooses a stable `id` for each chat request. The same session and ID
with the same input reuses the accepted run and its stored events; it never
enqueues another execution. Changing input under that ID returns
`REQUEST_CONFLICT`. Failed initial durable acceptance returns `PERSIST_FAILED`
without enqueueing execution. A replay load error returns `RECOVERY_FAILED`.

Execution also requires the running-state write to succeed. An event write
failure marks the accepted run as failed, cancels active execution and suppresses
later output. `PERSIST_FAILED` is sent directly because the unavailable store
cannot persist that notification; it has no durable replay cursor. Storage
failure takes precedence over cancellation in the final run state. This also
prevents startup metadata scans from executing a run whose full history fails
validation when loaded lazily.

Retrying an accepted request replays that run's journal. If the run is already
finished but the journal holds no terminal frame (a `stream_end` or `error`, or
a `cancelled` status for a cancelled run), the retry stores one terminal frame
and sends it. A `completed` run is answered only from an assistant message the
session stored tagged with that run's id. Assistant messages without a run id
are never used, since they cannot be attributed to a run and may belong to an
earlier turn. Without a tagged answer the frame reports the recorded state:
`cancelled` status for a cancelled run, `RUN_FAILED` for a failed one,
`RUN_INTERRUPTED` for an interrupted one, and `RESULT_UNAVAILABLE` for a
completed run whose result was never recorded. A run that is still queued or
running gets one stored "request already accepted" status.

These frames have fixed event IDs derived from the run (`replay-terminal-<run>`
and `replay-accepted-<run>`). Retries are serialized per run, so concurrent or
repeated retries, and later reconnects, deliver the same frame with the same
`event_id` rather than a new copy. Replay is isolated by session ID and run ID.
A `cancel` frame carrying `run_id` for a run that has already finished is
ignored and does not broadcast `cancelled`.

Reconnect uses the last event actually received, not the last event attempted
by the server. The handler serializes replay per connection and uses bounded,
cancellable reliable sends. It buffers live events during the snapshot and
deduplicates them afterward. A slow client can be disconnected explicitly and
resume from its cursor; clients should deduplicate `event_id` as well.

`max_iterations` is applied as an actual LoopConfig for the public Agent. A
legacy injected runtime unable to apply it rejects the parameter. `profile_id`
is rejected as `UNSUPPORTED_PARAMETER`, because the current Agent has no
isolated profile-selection entrypoint; it never changes the global model as
a side effect of one request. Use the model profile administration API for a
deliberate default change.

A stream must receive Done to be completed. Partial or empty EOF and an error
event without an error cause fail the run. Retrying does not regress a replayed
completed result to an old running status. This request deduplication does not
promise transactional execution of arbitrary external tools after a crash.

### OpenUI actions

`ui_delta` trees are retained in memory per session while they contain a
catalog-approved `Actions` node. A `ui_action` must name the connected session,
an existing tree, and one of that tree's action items. Streaming, unknown, or
already-consumed trees are rejected with `UI_ACTION_REJECTED`; a process restart
expires outstanding controls. A valid action is consumed once and queued as a
normal streaming Agent turn with its selected label and structured values. The
handler does not execute a tool from the widget payload: read/write routing and
the existing approval policy remain in the Agent loop.

## gRPC library

`lh serve` does not start a gRPC listener. Embedders can use `NewGRPCServer`,
which inherits the Agent's server keys and rate setting, or
`NewGRPCServerWithOptions` to supply transport configuration and a temporary
pairing-key validator. Authentication, admission and credential quotas apply
to unary and streaming methods, including health and reflection. Without a
key, only a loopback peer without forwarding metadata is accepted.

Chat and ChatStream use real sessions and LoopConfig, reject unknown IDs, and
return actual available execution statistics. ChatStream emits content as the
Agent produces it, with one terminal Done and no byte slicing of UTF-8. Model
errors and cancellation end with gRPC status rather than a success chunk.

`max_iterations` accepts 0 through 300. Nonempty metadata is explicitly rejected
because it has no defined execution semantics. The existing proto3 bool has no
presence bit: omitted `auto_approve` is false, while explicit true follows the
authenticated owner's HTTP override semantics. The current protobuf stream
contains content/session/done, not intermediate tool or approval events.
Missing optional backends return Unavailable; unexpected handler panics become
a generic Internal error. The wrapper owns listener and limiter shutdown.

## Telegram approval replies

An in-flight streamed approval is bound to its emitting task, sender, chat or forum topic and session. The handler checks the existing binding before processing reply anchors. A reply cannot create a session or use an empty session as an administrative wildcard. The built-in adapter addresses the emitted runtime request ID directly. A custom runtime that opts into text resolution remains responsible for selecting a pending request inside the supplied session. No prompt state survives task completion or cancellation. An approval outside the originating live stream must use its own approval surface.

## Validation

Tests use temporary runtime homes and local model servers. The RAG stream
handler tests also use isolated watch directories. Run each module's race suite
and vet, then validate the launcher against published dependency versions with
`GOWORK=off`. Slow-client replay, duplicate request IDs, input conflicts, unknown
sessions, failed/partial/cancelled streams and shutdown are regression cases.

### Restarted WebSocket tasks wait for explicit resume

After the application restores a queued or running WebSocket task from its durable
checkpoint, it keeps that task visible but does not start another model/tool
round. Reconnects, polling, and replaying the original request do not authorize
execution. An authorized client explicitly resumes one task with
`POST /api/v1/sessions/{session_id}/resume` and an optional `{ "task_id": "..." }`
body. The endpoint returns `202` when a recovered task is released and `409`
when no task is waiting. New messages may run while an old recovered task waits;
the recovered task keeps its original run id and session binding.

## Partial WebSocket recovery

Startup keeps healthy sessions available and reports incomplete scans. A later
Start or explicit ResumeSession retries the scan and deduplicates by session and
run ID. Recovered jobs remain on hold until explicitly resumed. A cancel frame
may omit the session ID. If provided, both frame and payload session IDs must
match the connection.
