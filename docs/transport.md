# Transport

Two bindings, one envelope. An implementation may offer either or both;
both are advertised in `HELLO.capabilities` as `transport.ws` / `transport.sse`.

## WebSocket ([RFC §4.1](../rfc.md#41-connection))

- Endpoint `/raep/v1/ws`, `wss://` (TLS 1.2 min, 1.3 RECOMMENDED).
- Subprotocol `raep.v1`; the server must reject upgrades without it.
- One JSON envelope per **text** frame; binary frames are rejected (`4400`).
- Default 1 MiB frame limit, advertised in `HELLO.limits`.

Auth: `Authorization: Bearer <token>` (non-browser). Browsers cannot set
headers on upgrades, so they send a single-use ≤60 s ticket as a second
subprotocol value `raep.auth.<ticket>`. Origins are allow-listed.

Keepalive: server pings every 20 s, closes if no pong within 60 s.
Close codes carry the client action (backoff, re-auth, do-not-retry):
see the table in [RFC §4.4](../rfc.md#44-close-codes).

Delivery rechecks the observation scope and attachment generation at least
every 15 seconds while replay or live frames are queued. An authorization
decision has a 5 second deadline, so policy revocation is detected within at
most 20 seconds while the connection task is scheduled. Credential expiry is
checked against its exact deadline. When a check denies access or times out,
the connection closes and discards frames still held by RAEP. Frames already
handed to the WebSocket writer or operating system may still be in flight.

## SSE + HTTP POST ([RFC §4.5](../rfc.md#45-sse-transport-server-sent-events))

For networks that block WebSockets.

| Purpose | Request |
| --- | --- |
| Stream + attach | `GET /raep/v1/sessions/{id}/events` with `Accept: text/event-stream`. Opening the stream *is* `SESSION_ATTACH`; the server sends `HELLO` then `SESSION_ATTACHED`. |
| Command | `POST /raep/v1/sessions/{id}/commands` → `202 Accepted`; the result arrives on the stream. |
| Upload | `POST /raep/v1/sessions/{id}/uploads` (RFC §12.4). |

- Each envelope is one SSE event: `id` is `seq`, `event` is the envelope
  `type`, `data` is the whole envelope on one line.
- Mutating commands enter one canonical per-session admission order. Await the
  result before sending a dependent command; long runtime calls may complete
  after cancellation and independent commands. `Idempotency-Key` may repeat
  the envelope `id`.
- `ACK` is an ordinary command (`last_seq`).
- A rejected command returns the matching HTTP status with an `ERROR`
  envelope; a stream-level fault emits a final `ERROR` with
  `details.close_code`, then ends.

**Resume on reconnect:** send `Last-Event-ID: <seq>` — equivalent to
`resume_from_seq`. `EventSource` sends it automatically.

The stream rechecks its observation scope and attachment generation at least
every 15 seconds while replay or live frames are queued. The authorization
check has a 5 second deadline, giving a maximum 20 second revocation detection
window while the task is scheduled. Credential expiry is checked at its exact
deadline. A denied or timed out check discards events still held by the stream
and ends it; events already handed to the HTTP server or operating system may
still be in flight.

## HTTP resources ([RFC §4.7](../rfc.md#47-http-resources))

Sessions, shares, agents, uploads, outputs, snapshots, exports, imports,
runs, schedules, triggers, approvals, quota, discovery and health live under
`/raep/v1/` (admin under `/raep/admin/v1/`). Failures return an `ERROR`
envelope with the mapped status (`404 NOT_FOUND`, `409`, `422 INVALID_FRAME`,
`429`, `503`).

## Auth refresh ([RFC §4.6](../rfc.md#46-authentication-refresh))

The server sends `AUTH_EXPIRING` before a token lapses; the client answers
`AUTH_REFRESH` and gets `AUTH_REFRESHED` (or `ERROR UNAUTHENTICATED` +
close `4001`). On SSE a fresh `Authorization` header on any POST is treated
as a refresh. Tokens must be redacted from logs and replay buffers.
