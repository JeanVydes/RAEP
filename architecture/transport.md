# Transport

**Authoritative owner:** `raep-transport` (codecs), `raep-http` (carriers).

## Separation

| Layer | Responsibility | Owner |
| --- | --- | --- |
| Carrier framing | WebSocket text frames, SSE records | `raep-transport` |
| Connection lifecycle | Upgrade, ping/pong, close codes, timeouts | `raep-http` |
| Authentication | Credential to identity | `raep-http::auth` |
| Protocol admission | Frame to operation | `raep-server` |
| Attachment | Controller/observer authority | `raep-server` |
| Replay | Resume from cursor | `raep-server` + `raep-core` |
| Runtime execution | Agent work | The runtime |

WebSocket and SSE implement the *same* protocol semantics: no carrier has its
own business logic.

## WebSocket

Subprotocol `raep.v1` is required; the server echoes it in the upgrade.
Text frames carry one envelope each. Binary frames are rejected (close 1003 /
4400 per the RFC), pings are answered, and the negotiated frame size is
enforced by the codec *and* by the socket. Oversized frames are refused with
1009. Malformed JSON gets an `ERROR INVALID_FRAME` answer, not a disconnect.
Disconnect cleans up the attachment.

## SSE

`GET /raep/v1/sessions/{session_id}/events` opens the stream; `Last-Event-ID`
resumes. Each event is `id: <seq>`, `event: <type>`, `data: <envelope>`.
Keepalive comments and `retry` are emitted. Frames are bounded; a lagged
consumer receives an explicit replay-unavailable event and can resync. An SSE
disconnect does not cancel runtime execution.

The SSE codec parses incrementally, so network chunk boundaries never change
the meaning: CRLF and LF, multiple `data:` lines, comments and unknown fields
are handled.

## HTTP commands

`POST /raep/v1/sessions/{session_id}/commands` accepts one envelope. The
session in the path is the resource: a frame that names another session is
never merged into it. Authorization is checked before admission, and the
answer is `202` with the admission receipt or a typed error.

## Errors

| HTTP | WebSocket | Meaning |
| --- | --- | --- |
| 400 | 4400 | Invalid frame |
| 401 | 4001 | Unauthenticated |
| 403 | 4003 | Forbidden |
| 409 | 4009 | Conflict / controller superseded |
| 413 | 1009 | Too large |
| 426 | 4426 | Unsupported version |
| 429 | 1008 | Rate limited |
| 503 | 1013 | Unavailable / draining |

## Verification

`raep-transport/tests/codecs.rs` and `raep-http/tests/security.rs`.
