# Security

**Authoritative owner:** `SECURITY.md` (policy), `rfc.md` §24 (normative
requirements), `raep-http::auth` (enforcement in this implementation).

## Threat model (RAEP-addressable)

| Threat | Addressed by | Not addressed by RAEP |
| --- | --- | --- |
| Unauthorized resource access | Authorization on every operation, foreign ids answer `NOT_FOUND` | The operator's policy quality |
| Cross-principal answer reuse | Principal in the operation key | |
| Cross-session replay | Cursor validated against the addressed stream | |
| Controller takeover race | Reservation-then-commit | |
| Replay abuse | Bounded windows, per-consumer retention, future-cursor rejection | |
| Idempotency collision | Request fingerprint + principal/resource binding | |
| Malformed frames | Typed envelope decoding, bounds | |
| Oversized messages | Frame limit before parsing | |
| Unbounded subscriptions | Consumer and attachment bounds | |
| Slow consumers | Bounded fanout, lag notice, replay resume | |
| Resource exhaustion | Capacity bounds at every port | |
| Stale grants | Revalidation across async boundaries | |
| Expired credentials | Identity expiry checked at the transport boundary | |
| Extension dispatch bypass | Extensions use the same admission path | |
| Artifact access | Session authorization on every read | |
| Schema validation abuse | Local `$ref` only, size limits | |
| Sensitive metadata | Non-secret summaries only |
| Unsafe reference deployment | Explicit `StaticAuthorizer`, never a silent unauthenticated default | |

A protocol cannot guarantee that a native tool is sandboxed: RAEP does not
advertise runtime isolation guarantees the server infrastructure does not
enforce.

## Visibility before delivery

Events are filtered before they enter a stream or replay buffer, never after:
public events, authorized resource observations, requester-private responses,
controller-private interaction and administrative diagnostics are distinct.
Sequence semantics stay correct when different consumers get different
authorized projections (each stream has its own sequence).

## What is never public

Raw private tool arguments, credentials, hidden system instructions, private
approval details, provider secrets, opaque reasoning, unfiltered inference
context and sensitive extension state.

## Regression suite

`raep-http/tests/security.rs` exercises the production dispatch paths:
forged client identity, principal mismatch, unauthorized attachment, stale
controller, concurrent takeover, unauthorized extension operation,
cross-session replay, cross-principal request id reuse, conflicting duplicate
request, unauthorized artifact retrieval, unauthorized history query,
revocation during an asynchronous operation, expired authentication,
oversized requests, malformed frames and unsupported requested behavior.
