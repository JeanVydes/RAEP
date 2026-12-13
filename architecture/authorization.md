# Authorization

**Authoritative owner:** `raep-http::auth` for the decision boundary,
`raep-ports` for the principal type, `rfc.md` §24–25 for the normative scopes.

## Three separate things

1. **Authentication:** who is the caller? `Authenticator::authenticate`
   verifies a bearer credential (or a deliberately configured local trusted
   mode) and returns an `Identity` with a `Principal` and an expiry.
   `Authenticator::refresh` validates replacement credentials; RAEP does not
   retain tokens.
2. **Authorization:** what may that principal do on that resource?
   `Authorizer::authorize(&subject, &Scope)` receives the RFC scope name and
   its resource as separate values, then returns `Allowed` or
   `Denied { reason }`.
3. **Capability negotiation:** what did both sides agree to understand? That
   is `raep-types::capabilities` and it never grants anything.

## Rules

- A capability declaration is not a grant; a resource identifier is not a
  grant; a client identifier is not a principal; a relationship (parent, child,
  delegator) is not a grant.
- A controller attachment provides only the documented controller authority:
  commands on that session, not on another session and not on the server.
- The same decision applies to discovery, attach, observation, history,
  replay, execution, cancellation, configuration, artifacts, approvals,
  presentation actions, extensions and management.
- Authority is revalidated when an operation crosses an asynchronous boundary
  (long polls, streams, deferred turns, approvals): a revoked principal cannot
  complete a protected action it queued earlier.
- A runtime adapter never receives unrestricted access to another principal's
  resources; the scope is passed into the capability call.
- Foreign resources answer `NOT_FOUND`, not `FORBIDDEN`, so ids cannot be
  probed.
- Wire operations map to the registered scope vocabulary (`session:attach`,
  `session:control`, and `session:create`); the resource identifier is carried
  separately by `Scope::resource()`. Hosts can grant the same scope per
  resource without inventing operation-specific scope names.

## Authentication

The host supplies an `Authenticator`. RAEP does not implement an identity
provider, does not hardcode a token format, and never treats an
application-controlled header as proof. Browser tickets are single-use,
short-lived and stripped from logs. An unauthenticated remote server is not a
silent default: the reference `StaticAuthorizer` is explicit about being a
development policy.

## Failure semantics

| Case | Wire result |
| --- | --- |
| No credential | `UNAUTHENTICATED` (401 / close 4001) |
| Invalid or expired credential | `UNAUTHENTICATED` |
| Authenticated, not allowed | `FORBIDDEN` (403 / close 4003) |
| Policy engine unreachable | Fail closed: `UNAVAILABLE` |

WebSocket announces credential expiry up to 60 seconds ahead. Refresh is
validated in a bounded task, then the server rechecks the refreshed identity
against the current attachment generation and observation scope. The SSE
commands endpoint accepts the same `AUTH_REFRESH` request; its event stream
still closes at the credential expiry it was opened with, so the client
reconnects using the returned identity.

Both carriers recheck observation authority every 15 seconds, with each policy
check bounded to five seconds. The documented maximum revocation detection
window is 20 seconds, plus any single frame already handed to the underlying
HTTP or WebSocket transport. Attachment-generation fencing is checked while
draining each frame and closes immediately when superseded.

## Definition of done

Every mutation path has a regression test that a caller without authority is
refused: `raep-http/tests/security.rs` and `raep-server` admission tests.
