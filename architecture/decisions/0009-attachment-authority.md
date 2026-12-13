# ADR-0009 - Attachment authority and runtime state

**Status:** accepted

## Context

Attachments, replay, sequence state and idempotency shared one host map; a takeover could revoke the previous controller before the new one was granted.

## Decision

Active attachment state is separate from logical session state and replay retention. Takeover is reserve-then-commit; a cancelled reservation changes nothing.

## Alternatives considered

- Evict on cache pressure (rejected: an unrelated cache must not revoke authority).
- Immediate revocation on request (rejected: a failed takeover leaves no controller).

## Consequences

Coherent control through failed takeovers.

## Compatibility impact

No wire change. Rust: `raep-server::attachments`.

## Verification

Exercise failed and successful replacements and retry with the displaced attachment.
