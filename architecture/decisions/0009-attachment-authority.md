# ADR-0009 - Attachment authority and runtime state

**Status:** accepted

## Context

A takeover may fail authorization, replay or capacity checks. Removing the
current controller before those checks succeed would leave a valid session
without its controller.

## Decision

Active attachment state is separate from logical session state and replay retention. Takeover is reserve-then-commit; a cancelled reservation changes nothing.

## Alternatives considered

- Evict on cache pressure (rejected: an unrelated cache must not revoke authority).
- Immediate revocation on request (rejected: a failed takeover leaves no controller).

## Consequences

Coherent control through failed takeovers.

## Compatibility impact

The displaced generation cannot act even if its client identity is reused.

## Verification

Exercise [attachment replacement](../../raep-server/tests/attachments.rs) and a
[failed takeover on truncated replay](../../raep-conformance/tests/scenarios.rs).
