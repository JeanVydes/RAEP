# ADR-0018 - Reusable client infrastructure

**Status:** accepted

## Context

Replies and observations can arrive in either order. An interactive client
must also be able to accept input while waiting for an event, without
creating a second reader or losing partially received data.

## Decision

`raep-client` owns negotiation, correlation, ordering, local processing
confirmation and replay across carrier changes. `raep-net` owns native
sockets, transport deadlines and partial input. The application owns
decisions and any durable projection. The client never infers persistence
from reading a frame.

## Alternatives considered

- Client inside the HTTP crate (rejected: couples a client to one carrier's server binding).

## Consequences

Use `receive_selectable` only with a carrier promising cancel-safe reads.
Dropping a pending selectable read preserves input and the original deadline.
Finish writes before resuming. A cancelled write leaves the outcome uncertain;
reconnect and reconcile instead of resending it.

## Compatibility impact

A platform carrier can implement `Carrier` without promising `CancelSafeRead`.

## Verification

Exercise [portable correlation](../../raep-client/tests/client.rs) and [interactive reads](../../raep-net/tests/network/interactive.rs)
over both native bindings.
