# Attachments

**Authoritative owner:** `raep-server::attachments::AttachmentSet`.

## Two owners of one session

- The **runtime** owns the logical session: its history, configuration,
  executions and jobs.
- The **protocol server** owns the connections attached to it: who is
  connected, in which mode, and who holds control. A session outlives every
  attachment.

Replay metadata, request receipts, session ownership (which server node may
write) and temporary transfer state are *not* attachments and live elsewhere.
One broad host map holding all of them is forbidden.

## Contract

| Mode | May |
| --- | --- |
| Observer | Receive events of the session it is authorized on |
| Controller | Observer rights plus controller commands (input, cancel, approvals, configuration) |

At most one controller unless collaboration is negotiated. Observers are a
bounded set.

## Takeover is a reservation, then a commit

```text
reserve_controller(id, takeover: true) -> Reservation   (controller unchanged)
grant(&mut Reservation)                -> previous controller superseded
drop(Reservation) / cancel(Reservation) -> controller unchanged
```

An in-progress takeover never invalidates a valid previous controller before
the replacement is authorized and committed. A failed or cancelled
reservation preserves coherent control state. A stale reservation cannot be
granted.

## Failure semantics

| Case | Result |
| --- | --- |
| Second controller without takeover | `ControllerHeld { holder }` |
| Second concurrent takeover | `TakeoverInProgress` |
| Attachment bound reached | `LimitReached { max }` |
| Session closed | `SessionClosed` |

## Resource bounds

Attachments per session (configured), takeover reservations (one per
session), and per-principal attachment budgets (`AttachmentBudget`).

## Concurrency

Each session has its own lock; a slow attach on one session never blocks
another. No lock is held across a runtime await.

## Recovery

A disconnected attachment is removed; if it was the controller, control is
released and any client may attach as controller. A dropped attach future
leaves the previous state untouched.

## Verification

`raep-server/tests/protocol.rs` (takeover commit, cancelled takeover,
controller refusal, bounds) and conformance scenario `controller-takeover`.
