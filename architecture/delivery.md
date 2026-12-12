# Delivery

**Authoritative owner:** `raep-server::delivery::SessionDelivery` (server),
`raep-client::delivery::StreamTracker` (client). Portable primitives live in
`raep-core`.

## Server side

One session stream has one sequencing owner. The pipeline is:

```text
reserve sequence -> append to retained log -> publish to fanout -> acknowledge
```

- Sequence values are strictly increasing, contiguous, and never reused.
- Allocation is fallible: at `u64::MAX` it returns an exhaustion error. It
  never saturates or wraps.
- A sequence reserved for an event whose write failed is **burned**: the log
  reports a declared gap instead of pretending the event was delivered.
- A successful durable receipt is never sent before the storage guarantee is
  satisfied. When durability is configurable, the actual guarantee is
  exposed.

## Retention and acknowledgement

Acknowledgement is per consumer and monotonic. An item is evicted when
the retention bound is reached, or when *every* registered consumer has
acknowledged it. One consumer's ACK never destroys another's replay, and a
disconnected consumer is unregistered so it cannot retain data forever.

`ACK` for a sequence beyond the newest retained event is `CursorInFuture`,
never silently accepted.

## Replay outcomes

The replay contract distinguishes, explicitly:

| Outcome | Meaning |
| --- | --- |
| Empty | Nothing after the cursor |
| `ReplayTruncated` | The cursor is older than the retained window: resynchronize from a snapshot |
| `CursorInFuture` | The cursor is ahead of the stream: reject |
| `NonContiguous` | The stream has a hole |
| Stream replacement | A generation changed: rebuild |

The durable journal is the backend-independent
`raep_ports::DurableSessionJournal` port. Hosts implement it using their own
infrastructure; RAEP does not impose a database layout.

## Fanout

Live fanout is bounded and lossy by design: a lagged subscriber is told it
lagged and resumes from replay. Backpressure never becomes unbounded memory or a blocked publisher.

## Client side

`StreamTracker` keeps the resume cursor, detects gaps (`Delivery::Gap`), dedups
redelivered sequences within a bounded window and tracks stream generations.
A gap never advances the cursor. A replaced stream keeps its cursor so a gap
stays visible.

## Verification

`raep-core/tests/delivery.rs`, `raep-server/tests/protocol.rs`,
`raep-client/tests/client.rs`, and conformance scenarios `replay-order` and
`multi-observer-ack`.
