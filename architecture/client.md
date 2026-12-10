# Client

**Authoritative owner:** `raep-client`.

## What a client owns

Local projection, cached observation, reconnect cursors, pending request
correlation, preferences and drafts. It never becomes the authoritative owner
of remote session or execution state merely by retaining observations: its
projection is always recoverable from server observations.

"Stateless client" in the RFC means *no authoritative remote state*, not *no
local caching*.

## Public contract

```rust
pub trait Carrier {
    type Error;
    fn send(&mut self, envelope: Envelope<Value>) -> Result<(), Self::Error>;
    fn recv(&mut self) -> Result<Option<Envelope<Value>>, Self::Error>;
}
```

- `Client::connect(carrier, capabilities, dedup_capacity)` performs the
  handshake, checks the wire version, and negotiates the intersection.
- `Client::send` tracks the request id for correlation.
- `Client::next` returns the frame with its correlation and delivery outcome.

Low-level building blocks are public too (`Correlation`, `StreamTracker`) so an
application can compose its own loop.

## Delivery handling

The client detects duplicates, gaps, out-of-order events, unknown extension
data, expired replay, recovery gaps, stream replacement and reconnection. It
never accepts a discontinuous stream as coherent, never restarts history after
an invalid cursor, and never grows deduplication state without bound.

## No application dependency

The client assumes no Norte Code extension payload, no presentation
architecture and no UI state. Extensions are delivered as opaque typed frames.

## Verification

`raep-client/tests/client.rs`.
