# ADR-0027 - Integrated durable idempotency and execution recovery

**Status:** accepted

## Context

The SQLite journal adapter existed separately from production dispatch. Event
replay could survive restart while operation identity and accepted execution
obligations did not. Restart recovery also scanned the retained event history,
which could omit an execution whose acceptance event had been evicted.

## Decision

Install the journal, ownership and durable idempotency ports on the same
`ProtocolServer` used by HTTP, WebSocket and SSE commands. Reserve an
idempotency record before a side effect, persist its settled result, and make an
unfinished record indeterminate after fenced takeover. Exact retries replay a
retained result; fingerprint conflicts fail; indeterminate operations never
repeat their side effect automatically.

Maintain a pending-execution index in the same SQLite transaction as accepted
and terminal observation events. Restart and reconnect read this bounded index
instead of rescanning all history. Observation failures emit a retryable
`OBSERVATION_UNAVAILABLE` event, preserve the pending record and retry with
bounded backoff. A later session open retries work that could not acquire a
supervisor slot. The index stores the authenticated operation principal
separately from the public event envelope so restart restores the same
principal/turn/execution cancellation binding. Observation ports use independent
monotonic cursors, so joined turns do not consume a shared destructive stream.
Resource-generation identity is part of the in-process task key and guards
publication and cleanup.

## Limits

SQLite stores protocol events, operation outcomes, pending execution identity
and ownership fences. Runtime session state and active execution state remain
owned by the deployment runtime. The runtime must make accepted execution
identities addressable after restart for reconciliation. SQLite WAL remains a
single-host local-file solution, not distributed consensus.

Terminal idempotency outcomes use bounded per-resource retention. The RFC
therefore requires deployments to document their effective capacity and
eviction policy instead of promising a fixed duration the store cannot
guarantee under every load.

## Alternatives considered

- Keep SQLite disconnected from production dispatch (rejected: durable event
  replay without durable admission can repeat side effects).
- Rebuild pending work by scanning all retained events (rejected: retention can
  remove acceptance events and recovery cost grows with history length).
- Mark every observation failure terminal and clear its pending record
  (rejected: transient failures would lose reconciliation responsibility).
- Claim exactly-once execution across runtime and journal writes (rejected:
  there is no atomic transaction spanning those systems; ambiguous operations
  remain indeterminate and require reconciliation).

## Consequences

Production carriers now share one durable event and operation path. Accepted
work remains discoverable across journal retention and process restart. A
durable operation reservation prevents automatic duplicate runtime effects
after an ambiguous crash, but the deployment runtime must supply the actual
reconciliation capability.

## Compatibility impact

The SQLite schema advances to version 4 with an additive pending-execution
table and principal column. `USER_INPUT_ACCEPTED` now includes `execution_id`.
The RFC idempotency
section clarifies bounded retention and the per-session canonical admission
order; no fixed retention duration is advertised by the protocol.

## Verification

- `raep-sqlite/tests/idempotency.rs` exercises persisted rejection replay,
  conflict, in-flight recovery and bounded eviction.
- `raep-sqlite/tests/restart.rs` exercises pending-index behavior after event
  retention and terminal settlement.
- `raep-conformance/tests/durable_process_restart.rs` uses two OS processes to
  seed, terminate, reopen, replay, reconcile, deduplicate and acknowledge.
- `raep-conformance/tests/black_box.rs` exercises the same production server
  through a real WebSocket and slow replay consumer.
