# Recovery

**Authoritative owner:** the runtime for execution recovery; the server for
stream recovery; the client for projection recovery.

## What recovery must distinguish

| Situation | Evidence | Client action |
| --- | --- | --- |
| Empty stream | No events ever | Wait |
| Empty retained window | Everything acknowledged/evicted | Continue from cursor |
| Missing stream | No such session | `SESSION_NOT_FOUND` |
| Truncated history | Cursor older than retention | Rebuild from `SESSION_STATE` + history |
| Recovery gap | Sequences reserved but never durable | Discard local turn state, rebuild |
| Unavailable backend | Storage error | Retry with backoff |
| Corrupted journal | Integrity failure | Operator intervention; never resume blindly |

These are different outcomes and are never collapsed into "empty".

## Server recovery

1. Reload the durable journal and its high-water mark.
2. Resume sequencing *after* the durable mark; never reset it.
3. Mark executions that were running as `Indeterminate` unless the runtime can
   prove an outcome.
4. Refuse operations whose outcome is unknown instead of repeating effects.
5. Accept attaches again.

## Client recovery

1. On a gap or truncation, stop applying events.
2. Fetch a snapshot (`SESSION_STATE`) and, if needed, bounded history pages.
3. Resume the stream from the snapshot's `last_seq`.
4. Keep deduplication bounded; never reload all history for a transient
  disconnect that replay can cover.

## Failure injection

`raep-conformance` scenarios can inject storage and execution failures against
the fixture; production deployments have no such hooks.

## Verification

`raep-core/tests/delivery.rs` (truncation, future cursor), conformance
scenario `replay-order`, and the client gap tests in
`raep-client/tests/client.rs`.
