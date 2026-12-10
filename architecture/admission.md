# Admission

**Authoritative owner:** `raep-server::admission::AdmissionPipeline`.

## One pipeline for every carrier

An operation is admitted once, here, whether it arrived over WebSocket, SSE
command POST, HTTP resource route or an extension. Carriers parse; they never
decide.

Admission establishes, in order:

1. **Decoded and validated frame:** the envelope shape and payload bounds.
2. **Negotiated protocol version:** `WIRE_VERSION`.
3. **Authenticated principal:** server-derived, never read from the frame.
4. **Applicable resource:** the session or connection addressed by the path
   and the frame agree, or the frame is routed to the session it names.
5. **Supported operation:** a standard frame the server implements, or a
   registered extension operation.
6. **Authorization:** the principal may perform it on that resource.
7. **Preconditions:** the lifecycle accepts it now.
8. **Idempotency:** the operation identity is bound to its semantic content.
9. **Resource capacity:** queues, attachments, subscriptions are bounded.
10. **Deadline:** the operation's time budget.
11. **Execution receipt:** the caller learns the operation was admitted, and
    whether runtime work has started (it has not necessarily).

Steps 1–5, 8 and 11 live in `AdmissionPipeline::admit`; 6 lives in the
`Authorizer`; 7 and 9 belong to the resource owner (delivery, attachment set,
runtime); 10 belongs to the carrier and the runtime.

Protocol admission is not proof that runtime work began.

## Idempotency contract

`OperationKey = (principal, resource, operation id)`.
`Fingerprint = sha256(canonical(version, type, scope, payload))`, excluding
envelope id, timestamp and untrusted `ext`.

| Situation | Decision |
| --- | --- |
| First admission | `Execute`, with a reservation |
| Same key, same fingerprint, running | `Duplicate` (wait, do not execute) |
| Same key, same fingerprint, settled | `Replay` with the recorded outcome |
| Same key, different fingerprint | `IdempotencyConflict` |
| Settled outcome evicted | Unknown: never replaced by another outcome |

Concurrent duplicates cannot execute independently: the reservation is taken
atomically under the registry's lock. If the original caller disconnects while
admitted, the reservation is dropped and the outcome is recorded as unknown:
a dropped request future does not imply its effects did not occur.

RAEP claims no unlimited exactly-once execution. It claims at-most-once per
operation identity within a retention window, with explicit unknown outcomes
outside it.

## Internal boundaries

- `raep-core` owns the registry mechanics.
- `raep-server` owns the fingerprint scope and the receipt shape.
- `raep-http` owns authentication (who the principal is) and calls the
  authorizer (what may they do).
- Extensions call the same pipeline.

## Resource bounds

Registry capacity, fingerprint input size (8 MiB), operation id length (128),
retention by timestamp.

## Verification

`raep-server/tests/protocol.rs` (principal binding, conflict, version
rejection, fingerprint scope), `raep-core/tests/delivery.rs` (concurrent
duplicates, no outcome replacement) and conformance scenario
`idempotent-admission`.
