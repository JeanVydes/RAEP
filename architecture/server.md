# Server

**Authoritative owner:** `raep-server`.

## What the server composes

Reusable protocol infrastructure in one process:

- operation admission (`admission`)
- attachment and controller authority (`attachments`)
- per-session delivery (`delivery`)
- request identity (`idempotency`)
- runtime capability ports (from `raep-ports`)
- authorization decisions (injected)
- capability negotiation (from `raep-types`)
- draining and shutdown

It does **not** own model inference, tool execution, application workflow
policy, or a runtime's private state.

## Public shape

`ProtocolServer::new(ServerConfig)` never needs a runtime: a server that only
serves discovery, attach and delivery is valid. Runtime capabilities are
supplied by the deployment's adapter, not required by the server's
constructor.

`ServerConfig` bounds every externally controllable resource: replay capacity,
consumers per stream, idempotency entries, attachments per session, frame size.

## Internal boundaries

```text
raep-http (carrier + auth)
    -> raep-server (admission, attachments, delivery)
        -> raep-core (sequencing, replay, identity)
        -> raep-ports (runtime capability contracts)
            <- concrete runtime adapter
```

No module in `raep-server` depends on `raep-http`, on a runtime, or on the
reference runtime.

## Error contract

`ServerError` distinguishes invalid frame, unsupported version, unsupported
operation, idempotency conflict, in-flight operation, unretained outcome,
delivery failure and draining. Each maps to one stable wire code.

## Shutdown

`begin_drain` stops accepting work; `HELLO.draining` becomes true; new
operations get `UNAVAILABLE`. Admitted publication finishes or is reported.

## Verification

`raep-server/tests/protocol.rs` and the dependency check that forbids
`raep-server -> raep-conformance`.
