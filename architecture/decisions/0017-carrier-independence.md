# ADR-0017 - Carrier independence

**Status:** accepted

## Context

A WebSocket carries requests, replies and events together. HTTP separates
command POSTs from an SSE reader. The same application must not need
different admission and observation rules for these transports.

## Decision

Use `raep-transport` for framing and `raep-http` for server I/O. Both
bindings call `raep-server`. On the client, `raep-net` implements I/O for
the same `raep-client` state machine.

## Alternatives considered

- One carrier only (rejected: SSE is needed where WebSocket is blocked).

## Consequences

Test the common semantics and each carrier's failure signaling. A stopped
WebSocket reader can report a delivery interruption on the open socket;
an open SSE response ends instead. Neither signals execution settlement.

## Compatibility impact

Carrier choice does not change negotiated semantic support.

## Verification

Compare the [RFC](../../rfc.md), [HTTP security tests](../../raep-http/tests/security.rs)
and [two-binding walkthrough](../../example/project/tests/walkthrough.rs).
