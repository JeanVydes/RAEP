# ADR-0017 - Carrier independence

**Status:** accepted

## Context

The WebSocket handler and the SSE handler had separate validation and dispatch logic, so they could disagree.

## Decision

WebSocket and SSE share operation and delivery semantics; only carrier mechanics differ.

## Alternatives considered

- One carrier only (rejected: SSE is needed where WebSocket is blocked).

## Consequences

One behavior to test.

## Compatibility impact

No wire change.

## Verification

The RFC binding requirements and `raep-http` tests.
