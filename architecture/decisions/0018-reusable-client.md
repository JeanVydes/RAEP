# ADR-0018 - Reusable client infrastructure

**Status:** accepted

## Context

There was no client crate; each consumer reimplemented correlation, ordering and deduplication.

## Decision

`raep-client` owns handshake, correlation, delivery tracking, deduplication and recovery, independent of application presentation.

## Alternatives considered

- Client inside the HTTP crate (rejected: couples a client to one carrier's server binding).

## Consequences

Application chooses its UI.

## Compatibility impact

Additive crate.

## Verification

`raep-client/tests/client.rs`.
