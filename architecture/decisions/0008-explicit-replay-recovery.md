# ADR-0008 - Explicit replay recovery

**Status:** accepted

## Context

An empty replay can mean a caught-up reader. An unavailable prefix means
the reader cannot reconstruct the intervening state. Conflating them hides
data loss.

## Decision

Distinguish a successful empty suffix from truncation, a future cursor, a
wrong stream, a broken sequence or incomplete recovery. Treat backend
failure separately; it does not prove that data fell outside retention.

## Alternatives considered

- One generic error (rejected: forces the wrong client action).
- Restart silently from the beginning (rejected: hides loss).

## Consequences

Resume only after a trusted applied position. If the suffix is lost, use
an authorized host projection with a known boundary or start a new stream.
An advertised high-water mark is not that boundary.

## Compatibility impact

Internal `DeliveryError` variants are not wire discriminators. See the [RFC](../../rfc.md).

## Verification

Check [delivery primitives](../../raep-core/tests/delivery.rs) and [network recovery](../../raep-net/tests/network/recovery.rs).
