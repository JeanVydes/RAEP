# ADR-0015 - Semantic presentation

**Status:** superseded by [ADR-0030](0030-generic-domain-and-presentation.md)

## Context

A host should be able to describe a view without selecting the renderer.

## Decision

RAEP describes semantic view intent with a small vocabulary, revisioning, actions bound to discoverable operations, fallbacks and bounds. It defines no geometry, fonts or rendering engine.

## Alternatives considered

- Ship a UI framework (rejected: couples the contract to a renderer).
- Executable UI code (rejected: security).

## Consequences

Any client type can render or ignore a view safely.

## Compatibility impact

Negotiated optional mechanism. Operation discovery remains available without it.

## Verification

Exercise [presentation and authorization](../../raep-conformance/tests/presentation.rs) independently.
