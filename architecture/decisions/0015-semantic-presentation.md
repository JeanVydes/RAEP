# ADR-0015 - Semantic presentation

**Status:** accepted

## Context

Presentation was a client-side concern with no protocol vocabulary, so a service could not expose a view without knowing the renderer.

## Decision

RAEP describes semantic view intent with a small vocabulary, revisioning, actions bound to discoverable operations, fallbacks and bounds. It defines no geometry, fonts or rendering engine.

## Alternatives considered

- Ship a UI framework (rejected: wrong layer; depends on Faceta/TerminalUI).
- Executable UI code (rejected: security).

## Consequences

Any client type can render or ignore a view safely.

## Compatibility impact

Negotiated optional mechanism. Operation discovery remains available without it.

## Verification

Check that ignoring the view neither hides the operation nor removes authorization checks.
