# ADR-0019 - Generated wire contracts

**Status:** accepted

## Context

The RFC prose, `schemas.json`, Rust types and `vectors.json` were maintained independently and could drift.

## Decision

One authoritative representation per concept; generate derivable artifacts; CI rejects stale generated files; normative prose is verified against the registry.

## Alternatives considered

- Hand-maintain all four (rejected: guaranteed drift).
- Runtime schema generation only (rejected: not a contract).

## Consequences

Drift becomes a CI failure instead of a bug.

## Compatibility impact

No wire change.

## Verification

`scripts/generate_frame_index.py --check` and `python validate.py` in `scripts/verify.sh`.
