# ADR-0013 - Runtime-owned context policy

**Status:** accepted

## Context

The RFC prescribed compaction algorithms and reserved model tools for context.

## Decision

RAEP exposes context identity, revision, transformations and progress; the runtime owns assembly, retrieval, summarization, ranking and prompt construction.

## Alternatives considered

- Standardize one algorithm (rejected: policy).
- Expose private context (rejected: leaks hidden state).

## Consequences

Different memory implementations interoperate at the observation level.

## Compatibility impact

Wire: `SESSION_COMPACT`/`CONTEXT_PIN` become an optional profile; runtime-defined transformations are discoverable operations.

## Verification

`architecture/profiles.md`.
