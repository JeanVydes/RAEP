# Changelog

All notable changes to RAEP are recorded here. The project follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased] — Rust 0.2.0 candidate

The Rust version identifies the API and packages. The protocol negotiated by
peers is **3.0**, not the Cargo version. See the [release procedure](docs/release.md).

### Breaking changes from the initial draft

- The typed envelope, correlation rules and discovery contracts replace the
  flat wire format. Peers must agree on the wire version; a 1.0 or 2.0 frame is not
  a 3.0 request. Keep the [generated reference](docs/frame-index.md),
  [schemas](schemas.json) and [vectors](vectors.json) with the matching [RFC](rfc.md).
- A session can carry independent executions. Operation identity includes
  its exact contract version. Host policy and runtime state stay outside
  the protocol.

### Added

- Explicit domain identity/version negotiation and exact persisted domain
  identity, plus opt-in schema generation separate from protocol participation.
- Redacted structural diagnostics that never serialize opaque domain values.
- Generic domain architecture: protocol wire types are parameterized over
  `Domain`; presentation, messages, tools, reasoning, usage, activities,
  interactions, resources and session targets are domain-defined. The
  reference assistant vocabulary lives in the new `raep-reference` crate.
- Mandatory typed presentation validation (`PresentationVocabulary`) and
  two-domain conformance evidence over the same protocol mechanisms.

- A portable client plus optional native WebSocket and HTTP/SSE carriers.
  Applications can answer an interaction or cancel work during a pending
  read on a carrier that supports safe read cancellation.
- Host runtime ports, journal conformance suites, independent peer checks
  and a [runnable two-process walkthrough](example/project/README.md).

### Clarified

- Receipt, application processing, cumulative acknowledgement and retention
  are distinct. Reconnection alone does not settle an ambiguous effect.
- The HTTP implementation bounds unclaimed negotiations after a lost
  welcome. Its first-use timeout is not an active-session retention limit.

## [0.1.0] - 2026-11-05

- Initial public draft: wire version `1.0`, document version `0.1.0`.
- Normative spec in `rfc.md`, schemas in `schemas.json`, vectors in `vectors.json`.
- Rust reference crates under the workspace.
