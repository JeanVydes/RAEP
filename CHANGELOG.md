# Changelog

All notable changes to RAEP are recorded here. The project follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Breaking draft

The typed frame baseline is incompatible with the initial flat envelope.
Use the [wire reference](docs/frame-index.md) and [RFC](rfc.md) together.
A session can carry independent executions. Host features are exposed by
exact operation contracts rather than harness-specific profiles.

## [0.1.0] - 2026-11-05

- Initial public draft: wire version `1.0`, document version `0.1.0`.
- Normative spec in `rfc.md`, schemas in `schemas.json`, vectors in `vectors.json`.
- Rust reference crates under the workspace.
