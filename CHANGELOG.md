# Changelog

All notable changes to RAEP are recorded here. The project follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- Public documentation site at `https://raep.vyde.dev` (GitHub Pages from `docs/`).
- Frame index generated from the message catalog (`docs/frame-index.md`).
- CI: Rust tests, schema/vector validation, frame-index sync, link check.
- `STARTED` on `TURN_STATE_CHANGED.state`: the turn is being processed, before the
  provider produced anything. It follows `QUEUED` and no later phase returns to it.
- Finer turn phases on `TURN_STATE_CHANGED.state`: `REASONING`, `RESPONDING`,
  `PREPARING_TOOL`, `COMPACTING` and `RETRYING` beside `CALLING_PROVIDER`. They are
  optional detail: a server may keep reporting only `CALLING_PROVIDER`, and a client
  treats any provider phase as a working turn.

## [0.1.0] - 2026-11-05

- Initial public draft: wire version `1.0`, document version `0.1.0`.
- Normative spec in `rfc.md`, schemas in `schemas.json`, vectors in `vectors.json`.
- Rust reference crates under the workspace.
