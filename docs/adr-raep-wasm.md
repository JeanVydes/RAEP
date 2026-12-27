# ADR: RAEP WASM Compatibility

- **Status:** `proposed` (no production code merged; Option A approved as direction only; authentication option decision required before implementation)
- **Date:** 2026-12-26
- **Toolchains / Revisions Tested:**
  - Rust `1.94.0` (`wasm32-unknown-unknown` target installed and checked directly)
  - `RAEP` `origin/main` at `5586bf4738481c574746544c4ad02507ee0794dc` (local checkout `90440d05`, identical tree)
  - `North` `origin/main` at `785f0c8fa5f1a873aa526d7c9111f05a3938572f` (subsequently merged `#97` at `ac36236b7cb8e4eadbd21aa605fb8a87fcbf2966`)
  - `Norte` `20b032abee7b0e3379cb7bf15791fa6028b439b4`

---

## 1. Empirical Crate Matrix (`cargo +1.94.0 check --target wasm32-unknown-unknown`)

Every crate below was checked directly on **Rust `1.94.0`** (first unmodified, then in a throwaway copy with `uuid` feature `"js"` enabled in workspace `Cargo.toml`).

| Crate | Unmodified (Rust 1.94.0) | With `uuid` `"js"` (Rust 1.94.0) | Root Cause / Host Dependencies |
|---|---|---|---|
| `raep-types` | FAIL: `uuid-1.29.0/src/rng.rs` `E0433` (missing `RngImp`) | **PASS** (`11.44s`) | Needs `uuid/js` (or bump `uuid` to `>= 1.30`, which uses `uuid-rng-internal` + `wasm-bindgen`) |
| `raep-core` | FAIL: `uuid-1.29.0` `E0433` | **PASS** (`0.06s`) | Pure protocol state machine |
| `raep-ports` | FAIL: `uuid-1.29.0` `E0433` | **PASS** (`0.60s`) | Trait bounds include `Send + Sync` |
| `raep-transport` | FAIL: `uuid-1.29.0` `E0433` | **PASS** (`0.16s`) | Pure framing codec (`WebSocketCodec`, SSE parser); zero runtime deps |
| `raep-client` | FAIL: `uuid-1.29.0` `E0433` | **PASS** (`0.29s`) | Compiles, **but has two runtime/API blockers** (see section 2) |
| `raep-memory` | FAIL: `uuid-1.29.0` `E0433` | **PASS** (`0.24s`) | Useful for in-browser tests/mocks |
| `raep-server` | FAIL: `uuid-1.29.0` `E0433` | FAIL: `getrandom-0.3.4/src/lib.rs` `E0425` (`backends::inner_u32`, `inner_u64`) | Server-side; pulls `jsonschema` -> `ahash` -> `getrandom 0.3` |
| `raep-net` | FAIL: `getrandom-0.3.4` `E0425` | FAIL (host deps) | Native Tokio carrier (`tokio`, `reqwest`, `tokio-tungstenite`, `rustls`) |
| `raep-http` | FAIL: `getrandom-0.3.4` `E0425` | FAIL (host deps) | Native server (`axum`, `tokio`, `rustls`) |
| `north-domain` | **PASS** (`31.36s`) | **PASS** | `North` locks `uuid v1.30.0`, which pulls `uuid-rng-internal v1.30.0` -> `getrandom 0.4.4` -> `wasm-bindgen v0.2.130`. Transitively pulls `tokio v1.55.0` and `tokio-util v0.7.20` via `norte-core` |

Enabling `uuid` randomness (`uuid/js` on `1.29` or upgrading to `uuid >= 1.30`) is the only compile blocker for `raep-types`, `raep-core`, `raep-ports`, `raep-transport`, `raep-client`, and `raep-memory` on Rust `1.94.0`.

---

## 2. Browser `Carrier<D>` Blockers & Runtime Limits

1. **`Send` bounds on `Carrier<D>` (`raep-client/src/connection.rs:14-25`):**
   - `type Error: std::error::Error + Send + Sync + 'static`
   - `send`, `recv`, and `shutdown` return `impl Future<...> + Send`.
   - Browser WebSocket futures (`JsFuture`, `web_sys::WebSocket`, closures) are `!Send` on single-threaded `wasm32-unknown-unknown`. `Carrier<D>` requires conditional `#[cfg(not(target_arch = "wasm32"))] Send` bounds (preferred over duplicating the `Client` state machine).
   - `DomainValue` (`raep-types/src/domain.rs:29-31`) also requires `Send + Sync + 'static`, which is satisfied by pure data types like `NorthDomain`.

2. **Clock panic at runtime (`raep-client/src/connection/negotiation.rs:82-87`):**
   - `negotiation::timestamp()` calls `std::time::SystemTime::now()`, which compiles on `wasm32-unknown-unknown` and **panics at runtime**.
   - Fix: inject a clock function/trait on `Client` (runtime-independent) or use `web-time` behind `target_arch = "wasm32"`.

3. **Timers, entropy, cancellation, backpressure, reconnect:**
   - **Timers:** browser `setTimeout` / `AbortSignal.timeout`; monotonic timing via `performance.now()`, wall clock via `Date.now()`. Background tabs throttle timers.
   - **Entropy:** `Uuid::new_v4()` in `raep-types/src/ids.rs:106` and `north-domain/src/identity.rs:75` uses `crypto.getRandomValues` via `uuid/js` (or `uuid 1.30` + `getrandom 0.4`).
   - **Cancellation (`CancelSafeRead`):** browser WebSocket delivers frames via `onmessage` callbacks into a bounded FIFO ring owned by the carrier struct, so dropping a `recv()` future preserves order and never loses frames.
   - **Backpressure:** browser `WebSocket` has no receive-side flow control. The carrier must cap incoming queue length (matching `Client` capacity) and fail/close loudly on overflow. On send, check `socket.bufferedAmount()` against a configured byte ceiling. Reject binary frames (`WebSocketError::BinaryFrame`) and frames exceeding `DEFAULT_MAX_FRAME_BYTES` (1 MiB) via `raep_transport::WebSocketCodec`.
   - **Reconnect:** reuse `Client` recovery state (`last_ack`, `AttachRequest { target: Existing, after }`, `ReplayGap`); never auto-resubmit mutating invocations.

---

## 3. Browser WebSocket Authentication: Cookie vs Single-Use Ticket

`raep-http/src/state.rs:97` requires `Authorization: Bearer <token>` on `/raep/v3/ws` upgrade (`raep-http/src/websocket/upgrade.rs:21-24`), with subprotocol `raep.v3` checked at `upgrade.rs:15-20`. The browser `new WebSocket(url, protocols)` API **cannot set custom HTTP headers**. Long-lived bearer tokens must never be placed in URL query strings (logged by proxies/history) or `Sec-WebSocket-Protocol` (abuses protocol negotiation and leaks into logs).

| Criterion | Option 1: Session Cookie (`HttpOnly; Secure; SameSite=Strict`) | Option 2: Single-Use WebSocket Ticket |
|---|---|---|
| **Cross-origin / multi-deployment support** | Weak: requires same-origin or reverse proxy; cross-site cookies fail or weaken `SameSite` | Strong: works across origins (with explicit CORS on ticket `POST` and `Origin` check on WS upgrade) |
| **CSRF protection** | Must enforce strict `Origin` header check on WS upgrade + `SameSite=Strict` + anti-CSRF token on mutating HTTP routes | Naturally CSRF-resistant when minted via authenticated `POST` requiring `Authorization: Bearer` header |
| **Exposure in URLs / proxy logs** | None (sent in `Cookie` header only) | If sent in query string: appears briefly in access logs even though single-use. Safer if sent in first RAEP frame or short-TTL (e.g. 15-30s) headerless exchange before `Hello` |
| **Replay window / blast radius** | Valid for cookie lifetime until revoked/expired; relies on `HttpOnly` + revocation | Minimal: single-use, atomic consume on upgrade, short TTL (e.g. 15-30s), bound to principal/origin/scope |
| **Revocation on disconnect / logout** | Straightforward server-side session revocation; existing socket dropped on revocation | Ticket only authorizes upgrade; ongoing authority still bound to principal/session revocation in `raep-server` |
| **Daemon / CLI / embedded parity** | Requires cookie/session issuance layer in front of `raep-http` | Fits naturally alongside existing `Authenticator` (`POST /raep/v3/ws-ticket` with `Authorization: Bearer` -> opaque random ticket) |
| **Server state & bounds** | Requires bounded session table (cookie ID -> principal) | Requires bounded single-use ticket table with strict TTL and atomic consume (fail-closed on capacity) |
| **Browser ergonomics** | Transparent (`credentials: "include"`) for first-party web apps behind same origin | Requires one `fetch(POST)` round-trip before opening `WebSocket` (also cleanly handles reconnect by minting a fresh ticket) |
| **Node / native compatibility** | Native/Node keep `Authorization: Bearer` directly | Native/Node keep `Authorization: Bearer` directly |

**Tradeoff summary:**
- **Cookie** is simpler and avoids putting any credential material in the WebSocket URL for **same-origin web UIs** served behind a reverse proxy.
- **Single-use ticket** is safer for **cross-origin SPAs, desktop WebViews, and direct daemon connections** without cookie/CSRF pitfalls, provided the ticket table is strictly bounded, single-use, short-lived, and origin-checked (or transmitted in-band as the initial authentication frame before `Hello`, avoiding query-string logging entirely).
- Neither mechanism replaces per-request/handoff authorization inside `raep-server` (`Authenticator` + `Authorizer`).

**Decision required from Jean before Step 2:** choose cookie-only, single-use ticket, or both as explicit mutually independent `raep-http` adapters.

---

## 4. TypeScript API Design: Option A (Approved as Direction Only)

Rust/`wasm-bindgen` cannot export generic types (`Client<D, C>`). Two options were compared:

- **Option A — Specialized WASM per domain behind a North-free `@raep/client` TS facade (approved as direction):**
  - `@raep/client`: pure TS facade + `DomainAdapter` contract + protocol `.d.ts` generated from `schemas.json`; **zero dependency on North**.
  - `@north/raep-client`: thin `north-domain-wasm` crate wrapping `Client<NorthDomain, WasmWebSocketCarrier<NorthDomain>>` via `wasm-bindgen`.
  - Consumer API: `RaepClient.connect({ endpoint, domain: NorthDomain })`.
  - Preserves full Rust-side validation of `NorthDomain` invariants (`UnsupportedPresentation`, `NorthResourceKind`, typed IDs) with no dynamic JSON domain.
- **Option B — Universal dynamic domain (`JsDomain` wrapping `serde_json::Value`):** rejected because it loses Rust-side invariants and duplicates validation in TypeScript.

---

## 5. TypeScript Types, Errors, Bundle Size, Runtimes, CI & Tests

- **Types:** generate `.d.ts` directly from `RAEP/schemas.json` (`127,956` bytes, `4,620` lines, Draft 2020-12 via `schemars 1.2.3`) plus a companion `north-domain` schema artifact. CI diffs generated `.d.ts` to prevent drift.
- **Errors:** discriminated TS union preserving `ConnectError`, `SendError`, `ClientError`, `ProtocolError`, and `WebSocketError` kinds and codes.
- **Bundle size (estimates; not yet compiled with `wasm-pack`):** core `raep-client` + `raep-transport` + `raep-types` ~120-250 KB raw (~50-90 KB gzipped after `wasm-opt -Oz`). `north-domain` currently pulls `tokio v1.55.0` and `tokio-util v0.7.20` via `norte-core`; feature-gating `tokio` in `norte-core` is the main optimization lever.
- **Runtimes:** browser native `WebSocket` + Node (>= 22 native `WebSocket` or `ws` with `Authorization: Bearer`). ES modules with lazy `init()` inside `RaepClient.connect(...)`.
- **CI & tests:** add a Rust `1.94.0` `wasm32-unknown-unknown` `cargo check` job to `RAEP` CI, and `wasm-bindgen-test` (headless Chromium + Node) executing `raep-conformance` scenarios against a real `northd` daemon.

---

## 6. Proposed Crates & Packages

| Repo | New Crate / Package | Responsibility |
|---|---|---|
| `RAEP` | `raep-wasm-core` | Conditional non-`Send` `Carrier` support (or `raep-client` cfg flag) + injected clock + `WasmWebSocketCarrier<D>` + `WebSocketCodec` framing |
| `RAEP` | `@raep/client` (TS package) | North-free TS facade (`RaepClient.connect`), `DomainAdapter`, generated `.d.ts`, typed error union |
| `North` | `north-domain-wasm` | Thin `wasm-bindgen` wrapper for `Client<NorthDomain, WasmWebSocketCarrier<NorthDomain>>` + `NorthDomain` schema |
| `North` | `@north/raep-client` (TS package) | Exports `NorthDomain` adapter implementing `@raep/client` |
| `Norte` (optional) | feature-gate `tokio` in `norte-core` | Keep pure message/part vocabulary `tokio`-free to shrink WASM bundle |

---

## 7. Step Plan & Effort Estimate

| Step | Scope | Rough Effort |
|---|---|---|
| 1 | `uuid/js` on `wasm32` (or `uuid >= 1.30`), injected clock in `negotiation::timestamp()`, conditional `Send` on `Carrier<D>`, `wasm32` CI check | 1-2 days |
| 2 | Browser auth adapter in `raep-http` (per decision on section 3) | 1-2 days |
| 3 | `WasmWebSocketCarrier<D>` (bounded FIFO ring, `CancelSafeRead`, `bufferedAmount` ceiling, `WebSocketCodec`, close/shutdown) | 2-3 days |
| 4 | `@raep/client` + `schemas.json` -> `.d.ts` pipeline + typed errors | 2 days |
| 5 | `north-domain-wasm` + `@north/raep-client` + optional `norte-core` `tokio` split | 2-3 days |
| 6 | Headless browser + Node E2E tests against real `northd` | 2-3 days |

**Total:** ~10-15 engineering days after auth decision and go-ahead.

---

## 8. Remaining Decisions & Risks

1. **Auth option (section 3):** cookie vs single-use ticket vs both.
2. **In-band vs query-string ticket delivery** (if single-use ticket is chosen).
3. **`#[cfg(not(target_arch = "wasm32"))] Send` on `Carrier<D>`** in `raep-client`.
4. **Bundle-size split of `tokio` from `norte-core`** (now vs after measuring actual `wasm-opt` output).
5. **Risk:** background-tab timer throttling may affect client-side keepalive/timeout heuristics; enforce authoritative timeouts on the server.
