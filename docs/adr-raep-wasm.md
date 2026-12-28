# ADR: RAEP WASM Compatibility

- **Status:** `implemented` (RAEP `#17`–`#20` + B4.2 Node/header carrier follow-up, Norte `#26`–`#27`, ICR `#22`, North `#100`–`#101` / `#105`, NorthExtensions `#37` / `#40`)
- **Date:** 2026-12-27 (updated after B4.2 Node.js carrier and Block 5 reconciliation)
- **Implemented Revisions:**
  - `Norte`: `95bfe9b5372b59f4d1dd6dadec898fbe987f56bd` (`norte-core` optional `runtime` feature)
  - `ICR`: `76ddc5d3b00b5104485d37567eaef8adf52c8ae5`
  - `RAEP`: `7cd44fcd61a0c5eef5947d3859ceac7e2beec274` (plus branch `feat/b4-2-node-and-b3-fencing`)
  - `North`: `cd5969b3a599f9a499dcdb6da9df59942a39bf35` (plus PR `#105`)
  - `NorthExtensions`: `e69031383cb927e5b9194211734b1bf0cc135cc9` (plus PR `#40`)
- **Decisions Adopted:**
  1. **Option A** — North-free `@raep/client` + specialized `north-domain-wasm` / `@north/domain`.
  2. **Preserve `Carrier<D>: Send`** — `raep-web` isolates JS objects in a `spawn_local` owner task with bounded `futures-channel` ends, `CancelSafeRead`, zero `unsafe`, zero `tokio`.
  3. **Portable clock & RNG** — target-gated `web-time` in `raep-client` and `uuid/js` in `raep-types` on `wasm32` only (native builds unchanged).
  4. **Opt-in cookie WebSocket auth & Node.js header carrier** — `POST`/`DELETE /raep/v3/session` (`HttpOnly; SameSite=Strict; Path=/raep/v3[; Secure]`), exact `Origin` allowlist, SHA-256 session table, live WebSocket close code `4001`. `CookieSecurity::LoopbackHttp` restricts non-HTTPS origins to loopback hosts (`localhost`, `127.0.0.1`, `[::1]`). For Node.js >= 22, `BrowserCarrier::connect_with_headers` forwards an allowlisted header map (`cookie`, `origin`, `authorization`) via Undici `WebSocket` options, and `BrowserTimer` falls back to `globalThis.setTimeout`/`clearTimeout`.
  5. **Explicit post-application confirmation** — `RaepConnection` exposes single-reader `nextDelivery()` + `confirmProcessed(ackToken)` so events are confirmed strictly after application processing, in contiguous FIFO order.
- **Known Open Gaps:**
  - `wasm-opt` optimization pass is optional/external unless installed; raw and gzip artifact budgets are enforced in North CI.
  - `@raep/client` and `@north/domain` remain `private: true` (unpublished to npm/crates.io).
  - Real Node >= 22/24 and headless Chrome end-to-end tests against a real `northd` daemon live in `North` (`tests/wasm_node_interop.py`, `tests/wasm_interop.py`).
  - `north-store-sql` retention parity remains out of scope.

---

## 0. Norte Reference Patterns Reused

Inspected directly in `Norte` (`20b032ab`):

| Norte file | Pattern observed | How RAEP applies it |
|---|---|---|
| `norte-core/Cargo.toml:43-51` | Splits `tokio`/`tokio-util` under `[target.'cfg(not(target_arch = "wasm32"))'.dependencies]` vs minimal `tokio` (`sync`, `macros`, `rt`), `tokio-util`, and `uuid` (`v4`, `serde`, `js`) under `[target.'cfg(target_arch = "wasm32")'.dependencies]`. | Gate `uuid/js` (in `raep-types`) and `web-time` (in `raep-client`) strictly under `cfg(target_arch = "wasm32")`. Native builds and dependency graphs remain unchanged. |
| `norte-http/Cargo.toml:42-67` | Separates native (`reqwest`, `tokio-tungstenite`, full `tokio`), `wasm32` (`tokio` `sync`/`time`/`macros`/`rt`), `wasm32-unknown-unknown` (`wasm-bindgen`, `wasm-bindgen-futures`, `js-sys`, `web-sys` explicit feature allowlist, `tokio-stream`), and `wasm32-wasip2` (`wasip2` optional). Splits dev-deps (`wasm-bindgen-test` vs native `tokio` net/test-util). | Gate the future browser carrier crate (`raep-web`) dependencies strictly under `cfg(all(target_arch = "wasm32", target_os = "unknown"))`. Keep `raep-net` native-only. |
| `norte-http/src/port.rs:183-190` | `TransportFuture<'a>` is unconditionally `Send` on every target — no `#[cfg]` split on the trait. | Keep `Carrier<D>` (`raep-client/src/connection.rs:14-25`) unconditionally `Send` (`send`, `recv`, `shutdown` return `+ Send`; `Error: Send + Sync + 'static`). |
| `norte-http/src/transports/fetch.rs:64-95` | Spawns a `wasm_bindgen_futures::spawn_local` task owning `AbortController`, `Request`, and `Response`, answering through a `tokio::sync::oneshot::channel`; `tokio::select!` (`biased`) races `sender.closed()` against the fetch to call `controller.abort()`. | Spawn a `spawn_local` owner task holding `web_sys::WebSocket` and all JS `Closure` handlers. The carrier struct holds only `Send` channel ends. |
| `norte-http/src/transports/fetch/helpers.rs:52-123` | Bridges `ReadableStreamDefaultReader` into a bounded `tokio::sync::mpsc::channel(8)` so the returned stream is `Send` without `unsafe impl Send`; races `reader.read()` against `sender.closed()` and calls `reader.cancel()` on drop. | Bridge `onmessage` into a bounded `futures_channel::mpsc` (zero `tokio` needed in RAEP's browser carrier). Dropping the carrier closes `cmd_tx`/`inbound_rx` and causes the owner task to close the socket and detach all JS handlers. |
| `scripts/check-wasm.sh` & `.github/workflows/rust.yml:251-281` | Separate `wasm` compile-matrix job (`wasm32-unknown-unknown` and `wasm32-wasip2`) and `browser` job (`nanasess/setup-chromedriver@v2`, `wasm-bindgen-cli`, `CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER=wasm-bindgen-test-runner`, `WASM_BINDGEN_TEST_TIMEOUT=120`) running real tests inside Chrome. | Add a `wasm32-unknown-unknown` compile job plus a real-browser `wasm-bindgen-test` job against a real daemon in RAEP CI. |

---

## 1. Target-Specific Dependencies and Features (Native Unchanged)

### Empirical Crate Matrix (`cargo +1.94.0 check --target wasm32-unknown-unknown`)

Every crate below was checked directly on **Rust `1.94.0`** (unmodified, then with target-gated `uuid/js` on `wasm32` only).

| Crate | Unmodified (Rust 1.94.0) | With target-gated `uuid/js` | Root Cause / Host Dependencies |
|---|---|---|---|
| `raep-types` | FAIL: `uuid-1.29.0/src/rng.rs` `E0433` (missing `RngImp`) | **PASS** | Needs `uuid/js` on `wasm32` only (or future bump to `uuid >= 1.30`, which uses `uuid-rng-internal` + `wasm-bindgen`) |
| `raep-core` | FAIL: `uuid-1.29.0` `E0433` | **PASS** | Pure protocol state machine |
| `raep-ports` | FAIL: `uuid-1.29.0` `E0433` | **PASS** | Trait bounds include `Send + Sync` |
| `raep-transport` | FAIL: `uuid-1.29.0` `E0433` | **PASS** | Pure framing codec (`WebSocketCodec`, SSE parser); zero runtime deps |
| `raep-client` | FAIL: `uuid-1.29.0` `E0433` | **PASS** | Needs `web-time` on `wasm32` (section 3); `Carrier<D>` stays `Send` (section 2) |
| `raep-memory` | FAIL: `uuid-1.29.0` `E0433` | **PASS** | Useful for in-browser tests/mocks |
| `raep-server` | FAIL: `uuid-1.29.0` `E0433` | FAIL: `getrandom-0.3.4/src/lib.rs` `E0425` (`backends::inner_u32`, `inner_u64`) | Server-side; pulls `jsonschema` -> `ahash` -> `getrandom 0.3` |
| `raep-net` | FAIL: `getrandom-0.3.4` `E0425` | FAIL (host deps) | Native Tokio carrier (`tokio`, `reqwest`, `tokio-tungstenite`, `rustls`) |
| `raep-http` | FAIL: `getrandom-0.3.4` `E0425` | FAIL (host deps) | Native server (`axum`, `tokio`, `rustls`) |
| `north-domain` | **PASS** (`31.36s`) | **PASS** | `North` locks `uuid v1.30.0`, which pulls `uuid-rng-internal v1.30.0` -> `getrandom 0.4.4` -> `wasm-bindgen v0.2.130`. Transitively pulls `tokio v1.55.0` and `tokio-util v0.7.20` via `norte-core` |

### Target-Gated Manifest Changes (Throwaway Prototype)

- **`raep-types/Cargo.toml`**:
  ```toml
  [target.'cfg(target_arch = "wasm32")'.dependencies]
  uuid = { version = "1", features = ["v4", "serde", "js"] }
  ```
- **`raep-client/Cargo.toml`**:
  ```toml
  [target.'cfg(target_arch = "wasm32")'.dependencies]
  web-time = "1"
  ```
- **`raep-web-proto/Cargo.toml`** (browser-only deps strictly gated):
  ```toml
  [target.'cfg(all(target_arch = "wasm32", target_os = "unknown"))'.dependencies]
  futures-channel = { version = "0.3", default-features = false, features = ["std", "sink"] }
  futures-util = { version = "0.3", default-features = false, features = ["sink", "std"] }
  js-sys = "0.3"
  wasm-bindgen = "0.2"
  wasm-bindgen-futures = "0.4"
  web-sys = { version = "0.3", features = [
      "BinaryType",
      "CloseEvent",
      "ErrorEvent",
      "MessageEvent",
      "WebSocket",
  ] }
  ```

### Proof That Native Builds Are Unchanged

Verified directly on the throwaway branch `proto/wasm-carrier` with `cargo +1.94.0`:
- `cargo +1.94.0 tree -p raep-client -e features -i uuid --target x86_64-unknown-linux-gnu --offline`: lists only `default`, `rng`, `serde`, `std`, `v4` — **no `js`**.
- `cargo +1.94.0 tree -p raep-client -e features -i uuid --target wasm32-unknown-unknown --offline`: adds `js` solely under `wasm32`.
- `cargo +1.94.0 tree -p raep-client -e features -i web-time --target x86_64-unknown-linux-gnu --offline`: `warning: nothing to print.` — **no `web-time` on native**.
- `cargo +1.94.0 check -p raep-types -p raep-core -p raep-transport -p raep-client -p raep-web-proto --offline`: **PASS**.
- `cargo +1.94.0 test -p raep-client --offline`: **22 passed; 0 failed**.

---

## 2. Keeping `Carrier<D>`'s `Send` Bounds (Prototype Evidence)

**Decision:** **Do not change `Carrier<D>` (`raep-client/src/connection.rs:14-25`).** All `Send`, `Sync`, and `'static` bounds stay identical to `main`, matching `norte-http/src/port.rs:183-190`.

### Prototype Architecture (`raep-web-proto` on `proto/wasm-carrier`)

Instead of weakening `Carrier<D>` with `#[cfg(not(target_arch = "wasm32"))]`, the throwaway crate `raep-web-proto` isolates all `!Send` JS objects inside one `wasm_bindgen_futures::spawn_local` owner task:

- **Carrier struct (`BrowserWebSocketCarrier<D>`):** holds only `Send` channel ends and scalars (`cmd_tx: futures_channel::mpsc::Sender<Command>`, `inbound_rx: futures_channel::mpsc::Receiver<Result<Frame<D>, BrowserError>>`, `frame_bytes: usize`, `usable: bool`). Zero `unsafe`, zero `tokio`.
- **Owner task (`drive_socket`):** owns `web_sys::WebSocket` and all four `wasm_bindgen::closure::Closure` handlers (`onopen`, `onmessage`, `onerror`, `onclose`). On exit, `detach(&socket)` calls `set_on*(None)` on all four callbacks before dropping the closures and socket.
- **Defined bounds:**
  - `max_frame_bytes` (default `DEFAULT_MAX_FRAME_BYTES`, 1 MiB): enforced both directions via `raep_transport::WebSocketCodec` and tightened on `Control::Hello`. Binary frames (`!JsString`) fail with `BrowserError::Protocol`.
  - `inbound_capacity` (default `64`): bounded `mpsc::channel`; synchronous `onmessage` uses `try_send` and never blocks or grows unboundedly.
  - `outbound_capacity` (default `16`): bounded `mpsc::channel`; `send()` awaits channel space and a per-frame `oneshot` acknowledgement.
  - `max_buffered_bytes` (default `1 MiB`): checked via `socket.buffered_amount().checked_add(len)` before `send_with_str`; rejects loudly with `BrowserError::Capacity`.
- **Defined close, cancel, and backpressure behavior:**
  - **Cancel `recv()`:** dropping a pending `recv()` future leaves `inbound_rx` intact in the carrier, preserving FIFO order and frame delivery (`CancelSafeRead<D>`).
  - **Cancel `send()`:** a send cancelled after enqueueing may still reach the peer; `Client` marks the connection unusable until reconnected (never auto-retried).
  - **Cancel `connect()`:** dropping the connect future closes `ready_rx`; the owner task races `ready_tx.cancellation()` against `evt_rx.next()` and detaches/closes the socket immediately.
  - **Explicit `shutdown()`:** sends `Command::Close`, awaits the `oneshot` ack, marks `usable = false`, and detaches handlers.
  - **Drop carrier:** closing `cmd_tx` ends `cmd_rx` in `drive_socket`, triggering `socket.close()` and `detach(&socket)`.
  - **Gaps remaining for production (not implemented in minimal prototype):**
    1. Use a dedicated terminal latch (`AtomicBool` / watch slot) for `Overflow`, `Error`, and `Close` code instead of sharing a 4-slot `evt_tx` queue, so an inbound overflow surfaces `BrowserError::Capacity` specifically (the prototype currently sends `SocketEvent::Error`, mapping to `BrowserError::Interrupted`) and cannot be crowded out by earlier events.
    2. Wire connect, send, read, and close deadlines to browser timers (`setTimeout` / `AbortSignal.timeout`).
    3. Verify close-handshake drain order and CORS/auth requirements in a real browser.

### Compiler Evidence (`wasm32-unknown-unknown`)

The prototype includes a compile-time proof (`assert_carrier_and_client_are_send`) asserting `T: Send` on a future combining `BrowserWebSocketCarrier::<D>::connect`, `raep_client::Client::connect`, `client.send`, `client.receive`, and `client.shutdown`:

- `cargo +1.94.0 check -p raep-types -p raep-core -p raep-transport -p raep-client -p raep-web-proto --tests --target wasm32-unknown-unknown --offline`: **PASS** (`4.71s`, zero `Send` errors).
- `cargo +1.94.0 clippy -p raep-web-proto --tests --target wasm32-unknown-unknown --offline -- -D warnings`: **PASS** (`4.30s`).
- `cargo +1.94.0 clippy -p raep-client -p raep-types --target wasm32-unknown-unknown --offline -- -D warnings`: **PASS** (`14.35s`).

Because keeping `Carrier<D>`'s `Send` bounds succeeded cleanly on `wasm32-unknown-unknown` with zero `unsafe`, **no trait change is proposed**.

---

## 3. Portable Clock (`web-time`)

`raep-client/src/connection/negotiation.rs:82-87` calls `std::time::SystemTime::now()`, which compiles on `wasm32-unknown-unknown` and **panics at runtime**.

Replace it using target-gated `web-time` (leaving native builds strictly on `std::time`):

```rust
fn timestamp() -> Result<i64, ClientError> {
    #[cfg(not(target_arch = "wasm32"))]
    use std::time::{SystemTime, UNIX_EPOCH};
    #[cfg(target_arch = "wasm32")]
    use web_time::{SystemTime, UNIX_EPOCH};

    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ClientError::Protocol)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| ClientError::Protocol)
}
```

Native `cargo tree` confirms `web-time` is never pulled on `x86_64-unknown-linux-gnu`. Background tabs may throttle JS timers, so authoritative timeouts remain server-side in `raep-server`. Entropy (`Uuid::new_v4()` in `raep-types/src/ids.rs:106` and `north-domain/src/identity.rs:75`) uses `crypto.getRandomValues` via `uuid/js` on `wasm32`.

---

## 4. Browser WebSocket Authentication: Cookie vs Single-Use Ticket

`raep-http/src/state.rs:97` requires `Authorization: Bearer <token>` on `/raep/v3/ws` upgrade (`raep-http/src/websocket/upgrade.rs:21-24`), with subprotocol `raep.v3` checked at `upgrade.rs:15-20`. The browser `new WebSocket(url, protocols)` API **cannot set custom HTTP headers**. Long-lived bearer tokens must never be placed in URL query strings or `Sec-WebSocket-Protocol`.

| Criterion | Option 1: Session Cookie (`HttpOnly; Secure; SameSite=Strict`) | Option 2: Single-Use WebSocket Ticket |
|---|---|---|
| **Cross-origin / multi-deployment support** | Weak: requires same-origin or reverse proxy; cross-site cookies fail or weaken `SameSite` | Strong: works across origins (with explicit CORS on ticket `POST` and `Origin` check on WS upgrade) |
| **CSRF protection** | Must enforce strict `Origin` header check on WS upgrade + `SameSite=Strict` + anti-CSRF token on mutating HTTP routes | Naturally CSRF-resistant when minted via authenticated `POST` requiring `Authorization: Bearer` header |
| **Exposure in URLs / proxy logs** | None (sent in `Cookie` header only) | If sent in query string: appears briefly in access logs even though single-use. Safer if sent in an initial auth frame before `Hello` |
| **Replay window / blast radius** | Valid for cookie lifetime until revoked/expired | Minimal: single-use, atomic consume on upgrade, short TTL (e.g. 15-30s), bound to principal/origin/scope |
| **Revocation on disconnect / logout** | Straightforward server-side session revocation; existing socket dropped on revocation | Ticket only authorizes upgrade; ongoing authority still bound to principal/session revocation in `raep-server` |
| **Daemon / CLI / embedded parity** | Requires cookie/session issuance layer in front of `raep-http` | Fits naturally alongside existing `Authenticator` (`POST /raep/v3/ws-ticket` with `Authorization: Bearer` -> opaque random ticket) |
| **Server state & bounds** | Requires bounded session table | Requires bounded single-use ticket table with strict TTL and atomic consume (fail-closed on capacity) |
| **Browser ergonomics** | Transparent (`credentials: "include"`) for same-origin web apps | Requires one `fetch(POST)` round-trip before opening `WebSocket` (also cleanly handles reconnect by minting a fresh ticket) |
| **Node / native compatibility** | Native/Node keep `Authorization: Bearer` directly | Native/Node keep `Authorization: Bearer` directly |

Neither mechanism replaces per-request/handoff authorization inside `raep-server` (`Authenticator` + `Authorizer`). **Note:** HTTP + SSE over `fetch` can send `Authorization: Bearer` directly and requires no auth wire change (only explicit CORS allowlists, never permissive defaults).

**Decision required from Jean before changing `raep-http`:** choose cookie-only, single-use ticket (query string vs in-band initial frame), or both as independent adapters.

---

## 5. CI: `wasm32` Compile Check + Real Browser Tests Against a Real Daemon

Mirroring `Norte/scripts/check-wasm.sh` and `Norte/.github/workflows/rust.yml:251-281`, add two CI jobs in `RAEP/.github/workflows/ci.yml`:

1. **`wasm` compile job** (pinned Rust `1.94.0` + `MSRV 1.89.0` check where dependencies allow):
   ```bash
   cargo check --locked -p raep-types -p raep-core -p raep-ports -p raep-transport -p raep-client -p raep-memory -p raep-web --target wasm32-unknown-unknown
   ```
   (And assert native `cargo tree -p raep-client -e features -i uuid --target x86_64-unknown-linux-gnu` contains no `js`, and `web-time` is absent on native.)
2. **`browser` job** (headless Chrome via `chromedriver` + `wasm-bindgen-cli`, `WASM_BINDGEN_TEST_TIMEOUT=120`, `CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER=wasm-bindgen-test-runner`):
   - Starts a **real `raep-http` server** (in `RAEP` CI) — and in `North` CI, a **real composed `northd` daemon** — bound to `127.0.0.1` with explicit test CORS/origin config, never a mocked WebSocket.
   - Exercises: connect & handshake, domain identity mismatch rejection, submit, streaming events, cancel, reconnect & replay from confirmed cursor, revoked access rejection, oversized frame rejection, binary frame rejection, and server disconnect.
   - Reports actual `.wasm` artifact size after `wasm-opt -Oz` (raw and gzipped).
   - Node (>= 22 native `WebSocket`) is added only if Node support is claimed and tested in CI.

---

## 6. What Norte Does NOT Cover

`Norte` solves target-specific Cargo gating, keeping a transport trait `Send` via `spawn_local` + bounded channels, and running `wasm-bindgen-test` in Chrome. It **does not** cover three RAEP-specific layers, which must be designed and built separately:

1. **JS exports (`wasm-bindgen` API surface):** `Norte` is consumed from Rust code compiled to WASM. RAEP needs an explicit JS/TS surface (async `connect`, typed errors, async iteration of events, explicit `close()`/`dispose()`) and must handle the fact that `wasm-bindgen` cannot export Rust generics (`Client<D, C>`).
2. **TypeScript types from `NorthDomain`:** `RAEP/schemas.json` (`127,956` bytes, `4,620` lines, Draft 2020-12 via `schemars 1.2.3`) describes only the **reference domain**, not `NorthDomain`. Generating `.d.ts` definitions for the real daemon requires emitting a schema/type artifact from `NorthDomain`'s authoritative Rust wire types (with CI drift checks) and keeping `@raep/client` strictly free of any `North` dependency.
3. **Domain injection (`RaepClient.connect({ endpoint, domain: NorthDomain })`):** Because `wasm-bindgen` cannot export generic `Client<D, C>`, RAEP uses **Option A** (approved as direction only): a North-free `@raep/client` TS facade defining `DomainAdapter`, paired with a thin `north-domain-wasm` crate in `North` that monomorphizes `Client<NorthDomain, BrowserCarrier<NorthDomain>>` and preserves full Rust-side validation of `NorthDomain` invariants (`UnsupportedPresentation`, `NorthResourceKind`, typed IDs). Option B (a universal dynamic `JsDomain` wrapping `serde_json::Value`) remains rejected.

---

## 7. Proposed Crates, Packages & Remaining Decisions

| Repo | New Crate / Package | Responsibility |
|---|---|---|
| `RAEP` | `raep-web` (beside `raep-net`) | Target-gated browser carrier(s) preserving `Carrier<D>`'s `Send` bounds (`spawn_local` + bounded `futures-channel`), `WebSocketCodec`, explicit deadlines, close/cancel/overflow semantics |
| `RAEP` | `@raep/client` (TS package) | North-free TS facade (`RaepClient.connect`), `DomainAdapter`, generic protocol `.d.ts`, typed error union |
| `North` | `north-domain-wasm` | Thin `wasm-bindgen` instantiation of `Client<NorthDomain, BrowserCarrier<NorthDomain>>` + `NorthDomain` schema artifact |
| `North` | `@north/domain` (or `@north/raep-client`) | Exports `NorthDomain` adapter + generated `NorthDomain` `.d.ts` |
| `Norte` (optional) | feature-gate `tokio` in `norte-core` | Shrinks `north-domain` WASM bundle by keeping message/part vocabulary `tokio`-free (measure with `wasm-opt` first) |

### Status & Historical Notes

All initial decisions (browser WS auth via cookie, `Send`-preserving `raep-web`, `@raep/client`, and `norte-core` optional `runtime` feature) are implemented on `main`. Branch `proto/wasm-carrier` remains a local unmerged throwaway prototype from the investigation phase.
