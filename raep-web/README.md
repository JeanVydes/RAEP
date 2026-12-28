# raep-web

Portable WebSocket carrier for `raep-client::Client<D, C>` targeting browsers
(pages and Web Workers) and Node.js >= 22 (`globalThis.WebSocket` / Undici).

- Keeps all `Send` bounds on `Carrier<D>` unchanged: a `spawn_local` task owns
  the `WebSocket`, event closures, and timers; `BrowserCarrier<D>` holds only
  bounded `futures-channel` endpoints and a shared terminal latch.
- Zero `unsafe`, zero `tokio`.
- Browser pages and workers use `BrowserCarrier::connect` with session-cookie
  authentication (`HttpOnly; Secure; SameSite=Strict` with exact server-side
  `Origin` checks in `raep-http`). Never place bearer tokens in WebSocket URLs
  or subprotocols.
- Node.js >= 22 callers may use `BrowserCarrier::connect_with_headers` with an
  explicit allowlist (`cookie`, `origin`, `authorization`; max 4 KiB total, no
  CRLF or duplicate headers) passed to the Undici `WebSocket` options object.
- `BrowserTimer` supports `Window`, `WorkerGlobalScope`, and
  `globalThis.setTimeout`/`clearTimeout` (Node.js).
- Enforces `max_frame_bytes` (via `raep_transport::WebSocketCodec`), bounded
  inbound/outbound queues, `bufferedAmount` ceilings, an explicit `connect()`
  deadline, immediate socket close/detachment on inbound protocol/overflow
  errors, `CancelSafeRead`, and full handler detachment on close or drop.
