# raep-web

Browser WebSocket carrier for `raep-client::Client<D, C>`.

- Keeps all `Send` bounds on `Carrier<D>` unchanged: a `spawn_local` task owns
  the `web_sys::WebSocket`, event closures, and timers; `BrowserCarrier<D>`
  holds only bounded `futures-channel` endpoints and a shared terminal latch.
- Zero `unsafe`, zero `tokio`.
- Designed for session-cookie authentication (`HttpOnly; Secure; SameSite=Strict`
  with exact server-side `Origin` checks in `raep-http`). Never place long-lived
  bearer tokens in WebSocket URLs or subprotocols.
- Enforces `max_frame_bytes` (via `raep_transport::WebSocketCodec`), bounded
  inbound/outbound queues, `bufferedAmount` ceilings, an explicit `connect()`
  deadline (`BrowserTimer`), immediate socket close/detachment on inbound
  protocol/overflow errors, `CancelSafeRead`, and full handler detachment on
  close or drop. `WebSocket.send` and `WebSocket.close` are non-blocking in
  browsers; `recv()` currently relies on caller-side timeouts.
