# `@raep/client`

Domain-agnostic TypeScript facade for specialized RAEP WASM domain bindings
(Option A in `docs/adr-raep-wasm.md`).

- Zero dependency on `North` or any concrete domain runtime.
- `RaepClient.connect({ endpoint, token?, domain })` exchanges an optional
  bearer token for an `HttpOnly; SameSite=Strict` cookie via
  `POST /raep/v3/session` (never placing tokens in WebSocket URLs or
  subprotocols), validates the negotiated `DomainIdentity`, and returns the
  typed connection.
- Each domain package (for example `@north/domain` wrapping
  `north-domain-wasm`) implements `DomainAdapter` and generates its own `.d.ts`
  types from its authoritative Rust contracts. `RAEP/schemas.json` describes
  only the reference domain.
- Zero runtime dependencies. Run tests with `npm test` (Node >= 22).
