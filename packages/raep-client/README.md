# `@raep/client`

Domain-agnostic TypeScript facade for specialized RAEP WASM domain bindings
(Option A in `docs/adr-raep-wasm.md`).

- Zero dependency on `North` or any concrete domain runtime.
- `RaepClient.connect({ endpoint, token?, auth?, origin?, domain })`:
  - `"cookie"` (default): exchanges an optional bearer token for an
    `HttpOnly; SameSite=Strict` cookie via `POST /raep/v3/session`. In Node.js,
    extracts the `Set-Cookie` pair and forwards it via `wsHeaders` (along with
    `origin` when provided) so `fetch` and `WebSocket` share the session
    without putting credentials in URLs or subprotocols.
  - `"bearer"` (Node.js only): forwards `Authorization: Bearer <token>` via
    `wsHeaders` on the WebSocket upgrade; rejected with `configuration` error in
    browser runtimes.
- Validates the negotiated `DomainIdentity` and returns the typed connection.
- Each domain package (for example `@north/domain` wrapping
  `north-domain-wasm`) implements `DomainAdapter` and generates its own
  TypeScript declarations from its authoritative Rust contracts.
  `RAEP/schemas.json` describes only the reference domain.
- Zero runtime dependencies. Remains `private: true` (unpublished).

## Verification

```sh
node --test packages/raep-client/tests/client.test.ts
npx --yes -p typescript@5.9 tsc -p packages/raep-client/tsconfig.json --noEmit
```
