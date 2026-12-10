# Capabilities

**Authoritative owner:** `raep-types::capabilities` for the declarations and
negotiation; `rfc.md` §6.1 for registry names.

## Four facts, never collapsed

| Fact | Question | Owner |
| --- | --- | --- |
| Advertised | Does the implementation support this behavior? | Server capability registry |
| Negotiated | Did this peer and this client both agree on it? | `CapabilityRegistry::negotiate` |
| Authorized | May this principal use it on this resource? | `Authorizer` |
| Available | Can it be used right now? | Runtime / server state |

A capability is a declaration, never a grant. A server may implement
`history` and still deny it to one principal; a client may negotiate
`presentation` and still lack permission to act on one view.

## Contract

```rust
pub struct Capability {
    pub name: String,
    pub profile: Option<String>,
    pub requires: Vec<String>,
    pub advertised: bool,
}
```

- A capability whose declared dependency is not advertised is withheld
  (`CapabilityRegistry::usable`) instead of advertised and failing later.
- Negotiation returns the intersection of the server's usable set and the
  client's list. It never changes a capability's meaning: a negotiated
  capability is either the same behavior or absent.
- Names are registry identifiers: lowercase components separated by `.`, with
  extension namespaces prefixed `X_<ns>_`.

## Profiles

A profile is a named group of capabilities with a conformance requirement
(`Profile`). Profiles express dependency structure without a rigid global
conformance ladder:

- `history.item_pagination` requires `history`.
- `presentation` requires `transport.ws` or `transport.sse`.
- `delegation` requires `tools` and `resilient`.
- `federation` requires `delegation`.

A runtime that implements none of them is still a conforming core server.

## Internal boundaries

`raep-http` never re-implements negotiation per carrier; it uses the same
registry as the WebSocket binding. The admission pipeline checks authorization
separately from negotiation.

## Failure semantics

- Requesting an unadvertised capability: `CAPABILITY_REQUIRED`.
- Negotiated but unauthorized: `FORBIDDEN` (not `CAPABILITY_REQUIRED`).
- Unknown extension capability: ignored for observation, `UNKNOWN_TYPE` for
  a mutation request.

## Verification

`raep-types/tests/profiles.rs::capability_negotiation_is_not_authorization`
and the conformance scenarios that skip when a capability is absent.
