# ADR-0034 - RAEP 3.0 closure and resolved external consumer graph

**Status:** accepted by Jean; implementation complete; independent review pending

## Context

The final audit accepted the generic domain direction and authorized the
remaining architectural decisions. It also identified GD-R29: the external
consumer dependency check must verify the resolved Cargo graph (including
target-specific, inherited, transitive and feature-resolved packages), not
only a hand-parsed subset of manifests.

## Decisions

1. **Wire version:** RAEP wire is `3.0`. `"2.0"` frames are rejected. No
   legacy adapter, fallback or multi-version wire negotiation is introduced.
   HTTP routes use `/raep/v3/...` and the WebSocket subprotocol is `raep.v3`.
2. **Domain identity:** `DomainIdentity { name, version }` is retained.
   Negotiation requires exact equality of both fields. `compatible_with()` is
   removed. First-party and reference domains therefore use exact identity;
   cross-version compatibility is deferred until a proven need and explicit
   contract exist.
3. **Schema generation:** `DomainSchema` remains an opt-in capability;
   communicating with RAEP does not require `JsonSchema`. `schemas.json` and
   `vectors.json` remain instantiations of `raep_reference::ReferenceDomain`.
4. **Reference domain:** `raep-reference` remains non-publishable and is
   forbidden as a production dependency of protocol crates.
5. **Presentation and extensions:** generic Presentation, typed/dynamic
   operation registration and extension mechanisms are preserved.
6. **GD-R29 resolved graph check:**
   - `scripts/check_external_consumer.py` invokes
     `cargo metadata --locked --filter-platform <rustc host triple>` without
     `--offline`, so CI can resolve the actual host graph.
   - It requires the external consumer's direct normal dependencies to be
     exactly `raep-client`, `raep-net` and `service-domain`.
   - It traverses every normal edge in the resolved graph and rejects
     `raep-server`, `raep-http`, `raep-ports`, `raep-memory`, `raep-core`,
     `raep-reference`, `raep-conformance`, `raep-example` and `raep-benches`.
   - `scripts/verify.sh` runs both the external consumer tests and this graph
     check.

## Consequences

- Existing 2.0 clients receive a protocol/version or domain rejection before
  domain-dependent requests are admitted.
- A client and server must agree on the exact domain name and version in
  addition to the RAEP wire version.
- The external consumer property is checked against Cargo's real resolved
  identity graph in hosted CI, not a manual manifest approximation.
- Independent review and merge authorization remain external to this
  implementation.
