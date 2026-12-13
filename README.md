# RAEP

A client can submit work to a remote agent, follow several executions,
answer an interaction and recover a dropped stream without knowing how the
agent works. A host can expose an operation that the client has never seen,
including an exact input and output contract. RAEP does not run the agent.

**Protocol draft.** The [normative RFC](rfc.md) and [generated wire reference](docs/frame-index.md)
define an incompatible baseline. The reference describes the vocabulary,
not what a deployment supports. Check the actual negotiation.

- Implement a peer: [JSON Schema](schemas.json), [wire vectors](vectors.json).
- Connect an independent agent and client: [runnable public walkthrough](example/project/README.md).
- Use the native client: [WebSocket and HTTP/SSE carriers](raep-net/README.md).
- Connect a host: [integration guide](docs/implementation-guide.md).
- Replace a harness client: [consumer migration guide](docs/implementation/consumer-migration.md).
- Inspect reproducible performance: [RAEP 2.0 benchmarks](docs/implementation/benchmarks.md).
- Review ownership: [architecture](ARCHITECTURE.md) and [decisions](architecture/decisions/README.md).
- Verify locally: [setup and checks](CONTRIBUTING.md).
- Report a vulnerability: [security policy](SECURITY.md).

The workspace contains Rust implementations and independent interoperability
fixtures. Volatile storage does not guarantee recovery across restarts.
Production durability requires a host journal and runtime reconciliation.
