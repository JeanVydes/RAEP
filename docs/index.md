# Remote Agent Execution Protocol 2.0

A client can discover an agent, submit work, answer an interaction and
recover a disconnected stream. The host keeps its own execution strategy,
credentials, policy and private history.

## Implement a peer

Read the [normative RFC](https://github.com/JeanVydes/RAEP/blob/main/rfc.md)
for behavior and the [generated wire reference](frame-index.md) for the
vocabulary. Validate frame shape with the
[JSON Schema for the reference domain](https://github.com/JeanVydes/RAEP/blob/main/schemas.json)
and check both accepted and rejected [vectors](https://github.com/JeanVydes/RAEP/blob/main/vectors.json).
Both artifacts instantiate `raep_reference::ReferenceDomain`; a deployment with
another `raep_types::Domain` generates its own schema from `Frame<YourDomain>`.
The repository links track `main`. Pin all artifacts to the same revision
when testing a specific peer.

## Connect an application

- [Run the editor and client](https://github.com/JeanVydes/RAEP/blob/main/example/project/README.md)
  as separate processes over WebSocket and HTTP/SSE.
- [Integrate a host](implementation-guide.md) or [replace a harness client](implementation/consumer-migration.md)
  without duplicating protocol state.
- [Change operation availability](operation-availability.md) without
  changing the meaning of a contract.
- [Test a journal](implementation/journal-conformance.md) and distinguish
  stream replay from runtime effect recovery.

## Evaluate the implementation

[Architecture and boundaries](https://github.com/JeanVydes/RAEP/blob/main/ARCHITECTURE.md) ·
[RAEP 2.0 measurements](implementation/benchmarks.md) ·
[Release procedure](https://github.com/JeanVydes/RAEP/blob/main/docs/release.md)
