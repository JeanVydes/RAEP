# RAEP architecture

One invariant separates the protocol from a host: two independent runtimes
may execute the same public request differently while interoperating with the
same client. A host can replace its agent loop, tooling or persistence without
changing the wire. A client can change its interface without knowing those
details.

## Request path

1. The binding authenticates and limits a connection. Decode once into a
   typed frame. Message family determines required header metadata.
2. Apply the operational set negotiated for this connection. Intersect
   installed support with configuration and peer support; close dependencies
   by removing unsupported entries.
3. Resolve principal, attachment and resource authority for the exact action.
   Discovery and presentation grant nothing.
4. The server reserves an invocation before passing it to its owner. Runtime
   ports expose observations, not hidden agent state. Extension operations
   use one dispatcher, including dynamically described contracts.
5. A single stream owner orders publication. A durable implementation commits
   related state atomically under its fence. The carrier only delivers it.
6. The client resolves request correlations, assembles public messages,
   detects gaps and tracks ACKs. Losing a response does not authorize retry.

## Boundaries

See the [ownership map](architecture/ownership.md), [decisions](architecture/decisions/README.md),
[performance method](architecture/performance.md) and [integration guide](docs/implementation-guide.md).
The [RFC](rfc.md) is normative. Tests of a pure transition, wire vectors,
two independent peers and restart under a host journal answer different
questions. None can stand in for the others.
