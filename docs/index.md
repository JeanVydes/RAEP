# Remote Agent Execution Protocol

RAEP lets clients discover agents and host-defined operations, observe work,
respond to requests and recover stream continuity. The protocol is specific
to agents, not to a particular harness or inference provider.

Read the [wire reference](frame-index.md) alongside the
[normative specification](https://github.com/JeanVydes/RAEP/blob/main/rfc.md).
Use the schema and vectors **from the same revision as the peer**.
The [integration guide](implementation-guide.md) explains what the host
must provide. The [consumer migration guide](implementation/consumer-migration.md)
shows how to replace a harness-specific client. The [journal conformance guide](implementation/journal-conformance.md)
explains how to verify an external backend. [RAEP 2.0 benchmarks](implementation/benchmarks.md) distinguish the
current protocol from pre-2.0 measurements.
