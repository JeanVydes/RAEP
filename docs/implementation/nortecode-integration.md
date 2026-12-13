# Downstream integration boundary

No consumer migration is part of this protocol change. Norte Code is one
possible host, not a required dependency or a privileged wire dialect.

Replace local protocol clients, retry correlation, ACKs, replay, reconnect,
delivery, attachment authority, admission and binding adapters only after
testing the replacement against the same public contracts as any other host.
Do not run parallel admission or sequencing paths. Treat older stored wire
receipts as belonging to their original protocol baseline; never reinterpret
them as current authority or as proof of an effect.

Keep agent execution, canonical history, context projection, checkpoints,
tool supervision, host persistence, extension composition, accounting and
policy with the host. Map authorized public observations only. Public
operations can expose extension behavior without transferring credentials,
agent state or internal plugin contracts. Cross-process recovery requires
an explicit journal implementation and stable invocation reconciliation
with the runtime.
