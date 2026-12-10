# ADR-0001 - Protocol and runtime independence

**Status:** accepted

## Context

RAEP is the remote-interaction layer; a runtime is the agent that does the work. The two were entangled: `raep-application` shipped an `ExecutionCoordinator` parameterized by `ModelProvider` and `ToolExecutorPort`, so any RAEP consumer was pushed toward one inference loop.

## Decision

RAEP owns remote interaction infrastructure. Concrete runtimes own agent execution, including inference, tools, context and orchestration. No mandatory adoption of one agent loop, no provider abstraction of RAEP's own.

## Alternatives considered

- Keep the coordinator as a reference runtime (rejected: it makes inference part of the protocol path).
- Define a universal `AgentRuntime` trait (rejected: forces every runtime into one shape).
- Define small independent capability contracts in `raep-ports` (chosen).

## Consequences

The protocol path has no model or tool dependency. Runtimes implement only what they have. The cost is that richer features live with the runtime, not in RAEP.

## Compatibility impact

No wire change. Rust API: `ExecutionCoordinator`, `ModelProvider`, `ModelStream`, `ModelEvent`, `ToolExecutorPort` were removed from `raep-application` and `raep-ports`.

## Verification

`cargo metadata` shows no inference crate; `raep-ports/tests/contracts.rs` implements a runtime without a model loop.
