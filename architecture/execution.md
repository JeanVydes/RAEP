# Execution

**Authoritative owner:** the concrete runtime owns execution; `raep-types`
owns the portable representation of its lifecycle and activity.

## Lifecycle and activity are independent

`ExecutionLifecycle` answers *how far has the work got*:

```text
Admitted -> Queued -> Active -> Cancelling -> Settled { outcome }
     \         \         \           /
      `--------`-------->`---------`
```

`ActivitySet` answers *what is happening right now*: preparing context,
calling a provider, reasoning, producing output, executing a tool, awaiting
approval, retrying, compacting, waiting on another execution, or a
runtime-defined custom activity.

Rules:

- Several activities may coexist.
- Activity never determines the lifecycle: a settled execution has no
  activities, but an empty activity set does not settle an execution.
- A late event never reopens a settled execution
  (`ExecutionLifecycle::can_transition_to`).
- Cancellation is a request (`Cancelling`) until the runtime confirms it
  (`Settled { outcome: Cancelled { acknowledged } }`).
- An interrupted execution is `Indeterminate`, not `Failed`: the protocol
  does not claim that nothing happened.

## Typed outcomes

| Outcome | Meaning |
| --- | --- |
| `Completed { stop_reason }` | Normal end |
| `Failed { code, message, retryable }` | Known failure |
| `Cancelled { acknowledged }` | Cancellation confirmed by the runtime |
| `Indeterminate { reason }` | Outcome unknown, e.g. after a crash |

## Relationship with turns and jobs

- A **turn** is the conventional profile of an execution: one input to one
  terminal state, with the RFC turn states as a presentation of lifecycle plus
  activity.
- A **job** is a detached execution whose observation is independent of a
  turn.
- Neither is required: `ExecutionRecord.session_id` is optional, and a
  runtime without turns or jobs still exposes executions.

The mapping is recorded in ADR-0010.

## Runtime boundary

`raep_ports::ExecutionControl` starts, steers and cancels;
`ExecutionObservationPort` yields `ExecutionObservation` values already
projected to the wire shape. The runtime decides when a steer applies, which
model (if any) runs, and how context is assembled. RAEP never sees a provider
request.

## Failure semantics

Admission failure, unsupported steering, rejection at a boundary, cancellation
request versus confirmation, and unknown outcome are distinct. A timeout never
proves the work did not occur.

## Resource bounds

Executions are bounded by the runtime's own limits; the protocol bounds the
event stream (replay capacity), the observation payload size (frame limit) and
the client's deduplication state.

## Verification

`raep-types/tests/profiles.rs` (settled-late-event rejection, activity
independence) and `raep-conformance/tests/scenarios.rs`
(reference runtime observations).
