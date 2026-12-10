# Lifecycle

## Sessions ([RFC §10](../rfc.md#10-session-lifecycle))

`SESSION_ATTACH` binds a client (controller or observer) to a session.
Detach, close, configure (reconfigure at runtime, §8.1), export/import (§11),
fork/rewind/compact (§18) all ride the same envelope. Shares and presence
are §21.

## Turns ([RFC §12](../rfc.md#12-turn-lifecycle))

```text
USER_INPUT ─▶ QUEUED ─▶ STARTED ─▶ CALLING_PROVIDER ─▶ EXECUTING_TOOL
              │              │                       │
              │              ├──▶ REASONING · RESPONDING · PREPARING_TOOL
              │              ├──▶ COMPACTING · RETRYING
              │              └──▶ AWAITING_APPROVAL ──┤
              └──▶ terminal: COMPLETED · CANCELLED · FAILED
```

- One active turn per session at a time; `queue_policy` decides what a
  second input does (`reject` / `queue` / `interrupt` / `steer`).
- The diagram is a presentation of two independent dimensions: the
  **lifecycle** (admitted, queued, active, cancelling, settled with a typed
  outcome) and the **activities** happening now (several may coexist). A
  settled turn is never reopened by a late event.
- Steering reports its milestones (`ACCEPTED`, `QUEUED`, `APPLIED`,
  `REJECTED`, `CANCELLED`, `SUPERSEDED`); acceptance does not prove the
  runtime consumed the content.
- Deltas stream (`TOKEN_DELTA`, `TOOL_OUTPUT_DELTA`, `JOB_PROGRESS_DELTA`)
  until the terminal `TURN_STATE_CHANGED`.
- `CANCEL_TURN` stops the active turn; cancellation is not failure.

## Tools ([RFC §13](../rfc.md#13-tools))

1. `TOOL_CALL_STARTED` (with `requires_approval`).
2. Optional `TOOL_APPROVAL_REQUEST` → `TOOL_APPROVAL_RESPONSE`.
3. `TOOL_OUTPUT_DELTA` … `TOOL_CALL_FINISHED` (`OK` / `ERROR` / `DENIED` / …).
4. A call that outlives the turn may detach into a **job**.

Client-side tools invert step 3: `CLIENT_TOOL_REQUEST` → `CLIENT_TOOL_RESULT`.

## Background jobs ([RFC §14](../rfc.md#14-background-jobs))

`JOB_STARTED` → `JOB_PROGRESS_DELTA` → `JOB_FINISHED` (`RUNNING` … terminal).
`JOB_LIST` / `JOB_GET` query them. Whether a completed result reaches a
conversation is a runtime policy (`job_turn_policy`): it may be injected as a
system event and start a new turn (`triggered_new_turn`), or only be recorded.
The job is observable either way.

## History control ([RFC §18](../rfc.md#18-history-control-fork-rewind-compaction-and-snapshots))

Fork, rewind, compaction and workspace snapshots let a client rewrite or
branch history; pins protect specific turns from compaction.

Every frame type and payload is in the [Frame index](frame-index.md).
