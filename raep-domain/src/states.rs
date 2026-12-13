#![warn(missing_docs)]

/// Session lifecycle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionStatus {
    /// The session can accept a turn.
    Idle,
    /// The session has an active or queued turn.
    Active,
    /// The session has been closed.
    Closed,
}

/// Turn lifecycle defined by RAEP.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TurnState {
    /// Input is accepted but not executing yet.
    Queued,
    /// The turn is being processed: nothing from the provider yet.
    Started,
    /// The provider is generating output.
    CallingProvider,
    /// The provider is streaming reasoning.
    Reasoning,
    /// The provider is streaming the answer.
    Responding,
    /// A tool call is being prepared.
    PreparingTool,
    /// A tool is executing.
    ExecutingTool,
    /// The context is being compacted.
    Compacting,
    /// A transient failure is being retried.
    Retrying,
    /// The turn completed successfully.
    Completed,
    /// The turn failed.
    Failed,
    /// The turn was cancelled.
    Cancelled,
}
