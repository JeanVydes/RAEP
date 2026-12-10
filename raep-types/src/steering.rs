#![warn(missing_docs)]

//! Steering: amending a running execution without pretending it succeeded.
//!
//! Acceptance is not consumption. The runtime decides at which safe boundary
//! steering applies and reports the milestones on the session stream.

use serde::{Deserialize, Serialize};

/// How a steering input should be delivered.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SteeringMode {
    /// Apply at the next safe boundary of the running execution.
    Steer,
    /// Wait for the current execution to settle, then start a new one.
    Queue,
    /// Cancel the running execution and start the new input.
    Interrupt,
}

/// The observable lifecycle of one steering input.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SteeringState {
    /// The protocol received it; nothing is known about consumption yet.
    Accepted,
    /// It waits behind another input.
    Queued,
    /// The runtime applied it at a boundary.
    Applied,
    /// The runtime refused it.
    Rejected,
    /// It was withdrawn before being applied.
    Cancelled,
    /// A newer input replaced it.
    Superseded,
}

impl SteeringState {
    /// Returns whether the state is final.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Applied | Self::Rejected | Self::Cancelled | Self::Superseded
        )
    }
}

/// A steering milestone event.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SteeringUpdate {
    /// Operation that delivered the input.
    pub operation_id: String,
    /// Execution it targets.
    pub execution_id: String,
    /// Delivery mode used.
    pub mode: SteeringMode,
    /// Current milestone.
    pub state: SteeringState,
    /// Why it was rejected, when it was.
    pub reason: Option<String>,
}
