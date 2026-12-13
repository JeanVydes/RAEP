#![warn(missing_docs)]

use raep_domain::{SessionStatus, TurnState};
use raep_types::{SessionState, TurnState as WireTurnState};

/// Maps a domain session status to its wire representation.
pub fn session_state(status: SessionStatus) -> SessionState {
    match status {
        SessionStatus::Idle | SessionStatus::Active => SessionState::Active,
        SessionStatus::Closed => SessionState::Closed,
    }
}

/// Maps a domain turn state to its wire representation.
pub fn turn_state(state: TurnState) -> WireTurnState {
    match state {
        TurnState::Queued => WireTurnState::Queued,
        TurnState::Started => WireTurnState::Started,
        TurnState::CallingProvider => WireTurnState::CallingProvider,
        TurnState::Reasoning => WireTurnState::Reasoning,
        TurnState::Responding => WireTurnState::Responding,
        TurnState::PreparingTool => WireTurnState::PreparingTool,
        TurnState::ExecutingTool => WireTurnState::ExecutingTool,
        TurnState::Compacting => WireTurnState::Compacting,
        TurnState::Retrying => WireTurnState::Retrying,
        TurnState::Completed => WireTurnState::Completed,
        TurnState::Failed => WireTurnState::Failed,
        TurnState::Cancelled => WireTurnState::Cancelled,
    }
}
