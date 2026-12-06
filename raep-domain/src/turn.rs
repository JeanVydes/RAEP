#![warn(missing_docs)]

use crate::{DomainError, EntityId, TurnState};

impl TurnState {
    /// Returns whether the state is terminal.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }

    fn can_transition_to(self, next: Self) -> bool {
        match self {
            Self::Queued => matches!(
                next,
                Self::Started | Self::CallingProvider | Self::Cancelled | Self::Failed
            ),
            // Started is "the work began": any phase the work can be in may
            // follow it, and none of them returns to it.
            Self::Started => matches!(
                next,
                Self::CallingProvider
                    | Self::Reasoning
                    | Self::Responding
                    | Self::PreparingTool
                    | Self::ExecutingTool
                    | Self::Compacting
                    | Self::Retrying
                    | Self::Completed
                    | Self::Failed
                    | Self::Cancelled
            ),
            // The provider's sub-phases are one another's neighbours: it
            // reasons, answers, prepares a call, and comes back after a tool.
            Self::CallingProvider => matches!(
                next,
                Self::Reasoning
                    | Self::Responding
                    | Self::PreparingTool
                    | Self::ExecutingTool
                    | Self::Compacting
                    | Self::Retrying
                    | Self::Completed
                    | Self::Failed
                    | Self::Cancelled
            ),
            Self::Reasoning => matches!(
                next,
                Self::Responding
                    | Self::PreparingTool
                    | Self::CallingProvider
                    | Self::Failed
                    | Self::Cancelled
            ),
            Self::Responding => matches!(
                next,
                Self::Reasoning
                    | Self::PreparingTool
                    | Self::CallingProvider
                    | Self::Completed
                    | Self::Failed
                    | Self::Cancelled
            ),
            Self::PreparingTool => matches!(
                next,
                Self::ExecutingTool
                    | Self::Responding
                    | Self::CallingProvider
                    | Self::Failed
                    | Self::Cancelled
            ),
            Self::ExecutingTool => matches!(
                next,
                Self::CallingProvider
                    | Self::Reasoning
                    | Self::Responding
                    | Self::Completed
                    | Self::Failed
                    | Self::Cancelled
            ),
            Self::Compacting => matches!(
                next,
                Self::CallingProvider | Self::Responding | Self::Failed | Self::Cancelled
            ),
            Self::Retrying => matches!(
                next,
                Self::CallingProvider
                    | Self::Reasoning
                    | Self::Responding
                    | Self::Failed
                    | Self::Cancelled
            ),
            Self::Completed | Self::Failed | Self::Cancelled => false,
        }
    }
}

/// A turn and its explicit state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Turn {
    id: EntityId,
    state: TurnState,
}

impl Turn {
    /// Creates a queued turn.
    pub fn new(id: EntityId) -> Self {
        Self {
            id,
            state: TurnState::Queued,
        }
    }

    /// Returns the turn identifier.
    pub fn id(&self) -> &EntityId {
        &self.id
    }

    /// Returns the current state.
    pub fn state(&self) -> TurnState {
        self.state
    }

    /// Applies a valid lifecycle transition.
    pub fn transition(&mut self, next: TurnState) -> Result<(), DomainError> {
        if !self.state.can_transition_to(next) {
            return Err(DomainError::InvalidTransition {
                from: self.state,
                to: next,
            });
        }
        self.state = next;
        Ok(())
    }
}
