#![warn(missing_docs)]

//! Execution lifecycle and activity.
//!
//! Lifecycle and activity are different concepts and are never reconstructed
//! from each other. The lifecycle says whether work is admitted, queued,
//! active or settled, with a typed outcome. Activities say what observable
//! work is happening; several can coexist, and none of them is a terminal
//! authority.

use crate::{ErrorCode, ExecutionId};
use serde::{Deserialize, Serialize};

// Serde's internally tagged unit visitor discards all remaining fields.
// An execution must never accept a contradictory outcome or confirmation.
fn empty_body<'de, D: serde::Deserializer<'de>>(d: D) -> Result<(), D::Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Empty {}
    Empty::deserialize(d).map(|_| ())
}

/// Why a settled execution ended.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, tag = "status", rename_all = "snake_case")]
pub enum ExecutionOutcome {
    /// It finished normally.
    Completed {
        /// Runtime stop reason, if any.
        #[serde(skip_serializing_if = "Option::is_none")]
        stop_reason: Option<String>,
    },
    /// It failed.
    Failed {
        /// Stable error code.
        code: ErrorCode,
        /// Safe diagnostic.
        message: String,
        /// Whether a retry may succeed.
        retryable: bool,
    },
    /// It was cancelled and the runtime confirmed it.
    #[serde(deserialize_with = "empty_body")]
    Cancelled,
}

/// The lifecycle of one execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, tag = "phase", rename_all = "snake_case")]
pub enum ExecutionLifecycle {
    /// Admitted by the protocol, not yet started by the runtime.
    #[serde(deserialize_with = "empty_body")]
    Admitted,
    /// Waiting for runtime capacity.
    Queued {
        /// Position, when the runtime knows it.
        #[serde(skip_serializing_if = "Option::is_none")]
        position: Option<u32>,
    },
    /// The runtime is working on it.
    #[serde(deserialize_with = "empty_body")]
    Active,
    /// Cancellation was requested but not acknowledged.
    #[serde(deserialize_with = "empty_body")]
    Cancelling,
    /// Final.
    Settled {
        /// Typed end.
        outcome: ExecutionOutcome,
    },
}

impl ExecutionLifecycle {
    /// Returns whether no further transition is possible.
    pub fn is_settled(&self) -> bool {
        matches!(self, Self::Settled { .. })
    }

    /// Returns the outcome when settled.
    pub fn outcome(&self) -> Option<&ExecutionOutcome> {
        match self {
            Self::Settled { outcome } => Some(outcome),
            _ => None,
        }
    }

    /// Returns whether the runtime accepted a transition to `next`.
    ///
    /// Late events are rejected instead of reopening a settled execution.
    pub fn can_transition_to(&self, next: &Self) -> bool {
        match (self, next) {
            (Self::Admitted, Self::Queued { .. } | Self::Active | Self::Settled { .. }) => true,
            (Self::Admitted, Self::Cancelling) => true,
            (Self::Queued { .. }, Self::Active | Self::Cancelling | Self::Settled { .. }) => true,
            (Self::Active, Self::Cancelling | Self::Settled { .. }) => true,
            (Self::Cancelling, Self::Settled { .. }) => true,
            (Self::Settled { .. }, _) => false,
            _ => false,
        }
    }
}

/// The current set of activities for one execution.
///
/// `A` is the domain-defined activity vocabulary. Equality is used only to
/// avoid duplicate activities and to finish an exact activity; no protocol
/// interpretation of its value is ever performed.
#[derive(Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ActivitySet<A> {
    /// Activities in progress. Order is significant only for presentation.
    pub active: Vec<A>,
}

impl<A> Default for ActivitySet<A> {
    fn default() -> Self {
        Self { active: Vec::new() }
    }
}

impl<A: PartialEq> ActivitySet<A> {
    /// Starts an activity. A repeated identical activity is not duplicated.
    pub fn start(&mut self, activity: A) {
        if !self.active.contains(&activity) {
            self.active.push(activity);
        }
    }

    /// Ends an activity.
    pub fn finish(&mut self, activity: &A) {
        self.active.retain(|current| current != activity);
    }

    /// Returns whether the set currently contains this exact activity.
    pub fn contains(&self, activity: &A) -> bool {
        self.active.contains(activity)
    }
}

/// One observation emitted by a runtime for an execution.
///
/// Lifecycle and activity remain separate dimensions. Unknown runtime states
/// are preserved as opaque values and never settle the execution. `A` is the
/// domain-defined activity vocabulary.
#[derive(Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(
    deny_unknown_fields,
    tag = "kind",
    content = "value",
    rename_all = "snake_case"
)]
pub enum ExecutionObservation<A> {
    /// The authoritative lifecycle changed.
    Lifecycle(ExecutionLifecycle),
    /// A lifecycle state the protocol does not classify.
    UnknownState {
        /// Runtime-supplied state name.
        state: String,
    },
    /// The set of activities in progress changed.
    Activities(ActivitySet<A>),
}
impl<A> ExecutionObservation<A> {
    /// Only an authoritative lifecycle settlement is terminal.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Lifecycle(ExecutionLifecycle::Settled { .. }))
    }
}
/// One runtime observation of the identified execution.
#[derive(Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ExecutionObservationPayload<A> {
    /// Execution identity.
    pub execution_id: ExecutionId,
    /// Lifecycle or activities.
    pub observation: ExecutionObservation<A>,
}

impl<A> std::fmt::Debug for ActivitySet<A> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ActivitySet")
            .field("active", &self.active.len())
            .finish()
    }
}

impl<A> std::fmt::Debug for ExecutionObservation<A> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Lifecycle(lifecycle) => formatter
                .debug_tuple("ExecutionObservation::Lifecycle")
                .field(lifecycle)
                .finish(),
            Self::UnknownState { .. } => {
                formatter.write_str("ExecutionObservation::UnknownState(<redacted>)")
            }
            Self::Activities(activities) => formatter
                .debug_tuple("ExecutionObservation::Activities")
                .field(activities)
                .finish(),
        }
    }
}

impl<A> std::fmt::Debug for ExecutionObservationPayload<A> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExecutionObservationPayload")
            .field("execution_id", &self.execution_id)
            .field("observation", &self.observation)
            .finish()
    }
}
