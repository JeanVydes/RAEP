#![warn(missing_docs)]

//! Execution lifecycle and activity.
//!
//! Lifecycle and activity are different concepts and are never reconstructed
//! from each other. The lifecycle says whether work is admitted, queued,
//! active or settled, with a typed outcome. Activities say what observable
//! work is happening; several can coexist, and none of them is a terminal
//! authority.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Why a settled execution ended.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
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
        code: String,
        /// Safe diagnostic.
        message: String,
        /// Whether a retry may succeed.
        retryable: bool,
    },
    /// It was cancelled and the runtime confirmed it.
    Cancelled {
        /// Whether the runtime acknowledged the cancellation.
        acknowledged: bool,
    },
    /// It ended in a state the protocol cannot classify, for example after a
    /// crash. It is not proof that nothing happened.
    Indeterminate {
        /// Safe diagnostic.
        reason: String,
    },
}

/// The lifecycle of one execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub enum ExecutionLifecycle {
    /// Admitted by the protocol, not yet started by the runtime.
    Admitted,
    /// Waiting for runtime capacity.
    Queued {
        /// Position, when the runtime knows it.
        #[serde(skip_serializing_if = "Option::is_none")]
        position: Option<u32>,
    },
    /// The runtime is working on it.
    Active,
    /// Cancellation was requested but not acknowledged.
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

/// One kind of observable work.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityKind {
    /// Assembling context.
    PreparingContext,
    /// Calling a model provider.
    CallingProvider,
    /// Reasoning over content.
    Reasoning,
    /// Producing answer output.
    ProducingOutput,
    /// Running a tool.
    ExecutingTool,
    /// Waiting for human approval.
    AwaitingApproval,
    /// Retrying after a transient failure.
    Retrying,
    /// Compacting context.
    Compacting,
    /// Waiting for another execution.
    WaitingOnExecution,
    /// Runtime-defined activity.
    Custom(String),
}

/// One activity occurrence.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Activity {
    /// What is happening.
    pub kind: ActivityKind,
    /// Correlating detail, for example a tool call id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// The current set of activities for one execution.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ActivitySet {
    /// Activities in progress. Order is significant only for presentation.
    pub active: Vec<Activity>,
}

impl ActivitySet {
    /// Starts an activity. A repeated identical activity is not duplicated.
    pub fn start(&mut self, activity: Activity) {
        if !self.active.contains(&activity) {
            self.active.push(activity);
        }
    }

    /// Ends an activity.
    pub fn finish(&mut self, activity: &Activity) {
        self.active.retain(|current| current != activity);
    }

    /// Returns whether any activity matches a kind.
    pub fn contains(&self, kind: &ActivityKind) -> bool {
        self.active.iter().any(|activity| &activity.kind == kind)
    }
}

/// One observation emitted by a runtime for an execution.
///
/// Lifecycle and activity remain separate dimensions. Unknown runtime states
/// are preserved as opaque values and never settle the execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ExecutionObservation {
    /// The authoritative lifecycle changed.
    Lifecycle(ExecutionLifecycle),
    /// A lifecycle state the protocol does not classify.
    UnknownState {
        /// Runtime-supplied state name.
        state: String,
    },
    /// The set of activities in progress changed.
    Activities(ActivitySet),
    /// Incremental output on a known channel.
    Delta {
        /// Output channel.
        channel: OutputChannel,
        /// Output fragment.
        delta: String,
        /// Per-channel index.
        index: u64,
    },
    /// Portable usage observation with explicit measurement provenance.
    Usage(crate::UsageObservation),
    /// A structured runtime notice forwarded opaquely.
    Notice {
        /// Standard or namespaced frame type.
        frame_type: String,
        /// Bounded protocol payload.
        payload: Value,
    },
    /// The execution settled with a typed outcome.
    Settled(ExecutionOutcome),
}

impl ExecutionObservation {
    /// Returns whether this observation is terminal.
    pub fn is_terminal(&self) -> bool {
        match self {
            Self::Lifecycle(lifecycle) => lifecycle.is_settled(),
            Self::Settled(_) => true,
            Self::UnknownState { .. }
            | Self::Activities(_)
            | Self::Delta { .. }
            | Self::Usage(_)
            | Self::Notice { .. } => false,
        }
    }
}

/// A channel carrying incremental execution output.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "name", rename_all = "snake_case")]
pub enum OutputChannel {
    /// User-facing answer text.
    Text,
    /// Internal reasoning text.
    Reasoning,
    /// A runtime-defined channel.
    Custom(String),
}

/// Wire payload for one sequenced `EXECUTION_OBSERVATION` event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionObservationPayload {
    /// Runtime execution identity.
    pub execution_id: String,
    /// Client turn identity, when the runtime operation used a turn.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    /// Typed runtime observation.
    pub observation: ExecutionObservation,
}

/// A settled execution's stored record.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExecutionRecord {
    /// Execution identity.
    pub id: String,
    /// Session it belongs to, when it has one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Lifecycle at the time of the record.
    pub lifecycle: ExecutionLifecycle,
    /// Runtime-provided metadata.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}
