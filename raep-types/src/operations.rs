#![warn(missing_docs)]

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The typed result of a synchronous protocol operation.
///
/// Runtime acceptance and cancellation requests are deliberately distinct from
/// terminal execution observations. The result is correlated to its request by
/// the envelope `ref` field.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OperationResult {
    /// A client detached from its session.
    SessionDetached {
        /// Whether the attachment was removed.
        detached: bool,
    },
    /// A delivery acknowledgement was applied.
    Acknowledged {
        /// Highest contiguous sequence accepted for this consumer.
        last_seq: u64,
    },
    /// An input was accepted by the runtime.
    UserInputAccepted {
        /// Opaque client turn identity.
        turn_id: String,
        /// Opaque runtime execution identity.
        execution_id: String,
        /// Sequence of the corresponding `USER_INPUT_ACCEPTED` event.
        sequence: u64,
    },
    /// Cancellation was requested from the runtime.
    CancellationRequested {
        /// Opaque client turn identity.
        turn_id: String,
        /// Opaque runtime execution identity.
        execution_id: String,
    },
    /// A conditional session configuration mutation was processed.
    SessionConfiguration {
        /// The runtime's typed result.
        result: SessionConfigurationResult,
    },
    /// Result returned by an authorized runtime-defined operation.
    ExtensionOperation {
        /// Stable registered operation identity.
        operation: String,
        /// Registered operation version.
        version: String,
        /// Opaque runtime result validated against the registered output schema.
        result: Value,
    },
    /// The runtime's initial state for a steering input targeting an active execution.
    SteeringResult {
        /// Active client turn being amended.
        turn_id: String,
        /// Runtime execution identity the input targets.
        execution_id: String,
        /// Runtime-confirmed initial steering milestone.
        state: crate::SteeringState,
    },
    /// A runtime operation was definitively rejected and is safe to replay as
    /// the same result without re-execution.
    Rejected {
        /// Stable machine-readable error code.
        code: String,
        /// Safe diagnostic for the client.
        message: String,
        /// Whether retrying the same operation may succeed.
        retryable: bool,
    },
}

/// Result of a revision-checked session configuration change.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum SessionConfigurationResult {
    /// Applied immediately.
    Applied {
        /// New configuration revision.
        revision: u64,
    },
    /// Accepted for application at the next runtime boundary.
    Deferred {
        /// Revision reserved for the deferred change.
        revision: u64,
    },
    /// Rejected because the expected revision was stale.
    Conflict {
        /// Current revision.
        current: u64,
    },
    /// Rejected because some fields are unsupported.
    Unsupported {
        /// Field names the runtime does not expose.
        fields: Vec<String>,
    },
    /// Rejected because some fields are not authorized.
    Unauthorized {
        /// Field names the runtime denied.
        fields: Vec<String>,
    },
}

/// Conditional session configuration request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionConfigure {
    /// Revision read by the caller; required to prevent lost updates.
    pub expected_revision: u64,
    /// Requested configuration override.
    #[serde(rename = "override")]
    pub override_value: Value,
    /// When the change should take effect; omitted means immediate application.
    #[serde(default)]
    pub apply: ConfigurationApply,
}

/// When a configuration update takes effect.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigurationApply {
    /// Apply now.
    #[default]
    Now,
    /// Apply at the next execution boundary.
    NextTurn,
}

/// The correlated envelope payload for `OPERATION_RESULT`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationResultPayload {
    /// Operation-specific semantic result.
    pub result: OperationResult,
    /// Whether this is the retained result of a duplicate request.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub replayed: bool,
}

/// Request to cancel a detached job.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CancelJob {
    /// Optional cancellation reason.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// A tool approval decision.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolApprovalResponse {
    /// Approval identifier.
    pub approval_id: String,
    /// Whether execution is approved.
    pub approved: bool,
    /// Optional reason.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// A history page request.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HistoryGet {
    /// Return items after this cursor.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// Maximum number of items.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
}

/// A generic history item.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HistoryItem {
    /// Stable item identifier.
    pub id: String,
    /// Item kind.
    pub kind: String,
    /// Item content.
    pub content: Value,
    /// Creation timestamp.
    pub created_at: i64,
}

/// A history page response.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HistoryPage {
    /// Returned items.
    pub items: Vec<HistoryItem>,
    /// Cursor for the next page.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

/// A detached job query.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct JobQuery {
    /// Optional status filter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    /// Maximum results.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
}

/// A delegation request for a child session.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DelegationRequest {
    /// Agent identifier.
    pub agent_id: String,
    /// Task passed to the child.
    pub task: String,
    /// Child lifetime policy.
    #[serde(default = "default_lifetime")]
    pub lifetime: String,
    /// Optional child budget.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub budget: Option<Value>,
}

/// Result returned by a child session.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DelegationResult {
    /// Child session identifier.
    pub child_session_id: String,
    /// Final child state.
    pub state: String,
    /// Result payload.
    pub result: Value,
}

/// Out-of-band notification configuration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NotificationConfig {
    /// Notification channel.
    pub channel: String,
    /// Adapter-owned endpoint identifier.
    pub endpoint_id: String,
    /// Events to publish.
    pub events: Vec<String>,
    /// Optional coalescing interval.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coalesce_s: Option<u64>,
}

/// Session management create request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionCreate {
    /// Agent identifier.
    pub agent_id: String,
    /// Optional caller metadata.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}

/// Session management patch.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SessionPatch {
    /// New title.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Labels to set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub labels: Option<std::collections::BTreeMap<String, String>>,
    /// Archive state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archived: Option<bool>,
}

fn default_lifetime() -> String {
    "turn".to_owned()
}
