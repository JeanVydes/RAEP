use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
/// Session event tied to a particular execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Observed<T> {
    /// execution for this Observed<T>.
    pub execution: ExecutionId,
    /// value for this Observed<T>.
    pub value: T,
}

/// Final output, validated against this exact contract before publication.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OperationOutput {
    /// contract for this OperationOutput.
    pub contract: OperationContractId,
    /// output for this OperationOutput.
    pub output: serde_json::Value,
}

/// Opaque named event, bounded by the frame limit.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtensionEvent {
    /// name for this ExtensionEvent.
    pub name: ExtensionName,
    /// resource for this ExtensionEvent.
    pub resource: ResourceRef,
    /// payload for this ExtensionEvent.
    pub payload: serde_json::Value,
}

/// Public view of a tool request with host-specific arguments.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolCall {
    /// id for this ToolCall.
    pub id: ToolCallId,
    /// name for this ToolCall.
    pub name: ToolName,
    /// arguments for this ToolCall.
    pub arguments: serde_json::Value,
}

/// Public tool progress.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolProgress {
    /// id for this ToolProgress.
    pub id: ToolCallId,
    /// detail for this ToolProgress.
    pub detail: String,
}

/// A result for one prior call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolSettlement {
    /// id for this ToolSettlement.
    pub id: ToolCallId,
    /// result for this ToolSettlement.
    pub result: ToolResult,
}

/// One pending request with a hard expiry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InteractionOpened {
    /// id for this InteractionOpened.
    pub id: InteractionId,
    /// expires at ms for this InteractionOpened.
    pub expires_at_ms: i64,
    /// request for this InteractionOpened.
    pub request: InteractionRequest,
}

/// Extension-owned challenge or response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtensionInteraction {
    /// name for this ExtensionInteraction.
    pub name: ExtensionName,
    /// payload for this ExtensionInteraction.
    pub payload: serde_json::Value,
}
/// An immediate result or an observable execution with eventual output.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum InvocationOutcome<T> {
    /// Returned variant.
    Returned(T),
    /// Started variant.
    Started(ExecutionId),
}
/// Tool lifecycle observations, not instructions to run a tool.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolObservation {
    /// Requested variant.
    Requested(ToolCall),
    /// Started variant.
    Started(ToolCallId),
    /// Progress variant.
    Progress(ToolProgress),
    /// Settled variant.
    Settled(ToolSettlement),
}
/// A tool result, separate from approval.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolResult {
    /// Success variant.
    Success(Content),
    /// Failed variant.
    Failed(ProtocolError),
}
/// Only content explicitly exposed by the host.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Reasoning {
    /// Visible variant.
    Visible(String),
    /// Summary variant.
    Summary(String),
}
/// Interaction changes on the parent execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum InteractionEvent {
    /// Opened variant.
    Opened(InteractionOpened),
    /// Resolved variant.
    Resolved(InteractionId),
    /// Expired variant.
    Expired(InteractionId),
    /// Cancelled variant.
    Cancelled(InteractionId),
}
/// Challenge delivered to an authorized respondent.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum InteractionRequest {
    /// Approval variant.
    Approval(String),
    /// Input variant.
    Input(String),
    /// ClientTool variant.
    ClientTool(ToolCall),
    /// Extension variant.
    Extension(ExtensionInteraction),
}
/// A reply, subject to correlation and authorization.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum InteractionAnswer {
    /// Approval variant.
    Approval(ApprovalDecision),
    /// Input variant.
    Input(Content),
    /// ClientTool variant.
    ClientTool(ToolSettlement),
    /// Extension variant.
    Extension(ExtensionInteraction),
}
/// Decision only, not an authority grant.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ApprovalDecision {
    /// Approve variant.
    Approve,
    /// Deny variant.
    Deny,
}
/// Steering acceptance is distinct from application.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum SteeringState {
    /// Accepted variant.
    Accepted,
    /// Deferred variant.
    Deferred,
    /// Applied variant.
    Applied,
    /// Rejected variant.
    Rejected,
}
impl InteractionRequest {
    /// Check the answer against the pending challenge, independent of authority and expiry.
    pub fn accepts(&self, answer: &InteractionAnswer) -> bool {
        match (self, answer) {
            (Self::Approval(_), InteractionAnswer::Approval(_))
            | (Self::Input(_), InteractionAnswer::Input(_)) => true,
            (Self::ClientTool(call), InteractionAnswer::ClientTool(reply)) => call.id == reply.id,
            (Self::Extension(challenge), InteractionAnswer::Extension(reply)) => {
                challenge.name == reply.name
            }
            _ => false,
        }
    }
}
impl SteeringState {
    /// Whether a final steering disposition was reported.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Applied | Self::Rejected)
    }
}
