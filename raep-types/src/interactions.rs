use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
/// Session event tied to a particular execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Observed<T> {
    /// Execution identity, independent of request correlation.
    pub execution: ExecutionId,
    /// Host-published observation associated with this execution.
    pub value: T,
}

/// Final output, validated against this exact contract before publication.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OperationOutput {
    /// Exact discovered operation and contract version.
    pub contract: OperationContractId,
    /// Value validated against the registered output schema.
    pub output: serde_json::Value,
}

/// Opaque named event, bounded by the frame limit.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtensionEvent {
    /// Case-sensitive public name.
    pub name: ExtensionName,
    /// Target to authorize independently of the calling session.
    pub resource: ResourceRef,
    /// Extension-owned JSON subject to the carrier frame bound.
    pub payload: serde_json::Value,
}

/// Public view of a tool request with host-specific arguments.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolCall {
    /// Stable identifier within its typed domain.
    pub id: ToolCallId,
    /// Case-sensitive public name.
    pub name: ToolName,
    /// Host-defined public tool arguments, not an instruction to execute.
    pub arguments: serde_json::Value,
}

/// Public tool progress.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolProgress {
    /// Stable identifier within its typed domain.
    pub id: ToolCallId,
    /// Public description of progress.
    pub detail: String,
}

/// A result for one prior call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolSettlement {
    /// Stable identifier within its typed domain.
    pub id: ToolCallId,
    /// Final success or failure, not an approval decision.
    pub result: ToolResult,
}

/// One pending request with a hard expiry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InteractionOpened {
    /// Stable identifier within its typed domain.
    pub id: InteractionId,
    /// Exclusive expiry in Unix milliseconds.
    pub expires_at_ms: i64,
    /// Typed challenge defining the permitted answer.
    pub request: InteractionRequest,
}

/// Extension-owned challenge or response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtensionInteraction {
    /// Case-sensitive public name.
    pub name: ExtensionName,
    /// Extension-owned JSON subject to the carrier frame bound.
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
