use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
/// Server-first offer, not an authorization.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Hello {
    /// server version for this Hello.
    pub server_version: String,
    /// capabilities for this Hello.
    pub capabilities: Vec<AdvertisedCapability>,
    /// limits for this Hello.
    pub limits: HelloLimits,
}

/// Operational bounds supplied by the server.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HelloLimits {
    /// max frame bytes for this HelloLimits.
    pub max_frame_bytes: u64,
    /// replay buffer events for this HelloLimits.
    pub replay_buffer_events: u64,
}

/// Client response to a server offer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Negotiate {
    /// client for this Negotiate.
    pub client: ClientId,
    /// capabilities for this Negotiate.
    pub capabilities: Vec<AdvertisedCapability>,
}

/// Effective intersection for this connection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Welcome {
    /// connection for this Welcome.
    pub connection: ConnectionId,
    /// capabilities for this Welcome.
    pub capabilities: CapabilitySet,
}

/// Cumulative acknowledgement of a delivered position, not an effect.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Ack {
    /// attachment for this Ack.
    pub attachment: AttachmentId,
    /// position for this Ack.
    pub position: StreamPosition,
}

/// Liveness signal without application admission.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Heartbeat {}

/// Resume strictly after this cursor; absent means from origin.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Replay {
    /// attachment for this Replay.
    pub attachment: AttachmentId,
    /// after for this Replay.
    pub after: Option<StreamPosition>,
}

/// List visible agents and operation contracts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiscoverRequest {}

/// Authorized discovery projection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryResult {
    /// agents for this DiscoveryResult.
    pub agents: Vec<AgentDescriptor>,
    /// operations for this DiscoveryResult.
    pub operations: Vec<OperationDescriptor>,
}

/// Public identity, not host configuration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentDescriptor {
    /// id for this AgentDescriptor.
    pub id: AgentId,
    /// name for this AgentDescriptor.
    pub name: String,
    /// description for this AgentDescriptor.
    pub description: Option<String>,
    /// resources for this AgentDescriptor.
    pub resources: Vec<ResourceRef>,
}

/// Create or open a session with a new attachment.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AttachRequest {
    /// Replay strictly after this position, or from origin if absent.
    /// An unavailable retained prefix is a gap, not a successful empty replay.
    pub after: Option<StreamPosition>,
    /// target for this AttachRequest.
    pub target: SessionTarget,
    /// mode for this AttachRequest.
    pub mode: AttachMode,
    /// invocation for this AttachRequest.
    pub invocation: InvocationId,
}

/// Binding returned by authorized admission.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Attachment {
    /// Last allocated position in this stream at registration, not an ACK.
    /// Absent only if no position has ever been allocated.
    pub high_water: Option<Sequence>,
    /// session for this Attachment.
    pub session: SessionId,
    /// attachment for this Attachment.
    pub attachment: AttachmentId,
    /// stream for this Attachment.
    pub stream: StreamId,
    /// mode for this Attachment.
    pub mode: AttachMode,
}

/// End the binding only.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DetachRequest {
    /// attachment for this DetachRequest.
    pub attachment: AttachmentId,
}

/// Request session closure.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CloseRequest {
    /// attachment for this CloseRequest.
    pub attachment: AttachmentId,
    /// invocation for this CloseRequest.
    pub invocation: InvocationId,
}

/// Resolve a public reference.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceRequest {
    /// attachment for this ResourceRequest.
    pub attachment: AttachmentId,
    /// resource for this ResourceRequest.
    pub resource: ResourceRef,
}

/// Authorized public resource projection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceResult {
    /// resource for this ResourceResult.
    pub resource: ResourceRef,
    /// content for this ResourceResult.
    pub content: Content,
}

/// Submit a complete message for execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubmitRequest {
    /// attachment for this SubmitRequest.
    pub attachment: AttachmentId,
    /// invocation for this SubmitRequest.
    pub invocation: InvocationId,
    /// message for this SubmitRequest.
    pub message: Message,
}

/// Admission receipt, not a terminal event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecutionAccepted {
    /// execution for this ExecutionAccepted.
    pub execution: ExecutionId,
}

/// Request cancellation; observe lifecycle for actual outcome.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CancelRequest {
    /// attachment for this CancelRequest.
    pub attachment: AttachmentId,
    /// invocation for this CancelRequest.
    pub invocation: InvocationId,
    /// execution for this CancelRequest.
    pub execution: ExecutionId,
}

/// Input is validated by the exact registered contract.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InvokeRequest {
    /// attachment for this InvokeRequest.
    pub attachment: AttachmentId,
    /// invocation for this InvokeRequest.
    pub invocation: InvocationId,
    /// contract for this InvokeRequest.
    pub contract: OperationContractId,
    /// resource for this InvokeRequest.
    pub resource: ResourceRef,
    /// input for this InvokeRequest.
    pub input: serde_json::Value,
}

/// Correlated reply to an open interaction.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InteractionResponse {
    /// attachment for this InteractionResponse.
    pub attachment: AttachmentId,
    /// invocation for this InteractionResponse.
    pub invocation: InvocationId,
    /// interaction for this InteractionResponse.
    pub interaction: InteractionId,
    /// answer for this InteractionResponse.
    pub answer: InteractionAnswer,
}

/// Input addressed to an active execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SteerRequest {
    /// attachment for this SteerRequest.
    pub attachment: AttachmentId,
    /// invocation for this SteerRequest.
    pub invocation: InvocationId,
    /// execution for this SteerRequest.
    pub execution: ExecutionId,
    /// content for this SteerRequest.
    pub content: Content,
}

/// Reports only the runtime-confirmed steering milestone.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SteeringUpdate {
    /// execution for this SteeringUpdate.
    pub execution: ExecutionId,
    /// invocation for this SteeringUpdate.
    pub invocation: InvocationId,
    /// state for this SteeringUpdate.
    pub state: SteeringState,
}

/// Ordered input fragment.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StreamInputRequest {
    /// attachment for this StreamInputRequest.
    pub attachment: AttachmentId,
    /// invocation for this StreamInputRequest.
    pub invocation: InvocationId,
    /// message for this StreamInputRequest.
    pub message: MessageId,
    /// index for this StreamInputRequest.
    pub index: u32,
    /// chunk for this StreamInputRequest.
    pub chunk: InputChunk,
}

/// Transfer one bounded fragment.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TransferRequest {
    /// attachment for this TransferRequest.
    pub attachment: AttachmentId,
    /// invocation for this TransferRequest.
    pub invocation: InvocationId,
    /// resource for this TransferRequest.
    pub resource: ResourceRef,
    /// offset for this TransferRequest.
    pub offset: u64,
    /// chunk for this TransferRequest.
    pub chunk: TransferChunk,
}
