use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
/// Server-first offer, not an authorization.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Hello {
    /// Implementation version, not a wire version.
    pub server_version: String,
    /// Offered mechanisms, not authority grants.
    pub capabilities: Vec<AdvertisedCapability>,
    /// Effective server resource bounds.
    pub limits: HelloLimits,
}

/// Operational bounds supplied by the server.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HelloLimits {
    /// Maximum encoded bytes per frame before decoding.
    pub max_frame_bytes: u64,
    /// Maximum number of retained events per stream.
    pub replay_buffer_events: u64,
}

/// Client response to a server offer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Negotiate {
    /// Client-supplied correlation identity, not proof of access.
    pub client: ClientId,
    /// Offered mechanisms, not authority grants.
    pub capabilities: Vec<AdvertisedCapability>,
}

/// Effective intersection for this connection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Welcome {
    /// Server-issued negotiated context, shared across requests on HTTP.
    pub connection: ConnectionId,
    /// Final support intersection for this connection.
    pub capabilities: CapabilitySet,
}

/// Cumulative processing declaration, not proof of effects or persistence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Ack {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Highest contiguous position the receiver declares processed on this attachment.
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
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Exclusive cursor; absence requests replay from origin.
    pub after: Option<StreamPosition>,
}

/// Server-only notice that one active delivery reader stopped.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeliveryInterrupted {
    /// Affected logical binding, not a request correlation.
    pub attachment: AttachmentId,
    /// Why delivery stopped, including authorized replay gap bounds when applicable.
    pub error: ProtocolError,
}

/// List visible agents and operation contracts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiscoverRequest {}

/// Authorized discovery projection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryResult {
    /// Public agent descriptors visible to this principal.
    pub agents: Vec<AgentDescriptor>,
    /// Callable contracts, each identified by exact name and version.
    pub operations: Vec<OperationDescriptor>,
}

/// Public identity, not host configuration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentDescriptor {
    /// Stable identifier within its typed domain.
    pub id: AgentId,
    /// Case-sensitive public name.
    pub name: String,
    /// Optional public summary.
    pub description: Option<String>,
    /// Public references, each subject to its own access check.
    pub resources: Vec<ResourceRef>,
}

/// Create or open a session with a new attachment.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AttachRequest {
    /// Replay strictly after this position, or from origin if absent.
    /// An unavailable retained prefix is a gap, not a successful empty replay.
    pub after: Option<StreamPosition>,
    /// Create a new session for an agent or access an existing session.
    pub target: SessionTarget,
    /// Explicit attachment intent. Only replacement may displace a live controller.
    pub access: AttachAccess,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
}

/// Binding returned by authorized admission.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Attachment {
    /// Last allocated position in this stream at registration, not an ACK.
    /// Absent only if no position has ever been allocated.
    pub high_water: Option<Sequence>,
    /// Logical session independent of the current transport.
    pub session: SessionId,
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stream identity retained across reconnect, replaced on logical reset.
    pub stream: StreamId,
    /// Remote role, independent of authentication.
    pub mode: AttachMode,
}

/// End the binding only.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DetachRequest {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
}

/// Request session closure.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CloseRequest {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
}

/// Resolve a public reference.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceRequest {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Target to authorize independently of the calling session.
    pub resource: ResourceRef,
}

/// Authorized public resource projection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResourceResult {
    /// Target to authorize independently of the calling session.
    pub resource: ResourceRef,
    /// Ordered nonempty visible content.
    pub content: Content,
}

/// Submit a complete message for execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubmitRequest {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Complete input with its own message identity.
    pub message: Message,
}

/// Admission receipt, not a terminal event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecutionAccepted {
    /// Execution identity, independent of request correlation.
    pub execution: ExecutionId,
}

/// Request cancellation; observe lifecycle for actual outcome.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CancelRequest {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Execution identity, independent of request correlation.
    pub execution: ExecutionId,
}

/// Input is validated by the exact registered contract.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InvokeRequest {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Exact discovered operation and contract version.
    pub contract: OperationContractId,
    /// Target to authorize independently of the calling session.
    pub resource: ResourceRef,
    /// Dynamic value to validate before invocation.
    pub input: serde_json::Value,
}

/// Correlated reply to an open interaction.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InteractionResponse {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Pending challenge to resolve at most once.
    pub interaction: InteractionId,
    /// Response matching the original challenge type.
    pub answer: InteractionAnswer,
}

/// Input addressed to an active execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SteerRequest {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Execution identity, independent of request correlation.
    pub execution: ExecutionId,
    /// Ordered nonempty visible content.
    pub content: Content,
}

/// Reports only the runtime-confirmed steering milestone.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SteeringUpdate {
    /// Execution identity, independent of request correlation.
    pub execution: ExecutionId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Latest confirmed disposition, not an inferred result.
    pub state: SteeringState,
}

/// Ordered input fragment.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StreamInputRequest {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Identity of the message being updated.
    pub message: MessageId,
    /// Zero-based contiguous fragment or part index.
    pub index: u32,
    /// Next fragment or explicit stream termination.
    pub chunk: InputChunk,
}

/// Transfer one bounded fragment.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TransferRequest {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Target to authorize independently of the calling session.
    pub resource: ResourceRef,
    /// Zero-based byte offset of the next fragment.
    pub offset: u64,
    /// Next fragment or explicit stream termination.
    pub chunk: TransferChunk,
}
