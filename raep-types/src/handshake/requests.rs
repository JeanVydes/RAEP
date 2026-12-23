use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Submit a complete message for execution.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(deny_unknown_fields)]
pub struct SubmitRequest<D: Domain> {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Complete domain message with its own identity.
    pub message: D::Message,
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
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(deny_unknown_fields)]
pub struct InvokeRequest<D: Domain> {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Exact discovered operation and contract version.
    pub contract: OperationContractId,
    /// Target to authorize independently of the calling session.
    pub resource: ResourceRef<D::Resource>,
    /// Dynamic value to validate before invocation.
    pub input: serde_json::Value,
}

/// Correlated reply to an open interaction.
///
/// `A` is the domain-defined interaction answer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InteractionResponse<A> {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Pending challenge to resolve at most once.
    pub interaction: InteractionId,
    /// Domain-defined response matching the original challenge.
    pub answer: A,
}

/// Input addressed to an active execution.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(deny_unknown_fields)]
pub struct SteerRequest<D: Domain> {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Execution identity, independent of request correlation.
    pub execution: ExecutionId,
    /// Domain-defined ordered content.
    pub content: D::Content,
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
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(deny_unknown_fields)]
pub struct StreamInputRequest<D: Domain> {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Identity of the domain message being updated.
    pub message: D::MessageId,
    /// Zero-based contiguous fragment or part index.
    pub index: u32,
    /// Next domain fragment or explicit stream termination.
    pub chunk: InputChunk<D::ContentPart>,
}

/// Transfer one bounded fragment.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(deny_unknown_fields)]
pub struct TransferRequest<D: Domain> {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Stable request identity across retransmissions.
    pub invocation: InvocationId,
    /// Target to authorize independently of the calling session.
    pub resource: ResourceRef<D::Resource>,
    /// Zero-based byte offset of the next fragment.
    pub offset: u64,
    /// Next fragment or explicit stream termination.
    pub chunk: TransferChunk,
}

impl<D: Domain> Clone for SubmitRequest<D> {
    fn clone(&self) -> Self {
        Self {
            attachment: self.attachment.clone(),
            invocation: self.invocation.clone(),
            message: self.message.clone(),
        }
    }
}

impl<D: Domain> Clone for InvokeRequest<D> {
    fn clone(&self) -> Self {
        Self {
            attachment: self.attachment.clone(),
            invocation: self.invocation.clone(),
            contract: self.contract.clone(),
            resource: self.resource.clone(),
            input: self.input.clone(),
        }
    }
}

impl<D: Domain> Clone for SteerRequest<D> {
    fn clone(&self) -> Self {
        Self {
            attachment: self.attachment.clone(),
            invocation: self.invocation.clone(),
            execution: self.execution.clone(),
            content: self.content.clone(),
        }
    }
}

impl<D: Domain> Clone for StreamInputRequest<D> {
    fn clone(&self) -> Self {
        Self {
            attachment: self.attachment.clone(),
            invocation: self.invocation.clone(),
            message: self.message.clone(),
            index: self.index,
            chunk: self.chunk.clone(),
        }
    }
}

impl<D: Domain> Clone for TransferRequest<D> {
    fn clone(&self) -> Self {
        Self {
            attachment: self.attachment.clone(),
            invocation: self.invocation.clone(),
            resource: self.resource.clone(),
            offset: self.offset,
            chunk: self.chunk.clone(),
        }
    }
}

impl<D: Domain> PartialEq for SubmitRequest<D> {
    fn eq(&self, other: &Self) -> bool {
        self.attachment == other.attachment
            && self.invocation == other.invocation
            && self.message == other.message
    }
}

impl<D: Domain> PartialEq for InvokeRequest<D> {
    fn eq(&self, other: &Self) -> bool {
        self.attachment == other.attachment
            && self.invocation == other.invocation
            && self.contract == other.contract
            && self.resource == other.resource
            && self.input == other.input
    }
}

impl<D: Domain> PartialEq for SteerRequest<D> {
    fn eq(&self, other: &Self) -> bool {
        self.attachment == other.attachment
            && self.invocation == other.invocation
            && self.execution == other.execution
            && self.content == other.content
    }
}

impl<D: Domain> PartialEq for StreamInputRequest<D> {
    fn eq(&self, other: &Self) -> bool {
        self.attachment == other.attachment
            && self.invocation == other.invocation
            && self.message == other.message
            && self.index == other.index
            && self.chunk == other.chunk
    }
}

impl<D: Domain> PartialEq for TransferRequest<D> {
    fn eq(&self, other: &Self) -> bool {
        self.attachment == other.attachment
            && self.invocation == other.invocation
            && self.resource == other.resource
            && self.offset == other.offset
            && self.chunk == other.chunk
    }
}

impl<D: Domain> std::fmt::Debug for SubmitRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::domain::debug_serialized(self, formatter)
    }
}

impl<D: Domain> std::fmt::Debug for InvokeRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::domain::debug_serialized(self, formatter)
    }
}

impl<D: Domain> std::fmt::Debug for SteerRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::domain::debug_serialized(self, formatter)
    }
}

impl<D: Domain> std::fmt::Debug for StreamInputRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::domain::debug_serialized(self, formatter)
    }
}

impl<D: Domain> std::fmt::Debug for TransferRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::domain::debug_serialized(self, formatter)
    }
}
