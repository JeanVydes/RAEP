use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

mod requests;
pub use requests::*;

/// Server-first offer, not an authorization.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Hello {
    /// Implementation version, not a wire version.
    pub server_version: String,
    /// Domain vocabulary identity and exact version, independent of the wire version.
    pub domain: DomainIdentity,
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
    /// Domain vocabulary identity and exact version declared by the client.
    pub domain: DomainIdentity,
    /// Offered mechanisms, not authority grants.
    pub capabilities: Vec<AdvertisedCapability>,
}

/// Effective intersection for this connection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Welcome {
    /// Server-issued negotiated context, shared across requests on HTTP.
    pub connection: ConnectionId,
    /// Effective domain vocabulary identity agreed for this connection.
    pub domain: DomainIdentity,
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
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(deny_unknown_fields)]
pub struct DiscoveryResult<D: Domain> {
    /// Public domain agent descriptors visible to this principal.
    pub agents: Vec<DomainAgentDescriptor<D>>,
    /// Callable contracts, each identified by exact name and version.
    pub operations: Vec<OperationDescriptor<D::ResourceKind>>,
}

/// Agent descriptor specialized to one domain.
pub type DomainAgentDescriptor<D> =
    AgentDescriptor<<D as Domain>::Agent, ResourceRef<<D as Domain>::Resource>>;

/// Public domain-defined agent representation, not host configuration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentDescriptor<A, R> {
    /// Domain-defined public agent projection.
    pub agent: A,
    /// Public references, each subject to its own access check.
    pub resources: Vec<R>,
}

/// Create or open a session with a new attachment.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(deny_unknown_fields)]
pub struct AttachRequest<D: Domain> {
    /// Replay strictly after this position, or from origin if absent.
    /// An unavailable retained prefix is a gap, not a successful empty replay.
    pub after: Option<StreamPosition>,
    /// Create a new session for a domain target or access an existing session.
    pub target: SessionTarget<D::SessionTarget>,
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
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(deny_unknown_fields)]
pub struct ResourceRequest<D: Domain> {
    /// Logical binding, rechecked for authority on each use.
    pub attachment: AttachmentId,
    /// Target to authorize independently of the calling session.
    pub resource: ResourceRef<D::Resource>,
}

/// Authorized public resource projection.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(deny_unknown_fields)]
pub struct ResourceResult<D: Domain> {
    /// Target to authorize independently of the calling session.
    pub resource: ResourceRef<D::Resource>,
    /// Domain-defined visible content.
    pub content: D::Content,
}

impl<D: Domain> Clone for DiscoveryResult<D> {
    fn clone(&self) -> Self {
        Self {
            agents: self.agents.clone(),
            operations: self.operations.clone(),
        }
    }
}

impl<D: Domain> Clone for AttachRequest<D> {
    fn clone(&self) -> Self {
        Self {
            after: self.after.clone(),
            target: self.target.clone(),
            access: self.access.clone(),
            invocation: self.invocation.clone(),
        }
    }
}

impl<D: Domain> Clone for ResourceRequest<D> {
    fn clone(&self) -> Self {
        Self {
            attachment: self.attachment.clone(),
            resource: self.resource.clone(),
        }
    }
}

impl<D: Domain> Clone for ResourceResult<D> {
    fn clone(&self) -> Self {
        Self {
            resource: self.resource.clone(),
            content: self.content.clone(),
        }
    }
}

impl<D: Domain> PartialEq for DiscoveryResult<D> {
    fn eq(&self, other: &Self) -> bool {
        self.agents == other.agents && self.operations == other.operations
    }
}

impl<D: Domain> PartialEq for AttachRequest<D> {
    fn eq(&self, other: &Self) -> bool {
        self.after == other.after
            && self.target == other.target
            && self.access == other.access
            && self.invocation == other.invocation
    }
}

impl<D: Domain> PartialEq for ResourceRequest<D> {
    fn eq(&self, other: &Self) -> bool {
        self.attachment == other.attachment && self.resource == other.resource
    }
}

impl<D: Domain> PartialEq for ResourceResult<D> {
    fn eq(&self, other: &Self) -> bool {
        self.resource == other.resource && self.content == other.content
    }
}

impl<D: Domain> std::fmt::Debug for DiscoveryResult<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::domain::debug_serialized(self, formatter)
    }
}

impl<D: Domain> std::fmt::Debug for AttachRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::domain::debug_serialized(self, formatter)
    }
}

impl<D: Domain> std::fmt::Debug for ResourceRequest<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::domain::debug_serialized(self, formatter)
    }
}

impl<D: Domain> std::fmt::Debug for ResourceResult<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::domain::debug_serialized(self, formatter)
    }
}
