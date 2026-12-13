use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
/// Authenticated identity. Always preserve the tenant boundary, including its absence.
#[derive(
    Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize, JsonSchema,
)]
#[serde(deny_unknown_fields)]
pub struct Principal {
    /// Authenticated subject within the optional tenant.
    pub subject: SubjectId,
    /// Tenant boundary; absence differs from any named tenant.
    pub tenant: Option<TenantId>,
}

/// Public reference within a named extension.
#[derive(
    Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize, JsonSchema,
)]
#[serde(deny_unknown_fields)]
pub struct ExtensionResourceRef {
    /// Namespaced extension resource class.
    pub kind: ExtensionName,
    /// Stable identifier within its typed domain.
    pub id: ResourceId,
}

/// Exact version, no lexical latest resolution.
#[derive(
    Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize, JsonSchema,
)]
#[serde(deny_unknown_fields)]
pub struct OperationContractId {
    /// Case-sensitive public name.
    pub name: ExtensionName,
    /// Opaque exact version, never compared as an ordered string.
    pub version: ContractVersion,
}

/// Position within one independent stream.
#[derive(
    Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize, JsonSchema,
)]
#[serde(deny_unknown_fields)]
pub struct StreamPosition {
    /// Stream identity retained across reconnect, replaced on logical reset.
    pub stream: StreamId,
    /// Strictly positive position, unique within the stream.
    pub sequence: Sequence,
}
/// Standard authority categories.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, Eq, Hash, Ord, PartialOrd,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum StandardScope {
    /// Discover variant.
    Discover,
    /// Observe variant.
    Observe,
    /// Interact variant.
    Interact,
    /// Control variant.
    Control,
}
/// Extension authority never grants a standard scope.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, Eq, Hash, Ord, PartialOrd,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Scope {
    /// Standard variant.
    Standard(StandardScope),
    /// Extension variant.
    Extension(ExtensionName),
}
/// Identifies a resource, not its owner or accessibility.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, Eq, Hash, Ord, PartialOrd,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ResourceRef {
    /// Authenticated discovery target, never an implicit grant.
    Server,
    /// Agent variant.
    Agent(AgentId),
    /// Session variant.
    Session(SessionId),
    /// Execution variant.
    Execution(ExecutionId),
    /// Message variant.
    Message(MessageId),
    /// Extension variant.
    Extension(ExtensionResourceRef),
}
/// Applicable resource class.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, Eq, Hash, Ord, PartialOrd,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ResourceKind {
    /// Discovery surface of the server.
    Server,
    /// Agent variant.
    Agent,
    /// Session variant.
    Session,
    /// Execution variant.
    Execution,
    /// Message variant.
    Message,
    /// Extension variant.
    Extension(ExtensionName),
}
/// Explicit session creation or access.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, Eq, Hash, Ord, PartialOrd,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum SessionTarget {
    /// Create variant.
    Create(AgentId),
    /// Existing variant.
    Existing(SessionId),
}
/// Requested remote role; the host must authorize it.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, Eq, Hash, Ord, PartialOrd,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum AttachMode {
    /// Controller variant.
    Controller,
    /// Observer variant.
    Observer,
}
/// Stable error taxonomy.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, Eq, Hash, Ord, PartialOrd,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum StandardErrorCode {
    /// MalformedRequest variant.
    MalformedRequest,
    /// Unsupported variant.
    Unsupported,
    /// CapabilityRequired variant.
    CapabilityRequired,
    /// Unauthorized variant.
    Unauthorized,
    /// Forbidden variant.
    Forbidden,
    /// Conflict variant.
    Conflict,
    /// InvalidPrecondition variant.
    InvalidPrecondition,
    /// ResourceExhausted variant.
    ResourceExhausted,
    /// Timeout variant.
    Timeout,
    /// BackendFailure variant.
    BackendFailure,
    /// Indeterminate variant.
    Indeterminate,
    /// ProtocolViolation variant.
    ProtocolViolation,
    /// NotFound variant.
    NotFound,
    /// Cancelled variant.
    Cancelled,
    /// ReplayUnavailable variant.
    ReplayUnavailable,
}
/// Protocol or explicitly namespaced extension failure.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, Eq, Hash, Ord, PartialOrd,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ErrorCode {
    /// Standard variant.
    Standard(StandardErrorCode),
    /// Extension variant.
    Extension(ExtensionName),
}
impl ResourceRef {
    /// Class of this reference, for operation applicability checks only.
    pub fn kind(&self) -> ResourceKind {
        match self {
            Self::Server => ResourceKind::Server,
            Self::Agent(_) => ResourceKind::Agent,
            Self::Session(_) => ResourceKind::Session,
            Self::Execution(_) => ResourceKind::Execution,
            Self::Message(_) => ResourceKind::Message,
            Self::Extension(r) => ResourceKind::Extension(r.kind.clone()),
        }
    }
}
/// Positive sequence. Beginning-of-stream is the absence of a cursor.
pub type Sequence = std::num::NonZeroU64;
/// Safe interoperable error; never include internal traces or credentials.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProtocolError {
    /// Stable machine-readable failure category.
    pub code: ErrorCode,
    /// Public diagnostic without internal credentials or traces.
    pub message: String,
}
