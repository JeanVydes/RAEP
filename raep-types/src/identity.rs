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
///
/// `Server`, `Session` and `Execution` are protocol-owned. Application
/// resources are defined by the domain through `R`. Extension resources remain
/// addressable to preserve the existing extension mechanism.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, Eq, Hash, Ord, PartialOrd,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ResourceRef<R> {
    /// Authenticated discovery target, never an implicit grant.
    Server,
    /// Session variant.
    Session(SessionId),
    /// Execution variant.
    Execution(ExecutionId),
    /// Domain-defined resource variant.
    Domain(R),
    /// Extension resource variant.
    Extension(ExtensionResourceRef),
}
/// Applicable resource class.
///
/// `K` is the domain-defined applicability class; protocol-owned classes and
/// extension resource classes remain explicit.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, Eq, Hash, Ord, PartialOrd,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ResourceKind<K> {
    /// Discovery surface of the server.
    Server,
    /// Session variant.
    Session,
    /// Execution variant.
    Execution,
    /// Domain-defined resource class.
    Domain(K),
    /// Extension variant.
    Extension(ExtensionName),
}
/// Explicit session creation or access.
///
/// `T` is the domain-defined creation target. A session does not have to
/// represent an AI agent; a domain may target any service or resource it owns.
#[derive(
    Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, Eq, Hash, Ord, PartialOrd,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum SessionTarget<T> {
    /// Create a new session for a domain-defined target.
    Create(T),
    /// Create using original host-issued evidence for a specific admission lifetime.
    /// Requires the scoped creation mechanism and renewed authorization.
    ScopedCreate {
        /// Requested domain target; the evidence must independently bind it.
        target: T,
        /// Exact original evidence, not a grant or a replacement credential.
        evidence: AdmissionEvidence,
    },
    /// Existing variant.
    Existing(SessionId),
}
/// Requested access. Possession of an attachment or client identifier is
/// never authority. A controller request requires a fresh control grant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum AttachAccess {
    /// Observe without acquiring or replacing control.
    Observe,
    /// Acquire control only if the controller slot is vacant.
    AcquireController,
    /// Atomically replace the specified live controller of an existing session.
    /// Fail on a stale expectation instead of displacing a newer controller.
    ReplaceController {
        /// Public identity to compare, not a credential.
        expected: AttachmentId,
    },
}

impl AttachAccess {
    /// Effective role on success. Never use this projection for admission:
    /// acquisition and conditional replacement have different preconditions.
    pub fn mode(&self) -> AttachMode {
        match self {
            Self::Observe => AttachMode::Observer,
            Self::AcquireController | Self::ReplaceController { .. } => AttachMode::Controller,
        }
    }
}

/// Effective remote role after successful authorization and admission.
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
/// Class of a domain-bound resource reference, used only for operation
/// applicability checks.
pub fn resource_kind<D: crate::Domain>(
    resource: &ResourceRef<D::Resource>,
) -> ResourceKind<D::ResourceKind> {
    match resource {
        ResourceRef::Server => ResourceKind::Server,
        ResourceRef::Session(_) => ResourceKind::Session,
        ResourceRef::Execution(_) => ResourceKind::Execution,
        ResourceRef::Domain(value) => ResourceKind::Domain(D::resource_kind(value)),
        ResourceRef::Extension(r) => ResourceKind::Extension(r.kind.clone()),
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
    /// Optional retention snapshot for a replay rejection. Never parse the
    /// diagnostic string or treat this as authorization to advance an ACK.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replay_gap: Option<ReplayGap>,
}

/// Public retention snapshot at a failed replay or attachment attempt.
/// Not an event, a replacement cursor, an ACK, or permission to skip a gap.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReplayGap {
    /// Actual stream identity, not the untrusted requested identity.
    pub stream: StreamId,
    /// Earliest retained event, absent if the replay buffer is empty.
    pub earliest: Option<Sequence>,
    /// Last emitted position, absent only before the first event.
    pub high_water: Option<Sequence>,
}

impl ProtocolError {
    /// Reject a request or control frame without disclosing stream metadata.
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            replay_gap: None,
        }
    }

    /// Return authorized stream bounds without pretending a replay succeeded.
    pub fn replay_unavailable(message: impl Into<String>, gap: ReplayGap) -> Self {
        Self {
            code: ErrorCode::Standard(StandardErrorCode::ReplayUnavailable),
            message: message.into(),
            replay_gap: Some(gap),
        }
    }
}
