#![warn(missing_docs)]

//! Runtime capability contracts.
//!
//! RAEP does not define one universal agent runtime. A runtime exposes only
//! the capabilities it actually has, each as its own small contract, and the
//! protocol infrastructure composes them. There is deliberately no mandatory
//! model/tool loop here: inference belongs to the runtime, and RAEP observes
//! and controls it.

use crate::BoxFuture;
use raep_core::{Fingerprint, OperationKey};
pub use raep_types::ExecutionId;
use raep_types::{
    AgentDescriptor, AgentId, Event, InteractionAnswer, InteractionId, InvocationId, Message,
    MessageId, Principal, ResourceId, ResourceRef, ResourceResult, SessionId, SteerRequest,
    SteeringUpdate, StreamInputRequest, TransferRequest,
};
use std::fmt;

/// The transport-neutral result of a runtime capability call.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RuntimeError {
    /// The runtime does not implement the requested capability.
    Unsupported,
    /// An identifier was empty or too long.
    InvalidIdentifier,
    /// The resource does not exist, or is not visible to this caller.
    NotFound,
    /// The runtime state does not accept the operation now.
    Conflict {
        /// Stable machine-readable reason.
        reason: String,
    },
    /// The caller is not authorized for this operation.
    Denied {
        /// Safe denial reason.
        reason: String,
    },
    /// The runtime failed to execute the operation.
    Failed {
        /// Safe diagnostic.
        message: String,
        /// Whether retrying may succeed.
        retryable: bool,
    },
    /// The operation was admitted but its outcome is unknown.
    OutcomeUnknown {
        /// Safe diagnostic.
        message: String,
    },
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unsupported => formatter.write_str("the runtime does not support this operation"),
            Self::InvalidIdentifier => formatter.write_str("the identifier is invalid"),
            Self::NotFound => formatter.write_str("the resource was not found"),
            Self::Conflict { reason } => write!(formatter, "the runtime is in conflict: {reason}"),
            Self::Denied { reason } => write!(formatter, "the operation was denied: {reason}"),
            Self::Failed { message, .. } => write!(formatter, "the runtime failed: {message}"),
            Self::OutcomeUnknown { message } => {
                write!(formatter, "the runtime outcome is unknown: {message}")
            }
        }
    }
}

impl std::error::Error for RuntimeError {}

impl RuntimeError {
    /// Returns whether the caller may retry the same operation.
    ///
    /// This is deliberately narrower than "something failed": an unknown
    /// outcome is *not* retryable, because repeating a call whose effects may
    /// already have happened can duplicate them. Use [`Self::recovery`] to see
    /// the distinct action instead.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Failed {
                retryable: true,
                ..
            }
        )
    }

    /// Returns the action a caller may safely take next.
    pub fn recovery(&self) -> Recovery {
        match self {
            Self::Failed {
                retryable: true, ..
            } => Recovery::Retry,
            Self::Failed {
                retryable: false, ..
            } => Recovery::DoNotRetry,
            Self::OutcomeUnknown { .. } => Recovery::Reconcile,
            Self::Unsupported
            | Self::InvalidIdentifier
            | Self::NotFound
            | Self::Conflict { .. }
            | Self::Denied { .. } => Recovery::DoNotRetry,
        }
    }
}

/// What a caller may do after a runtime error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Recovery {
    /// The same call may be retried (transport or transient backend).
    Retry,
    /// The outcome is unknown: look it up before deciding anything.
    Reconcile,
    /// Retrying cannot help and the call must not be repeated.
    DoNotRetry,
}

/// Admission metadata. The stable key is always available for correlation.
/// For non-idempotent operations this does not imply permission to retry.
#[derive(Clone, Debug)]
pub struct InvocationContext {
    negotiated: raep_types::CapabilitySet,
    key: OperationKey,
    fingerprint: Fingerprint,
}
impl InvocationContext {
    /// Binds one request to the admitted key. Principal and invocation cannot
    /// be changed independently of the identity used by the receipt journal.
    pub fn new(
        key: OperationKey,
        fingerprint: Fingerprint,
        negotiated: raep_types::CapabilitySet,
    ) -> Self {
        Self {
            key,
            fingerprint,
            negotiated,
        }
    }
    /// Negotiated mechanisms for planning only. Support never grants permission.
    pub fn negotiated(&self) -> &raep_types::CapabilitySet {
        &self.negotiated
    }
    /// Verified identity, not a value supplied by the operation payload.
    pub fn principal(&self) -> &Principal {
        self.key.principal()
    }
    /// Caller correlation identity.
    pub fn invocation(&self) -> &InvocationId {
        self.key.invocation()
    }
    /// Stable identity scoped to the caller and resource.
    pub fn key(&self) -> &OperationKey {
        &self.key
    }
    /// Canonical semantics used to reject conflicting key reuse.
    pub fn fingerprint(&self) -> &Fingerprint {
        &self.fingerprint
    }
}

/// An adapter-owned checkpoint, unrelated to a protocol stream position.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String")]
pub struct ObservationCursor(String);

impl ObservationCursor {
    /// Creates a bounded checkpoint without interpreting its contents.
    ///
    /// # Errors
    /// Empty checkpoints and checkpoints larger than 4 KiB are invalid.
    pub fn new(value: String) -> Result<Self, RuntimeError> {
        if value.is_empty() || value.len() > 4096 {
            return Err(RuntimeError::InvalidIdentifier);
        }
        Ok(Self(value))
    }
    /// Value to pass back to the same execution's host.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl TryFrom<String> for ObservationCursor {
    type Error = RuntimeError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// Future borrowing the host and request until completion or cancellation.
/// Dropping it stops waiting, **not** external effects. Mutators persist a
/// definitive result for the key and fingerprint before returning, reject
/// conflicting reuse, and report an ambiguous effect as
/// [`RuntimeError::OutcomeUnknown`]. Readers do not consume observations.
pub type RuntimeFuture<'a, T> = BoxFuture<'a, Result<T, RuntimeError>>;

/// Read-only discovery; concurrent, cancellable [`RuntimeFuture`] calls.
/// Only agents visible to this principal may be returned.
pub trait AgentDiscovery: Send + Sync {
    /// Reads host-owned public descriptors.
    fn discover<'a>(&'a self, principal: &'a Principal) -> RuntimeFuture<'a, Vec<AgentDescriptor>>;
}

/// Concurrent session lifecycle boundary. See [`RuntimeFuture`] for effect,
/// lifetime and cancellation semantics. The host, not RAEP, owns the session.
pub trait SessionAccess: Send + Sync {
    /// Creates or returns the same session on exact retry.
    fn create<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        agent: &'a AgentId,
    ) -> RuntimeFuture<'a, SessionId>;
    /// Read-only lookup, without disclosing invisible sessions.
    fn exists<'a>(
        &'a self,
        principal: &'a Principal,
        session: &'a SessionId,
    ) -> RuntimeFuture<'a, bool>;
    /// Closes a session without assuming physical deletion.
    fn close<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        session: &'a SessionId,
    ) -> RuntimeFuture<'a, ()>;
}

/// Admits host effects under [`RuntimeFuture`] rules. Independent sessions
/// can run concurrently. Never infer settlement from submission or cancellation.
pub trait ExecutionControl: Send + Sync {
    /// Transfers the input to the host; stable retries return the original ID.
    fn submit<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        session: &'a SessionId,
        message: Message,
    ) -> RuntimeFuture<'a, ExecutionId>;
    /// Acknowledges the cancellation request only.
    fn cancel<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        execution: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()>;
}

/// Concurrent replayable reads under [`RuntimeFuture`] rules. Dropping the
/// read neither consumes an event nor cancels execution.
pub trait ExecutionObservationPort: Send + Sync {
    /// The first observation after the supplied host cursor (None to begin).
    /// None means no new observation *yet*; only a terminal lifecycle event
    /// settles work. A replay returns the same cursor and observation.
    fn next<'a>(
        &'a self,
        execution: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event)>>;
}

/// Concurrent response delivery under [`RuntimeFuture`] effect rules.
pub trait InteractionAccess: Send + Sync {
    /// Hands over one response. The host checks the session and caller against the pending interaction and any retained receipt.
    fn respond<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        session: &'a SessionId,
        interaction: &'a InteractionId,
        answer: InteractionAnswer,
    ) -> RuntimeFuture<'a, ()>;
}

/// Concurrent, read-only, cancellable [`RuntimeFuture`] resource lookup.
pub trait ResourceAccess: Send + Sync {
    /// Checks a non-session target against the attached host session without
    /// reading its content. An unknown, invisible or unrelated target must
    /// return false or an error. This proof never replaces authorization.
    fn belongs_to<'a>(
        &'a self,
        principal: &'a Principal,
        session: &'a SessionId,
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, bool>;
    /// Resolves only a resource exposed to this principal.
    fn resolve<'a>(
        &'a self,
        principal: &'a Principal,
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, ResourceResult>;
}

/// Optional concurrent steering under [`RuntimeFuture`] effect rules.
pub trait Steering: Send + Sync {
    /// Acknowledges actual acceptance, not necessarily consumption.
    fn steer<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        request: &'a SteerRequest,
    ) -> RuntimeFuture<'a, SteeringUpdate>;
}

/// Optional concurrent incremental input under [`RuntimeFuture`] effect rules.
pub trait StreamingInput: Send + Sync {
    /// Admits a chunk at its expected index.
    fn append<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        request: &'a StreamInputRequest,
    ) -> RuntimeFuture<'a, MessageId>;
}

/// Optional concurrent content transfer under [`RuntimeFuture`] effect rules.
pub trait ContentTransfer: Send + Sync {
    /// Accepts bounded content at the stated resource offset.
    fn transfer<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        request: &'a TransferRequest,
    ) -> RuntimeFuture<'a, ResourceId>;
}

/// Contract authored by one runtime extension. Only wire registration adds
/// serialization and schema constraints to the associated types.
pub trait OperationSpec {
    /// Validated data received by this handler.
    type Input;
    /// Immediate result or final value of a started execution.
    type Output;
    /// Public metadata. For typed registration, both schemas are generated
    /// from the associated types rather than trusted from the descriptor.
    fn descriptor(&self) -> raep_types::OperationDescriptor;
}

/// Handler shared by concurrent callers. The server authenticates, authorizes
/// and admits before dispatch. The future borrows the invocation and resource,
/// owns the validated input and is Send. Dropping it cannot reverse an effect;
/// report uncertainty with [`RuntimeError::OutcomeUnknown`]. For request-key
/// idempotency, persist a stable result before returning. Non-idempotent calls
/// are never automatically repeated after an ambiguous result.
pub trait OperationHandler: OperationSpec + Send + Sync {
    /// Returns a typed result or the execution that will publish it.
    fn invoke<'a>(
        &'a self,
        context: &'a InvocationContext,
        resource: &'a ResourceRef,
        input: Self::Input,
    ) -> RuntimeFuture<'a, raep_types::InvocationOutcome<Self::Output>>;
}

/// Optional authorized client execution. The server must match and consume
/// the same outstanding interaction as for other answers; a settlement never
/// grants permission or triggers a second generic response. [`RuntimeFuture`]
/// governs concurrent delivery, cancellation and ambiguous external effects.
pub trait ClientTools: Send + Sync {
    /// Delivers one settlement to a matching interaction in the given session.
    fn settle<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        session: &'a SessionId,
        interaction: &'a InteractionId,
        result: raep_types::ToolSettlement,
    ) -> RuntimeFuture<'a, ()>;
}

/// Optional concurrent, cancellable read-only projection. Under
/// [`RuntimeFuture`] rules a view cannot mutate the target or confer authority.
pub trait Presentation: Send + Sync {
    /// Reads one semantic view of an authorized resource.
    fn view<'a>(
        &'a self,
        principal: &'a Principal,
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, raep_types::View>;
}
