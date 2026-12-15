#![warn(missing_docs)]

//! Host-owned runtime capabilities. RAEP does not impose a model or tool loop.

use crate::BoxFuture;
use raep_core::{Fingerprint, OperationKey};
pub use raep_types::ExecutionId;
use raep_types::{
    AgentDescriptor, AgentId, Event, InteractionAnswer, InteractionId, InvocationId, Message,
    MessageId, Principal, ResourceId, ResourceRef, ResourceResult, SessionId, SteerRequest,
    SteeringUpdate, StreamInputRequest, TransferRequest,
};
mod error;
pub use error::{Recovery, RuntimeError};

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
    /// Read the original execution receipt for this exact session, key and fingerprint.
    /// Never admit work. Any error leaves the submission indeterminate.
    fn reconcile_submission<'a>(
        &'a self,
        _ctx: &'a InvocationContext,
        _session: &'a SessionId,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async {
            Err(RuntimeError::OutcomeUnknown {
                message: "receipt unavailable".into(),
            })
        })
    }
    /// Acknowledges the cancellation request only.
    fn cancel<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        execution: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()>;
}

/// Concurrent replayable reads under [`RuntimeFuture`] rules. Dropping the
/// read neither consumes an event nor cancels execution.
///
/// Prefer leaving the returned future pending while idle. Register for a
/// change **before** looking up the first record after the cursor. If none
/// exists, release storage locks and await the notification, then recheck.
/// Signal after committing. A wakeup is only a hint, not an event or a
/// cursor: tolerate coalescing and spurious wakes, and reconcile lost
/// notifications or disconnected subscriptions in the host. Do not block
/// executor threads or serialize unrelated executions behind an idle read.
///
/// The reference server retains one read per watched execution across lease
/// renewals. Returning an immediate `Ok(None)` or an explicitly retryable
/// [`RuntimeError::Failed`] opts into its 40 ms retry delay at the same cursor
/// (about 25 repeated calls/second per continuously idle source, plus an
/// initial call, if reads take negligible time). This is a fallback, not a
/// delivery deadline. Pending reads incur no such timer-driven host calls.
/// Other errors stop that observer without manufacturing a terminal event.
/// A cancellation receipt is not a terminal event: wake the reader when
/// the host records the actual lifecycle change.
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
