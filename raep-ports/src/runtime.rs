#![warn(missing_docs)]

//! Runtime capability contracts.
//!
//! RAEP does not define one universal agent runtime. A runtime exposes only
//! the capabilities it actually has, each as its own small contract, and the
//! protocol infrastructure composes them. There is deliberately no mandatory
//! model/tool loop here: inference belongs to the runtime, and RAEP observes
//! and controls it.

use crate::{AdapterError, BoxFuture};
use raep_domain::EntityId;
use raep_types::{CancelTurn, JobState, OutputChunk, UserInput};
pub use raep_types::{ExecutionObservation, OutputChannel};
use serde_json::Value;
use std::fmt;

/// Opaque identifier of one execution controlled through the protocol.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ExecutionId(String);

impl ExecutionId {
    /// Creates a bounded non-empty identifier.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::InvalidIdentifier`] when empty or too long.
    pub fn new(value: impl Into<String>) -> Result<Self, RuntimeError> {
        let value = value.into();
        if value.is_empty() || value.chars().count() > 128 {
            return Err(RuntimeError::InvalidIdentifier);
        }
        Ok(Self(value))
    }

    /// Returns the identifier text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ExecutionId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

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

/// A definite or indeterminate failure category for a job operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JobControlFailure {
    /// The addressed job does not exist or is not visible.
    NotFound,
    /// The job is terminal and cannot be cancelled.
    NotRunning,
    /// The caller is denied by host policy.
    Denied,
    /// The host temporarily cannot service the request.
    Retryable,
    /// The effect may have happened; reconcile using the stable operation key.
    Reconcile,
    /// A definite adapter rejection with no more specific protocol mapping.
    Rejected,
}

/// What the runtime accepts as input for a session.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct InputCapabilities {
    /// MIME types of inline or uploaded content.
    pub mime_types: Vec<String>,
    /// Largest accepted content, in bytes.
    pub max_bytes: Option<u64>,
    /// Largest number of parts in one input.
    pub max_parts: Option<u32>,
}

/// A runtime's public, non-secret description of one agent.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct AgentDescriptor {
    /// Stable agent identifier.
    pub id: String,
    /// Descriptor revision; a session pins one.
    pub version: String,
    /// Human-readable title.
    pub title: Option<String>,
    /// What the agent does.
    pub description: Option<String>,
    /// Input capabilities.
    pub input: InputCapabilities,
    /// Output MIME types the agent can produce.
    pub output: Vec<String>,
    /// Namespaced capabilities this agent offers.
    pub capabilities: Vec<String>,
    /// Opaque, non-secret effective configuration summary.
    pub configuration: Option<Value>,
}

impl AgentDescriptor {
    /// Creates a minimal descriptor: an agent is only an id.
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            ..Self::default()
        }
    }
}

/// Creates, reads and closes logical sessions in the runtime.
///
/// Calls may run concurrently across independent sessions. The implementation
/// owns its synchronization and must not require RAEP to hold a global lock
/// across an await.
pub trait SessionAccess {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Creates a session for an agent and returns its identifier.
    ///
    /// `idempotency_key` is stable across retries for one authenticated
    /// principal and requested agent. The adapter must return the same
    /// session for an identical retry and reject reuse with different
    /// semantics; it must not create a second runtime resource.
    fn create<'a>(
        &'a self,
        agent_id: &'a str,
        idempotency_key: &'a str,
        request_fingerprint: &'a str,
    ) -> BoxFuture<'a, Result<EntityId, Self::Error>>;

    /// Returns whether the session exists.
    fn exists<'a>(&'a self, session: &'a EntityId) -> BoxFuture<'a, Result<bool, Self::Error>>;

    /// Closes a session with a stable operation identity. Closing an unknown
    /// session is a no-op. The host persists the `(key, fingerprint)` result
    /// before returning so an exact retry after a process restart returns the
    /// original result; reuse with different semantics is rejected.
    fn close<'a>(
        &'a self,
        session: &'a EntityId,
        purge: bool,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<(), Self::Error>>;
}

/// Starts, steers and cancels agent work.
pub trait ExecutionControl {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Submits input and returns the execution it started or joined.
    fn submit<'a>(
        &'a self,
        session: &'a EntityId,
        input: UserInput,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>>;

    /// Starts or returns the execution associated with a stable protocol
    /// operation identity.
    ///
    /// A runtime used with durable server recovery must persist the outcome
    /// associated with `(key, fingerprint)` before returning, whether it is
    /// an accepted execution or a definite rejection. Repeating the call
    /// after a timeout or process crash must return that same outcome without
    /// starting the input twice. The runtime must reject the same key with a
    /// different fingerprint. This method is the recovery half of the
    /// journal's prepared submission record; implementing it by calling
    /// [`Self::submit`] is not sufficient for a durable deployment.
    fn submit_idempotent<'a>(
        &'a self,
        session: &'a EntityId,
        input: UserInput,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>>;

    /// Applies an amendment to a running execution.
    ///
    /// Acceptance is not proof that the runtime consumed the content; the
    /// stream reports the milestone. The runtime persists the result for
    /// `(key, fingerprint)` before returning. Repeating an identical call
    /// after a timeout or process restart returns the same steering identity
    /// and state without applying the input twice; reusing the key with a
    /// different fingerprint is rejected. The protocol uses this guarantee
    /// to recover when the runtime accepted an amendment but its correlated
    /// event and outcome were not committed yet.
    fn steer<'a>(
        &'a self,
        execution: &'a ExecutionId,
        input: UserInput,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<raep_types::SteeringState, Self::Error>>;

    /// Requests cancellation and returns the observable outcome.
    fn cancel<'a>(
        &'a self,
        execution: &'a ExecutionId,
        request: CancelTurn,
    ) -> BoxFuture<'a, Result<(), Self::Error>>;
}

/// Future returned by an execution-observation read.
pub type ExecutionObservationFuture<'a, E> =
    BoxFuture<'a, Result<Option<(u64, ExecutionObservation)>, E>>;

/// Follows an execution's replayable event stream.
pub trait ExecutionObservationPort {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Returns the first observation after `after_cursor`, with its strictly
    /// increasing stream cursor, or `None` when no later observation exists.
    /// Each call is an independent read: multiple observers may start at
    /// cursor zero without consuming events from one another. The adapter must
    /// retain enough execution history to resume a pending accepted execution
    /// after a process restart.
    fn next<'a>(
        &'a self,
        execution: &'a ExecutionId,
        after_cursor: u64,
    ) -> ExecutionObservationFuture<'a, Self::Error>;
}

/// Bounded history retrieval owned by the runtime.
///
/// The request and the outcome are the wire profile's own types
/// ([`raep_types::HistoryPageRequest`], [`raep_types::HistoryPageOutcome`]), so
/// the runtime cannot silently drop the byte budget, the ordering, the rewound
/// policy or the typed failure outcomes that a client relies on.
pub trait HistoryAccess {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Reads one page. The cursor is opaque and conveys no authority; the
    /// adapter binds it to the resource and revision it was issued for.
    fn page<'a>(
        &'a self,
        session: &'a EntityId,
        request: &'a raep_types::HistoryPageRequest,
    ) -> BoxFuture<'a, Result<raep_types::HistoryPageOutcome, Self::Error>>;
}

/// Publishes and retrieves semantic views, without rendering them.
///
/// The runtime owns what a view contains; RAEP owns the bounded vocabulary, the
/// revision contract and the fact that a view conveys no authority. An absent
/// capability answers [`RuntimeError::Unsupported`] rather than an empty view.
pub trait PresentationAccess {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Returns the current view of a resource, or the typed reason it cannot be
    /// served. A request naming a revision the client already holds answers
    /// [`raep_types::ViewOutcome::NotModified`] instead of resending it.
    fn view<'a>(
        &'a self,
        resource: &'a str,
        known_revision: Option<u64>,
    ) -> BoxFuture<'a, Result<raep_types::ViewOutcome, Self::Error>>;
}

/// Reads and changes a session's effective configuration.
///
/// Mutations may run concurrently. Implementations serialize changes per
/// resource and enforce `expected_revision` atomically.
pub trait Configuration {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Returns the effective, non-secret configuration with its revision.
    fn effective<'a>(
        &'a self,
        session: &'a EntityId,
    ) -> BoxFuture<'a, Result<ConfigurationSnapshot, Self::Error>>;

    /// Applies a requested override conditionally on the revision the caller
    /// saw.
    ///
    /// A stale `expected_revision` never overwrites a newer configuration: it
    /// returns [`ConfigurationOutcome::Conflict`]. Unsupported or unauthorized
    /// fields are rejected by name, never ignored.
    fn apply<'a>(
        &'a self,
        session: &'a EntityId,
        change: ConfigurationChange,
    ) -> BoxFuture<'a, Result<ConfigurationOutcome, Self::Error>>;
}

/// The effective configuration and the revision it belongs to.
#[derive(Clone, Debug, PartialEq)]
pub struct ConfigurationSnapshot {
    /// Effective, non-secret configuration.
    pub value: Value,
    /// Revision this value belongs to.
    pub revision: u64,
}

/// One conditional configuration change.
#[derive(Clone, Debug, PartialEq)]
pub struct ConfigurationChange {
    /// Revision the caller read; a different current revision is a conflict.
    pub expected_revision: Option<u64>,
    /// Requested override, field by field.
    pub override_value: Value,
    /// Whether the change must apply now (`true`) or at the next boundary.
    pub apply_now: bool,
}

/// How a configuration request was handled.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConfigurationOutcome {
    /// Applied now; carries the new revision.
    Applied {
        /// New configuration revision.
        revision: u64,
    },
    /// Stored and applied at the next boundary.
    Deferred {
        /// Current revision, unchanged until activation.
        revision: u64,
    },
    /// The caller's expected revision is not the current one.
    Conflict {
        /// Revision currently effective.
        current: u64,
    },
    /// These fields are not supported by this runtime; nothing was applied.
    Unsupported {
        /// Rejected field paths.
        fields: Vec<String>,
    },
    /// The caller may not change these fields; nothing was applied.
    Unauthorized {
        /// Rejected field paths.
        fields: Vec<String>,
    },
}

/// Controls and observes detached jobs.
///
/// Calls may run concurrently. The implementation owns synchronization for
/// each job and returns its typed state after cancellation is requested.
pub trait JobControl {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Classifies a failure for protocol mapping.
    ///
    /// The default recognizes [`RuntimeError`] categories and otherwise uses
    /// the adapter's recovery guarantee. Hosts may override this method when
    /// their error type distinguishes missing jobs from other rejections.
    fn classify_error(error: &Self::Error) -> JobControlFailure {
        let recovery = error.recovery();
        let error: &dyn std::error::Error = error;
        if let Some(runtime) = error.downcast_ref::<RuntimeError>() {
            return match runtime {
                RuntimeError::NotFound => JobControlFailure::NotFound,
                RuntimeError::Conflict { .. } => JobControlFailure::NotRunning,
                RuntimeError::Denied { .. } => JobControlFailure::Denied,
                RuntimeError::Failed {
                    retryable: true, ..
                } => JobControlFailure::Retryable,
                RuntimeError::OutcomeUnknown { .. } => JobControlFailure::Reconcile,
                RuntimeError::Unsupported
                | RuntimeError::InvalidIdentifier
                | RuntimeError::Failed {
                    retryable: false, ..
                } => JobControlFailure::Rejected,
            };
        }
        match recovery {
            Recovery::Retry => JobControlFailure::Retryable,
            Recovery::Reconcile => JobControlFailure::Reconcile,
            Recovery::DoNotRetry => JobControlFailure::Rejected,
        }
    }

    /// Returns a job's state.
    fn state<'a>(
        &'a self,
        resource: &'a EntityId,
        job: &'a EntityId,
    ) -> BoxFuture<'a, Result<Option<JobState>, Self::Error>>;

    /// Reads retained output from an index.
    ///
    /// Results start at `from_index`, have strictly increasing job-wide
    /// indexes, and never exceed `limit` items. Hosts bound each chunk so it
    /// fits their negotiated frame limits.
    fn output<'a>(
        &'a self,
        resource: &'a EntityId,
        job: &'a EntityId,
        from_index: u64,
        limit: usize,
    ) -> BoxFuture<'a, Result<JobOutput, Self::Error>>;

    /// Requests cancellation and returns the host-owned terminal event.
    ///
    /// The host owns process signaling, grace-period policy, output capture,
    /// follow-up turn policy, and all job state. It must persist the result
    /// under `(key, fingerprint)` before returning: an exact retry after a
    /// timeout or process restart returns the same result without applying
    /// cancellation twice, while key reuse with different input is rejected.
    /// A successful result is terminal. A conflict for a job that cannot be
    /// cancelled is reported as `RuntimeError::Conflict`.
    fn cancel<'a>(
        &'a self,
        resource: &'a EntityId,
        job: &'a EntityId,
        reason: Option<&'a str>,
        grace_millis: u64,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<raep_types::JobFinished, Self::Error>>;

    /// Lists jobs matching a bounded query, newest first.
    ///
    /// The adapter must honour `limit` while collecting, never after building
    /// the whole list, and must return a typed error for an unusable limit.
    fn list<'a>(
        &'a self,
        query: &'a JobQuery,
    ) -> BoxFuture<'a, Result<Vec<JobSummary>, Self::Error>>;
}

/// Invokes one runtime-defined operation registered in the server catalogue.
///
/// The runtime receives the same stable operation identity and fingerprint on
/// retries. It must make an invocation idempotent across process restart: an
/// identical `(key, fingerprint)` returns the original result without
/// repeating effects, while a key reused for different input is rejected.
/// The runtime also validates its complete input and output schemas; RAEP
/// performs bounded descriptor validation and checks required input fields.
///
/// Calls for independent resources may run concurrently. The implementation
/// owns any synchronization it needs.
pub trait RuntimeOperationAccess: Send + Sync {
    /// Invokes an operation on a resource and returns its opaque JSON result.
    fn invoke<'a>(
        &'a self,
        descriptor: &'a raep_types::OperationDescriptor,
        resource: &'a EntityId,
        input: Value,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<Value, RuntimeError>>;
}

/// A bounded, session-scoped query over a runtime's jobs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobQuery {
    /// Session resource whose jobs may be observed.
    pub resource: EntityId,
    /// Optional status filter, compared case-insensitively with the job state.
    pub status: Option<Vec<String>>,
    /// Maximum results; `None` means the adapter's default bound.
    pub limit: Option<u64>,
}

/// One job as listed by the runtime.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobSummary {
    /// Job identity.
    pub id: EntityId,
    /// Current state.
    pub state: JobState,
    /// Number of retained output chunks.
    pub output_chunks: u64,
}

/// A bounded output read result, including host retention expiry.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JobOutput {
    /// Requested retained output, beginning at `from_index`.
    Available(Vec<OutputChunk>),
    /// The job exists, but its output retention period has elapsed.
    Expired,
}
