#![warn(missing_docs)]

//! The server that composes protocol mechanisms.
//!
//! It owns protocol state for one process: per-session attachment authority,
//! per-session delivery, and operation admission. It does not own model
//! inference, tool execution or an application workflow, and it never holds
//! one global lock around unrelated sessions.
//!
//! Runtime work enters through [`raep_ports`] capability contracts. A runtime
//! implements only the capabilities it exposes; the protocol server does not
//! require any of them to exist.
//!
//! # Concurrency
//!
//! [`ProtocolServer`] is a bounded directory of sessions. Each session owns its
//! own lock, so a slow or blocked operation on one session never stalls
//! another. The directory lock is held only while looking up or inserting one
//! session handle, never while an operation runs.

pub mod admission;
pub mod attachments;
pub mod delivery;
pub mod dispatch;
pub mod idempotency;
pub mod observations;
pub mod runtime;

use admission::AdmissionPipeline;
use delivery::SessionDelivery;
use futures_util::FutureExt;
use raep_ports::BoxFuture;
use raep_types::{Envelope, FrameType, Hello, HelloLimits, StandardFrameType, WIRE_VERSION};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::panic::AssertUnwindSafe;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex, MutexGuard, PoisonError, Weak,
};
use thiserror::Error;

/// Configuration advertised during the RAEP handshake.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// Opaque host implementation version.
    pub server_version: String,
    /// Capability registry entries the server actually implements.
    pub capabilities: Vec<String>,
    /// Negotiated operational limits.
    pub limits: HelloLimits,
    /// Maximum retained events per session stream.
    pub replay_capacity: usize,
    /// Maximum observers tracking one session's replay.
    pub max_replay_consumers: usize,
    /// Maximum remembered operation outcomes.
    pub idempotency_capacity: usize,
    /// How long terminal operation outcomes must remain replayable.
    pub idempotency_retention_millis: i64,
    /// Duration for which a durable session ownership lease is held.
    pub ownership_lease_ttl_millis: i64,
    /// Maximum attachments per session.
    pub max_attachments_per_session: usize,
    /// Maximum active turn-to-execution identity mappings per session.
    pub max_execution_mappings_per_session: usize,
    /// Maximum sessions the process tracks at once.
    pub max_sessions: usize,
    /// Maximum concurrent runtime observation tasks the process owns.
    pub max_observation_tasks: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            server_version: "raep-host".to_owned(),
            capabilities: vec!["transport.ws".to_owned(), "transport.sse".to_owned()],
            limits: HelloLimits {
                max_frame_bytes: Some(1024 * 1024),
                replay_buffer_events: Some(10_000),
                ..HelloLimits::default()
            },
            replay_capacity: 10_000,
            max_replay_consumers: 64,
            idempotency_capacity: 1024,
            idempotency_retention_millis: 86_400_000,
            ownership_lease_ttl_millis: 5_000,
            max_attachments_per_session: 8,
            max_execution_mappings_per_session: 256,
            max_sessions: 1024,
            max_observation_tasks: 1024,
        }
    }
}

/// Protocol failures returned as `ERROR` payloads.
#[derive(Debug, Error)]
pub enum ServerError {
    /// The incoming envelope violated protocol rules.
    #[error("invalid frame: {0}")]
    InvalidFrame(String),
    /// The frame's wire version is not the negotiated one.
    #[error("unsupported wire version: {0}")]
    UnsupportedVersion(String),
    /// The frame asks for an operation this server does not implement.
    #[error("unsupported operation: {0}")]
    UnsupportedOperation(String),
    /// The caller reused an operation id with different content.
    #[error("operation id was reused with different content")]
    IdempotencyConflict,
    /// The operation is admitted but still running.
    #[error("operation is still running")]
    OperationInFlight,
    /// The operation was admitted earlier but its outcome was not retained.
    #[error("the operation outcome is no longer retained")]
    OutcomeNotRetained,
    /// A delivery invariant failed.
    #[error("delivery failed: {0}")]
    Delivery(#[from] raep_core::DeliveryError),
    /// The server no longer accepts work.
    #[error("the server is not accepting work")]
    NotAccepting,
    /// The addressed session is not tracked by this server.
    #[error("the session was not found")]
    SessionNotFound,
    /// The addressed session has closed or is closing.
    #[error("the session is closed")]
    SessionClosed,
    /// The addressed turn identity is unknown in this session.
    #[error("the turn was not found")]
    TurnNotFound,
    /// The addressed job does not exist within the authorized session.
    #[error("the job was not found")]
    JobNotFound,
    /// The addressed job is already terminal and cannot be cancelled.
    #[error("the job is not running")]
    JobNotRunning,
    /// The job exists, but its retained output has expired.
    #[error("the retained job output has expired")]
    JobOutputExpired,
    /// The session directory reached its configured bound.
    #[error("at most {max} sessions can be tracked")]
    SessionLimit {
        /// Configured maximum.
        max: usize,
    },
    /// The runtime does not expose the capability the operation needs.
    #[error("capability required: {0}")]
    CapabilityRequired(String),
    /// A descriptor cannot be registered without an installed invocation port.
    #[error("the runtime operation invocation port is not installed")]
    OperationHandlerMissing,
    /// The caller is not authorized for this operation on this resource.
    #[error("forbidden: {0}")]
    Forbidden(String),
    /// No principal was authenticated.
    #[error("unauthenticated")]
    Unauthenticated,
    /// The credential expired.
    #[error("the credential expired")]
    Expired,
    /// The caller's attachment does not hold the required authority.
    #[error("the attachment does not hold the required authority")]
    NotAuthorizedAttachment,
    /// The operation is not valid in the current connection state.
    #[error("invalid state: {0}")]
    InvalidState(String),
    /// The runtime failed.
    #[error("runtime failed: {0}")]
    Runtime(String),
    /// Durable journal publication or recovery failed.
    #[error("durable journal failed: {0}")]
    Journal(String),
}

impl ServerError {
    /// Returns the stable wire error code for this failure.
    pub fn wire_code(&self) -> &'static str {
        match self {
            Self::InvalidFrame(_) | Self::InvalidState(_) => "INVALID_FRAME",
            Self::UnsupportedVersion(_) => "UNSUPPORTED_VERSION",
            Self::UnsupportedOperation(_) => "UNKNOWN_TYPE",
            Self::IdempotencyConflict => "IDEMPOTENCY_CONFLICT",
            Self::OperationInFlight => "SESSION_BUSY",
            Self::OutcomeNotRetained => "OUTCOME_NOT_RETAINED",
            // A delivery rejection is the caller's frame being wrong (a future
            // ACK, a hole, an unknown consumer), not a server fault.
            Self::Delivery(_) => "INVALID_FRAME",
            Self::NotAccepting => "UNAVAILABLE",
            Self::SessionNotFound => "SESSION_NOT_FOUND",
            Self::SessionClosed => "SESSION_CLOSED",
            Self::TurnNotFound => "TURN_NOT_FOUND",
            Self::JobNotFound => "JOB_NOT_FOUND",
            Self::JobNotRunning => "JOB_NOT_RUNNING",
            Self::JobOutputExpired => "JOB_OUTPUT_EXPIRED",
            Self::SessionLimit { .. } => "UNAVAILABLE",
            Self::CapabilityRequired(_) => "CAPABILITY_REQUIRED",
            Self::OperationHandlerMissing => "CAPABILITY_REQUIRED",
            Self::Forbidden(_) => "FORBIDDEN",
            Self::Unauthenticated | Self::Expired => "UNAUTHENTICATED",
            Self::NotAuthorizedAttachment => "FORBIDDEN",
            Self::Runtime(_) => "INTERNAL",
            Self::Journal(_) => "UNAVAILABLE",
        }
    }

    /// Returns whether a client may retry the same request.
    ///
    /// Only failures that prove the operation had no effect are retryable. An
    /// unknown runtime outcome is not: the caller must reconcile first.
    pub fn retryable(&self) -> bool {
        matches!(self, Self::OperationInFlight | Self::NotAccepting)
    }
}

/// One session's protocol state, behind its own lock.
#[derive(Debug)]
pub struct SessionState {
    delivery: SessionDelivery,
    attachments: attachments::AttachmentSet,
    admission: AdmissionPipeline,
    executions: BTreeMap<String, (raep_ports::ExecutionId, String)>,
    execution_limit: usize,
}

impl SessionState {
    /// Creates a session continuing after a durable high-water mark.
    ///
    /// # Errors
    ///
    /// Returns a delivery error when a configured bound is invalid.
    pub fn new(config: &ServerConfig, high_water: u64) -> Result<Self, raep_core::DeliveryError> {
        Ok(Self {
            delivery: SessionDelivery::new(
                config.replay_capacity,
                config.max_replay_consumers,
                high_water,
            )?,
            attachments: attachments::AttachmentSet::new(config.max_attachments_per_session),
            admission: AdmissionPipeline::new(config.idempotency_capacity)?,
            executions: BTreeMap::new(),
            execution_limit: config.max_execution_mappings_per_session,
        })
    }

    /// Returns the delivery state.
    pub fn delivery(&self) -> &SessionDelivery {
        &self.delivery
    }

    /// Returns mutable delivery state.
    pub fn delivery_mut(&mut self) -> &mut SessionDelivery {
        &mut self.delivery
    }

    /// Returns the attachment authority.
    pub fn attachments(&self) -> &attachments::AttachmentSet {
        &self.attachments
    }

    /// Returns mutable attachment authority.
    pub fn attachments_mut(&mut self) -> &mut attachments::AttachmentSet {
        &mut self.attachments
    }

    /// Returns the admission pipeline.
    pub fn admission(&self) -> &AdmissionPipeline {
        &self.admission
    }

    /// Returns mutable admission state.
    pub fn admission_mut(&mut self) -> &mut AdmissionPipeline {
        &mut self.admission
    }

    /// Binds a client turn identity to the distinct runtime execution identity.
    pub fn bind_execution(
        &mut self,
        turn_id: &str,
        execution: raep_ports::ExecutionId,
        principal: &str,
    ) -> Result<(), ServerError> {
        if let Some((existing, owner)) = self.executions.get(turn_id) {
            return if existing == &execution && owner == principal {
                Ok(())
            } else {
                Err(ServerError::IdempotencyConflict)
            };
        }
        if self.executions.len() >= self.execution_limit {
            return Err(ServerError::SessionLimit {
                max: self.execution_limit,
            });
        }
        self.executions
            .insert(turn_id.to_owned(), (execution, principal.to_owned()));
        Ok(())
    }

    /// Resolves a turn only for the principal that submitted it.
    pub fn execution_for(
        &self,
        turn_id: &str,
        principal: &str,
    ) -> Result<raep_ports::ExecutionId, ServerError> {
        self.executions
            .get(turn_id)
            .filter(|(_, owner)| owner == principal)
            .map(|(execution, _)| execution.clone())
            .ok_or(ServerError::TurnNotFound)
    }

    /// Returns whether this principal has already used one turn identity.
    pub fn has_execution_turn(&self, turn_id: &str, principal: &str) -> bool {
        self.executions
            .get(turn_id)
            .is_some_and(|(_, owner)| owner == principal)
    }

    /// Returns the single active execution owned by a principal in this
    /// session, if one exists.
    pub fn active_execution_for(
        &self,
        principal: &str,
    ) -> Result<Option<(String, raep_ports::ExecutionId)>, ServerError> {
        let mut active = self
            .executions
            .iter()
            .filter(|(_, (_, owner))| owner == principal)
            .map(|(turn, (execution, _))| (turn.clone(), execution.clone()));
        let first = active.next();
        if active.next().is_some() {
            return Err(ServerError::InvalidState(
                "more than one active execution is registered for the principal".to_owned(),
            ));
        }
        Ok(first)
    }

    /// Forgets a turn mapping after its execution observation stream ends.
    pub fn finish_execution_mapping(
        &mut self,
        turn_id: &str,
        execution: &raep_ports::ExecutionId,
    ) -> bool {
        if self
            .executions
            .get(turn_id)
            .is_some_and(|(current, _)| current == execution)
        {
            self.executions.remove(turn_id);
            true
        } else {
            false
        }
    }
}

/// A handle to one session. Cloning it shares the same session state.
#[derive(Clone, Debug)]
pub struct SessionHandle {
    inner: Arc<Mutex<SessionState>>,
    delivery_notify: Arc<tokio::sync::Notify>,
    max_frame_bytes: usize,
    journal: Option<Arc<dyn raep_ports::DurableSessionJournal>>,
    publish_lock: Arc<tokio::sync::Mutex<()>>,
    admission_order: Arc<tokio::sync::Mutex<()>>,
    recovery_lock: Arc<tokio::sync::Mutex<()>>,
    journal_failed: Arc<AtomicBool>,
    journal_loaded: Arc<AtomicBool>,
    resource_generation: u64,
    generation_token: Arc<AtomicU64>,
    storage_owner: Arc<str>,
    lease_ttl_millis: i64,
    idempotency_retention_millis: i64,
}

#[derive(Default)]
struct RecoveredSessionWork {
    pending_submissions: Vec<raep_ports::PendingSubmission>,
    pending_executions: Vec<raep_ports::PendingExecution>,
}

/// Correlation identity attached to one published event.
pub(crate) struct PublicationCorrelation {
    pub turn_id: Option<raep_types::TurnId>,
    pub reference: Option<raep_types::FrameId>,
}

/// Object-safe server boundary for HTTP and WebSocket carriers. It erases
/// deployment types only after retaining their stable capability handles.
pub trait CarrierProtocolServer: Send + Sync {
    /// Returns a bounded session handle.
    fn session(&self, id: &str) -> Result<SessionHandle, ServerError>;
    /// Verifies runtime ownership before returning or allocating a protocol
    /// handle for a client addressed resource.
    fn open_session<'a>(&'a self, id: &'a str)
        -> BoxFuture<'a, Result<SessionHandle, ServerError>>;
    /// Creates an unregistered session handle used only while dispatching a
    /// request that asks the runtime to create its own session.
    fn new_session_context(&self) -> Result<SessionHandle, ServerError>;
    /// Removes an uncommitted runtime session from the protocol directory.
    fn remove_session(&self, id: &str) -> bool;
    /// Retires a session after stopping stale publication and removing durable
    /// journal state when a journal is installed.
    fn retire_session<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<bool, ServerError>>;
    /// Returns the handshake payload.
    fn hello(&self, timestamp: i64) -> Result<Envelope<Value>, ServerError>;
    /// Returns server discovery metadata.
    fn info(&self) -> Value;
    /// Returns the inbound frame bound.
    fn max_frame_bytes(&self) -> usize;
    /// Returns the number of currently registered protocol sessions.
    fn session_count(&self) -> usize;
    /// Returns the registered operation catalogue.
    fn operations(&self) -> raep_types::OperationCatalog;
    /// Returns negotiated history page bounds.
    fn history_limits(&self) -> (u64, u64);
    /// Dispatches through the canonical runtime aware path.
    fn dispatch<'a>(
        &'a self,
        session: &'a mut SessionHandle,
        request: dispatch::Request<'a>,
        admission_barrier: Option<dispatch::AdmissionBarrier>,
    ) -> BoxFuture<'a, Result<dispatch::Outcome, ServerError>>;
    /// Reads bounded history when the deployment exposes it.
    fn history_page<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
        request: &'a raep_types::HistoryPageRequest,
    ) -> BoxFuture<'a, Result<Option<raep_types::HistoryPageOutcome>, raep_ports::RuntimeError>>;
    /// Reads a bounded semantic presentation when exposed.
    fn presentation_view<'a>(
        &'a self,
        resource: &'a str,
        known_revision: Option<u64>,
    ) -> BoxFuture<'a, Result<Option<raep_types::ViewOutcome>, raep_ports::RuntimeError>>;
    /// Reads effective configuration when exposed.
    fn effective_configuration<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
    ) -> BoxFuture<'a, Result<Option<raep_ports::ConfigurationSnapshot>, raep_ports::RuntimeError>>;
    /// Applies a revision checked configuration change when exposed.
    fn apply_configuration<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
        change: raep_ports::ConfigurationChange,
    ) -> BoxFuture<'a, Result<Option<raep_ports::ConfigurationOutcome>, raep_ports::RuntimeError>>;
}

fn runtime_failure(error: impl std::fmt::Display) -> raep_ports::RuntimeError {
    raep_ports::RuntimeError::Failed {
        message: error.to_string(),
        retryable: false,
    }
}

fn session_cleanup_identity(
    session: &raep_domain::EntityId,
    request_id: &str,
) -> Result<(raep_core::OperationKey, raep_core::Fingerprint), ServerError> {
    let key = raep_core::OperationKey::new("raep:internal-cleanup", session.as_str(), request_id)
        .map_err(|error| ServerError::InvalidState(error.to_string()))?;
    let fingerprint = raep_core::Fingerprint::new("session-cleanup-v1")
        .map_err(|error| ServerError::InvalidState(error.to_string()))?;
    Ok((key, fingerprint))
}

async fn publish_observation_failure(
    session: &SessionHandle,
    session_id: &str,
    execution_id: &str,
    turn_id: &str,
    reason: &str,
) -> bool {
    let turn_id = match raep_types::TurnId::new(turn_id.to_owned()) {
        Ok(turn_id) => turn_id,
        Err(_) => return false,
    };
    session
        .publish_event(
            session_id,
            StandardFrameType::Error,
            json!({
                "code": "OBSERVATION_UNAVAILABLE",
                "message": reason,
                "retryable": true,
                "details": {
                    "execution_id": execution_id,
                    "turn_id": turn_id.as_str(),
                    "reconciliation": "pending"
                }
            }),
            Some(turn_id),
            None,
            current_timestamp_millis(),
        )
        .await
        .is_ok()
}

async fn supervise_execution<O>(
    observation_port: Arc<O>,
    session: SessionHandle,
    session_id: String,
    execution: raep_ports::ExecutionId,
    turn_id: String,
) -> observations::ObservationTaskOutcome
where
    O: raep_ports::ExecutionObservationPort + Send + Sync + 'static,
{
    const MAX_ATTEMPTS: usize = 8;
    let mut backoff = std::time::Duration::from_millis(250);
    let mut failure_reported = false;
    for _ in 0..MAX_ATTEMPTS {
        let attempt = AssertUnwindSafe(follow_execution(
            Arc::clone(&observation_port),
            session.clone(),
            session_id.clone(),
            execution.clone(),
            turn_id.clone(),
        ))
        .catch_unwind()
        .await;
        let panicked = attempt.is_err();
        match attempt {
            Ok(observations::ObservationTaskOutcome::Settled) => {
                return observations::ObservationTaskOutcome::Settled;
            }
            Ok(observations::ObservationTaskOutcome::DeliveryFailed) => {
                return observations::ObservationTaskOutcome::DeliveryFailed;
            }
            Ok(observations::ObservationTaskOutcome::Indeterminate) | Err(_) => {
                if !failure_reported {
                    let message = if panicked {
                        "the execution observation task panicked"
                    } else {
                        "the runtime observation stream failed before a terminal result"
                    };
                    if !publish_observation_failure(
                        &session,
                        &session_id,
                        execution.as_str(),
                        &turn_id,
                        message,
                    )
                    .await
                    {
                        return observations::ObservationTaskOutcome::DeliveryFailed;
                    }
                    failure_reported = true;
                }
                tokio::time::sleep(backoff).await;
                backoff = backoff
                    .saturating_mul(2)
                    .min(std::time::Duration::from_secs(30));
            }
        }
    }
    observations::ObservationTaskOutcome::Indeterminate
}

async fn follow_execution<O>(
    observation_port: Arc<O>,
    session: SessionHandle,
    session_id: String,
    execution: raep_ports::ExecutionId,
    turn_id: String,
) -> observations::ObservationTaskOutcome
where
    O: raep_ports::ExecutionObservationPort + Send + Sync + 'static,
{
    let mut lifecycle = raep_types::ExecutionLifecycle::Admitted;
    let mut cursor = 0u64;
    loop {
        let observation = match observation_port.next(&execution, cursor).await {
            Ok(Some((next_cursor, observation))) if cursor.checked_add(1) == Some(next_cursor) => {
                cursor = next_cursor;
                observation
            }
            Ok(Some(_)) => return observations::ObservationTaskOutcome::Indeterminate,
            Ok(None) => {
                return observations::ObservationTaskOutcome::Indeterminate;
            }
            Err(_) => {
                return observations::ObservationTaskOutcome::Indeterminate;
            }
        };
        if let raep_ports::ExecutionObservation::Lifecycle(next) = &observation {
            if next == &lifecycle {
                continue;
            }
            if !lifecycle.can_transition_to(next) {
                return observations::ObservationTaskOutcome::Indeterminate;
            }
            lifecycle = next.clone();
        }
        let terminal = observation.is_terminal();
        let payload = raep_types::ExecutionObservationPayload {
            execution_id: execution.as_str().to_owned(),
            turn_id: Some(turn_id.clone()),
            observation,
        };
        if session
            .publish_observation(&session_id, payload, current_timestamp_millis())
            .await
            .is_err()
        {
            return observations::ObservationTaskOutcome::DeliveryFailed;
        }
        if terminal {
            return observations::ObservationTaskOutcome::Settled;
        }
    }
}

fn current_timestamp_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

impl SessionHandle {
    /// Returns the generation assigned to the current session resource.
    pub fn resource_generation(&self) -> u64 {
        self.resource_generation
    }

    fn resource_is_current(&self) -> bool {
        self.generation_token.load(Ordering::Acquire) == self.resource_generation
    }

    pub(crate) async fn storage_fence(&self, resource: &str) -> Result<u64, ServerError> {
        let Some(journal) = self.journal.as_ref() else {
            return Ok(0);
        };
        journal
            .acquire(resource, &self.storage_owner, self.lease_ttl_millis)
            .await
            .map(|lease| lease.fencing_token)
            .map_err(|error| ServerError::Journal(error.to_string()))
    }

    /// Locks this session only, never another.
    ///
    /// Poisoning is recovered instead of panicking: a panic in one handler must
    /// not take down every session.
    pub fn lock(&self) -> MutexGuard<'_, SessionState> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits for a sequenced event after a cursor, rechecking replay after
    /// registering the notification to avoid a replay-to-live race.
    pub fn events_after(
        &self,
        last_seen: u64,
        max_items: usize,
        max_bytes: usize,
    ) -> Result<Vec<Envelope<Value>>, raep_core::DeliveryError> {
        self.lock()
            .delivery()
            .replay_batch_after(last_seen, max_items, max_bytes)
            .map(|batch| {
                batch
                    .into_items()
                    .into_iter()
                    .map(|(_, event)| event)
                    .collect()
            })
    }

    /// Waits for a bounded batch of sequenced events after a cursor, rechecking
    /// replay after registering the notification to avoid a replay-to-live
    /// race. A non-empty result always starts at `last_seen + 1`.
    pub async fn wait_for_events_after(
        &self,
        last_seen: u64,
        max_items: usize,
        max_bytes: usize,
    ) -> Result<Vec<Envelope<Value>>, raep_core::DeliveryError> {
        loop {
            let notified = self.delivery_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let events = self.events_after(last_seen, max_items, max_bytes)?;
            if !events.is_empty() {
                return Ok(events);
            }
            notified.await;
        }
    }

    /// Wakes subscribers after an authoritative delivery append.
    pub fn notify_delivery(&self) {
        self.delivery_notify.notify_waiters();
    }

    /// Appends a typed runtime observation to the authoritative session log.
    ///
    /// The observation is serialized and checked against the configured
    /// outbound frame bound before a sequence is allocated. Once appended,
    /// all carriers observe the same journaled, sequenced event.
    pub async fn publish_observation(
        &self,
        session_id: &str,
        payload: raep_types::ExecutionObservationPayload,
        timestamp: i64,
    ) -> Result<Envelope<Value>, ServerError> {
        let mut writer = BoundedJson::new(self.max_frame_bytes);
        serde_json::to_writer(&mut writer, &payload).map_err(|_| {
            ServerError::InvalidFrame("execution observation is too large".to_owned())
        })?;
        let payload: Value = serde_json::from_slice(&writer.bytes)
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
        let turn_id = payload
            .get("turn_id")
            .and_then(Value::as_str)
            .map(raep_types::TurnId::new)
            .transpose()
            .map_err(|_| ServerError::InvalidFrame("invalid observation turn id".to_owned()))?;
        let mut preview = Envelope::new(
            FrameType::Standard(StandardFrameType::ExecutionObservation),
            payload.clone(),
            timestamp,
        );
        preview.session_id = session_id.to_owned();
        preview.turn_id = turn_id.clone();
        preview.seq = Some(u64::MAX);
        let size = serde_json::to_vec(&preview)
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))?
            .len();
        if size > self.max_frame_bytes {
            return Err(ServerError::InvalidFrame(format!(
                "execution observation exceeds the {} byte frame limit",
                self.max_frame_bytes
            )));
        }
        self.publish_event(
            session_id,
            StandardFrameType::ExecutionObservation,
            payload,
            turn_id,
            None,
            timestamp,
        )
        .await
    }

    /// Publishes one correlated event through the durable journal, then makes
    /// it visible to in-process replay and live subscribers.
    pub async fn publish_event(
        &self,
        session_id: &str,
        kind: StandardFrameType,
        payload: Value,
        turn_id: Option<raep_types::TurnId>,
        reference: Option<raep_types::FrameId>,
        timestamp: i64,
    ) -> Result<Envelope<Value>, ServerError> {
        self.publish_event_with_principal(
            session_id,
            kind,
            payload,
            PublicationCorrelation { turn_id, reference },
            timestamp,
            None,
        )
        .await
    }

    /// Atomically records an accepted input event and its idempotent outcome
    /// before exposing the event to in-process observers.
    pub(crate) async fn publish_accepted_submission(
        &self,
        session_id: &str,
        turn_id: &str,
        execution: &raep_ports::ExecutionId,
        input: &raep_types::UserInput,
        receipt: &crate::admission::OperationReceipt,
        timestamp: i64,
    ) -> Result<(Envelope<Value>, raep_types::OperationResult), ServerError> {
        if !self.resource_is_current() {
            return Err(ServerError::InvalidState(
                "the session resource generation was replaced".to_owned(),
            ));
        }
        if self.journal_failed.load(Ordering::Acquire) {
            return Err(ServerError::Journal(
                "the durable stream is unavailable after an ambiguous write".to_owned(),
            ));
        }
        if !self.journal_loaded.load(Ordering::Acquire) {
            return Err(ServerError::Journal(
                "the durable session has not been recovered".to_owned(),
            ));
        }
        let turn = raep_types::TurnId::new(turn_id.to_owned())
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
        let reference = raep_types::FrameId::new(receipt.key.operation().to_owned())
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
        let fingerprint =
            raep_core::Fingerprint::new(receipt.fingerprint.clone()).map_err(|_| {
                ServerError::InvalidState("the admitted fingerprint is invalid".to_owned())
            })?;
        let _writer = self.publish_lock.lock().await;
        if !self.resource_is_current() {
            return Err(ServerError::InvalidState(
                "the session resource generation was replaced".to_owned(),
            ));
        }
        let event = self.lock().delivery_mut().prepare_correlated(
            session_id,
            StandardFrameType::UserInputAccepted,
            crate::dispatch::user_input_accepted_payload(turn.as_str(), execution.as_str(), input),
            Some(turn.clone()),
            Some(reference),
            timestamp,
        )?;
        let sequence = event.seq.ok_or_else(|| {
            ServerError::InvalidState("accepted input event has no sequence".to_owned())
        })?;
        let outcome = raep_types::OperationResult::UserInputAccepted {
            turn_id: turn.as_str().to_owned(),
            execution_id: execution.as_str().to_owned(),
            sequence,
        };
        if let Some(journal) = self.journal.as_ref() {
            let envelope = serde_json::to_value(&event)
                .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
            let outcome_value = serde_json::to_value(&outcome)
                .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
            let fencing_token = self.storage_fence(session_id).await?;
            if let Err(error) = journal
                .append_and_settle_operation(
                    raep_ports::JournalEntry {
                        session: session_id.to_owned(),
                        sequence,
                        envelope,
                        operation_principal: Some(receipt.key.principal().to_owned()),
                    },
                    &receipt.key,
                    &fingerprint,
                    &outcome_value,
                    timestamp,
                    fencing_token,
                )
                .await
            {
                self.journal_failed.store(true, Ordering::Release);
                return Err(ServerError::Journal(error.to_string()));
            }
        }
        if !self.resource_is_current() {
            return Err(ServerError::InvalidState(
                "the session resource generation was replaced".to_owned(),
            ));
        }
        let published = self.lock().delivery_mut().publish(event)?;
        self.notify_delivery();
        Ok((published, outcome))
    }

    /// Settles the in-memory copy after the durable accepted event/outcome
    /// transaction has committed.
    pub(crate) fn settle_accepted_submission(
        &self,
        reservation: &raep_core::Reservation,
        outcome: raep_types::OperationResult,
        recorded_at_millis: i64,
    ) -> Result<crate::dispatch::Outcome, ServerError> {
        let value = serde_json::to_value(&outcome)
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
        self.lock()
            .admission_mut()
            .settle(reservation, value, true, recorded_at_millis)?;
        Ok(crate::dispatch::Outcome::Executed { outcome })
    }

    /// Atomically commits a correlated milestone and its idempotent outcome
    /// before making either visible in local session state.
    pub(crate) async fn publish_operation_event(
        &self,
        session_id: &str,
        kind: StandardFrameType,
        payload: Value,
        turn_id: Option<raep_types::TurnId>,
        job_id: Option<raep_types::JobId>,
        receipt: &crate::admission::OperationReceipt,
        reservation: &raep_core::Reservation,
        outcome: raep_types::OperationResult,
        timestamp: i64,
    ) -> Result<crate::dispatch::Outcome, ServerError> {
        if !self.resource_is_current() {
            return Err(ServerError::InvalidState(
                "the session resource generation was replaced".to_owned(),
            ));
        }
        if self.journal_failed.load(Ordering::Acquire)
            || !self.journal_loaded.load(Ordering::Acquire)
        {
            return Err(ServerError::Journal(
                "the durable stream is unavailable or has not been recovered".to_owned(),
            ));
        }
        let reference = raep_types::FrameId::new(receipt.key.operation().to_owned())
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
        let fingerprint =
            raep_core::Fingerprint::new(receipt.fingerprint.clone()).map_err(|_| {
                ServerError::InvalidState("the admitted fingerprint is invalid".to_owned())
            })?;
        let outcome_value = serde_json::to_value(&outcome)
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
        let _writer = self.publish_lock.lock().await;
        if !self.resource_is_current() {
            return Err(ServerError::InvalidState(
                "the session resource generation was replaced".to_owned(),
            ));
        }
        let event_only = matches!(
            kind,
            StandardFrameType::JobFinished | StandardFrameType::SessionClosed
        );
        let event_kind = kind.clone();
        let mut event = self.lock().delivery_mut().prepare_correlated(
            session_id,
            kind,
            payload,
            turn_id,
            Some(reference),
            timestamp,
        )?;
        event.job_id = job_id;
        if let Some(journal) = self.journal.as_ref() {
            let sequence = event.seq.ok_or_else(|| {
                ServerError::InvalidState("operation event has no sequence".to_owned())
            })?;
            let envelope = serde_json::to_value(&event)
                .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
            let fencing_token = self.storage_fence(session_id).await?;
            if let Err(error) = journal
                .append_and_settle_operation(
                    raep_ports::JournalEntry {
                        session: session_id.to_owned(),
                        sequence,
                        envelope,
                        operation_principal: Some(receipt.key.principal().to_owned()),
                    },
                    &receipt.key,
                    &fingerprint,
                    &outcome_value,
                    timestamp,
                    fencing_token,
                )
                .await
            {
                self.journal_failed.store(true, Ordering::Release);
                self.lock().admission_mut().abandon(reservation.clone());
                return Err(ServerError::Journal(error.to_string()));
            }
        }
        if !self.resource_is_current() {
            return Err(ServerError::InvalidState(
                "the session resource generation was replaced".to_owned(),
            ));
        }
        self.lock()
            .admission_mut()
            .settle(reservation, outcome_value, true, timestamp)?;
        self.lock().delivery_mut().publish(event)?;
        self.notify_delivery();
        if event_only {
            Ok(crate::dispatch::Outcome::EventPublished { kind: event_kind })
        } else {
            Ok(crate::dispatch::Outcome::Executed { outcome })
        }
    }

    pub(crate) async fn publish_event_with_principal(
        &self,
        session_id: &str,
        kind: StandardFrameType,
        payload: Value,
        correlation: PublicationCorrelation,
        timestamp: i64,
        operation_principal: Option<&str>,
    ) -> Result<Envelope<Value>, ServerError> {
        if !self.resource_is_current() {
            return Err(ServerError::InvalidState(
                "the session resource generation was replaced".to_owned(),
            ));
        }
        if self.journal_failed.load(Ordering::Acquire) {
            return Err(ServerError::Journal(
                "the durable stream is unavailable after an ambiguous write".to_owned(),
            ));
        }
        if !self.journal_loaded.load(Ordering::Acquire) {
            return Err(ServerError::Journal(
                "the durable session has not been recovered".to_owned(),
            ));
        }
        let _writer = self.publish_lock.lock().await;
        if !self.resource_is_current() {
            return Err(ServerError::InvalidState(
                "the session resource generation was replaced".to_owned(),
            ));
        }
        let event = self.lock().delivery_mut().prepare_correlated(
            session_id,
            kind,
            payload,
            correlation.turn_id,
            correlation.reference,
            timestamp,
        )?;
        if let Some(journal) = self.journal.as_ref() {
            let sequence = event.seq.ok_or_else(|| {
                ServerError::InvalidState("prepared journal event has no sequence".to_owned())
            })?;
            let envelope = serde_json::to_value(&event)
                .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
            let fencing_token = self.storage_fence(session_id).await?;
            if let Err(error) = journal
                .append(
                    raep_ports::JournalEntry {
                        session: session_id.to_owned(),
                        sequence,
                        envelope,
                        operation_principal: operation_principal.map(str::to_owned),
                    },
                    fencing_token,
                )
                .await
            {
                self.journal_failed.store(true, Ordering::Release);
                return Err(ServerError::Journal(error.to_string()));
            }
        }
        if !self.resource_is_current() {
            return Err(ServerError::InvalidState(
                "the session resource generation was replaced".to_owned(),
            ));
        }
        let published = self.lock().delivery_mut().publish(event)?;
        self.notify_delivery();
        Ok(published)
    }
}

struct BoundedJson {
    bytes: Vec<u8>,
    limit: usize,
}

impl BoundedJson {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
        }
    }
}

impl Write for BoundedJson {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let next = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("serialized observation size overflow"))?;
        if next > self.limit {
            return Err(io::Error::other("serialized observation exceeds limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The session directory and the deployment's runtime capabilities.
pub struct ProtocolServer<
    S: raep_ports::SessionAccess = runtime::Absent,
    E: raep_ports::ExecutionControl = runtime::Absent,
    O: raep_ports::ExecutionObservationPort = runtime::Absent,
    H: raep_ports::HistoryAccess = runtime::Absent,
    C: raep_ports::Configuration = runtime::Absent,
    J: raep_ports::JobControl = runtime::Absent,
    P: raep_ports::PresentationAccess = runtime::Absent,
> {
    config: ServerConfig,
    accepting: bool,
    sessions: Mutex<BTreeMap<String, SessionHandle>>,
    session_open_locks: Mutex<BTreeMap<String, Weak<tokio::sync::Mutex<()>>>>,
    session_generations: Mutex<BTreeMap<String, Weak<AtomicU64>>>,
    operations: raep_types::OperationCatalog,
    runtime: Arc<runtime::RuntimeCapabilities<S, E, O, H, C, J, P>>,
    operation_access: Option<Arc<dyn raep_ports::RuntimeOperationAccess>>,
    observation_tasks: Arc<observations::ExecutionObservationTasks>,
    journal: Option<Arc<dyn raep_ports::DurableSessionJournal>>,
    storage_owner: Arc<str>,
}

/// Type-erased protocol server used by carrier composition roots. Runtime
/// capabilities remain concrete behind shared handles, while carriers keep a
/// single stable server type.
pub type ErasedProtocolServer = ProtocolServer<
    runtime::Absent,
    runtime::Absent,
    runtime::Absent,
    runtime::Absent,
    runtime::Absent,
    runtime::Absent,
    runtime::Absent,
>;

/// Carrier-safe server composition with shared runtime capability handles.
pub type SharedProtocolServer<S, E, O, H, C, J, P = runtime::Absent> =
    ProtocolServer<S, E, O, H, C, J, P>;

impl std::fmt::Debug for ProtocolServer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProtocolServer")
            .field("accepting", &self.accepting)
            .field("sessions", &self.session_count())
            .finish_non_exhaustive()
    }
}

impl ProtocolServer {
    /// Creates a server with no runtime capabilities.
    ///
    /// # Errors
    ///
    /// Returns [`raep_core::DeliveryError`] when a configured bound is zero.
    pub fn without_runtime(config: ServerConfig) -> Result<Self, raep_core::DeliveryError> {
        Self::new(config)
    }
}

impl<S, E, O, H, C, J, P> ProtocolServer<S, E, O, H, C, J, P>
where
    S: raep_ports::SessionAccess,
    E: raep_ports::ExecutionControl,
    O: raep_ports::ExecutionObservationPort,
    H: raep_ports::HistoryAccess,
    C: raep_ports::Configuration,
    J: raep_ports::JobControl,
    P: raep_ports::PresentationAccess,
{
    /// Creates a protocol server with explicit host configuration.
    ///
    /// # Errors
    ///
    /// Returns [`raep_core::DeliveryError`] when a configured bound is zero.
    pub fn new(config: ServerConfig) -> Result<Self, raep_core::DeliveryError> {
        let mut config = config;
        // These profile claims are derived from the installed executable
        // ports below. A caller cannot make an absent implementation look
        // available by copying a capability string into static config.
        config.capabilities.retain(|name| {
            !matches!(
                name.as_str(),
                "history.item_pagination"
                    | "presentation"
                    | "usage"
                    | "steering"
                    | "jobs"
                    | "reconfigure"
                    | "operations"
            )
        });
        if config.replay_capacity == 0
            || config.idempotency_capacity == 0
            || config.idempotency_retention_millis <= 0
            || config.ownership_lease_ttl_millis <= 0
            || config.max_sessions == 0
            || config.max_observation_tasks == 0
            || config.limits.max_frame_bytes == Some(0)
        {
            return Err(raep_core::DeliveryError::InvalidCapacity);
        }
        let max_observation_tasks = config.max_observation_tasks;
        static NEXT_OWNER: AtomicU64 = AtomicU64::new(1);
        let storage_owner: Arc<str> = format!(
            "raep:{}:{}",
            std::process::id(),
            NEXT_OWNER.fetch_add(1, Ordering::Relaxed)
        )
        .into();
        Ok(Self {
            config,
            accepting: true,
            sessions: Mutex::new(BTreeMap::new()),
            session_open_locks: Mutex::new(BTreeMap::new()),
            session_generations: Mutex::new(BTreeMap::new()),
            operations: raep_types::OperationCatalog::new(256),
            runtime: Arc::new(runtime::RuntimeCapabilities::default()),
            operation_access: None,
            observation_tasks: Arc::new(observations::ExecutionObservationTasks::new(
                max_observation_tasks,
            )),
            journal: None,
            storage_owner,
        })
    }

    /// Creates a server whose runtime exposes the given capabilities.
    ///
    /// The server never requires a runtime to exist: an empty set serves
    /// discovery, attach and delivery only.
    ///
    /// # Errors
    ///
    /// Returns [`raep_core::DeliveryError`] when a configured bound is zero.
    pub fn with_runtime(
        config: ServerConfig,
        runtime: runtime::RuntimeCapabilities<S, E, O, H, C, J, P>,
    ) -> Result<Self, raep_core::DeliveryError> {
        let mut server = Self::new(config)?;
        for (present, name) in [
            (runtime.history.is_some(), "history.item_pagination"),
            (runtime.presentation.is_some(), "presentation"),
            (runtime.observation.is_some(), "usage"),
            (runtime.supports_steering(), "steering"),
            (runtime.supports_jobs(), "jobs"),
        ] {
            if present
                && !server
                    .config
                    .capabilities
                    .iter()
                    .any(|current| current == name)
            {
                server.config.capabilities.push(name.to_owned());
            }
        }
        server.runtime = Arc::new(runtime);
        Ok(server)
    }

    /// Installs the host's invocation port for registered runtime operations.
    ///
    /// The port owns operation-specific effects and must honor the stable
    /// operation key across retries and process restarts.
    pub fn with_operation_access(
        mut self,
        access: Arc<dyn raep_ports::RuntimeOperationAccess>,
    ) -> Self {
        self.operation_access = Some(access);
        self
    }

    /// Installs a durable session journal and ownership adapter on this
    /// server before it begins serving requests.
    pub fn with_durable_journal(
        mut self,
        journal: Arc<dyn raep_ports::DurableSessionJournal>,
    ) -> Self {
        self.journal = Some(journal);
        self
    }

    /// Returns the configured capability names.
    pub fn capabilities(&self) -> &[String] {
        &self.config.capabilities
    }

    /// Returns the runtime capability composition.
    pub fn runtime(&self) -> &runtime::RuntimeCapabilities<S, E, O, H, C, J, P> {
        self.runtime.as_ref()
    }

    /// Returns the registered operation catalogue.
    pub fn operations(&self) -> &raep_types::OperationCatalog {
        &self.operations
    }

    /// Registers one immediate discoverable operation.
    ///
    /// Registration is the only way an extension becomes invocable: a
    /// descriptor is metadata, and the catalogue is the binding between it and
    /// a handler the deployment actually has. This server rejects asynchronous
    /// and streamed descriptors until it can publish their progress and
    /// terminal outcomes through the execution observation path.
    ///
    /// # Errors
    ///
    /// Returns [`raep_types::CatalogError`] for a full catalogue, a duplicate
    /// identity or an invalid descriptor.
    pub fn register_operation(
        &mut self,
        descriptor: raep_types::OperationDescriptor,
    ) -> Result<(), ServerError> {
        if self.operation_access.is_none() {
            return Err(ServerError::OperationHandlerMissing);
        }
        if descriptor.mode != raep_types::InvocationMode::Immediate {
            return Err(ServerError::CapabilityRequired(
                "this server currently supports immediate runtime operations only".to_owned(),
            ));
        }
        self.operations
            .register(descriptor, raep_types::MAX_SCHEMA_BYTES)
            .map_err(|error| {
                ServerError::InvalidFrame(format!("invalid operation descriptor: {error:?}"))
            })?;
        if !self
            .config
            .capabilities
            .iter()
            .any(|name| name == "operations")
        {
            self.config.capabilities.push("operations".to_owned());
        }
        Ok(())
    }

    /// Returns the configured maximum inbound frame size.
    pub fn max_frame_bytes(&self) -> usize {
        self.config
            .limits
            .max_frame_bytes
            .and_then(|value| usize::try_from(value).ok())
            .unwrap_or(1024 * 1024)
    }

    /// Produces the connection-level `HELLO` frame.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::NotAccepting`] once the server drains.
    pub fn hello(&self, timestamp: i64) -> Result<Envelope<Value>, ServerError> {
        let payload = serde_json::to_value(Hello {
            server_version: self.config.server_version.clone(),
            wire_versions: vec![WIRE_VERSION.to_owned()],
            capabilities: self.config.capabilities.clone(),
            limits: self.config.limits.clone(),
            heartbeat_s: Some(20),
            draining: Some(!self.accepting),
            deprecations: Vec::new(),
        })
        .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
        Ok(Envelope::new(
            FrameType::Standard(StandardFrameType::Hello),
            payload,
            timestamp,
        ))
    }

    /// Returns the server discovery payload.
    pub fn info(&self) -> Value {
        json!({
            "server_version": self.config.server_version,
            "wire_versions": [WIRE_VERSION],
            "capabilities": self.config.capabilities,
            "limits": self.config.limits,
            "draining": !self.accepting,
        })
    }

    /// Returns the session, creating it at high-water mark `0` when absent.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::SessionLimit`] at the configured bound and
    /// [`ServerError::Delivery`] when a bound is invalid.
    pub fn session(&self, session_id: &str) -> Result<SessionHandle, ServerError> {
        self.session_resuming(session_id, 0)
    }

    /// Returns the session, creating it after a recovered high-water mark.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::SessionLimit`] at the configured bound and
    /// [`ServerError::Delivery`] when a bound is invalid.
    pub fn session_resuming(
        &self,
        session_id: &str,
        high_water: u64,
    ) -> Result<SessionHandle, ServerError> {
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(handle) = sessions.get(session_id) {
            return Ok(handle.clone());
        }
        if sessions.len() >= self.config.max_sessions {
            return Err(ServerError::SessionLimit {
                max: self.config.max_sessions,
            });
        }
        let generation_token = self.session_generation_token(session_id);
        let resource_generation = generation_token.load(Ordering::Acquire);
        let state = SessionState::new(&self.config, high_water)?;
        let handle = SessionHandle {
            inner: Arc::new(Mutex::new(state)),
            delivery_notify: Arc::new(tokio::sync::Notify::new()),
            max_frame_bytes: self.max_frame_bytes(),
            journal: self.journal.clone(),
            publish_lock: Arc::new(tokio::sync::Mutex::new(())),
            admission_order: Arc::new(tokio::sync::Mutex::new(())),
            recovery_lock: Arc::new(tokio::sync::Mutex::new(())),
            journal_failed: Arc::new(AtomicBool::new(false)),
            journal_loaded: Arc::new(AtomicBool::new(self.journal.is_none())),
            resource_generation,
            generation_token,
            storage_owner: Arc::clone(&self.storage_owner),
            lease_ttl_millis: self.config.ownership_lease_ttl_millis,
            idempotency_retention_millis: self.config.idempotency_retention_millis,
        };
        sessions.insert(session_id.to_owned(), handle.clone());
        Ok(handle)
    }

    fn session_generation_token(&self, session_id: &str) -> Arc<AtomicU64> {
        let mut generations = self
            .session_generations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        generations.retain(|_, generation| generation.strong_count() > 0);
        if let Some(generation) = generations.get(session_id).and_then(Weak::upgrade) {
            return generation;
        }
        let generation = Arc::new(AtomicU64::new(1));
        generations.insert(session_id.to_owned(), Arc::downgrade(&generation));
        generation
    }

    fn session_open_lock(&self, session_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self
            .session_open_locks
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(session_id).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        locks.insert(session_id.to_owned(), Arc::downgrade(&lock));
        lock
    }

    async fn recover_session_journal(
        &self,
        session_id: &str,
        session: &SessionHandle,
    ) -> Result<RecoveredSessionWork, ServerError> {
        let Some(journal) = self.journal.as_ref() else {
            return Ok(RecoveredSessionWork::default());
        };
        if session.journal_loaded.load(Ordering::Acquire) {
            let fence = session.storage_fence(session_id).await?;
            let work = journal
                .pending_work(session_id, self.config.idempotency_capacity, fence)
                .await
                .map_err(|error| ServerError::Journal(error.to_string()))?;
            return Ok(RecoveredSessionWork {
                pending_submissions: work.submissions,
                pending_executions: work.executions,
            });
        }
        let _recovery = session.recovery_lock.lock().await;
        if session.journal_loaded.load(Ordering::Acquire) {
            let fence = session.storage_fence(session_id).await?;
            let work = journal
                .pending_work(session_id, self.config.idempotency_capacity, fence)
                .await
                .map_err(|error| ServerError::Journal(error.to_string()))?;
            return Ok(RecoveredSessionWork {
                pending_submissions: work.submissions,
                pending_executions: work.executions,
            });
        }
        let fence = session.storage_fence(session_id).await?;
        let recovery = journal
            .recover(
                session_id,
                self.config.replay_capacity,
                4 * 1024 * 1024,
                self.config.idempotency_capacity,
                fence,
            )
            .await
            .map_err(|error| ServerError::Journal(error.to_string()))?;
        let pending_submissions = recovery.pending_submissions.clone();
        let pending_executions = recovery.pending_executions.clone();
        let mut state = session.lock();
        if state.delivery().high_water() != 0
            && state.delivery().high_water() != recovery.high_water
        {
            return Err(ServerError::Journal(
                "in-memory and durable session cursors disagree".to_owned(),
            ));
        }
        let memory_oldest = state.delivery().oldest_retained();
        if let Some(first) = memory_oldest {
            let memory = state.delivery().replay_after(first.saturating_sub(1))?;
            if memory.len() != recovery.entries.len()
                || memory.iter().zip(&recovery.entries).any(|(event, entry)| {
                    event.seq != Some(entry.sequence)
                        || serde_json::to_value(event).ok().as_ref() != Some(&entry.envelope)
                })
            {
                return Err(ServerError::Journal(
                    "in-memory replay differs from the durable journal".to_owned(),
                ));
            }
        } else {
            *state.delivery_mut() = SessionDelivery::new(
                self.config.replay_capacity,
                self.config.max_replay_consumers,
                recovery.high_water,
            )?;
            for entry in recovery.entries {
                if entry.session != session_id {
                    return Err(ServerError::Journal(
                        "journal returned an entry for a different session".to_owned(),
                    ));
                }
                let event: Envelope<Value> = serde_json::from_value(entry.envelope)
                    .map_err(|error| ServerError::Journal(error.to_string()))?;
                if event.session_id != session_id || event.seq != Some(entry.sequence) {
                    return Err(ServerError::Journal(
                        "journal entry identity does not match its envelope".to_owned(),
                    ));
                }
                state.delivery_mut().restore(event)?;
            }
        }
        if state.delivery().high_water() != recovery.high_water {
            return Err(ServerError::Journal(
                "recovered replay window has a different durable cursor".to_owned(),
            ));
        }
        session.journal_loaded.store(true, Ordering::Release);
        Ok(RecoveredSessionWork {
            pending_submissions,
            pending_executions,
        })
    }

    async fn resume_pending_submissions(
        &self,
        session_id: &str,
        session: &SessionHandle,
        pending: Vec<raep_ports::PendingSubmission>,
    ) -> Result<(), ServerError>
    where
        E: Send + Sync + 'static,
    {
        if pending.is_empty() {
            return Ok(());
        }
        let Some(journal) = self.journal.as_ref() else {
            return Err(ServerError::Journal(
                "pending submissions require the durable journal".to_owned(),
            ));
        };
        let Some(execution_control) = self.runtime.execution.clone() else {
            return Err(ServerError::NotAccepting);
        };
        let addressed = raep_domain::EntityId::new(session_id.to_owned())
            .map_err(|_| ServerError::InvalidFrame("invalid session identifier".to_owned()))?;
        let mut recovery_incomplete = false;
        for item in pending {
            let turn_id = match raep_types::TurnId::new(item.turn_id.clone()) {
                Ok(turn_id) => turn_id,
                Err(_) => {
                    recovery_incomplete = true;
                    continue;
                }
            };
            if item.input.validate().is_err() {
                recovery_incomplete = true;
                continue;
            }
            let result = raep_ports::ExecutionControl::submit_idempotent(
                execution_control.as_ref(),
                &addressed,
                item.input.clone(),
                &item.key,
                &item.fingerprint,
            )
            .await;
            match result {
                Ok(execution) => {
                    if !session.resource_is_current()
                        || session
                            .lock()
                            .bind_execution(
                                turn_id.as_str(),
                                execution.clone(),
                                item.key.principal(),
                            )
                            .is_err()
                    {
                        recovery_incomplete = true;
                        continue;
                    }
                    let receipt = crate::admission::OperationReceipt {
                        key: item.key.clone(),
                        fingerprint: item.fingerprint.as_str().to_owned(),
                        frame_type: "Standard(UserInput)".to_owned(),
                    };
                    if session
                        .publish_accepted_submission(
                            session_id,
                            turn_id.as_str(),
                            &execution,
                            &item.input,
                            &receipt,
                            current_timestamp_millis(),
                        )
                        .await
                        .is_err()
                    {
                        recovery_incomplete = true;
                    }
                }
                Err(error) => {
                    if let Some(outcome) = crate::dispatch::runtime_rejection(&error) {
                        let value = serde_json::to_value(outcome)
                            .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
                        let fence = session.storage_fence(session_id).await?;
                        if journal
                            .settle_operation(
                                &item.key,
                                &item.fingerprint,
                                &value,
                                current_timestamp_millis(),
                                fence,
                            )
                            .await
                            .is_err()
                        {
                            recovery_incomplete = true;
                        }
                    } else {
                        recovery_incomplete = true;
                    }
                }
            }
        }
        if recovery_incomplete {
            Err(ServerError::NotAccepting)
        } else {
            Ok(())
        }
    }

    async fn resume_pending_observations(
        &self,
        session_id: &str,
        session: &SessionHandle,
        pending: Vec<raep_ports::PendingExecution>,
    ) -> Result<(), ServerError>
    where
        O: Send + Sync + 'static,
    {
        let mut recovery_incomplete = false;
        for item in pending {
            let execution = match raep_ports::ExecutionId::new(item.execution_id.clone()) {
                Ok(execution) => execution,
                Err(_) => {
                    publish_observation_failure(
                        session,
                        session_id,
                        &item.execution_id,
                        &item.turn_id,
                        "the accepted execution has an invalid identity and cannot be reconciled",
                    )
                    .await;
                    recovery_incomplete = true;
                    continue;
                }
            };
            if item.principal.is_empty()
                || session
                    .lock()
                    .bind_execution(&item.turn_id, execution.clone(), &item.principal)
                    .is_err()
            {
                publish_observation_failure(
                    session,
                    session_id,
                    &item.execution_id,
                    &item.turn_id,
                    "the accepted execution identity conflicts with recovered ownership",
                )
                .await;
                recovery_incomplete = true;
                continue;
            }
            let Some(observation) = self.runtime.observation.clone() else {
                publish_observation_failure(
                    session,
                    session_id,
                    &item.execution_id,
                    &item.turn_id,
                    "the restarted server has no runtime observation capability",
                )
                .await;
                recovery_incomplete = true;
                continue;
            };
            let watcher = session.clone();
            let resource = session_id.to_owned();
            let turn_id = item.turn_id.clone();
            let mapping_session = watcher.clone();
            let mapping_execution = execution.clone();
            let mapping_turn = turn_id.clone();
            let future = async move {
                let outcome =
                    supervise_execution(observation, watcher, resource, execution, turn_id).await;
                if outcome == observations::ObservationTaskOutcome::Settled
                    && mapping_session.resource_is_current()
                {
                    mapping_session
                        .lock()
                        .finish_execution_mapping(&mapping_turn, &mapping_execution);
                }
                outcome
            };
            match observations::ExecutionObservationTasks::start(
                &self.observation_tasks,
                session_id.to_owned(),
                session.resource_generation(),
                item.execution_id.clone(),
                item.turn_id.clone(),
                future,
            ) {
                Ok(()) | Err(observations::ObservationTaskStartError::AlreadyRunning) => {}
                Err(_) => {
                    publish_observation_failure(
                        session,
                        session_id,
                        &item.execution_id,
                        &item.turn_id,
                        "the server observation task limit is reached during recovery",
                    )
                    .await;
                    recovery_incomplete = true;
                }
            }
        }
        if recovery_incomplete {
            Err(ServerError::NotAccepting)
        } else {
            Ok(())
        }
    }

    /// Creates an unregistered context for runtime session creation.
    ///
    /// The returned handle is not inserted into the directory and must not be
    /// used for ordinary session operations. It exists only because the
    /// canonical carrier dispatch boundary receives a session context before
    /// it can ask the runtime for the canonical session identifier.
    pub fn new_session_context(&self) -> Result<SessionHandle, ServerError> {
        let state = SessionState::new(&self.config, 0)?;
        Ok(SessionHandle {
            inner: Arc::new(Mutex::new(state)),
            delivery_notify: Arc::new(tokio::sync::Notify::new()),
            max_frame_bytes: self.max_frame_bytes(),
            journal: self.journal.clone(),
            publish_lock: Arc::new(tokio::sync::Mutex::new(())),
            admission_order: Arc::new(tokio::sync::Mutex::new(())),
            recovery_lock: Arc::new(tokio::sync::Mutex::new(())),
            journal_failed: Arc::new(AtomicBool::new(false)),
            journal_loaded: Arc::new(AtomicBool::new(self.journal.is_none())),
            resource_generation: 1,
            generation_token: Arc::new(AtomicU64::new(1)),
            storage_owner: Arc::clone(&self.storage_owner),
            lease_ttl_millis: self.config.ownership_lease_ttl_millis,
            idempotency_retention_millis: self.config.idempotency_retention_millis,
        })
    }

    /// Removes a session from the directory.
    ///
    /// A live handle keeps the state alive until it is dropped; the directory
    /// no longer hands it out.
    pub fn remove_session(&self, session_id: &str) -> bool {
        let mut sessions = self.sessions.lock().unwrap_or_else(PoisonError::into_inner);
        let removed = sessions.remove(session_id).is_some();
        if removed {
            if let Some(generation) = self
                .session_generations
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(session_id)
                .and_then(Weak::upgrade)
            {
                generation.fetch_add(1, Ordering::AcqRel);
            }
        }
        removed
    }

    /// Removes an uncommitted session and its durable journal under a
    /// per-session lifecycle lock.
    pub async fn retire_session(&self, session_id: &str) -> Result<bool, ServerError> {
        let open_lock = self.session_open_lock(session_id);
        let _open_guard = open_lock.lock().await;
        let handle = self
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(session_id)
            .cloned();
        if !self.remove_session(session_id) {
            return Ok(false);
        }
        let _publication_guard = match handle.as_ref() {
            Some(handle) => Some(handle.publish_lock.lock().await),
            None => None,
        };
        if let Some(journal) = &self.journal {
            let fence = match handle.as_ref() {
                Some(handle) => handle.storage_fence(session_id).await?,
                None => {
                    let lease = journal
                        .acquire(
                            session_id,
                            &self.storage_owner,
                            self.config.ownership_lease_ttl_millis,
                        )
                        .await
                        .map_err(|error| ServerError::Journal(error.to_string()))?;
                    lease.fencing_token
                }
            };
            journal
                .remove(session_id, fence)
                .await
                .map_err(|error| ServerError::Journal(error.to_string()))?;
        }
        Ok(true)
    }

    /// Returns whether a session is tracked.
    pub fn has_session(&self, session_id: &str) -> bool {
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(session_id)
    }

    /// Stops accepting new work.
    pub fn begin_drain(&mut self) {
        self.accepting = false;
    }

    /// Returns whether the server accepts new work.
    pub fn is_accepting(&self) -> bool {
        self.accepting
    }

    /// Returns the number of tracked sessions.
    pub fn session_count(&self) -> usize {
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Returns the negotiated configuration.
    pub fn config(&self) -> &ServerConfig {
        &self.config
    }

    /// Returns how many supervised runtime observation tasks are active.
    pub fn active_observation_tasks(&self) -> usize {
        self.observation_tasks.active_count()
    }

    /// Drains the bounded completion reports for runtime observation tasks.
    pub fn take_observation_reports(&self) -> Vec<observations::ObservationTaskReport> {
        self.observation_tasks.take_reports()
    }
}

impl<S, E, O, H, C, J, P> CarrierProtocolServer for ProtocolServer<S, E, O, H, C, J, P>
where
    S: raep_ports::SessionAccess + Send + Sync + 'static,
    E: raep_ports::ExecutionControl + Send + Sync + 'static,
    O: raep_ports::ExecutionObservationPort + Send + Sync + 'static,
    H: raep_ports::HistoryAccess + Send + Sync + 'static,
    C: raep_ports::Configuration + Send + Sync + 'static,
    J: raep_ports::JobControl + Send + Sync + 'static,
    P: raep_ports::PresentationAccess + Send + Sync + 'static,
{
    fn session(&self, id: &str) -> Result<SessionHandle, ServerError> {
        ProtocolServer::session(self, id)
    }
    fn open_session<'a>(
        &'a self,
        id: &'a str,
    ) -> BoxFuture<'a, Result<SessionHandle, ServerError>> {
        let sessions = self.runtime.sessions.clone();
        Box::pin(async move {
            let open_lock = self.session_open_lock(id);
            let _open_guard = open_lock.lock().await;
            if let Some(sessions) = sessions {
                let addressed = raep_domain::EntityId::new(id.to_owned()).map_err(|_| {
                    ServerError::InvalidFrame("invalid session identifier".to_owned())
                })?;
                if !sessions
                    .exists(&addressed)
                    .await
                    .map_err(|error| ServerError::Runtime(error.to_string()))?
                {
                    return Err(ServerError::SessionNotFound);
                }
            } else if !self.has_session(id) {
                return Err(ServerError::SessionNotFound);
            }
            let session = ProtocolServer::session(self, id)?;
            let recovery = self.recover_session_journal(id, &session).await?;
            self.resume_pending_submissions(id, &session, recovery.pending_submissions)
                .await?;
            let recovery = self.recover_session_journal(id, &session).await?;
            self.resume_pending_observations(id, &session, recovery.pending_executions)
                .await?;
            Ok(session)
        })
    }
    fn new_session_context(&self) -> Result<SessionHandle, ServerError> {
        ProtocolServer::new_session_context(self)
    }
    fn remove_session(&self, id: &str) -> bool {
        ProtocolServer::remove_session(self, id)
    }
    fn retire_session<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<bool, ServerError>> {
        Box::pin(ProtocolServer::retire_session(self, id))
    }
    fn hello(&self, timestamp: i64) -> Result<Envelope<Value>, ServerError> {
        ProtocolServer::hello(self, timestamp)
    }
    fn info(&self) -> Value {
        ProtocolServer::info(self)
    }
    fn max_frame_bytes(&self) -> usize {
        ProtocolServer::max_frame_bytes(self)
    }
    fn session_count(&self) -> usize {
        ProtocolServer::session_count(self)
    }
    fn operations(&self) -> raep_types::OperationCatalog {
        self.operations.clone()
    }
    fn history_limits(&self) -> (u64, u64) {
        (
            self.config.limits.max_history_page_items.unwrap_or(1000),
            self.config
                .limits
                .max_history_page_bytes
                .unwrap_or(4 * 1024 * 1024),
        )
    }
    fn dispatch<'a>(
        &'a self,
        session: &'a mut SessionHandle,
        request: dispatch::Request<'a>,
        admission_barrier: Option<dispatch::AdmissionBarrier>,
    ) -> BoxFuture<'a, Result<dispatch::Outcome, ServerError>> {
        let operations = self.operations.clone();
        let mut runtime = self.runtime.as_ref().for_dispatch();
        let operation_access = self.operation_access.clone();
        let observation = self.runtime.observation.clone();
        let observation_tasks = self.observation_tasks.clone();
        let original_session_id = request.frame.session_id.clone();
        Box::pin(async move {
            let original_frame = request.frame;
            if original_frame.version != WIRE_VERSION {
                return Err(ServerError::UnsupportedVersion(
                    original_frame.version.clone(),
                ));
            }
            let mut frame_override = None;
            let mut target_session = None;
            let mut created_id = None;
            if matches!(
                original_frame.kind,
                FrameType::Standard(StandardFrameType::SessionAttach)
            ) {
                let attach = dispatch::session_attach_payload(original_frame)?;
                if original_session_id.is_empty() {
                    if attach.create_if_missing == Some(false) {
                        return Err(ServerError::SessionNotFound);
                    }
                    let Some(sessions) = self.runtime.sessions.as_ref() else {
                        return Err(ServerError::CapabilityRequired(
                            "runtime.sessions".to_owned(),
                        ));
                    };
                    let subject = request.caller.subject_key();
                    let creation_key =
                        idempotency::session_creation_key(&subject, original_frame.id.as_str())
                            .map_err(|error| {
                                ServerError::InvalidFrame(format!(
                                    "cannot identify session creation: {error:?}"
                                ))
                            })?;
                    let fingerprint =
                        idempotency::request_fingerprint(original_frame).map_err(|error| {
                            ServerError::InvalidFrame(format!(
                                "cannot fingerprint session creation: {error:?}"
                            ))
                        })?;
                    let created = sessions
                        .create(&attach.agent_id, &creation_key, &fingerprint)
                        .await
                        .map_err(|error| ServerError::Runtime(error.to_string()))?;
                    let mut frame = original_frame.clone();
                    frame.session_id = created.as_str().to_owned();
                    let created_session = match ProtocolServer::session(self, created.as_str()) {
                        Ok(session) => session,
                        Err(error) => {
                            let (cleanup_key, cleanup_fingerprint) =
                                session_cleanup_identity(&created, original_frame.id.as_str())?;
                            if sessions
                                .close(&created, false, &cleanup_key, &cleanup_fingerprint)
                                .await
                                .is_err()
                            {
                                return Err(ServerError::Runtime(
                                    "the new runtime session could not be registered or closed"
                                        .to_owned(),
                                ));
                            }
                            return Err(error);
                        }
                    };
                    let recovery = self
                        .recover_session_journal(created.as_str(), &created_session)
                        .await?;
                    self.resume_pending_submissions(
                        created.as_str(),
                        &created_session,
                        recovery.pending_submissions,
                    )
                    .await?;
                    let recovery = self
                        .recover_session_journal(created.as_str(), &created_session)
                        .await?;
                    self.resume_pending_observations(
                        created.as_str(),
                        &created_session,
                        recovery.pending_executions,
                    )
                    .await?;
                    frame_override = Some(frame);
                    target_session = Some(created_session);
                    created_id = Some(created);
                } else if let Some(sessions) = self.runtime.sessions.as_ref() {
                    let addressed = raep_domain::EntityId::new(original_session_id.clone())
                        .map_err(|_| {
                            ServerError::InvalidFrame("invalid session identifier".to_owned())
                        })?;
                    let exists = sessions
                        .exists(&addressed)
                        .await
                        .map_err(|error| ServerError::Runtime(error.to_string()))?;
                    if !exists {
                        return Err(ServerError::SessionNotFound);
                    }
                }
            }
            let frame = frame_override.as_ref().unwrap_or(original_frame);
            let dispatch_request = dispatch::Request {
                frame,
                caller: request.caller,
                attachment: request.attachment,
                attachment_generation: request.attachment_generation,
                mode: request.mode,
                now_millis: request.now_millis,
            };
            let runtime_dispatch = dispatch::Runtime::new(&mut runtime)
                .with_operation_access(operation_access.as_deref());
            let outcome = match target_session.as_mut() {
                Some(target) => {
                    target
                        .dispatch_ordered(
                            &operations,
                            dispatch_request,
                            Some(runtime_dispatch),
                            admission_barrier,
                        )
                        .await
                }
                None => {
                    session
                        .dispatch_ordered(
                            &operations,
                            dispatch_request,
                            Some(runtime_dispatch),
                            admission_barrier,
                        )
                        .await
                }
            };
            if let Some(created) = created_id.as_ref() {
                match outcome {
                    Ok(dispatch::Outcome::Attached {
                        session_id,
                        attachment_id,
                        mode,
                        generation,
                        last_seq,
                        ..
                    }) => {
                        return Ok(dispatch::Outcome::Attached {
                            session_id,
                            attachment_id,
                            mode,
                            generation,
                            created: true,
                            last_seq,
                        });
                    }
                    result => {
                        let (cleanup_key, cleanup_fingerprint) =
                            session_cleanup_identity(created, original_frame.id.as_str())?;
                        let close = self.runtime.sessions.as_ref().map(|sessions| {
                            sessions.close(created, false, &cleanup_key, &cleanup_fingerprint)
                        });
                        self.retire_session(created.as_str()).await?;
                        if let Some(close) = close {
                            if close.await.is_err() {
                                return Err(ServerError::Runtime(
                                    "session creation succeeded but attach failed and cleanup was rejected"
                                        .to_owned(),
                                ));
                            }
                        }
                        return result;
                    }
                }
            }
            let event_session = target_session.as_ref().unwrap_or(session).clone();
            let Ok(dispatch::Outcome::Executed {
                outcome:
                    raep_types::OperationResult::UserInputAccepted {
                        turn_id,
                        execution_id,
                        ..
                    },
            }) = &outcome
            else {
                return outcome;
            };
            let turn_id = turn_id.clone();
            let execution_id = execution_id.clone();
            let execution = match raep_ports::ExecutionId::new(execution_id.clone()) {
                Ok(execution) => execution,
                Err(_) => {
                    publish_observation_failure(
                        &event_session,
                        &original_session_id,
                        &execution_id,
                        &turn_id,
                        "the runtime returned an invalid execution identity",
                    )
                    .await;
                    return outcome;
                }
            };
            let Some(observation) = observation else {
                publish_observation_failure(
                    &event_session,
                    &original_session_id,
                    &execution_id,
                    &turn_id,
                    "the runtime accepted execution but exposes no observation capability",
                )
                .await;
                return outcome;
            };
            let task_session = event_session.clone();
            let mapping_session = task_session.clone();
            let task_session_id = original_session_id.clone();
            let task_turn_id = turn_id.clone();
            let mapping_turn_id = task_turn_id.clone();
            let mapping_execution = execution.clone();
            let future = async move {
                let outcome = supervise_execution(
                    observation,
                    task_session,
                    task_session_id,
                    execution,
                    task_turn_id,
                )
                .await;
                if outcome == observations::ObservationTaskOutcome::Settled
                    && mapping_session.resource_is_current()
                {
                    mapping_session
                        .lock()
                        .finish_execution_mapping(&mapping_turn_id, &mapping_execution);
                }
                outcome
            };
            match observations::ExecutionObservationTasks::start(
                &observation_tasks,
                original_session_id.clone(),
                event_session.resource_generation(),
                execution_id.clone(),
                turn_id.clone(),
                future,
            ) {
                Ok(()) | Err(observations::ObservationTaskStartError::AlreadyRunning) => {}
                Err(observations::ObservationTaskStartError::RuntimeUnavailable) => {
                    publish_observation_failure(
                        &event_session,
                        &original_session_id,
                        &execution_id,
                        &turn_id,
                        "the server has no async runtime to observe this execution",
                    )
                    .await;
                }
                Err(observations::ObservationTaskStartError::Capacity) => {
                    publish_observation_failure(
                        &event_session,
                        &original_session_id,
                        &execution_id,
                        &turn_id,
                        "the server observation task limit is reached",
                    )
                    .await;
                }
            }
            outcome
        })
    }
    fn history_page<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
        request: &'a raep_types::HistoryPageRequest,
    ) -> BoxFuture<'a, Result<Option<raep_types::HistoryPageOutcome>, raep_ports::RuntimeError>>
    {
        Box::pin(async move {
            match self.runtime.history.as_ref() {
                Some(history) => {
                    raep_ports::HistoryAccess::page(history.as_ref(), session, request)
                        .await
                        .map(Some)
                        .map_err(runtime_failure)
                }
                None => Ok(None),
            }
        })
    }
    fn presentation_view<'a>(
        &'a self,
        resource: &'a str,
        known_revision: Option<u64>,
    ) -> BoxFuture<'a, Result<Option<raep_types::ViewOutcome>, raep_ports::RuntimeError>> {
        Box::pin(async move {
            match self.runtime.presentation.as_ref() {
                Some(presentation) => raep_ports::PresentationAccess::view(
                    presentation.as_ref(),
                    resource,
                    known_revision,
                )
                .await
                .map(Some)
                .map_err(runtime_failure),
                None => Ok(None),
            }
        })
    }
    fn effective_configuration<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
    ) -> BoxFuture<'a, Result<Option<raep_ports::ConfigurationSnapshot>, raep_ports::RuntimeError>>
    {
        Box::pin(async move {
            match self.runtime.configuration.as_ref() {
                Some(configuration) => {
                    raep_ports::Configuration::effective(configuration.as_ref(), session)
                        .await
                        .map(Some)
                        .map_err(runtime_failure)
                }
                None => Ok(None),
            }
        })
    }
    fn apply_configuration<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
        change: raep_ports::ConfigurationChange,
    ) -> BoxFuture<'a, Result<Option<raep_ports::ConfigurationOutcome>, raep_ports::RuntimeError>>
    {
        Box::pin(async move {
            match self.runtime.configuration.as_ref() {
                Some(configuration) => {
                    raep_ports::Configuration::apply(configuration.as_ref(), session, change)
                        .await
                        .map(Some)
                        .map_err(runtime_failure)
                }
                None => Ok(None),
            }
        })
    }
}

/// A capability call future, kept visible to callers that do not name
/// [`raep_ports::BoxFuture`] directly.
pub type CapabilityFuture<'a, T> = BoxFuture<'a, T>;
