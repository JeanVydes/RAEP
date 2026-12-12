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
use raep_ports::BoxFuture;
use raep_types::{Envelope, FrameType, Hello, HelloLimits, StandardFrameType, WIRE_VERSION};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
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
    /// The session directory reached its configured bound.
    #[error("at most {max} sessions can be tracked")]
    SessionLimit {
        /// Configured maximum.
        max: usize,
    },
    /// The runtime does not expose the capability the operation needs.
    #[error("capability required: {0}")]
    CapabilityRequired(String),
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
            Self::OutcomeNotRetained => "INTERNAL",
            // A delivery rejection is the caller's frame being wrong (a future
            // ACK, a hole, an unknown consumer), not a server fault.
            Self::Delivery(_) => "INVALID_FRAME",
            Self::NotAccepting => "UNAVAILABLE",
            Self::SessionNotFound => "SESSION_NOT_FOUND",
            Self::SessionLimit { .. } => "UNAVAILABLE",
            Self::CapabilityRequired(_) => "CAPABILITY_REQUIRED",
            Self::Forbidden(_) => "FORBIDDEN",
            Self::Unauthenticated | Self::Expired => "UNAUTHENTICATED",
            Self::NotAuthorizedAttachment => "FORBIDDEN",
            Self::Runtime(_) => "INTERNAL",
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
            .ok_or(ServerError::SessionNotFound)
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
    ) -> BoxFuture<'a, Result<dispatch::Outcome, ServerError>>;
    /// Reads bounded history when the deployment exposes it.
    fn history_page<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
        request: &'a raep_types::HistoryPageRequest,
    ) -> BoxFuture<'a, Result<Option<raep_types::HistoryPageOutcome>, raep_ports::RuntimeError>>;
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

fn publish_indeterminate(
    session: &SessionHandle,
    session_id: &str,
    execution_id: &str,
    turn_id: &str,
    reason: &str,
) -> observations::ObservationTaskOutcome {
    let observation =
        raep_ports::ExecutionObservation::Settled(raep_types::ExecutionOutcome::Indeterminate {
            reason: reason.to_owned(),
        });
    match session.publish_observation(
        session_id,
        raep_types::ExecutionObservationPayload {
            execution_id: execution_id.to_owned(),
            turn_id: Some(turn_id.to_owned()),
            observation,
        },
        current_timestamp_millis(),
    ) {
        Ok(_) => observations::ObservationTaskOutcome::Indeterminate,
        Err(_) => observations::ObservationTaskOutcome::DeliveryFailed,
    }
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
    loop {
        let observation = match observation_port.next(&execution).await {
            Ok(Some(observation)) => observation,
            Ok(None) => {
                return publish_indeterminate(
                    &session,
                    &session_id,
                    execution.as_str(),
                    &turn_id,
                    "the runtime observation stream ended without a terminal result",
                );
            }
            Err(_) => {
                return publish_indeterminate(
                    &session,
                    &session_id,
                    execution.as_str(),
                    &turn_id,
                    "the runtime observation stream failed before a terminal result",
                );
            }
        };
        if let raep_ports::ExecutionObservation::Lifecycle(next) = &observation {
            if next == &lifecycle {
                continue;
            }
            if !lifecycle.can_transition_to(next) {
                return publish_indeterminate(
                    &session,
                    &session_id,
                    execution.as_str(),
                    &turn_id,
                    "the runtime emitted an invalid execution lifecycle transition",
                );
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
    pub fn publish_observation(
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
        let event = self.lock().delivery_mut().emit_correlated(
            session_id,
            StandardFrameType::ExecutionObservation,
            payload,
            turn_id,
            None,
            timestamp,
        )?;
        self.notify_delivery();
        Ok(event)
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
> {
    config: ServerConfig,
    accepting: bool,
    sessions: Mutex<BTreeMap<String, SessionHandle>>,
    operations: raep_types::OperationCatalog,
    runtime: Arc<runtime::RuntimeCapabilities<S, E, O, H, C, J>>,
    observation_tasks: Arc<observations::ExecutionObservationTasks>,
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
>;

/// Carrier-safe server composition with shared runtime capability handles.
pub type SharedProtocolServer<S, E, O, H, C, J> = ProtocolServer<S, E, O, H, C, J>;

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

impl<S, E, O, H, C, J> ProtocolServer<S, E, O, H, C, J>
where
    S: raep_ports::SessionAccess,
    E: raep_ports::ExecutionControl,
    O: raep_ports::ExecutionObservationPort,
    H: raep_ports::HistoryAccess,
    C: raep_ports::Configuration,
    J: raep_ports::JobControl,
{
    /// Creates a protocol server with explicit host configuration.
    ///
    /// # Errors
    ///
    /// Returns [`raep_core::DeliveryError`] when a configured bound is zero.
    pub fn new(config: ServerConfig) -> Result<Self, raep_core::DeliveryError> {
        if config.replay_capacity == 0
            || config.idempotency_capacity == 0
            || config.max_sessions == 0
            || config.max_observation_tasks == 0
            || config.limits.max_frame_bytes == Some(0)
        {
            return Err(raep_core::DeliveryError::InvalidCapacity);
        }
        let max_observation_tasks = config.max_observation_tasks;
        Ok(Self {
            config,
            accepting: true,
            sessions: Mutex::new(BTreeMap::new()),
            operations: raep_types::OperationCatalog::new(256),
            runtime: Arc::new(runtime::RuntimeCapabilities::default()),
            observation_tasks: Arc::new(observations::ExecutionObservationTasks::new(
                max_observation_tasks,
            )),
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
        runtime: runtime::RuntimeCapabilities<S, E, O, H, C, J>,
    ) -> Result<Self, raep_core::DeliveryError> {
        let mut server = Self::new(config)?;
        server.runtime = Arc::new(runtime);
        Ok(server)
    }

    /// Returns the configured capability names.
    pub fn capabilities(&self) -> &[String] {
        &self.config.capabilities
    }

    /// Returns the runtime capability composition.
    pub fn runtime(&self) -> &runtime::RuntimeCapabilities<S, E, O, H, C, J> {
        self.runtime.as_ref()
    }

    /// Returns the registered operation catalogue.
    pub fn operations(&self) -> &raep_types::OperationCatalog {
        &self.operations
    }

    /// Registers one discoverable operation.
    ///
    /// Registration is the only way an extension becomes invocable: a
    /// descriptor is metadata, and the catalogue is the binding between it and
    /// a handler the deployment actually has.
    ///
    /// # Errors
    ///
    /// Returns [`raep_types::CatalogError`] for a full catalogue, a duplicate
    /// identity or an invalid descriptor.
    pub fn register_operation(
        &mut self,
        descriptor: raep_types::OperationDescriptor,
    ) -> Result<(), raep_types::CatalogError> {
        self.operations
            .register(descriptor, raep_types::MAX_SCHEMA_BYTES)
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
        let state = SessionState::new(&self.config, high_water)?;
        let handle = SessionHandle {
            inner: Arc::new(Mutex::new(state)),
            delivery_notify: Arc::new(tokio::sync::Notify::new()),
            max_frame_bytes: self.max_frame_bytes(),
        };
        sessions.insert(session_id.to_owned(), handle.clone());
        Ok(handle)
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
        })
    }

    /// Removes a session from the directory.
    ///
    /// A live handle keeps the state alive until it is dropped; the directory
    /// no longer hands it out.
    pub fn remove_session(&self, session_id: &str) -> bool {
        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(session_id)
            .is_some()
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

impl<S, E, O, H, C, J> CarrierProtocolServer for ProtocolServer<S, E, O, H, C, J>
where
    S: raep_ports::SessionAccess + Send + Sync + 'static,
    E: raep_ports::ExecutionControl + Send + Sync + 'static,
    O: raep_ports::ExecutionObservationPort + Send + Sync + 'static,
    H: raep_ports::HistoryAccess + Send + Sync + 'static,
    C: raep_ports::Configuration + Send + Sync + 'static,
    J: raep_ports::JobControl + Send + Sync + 'static,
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
            ProtocolServer::session(self, id)
        })
    }
    fn new_session_context(&self) -> Result<SessionHandle, ServerError> {
        ProtocolServer::new_session_context(self)
    }
    fn remove_session(&self, id: &str) -> bool {
        ProtocolServer::remove_session(self, id)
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
    ) -> BoxFuture<'a, Result<dispatch::Outcome, ServerError>> {
        let operations = self.operations.clone();
        let mut runtime = self.runtime.as_ref().clone();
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
                            if sessions.close(&created, false).await.is_err() {
                                return Err(ServerError::Runtime(
                                    "the new runtime session could not be registered or closed"
                                        .to_owned(),
                                ));
                            }
                            return Err(error);
                        }
                    };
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
            let runtime_dispatch = dispatch::Runtime::new(&mut runtime);
            let outcome = match target_session.as_mut() {
                Some(target) => {
                    target
                        .dispatch(&operations, dispatch_request, Some(runtime_dispatch))
                        .await
                }
                None => {
                    session
                        .dispatch(&operations, dispatch_request, Some(runtime_dispatch))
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
                        let close = self
                            .runtime
                            .sessions
                            .as_ref()
                            .map(|sessions| sessions.close(created, false));
                        self.remove_session(created.as_str());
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
                    publish_indeterminate(
                        &event_session,
                        &original_session_id,
                        &execution_id,
                        &turn_id,
                        "the runtime returned an invalid execution identity",
                    );
                    return outcome;
                }
            };
            let Some(observation) = observation else {
                publish_indeterminate(
                    &event_session,
                    &original_session_id,
                    &execution_id,
                    &turn_id,
                    "the runtime accepted execution but exposes no observation capability",
                );
                return outcome;
            };
            let task_session = event_session.clone();
            let mapping_session = task_session.clone();
            let task_session_id = original_session_id.clone();
            let task_turn_id = turn_id.clone();
            let mapping_turn_id = task_turn_id.clone();
            let mapping_execution = execution.clone();
            let future = async move {
                let outcome = follow_execution(
                    observation,
                    task_session,
                    task_session_id,
                    execution,
                    task_turn_id,
                )
                .await;
                mapping_session
                    .lock()
                    .finish_execution_mapping(&mapping_turn_id, &mapping_execution);
                outcome
            };
            match observations::ExecutionObservationTasks::start(
                &observation_tasks,
                original_session_id.clone(),
                execution_id.clone(),
                future,
            ) {
                Ok(()) | Err(observations::ObservationTaskStartError::AlreadyRunning) => {}
                Err(observations::ObservationTaskStartError::RuntimeUnavailable) => {
                    publish_indeterminate(
                        &event_session,
                        &original_session_id,
                        &execution_id,
                        &turn_id,
                        "the server has no async runtime to observe this execution",
                    );
                }
                Err(observations::ObservationTaskStartError::Capacity) => {
                    publish_indeterminate(
                        &event_session,
                        &original_session_id,
                        &execution_id,
                        &turn_id,
                        "the server observation task limit is reached",
                    );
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
