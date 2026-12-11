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
pub mod runtime;

use admission::AdmissionPipeline;
use delivery::SessionDelivery;
use raep_ports::BoxFuture;
use raep_types::{Envelope, FrameType, Hello, HelloLimits, StandardFrameType, WIRE_VERSION};
use serde_json::{json, Value};
use std::collections::BTreeMap;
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
    /// Maximum sessions the process tracks at once.
    pub max_sessions: usize,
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
            max_sessions: 1024,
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
}

/// A handle to one session. Cloning it shares the same session state.
#[derive(Clone, Debug)]
pub struct SessionHandle {
    inner: Arc<Mutex<SessionState>>,
}

impl SessionHandle {
    /// Locks this session only, never another.
    ///
    /// Poisoning is recovered instead of panicking: a panic in one handler must
    /// not take down every session.
    pub fn lock(&self) -> MutexGuard<'_, SessionState> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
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
    runtime: runtime::RuntimeCapabilities<S, E, O, H, C, J>,
}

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
        {
            return Err(raep_core::DeliveryError::InvalidCapacity);
        }
        Ok(Self {
            config,
            accepting: true,
            sessions: Mutex::new(BTreeMap::new()),
            operations: raep_types::OperationCatalog::new(256),
            runtime: runtime::RuntimeCapabilities::default(),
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
        server.runtime = runtime;
        Ok(server)
    }

    /// Returns the configured capability names.
    pub fn capabilities(&self) -> &[String] {
        &self.config.capabilities
    }

    /// Returns the runtime capability composition.
    pub fn runtime(&mut self) -> &mut runtime::RuntimeCapabilities<S, E, O, H, C, J> {
        &mut self.runtime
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
        };
        sessions.insert(session_id.to_owned(), handle.clone());
        Ok(handle)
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
}

/// A capability call future, kept visible to callers that do not name
/// [`raep_ports::BoxFuture`] directly.
pub type CapabilityFuture<'a, T> = BoxFuture<'a, T>;
