//! Effective protocol limits shared by admission, replay and carrier adapters.
use raep_types::{CapabilitySet, HelloLimits};
use std::{
    num::{NonZeroU64, NonZeroUsize},
    time::Duration,
};

/// Bounds that must be applied before dispatch.
#[derive(Clone, Debug)]
pub struct ConnectionLimits {
    /// Maximum bytes for a single encoded frame.
    pub frame_bytes: NonZeroU64,
    /// Maximum items in a peer capability offer (separate from bytes).
    pub offer_items: NonZeroUsize,
    /// Maximum simultaneously retained connection contexts.
    pub connections: NonZeroUsize,
    /// Maximum active attachments in one session.
    pub attachments_per_session: NonZeroUsize,
}

/// Bounds for one ordered stream and its attached consumers.
#[derive(Clone, Debug)]
pub struct ReplayLimits {
    /// Maximum retained event count per stream.
    pub events: NonZeroUsize,
    /// Maximum total encoded event bytes retained per stream.
    pub bytes: NonZeroUsize,
    /// Maximum number of independent tracked consumer positions.
    pub consumers: NonZeroUsize,
}

/// Bounds for the protocol's remembered state, not host scheduling policy.
#[derive(Clone, Debug)]
pub struct AdmissionLimits {
    /// Maximum retained operation receipts per session.
    pub receipts_per_session: NonZeroUsize,
    /// Minimum interval for replay of a terminal operation receipt.
    pub receipt_retention: Duration,
    /// Maximum session streams owned by this server.
    pub sessions: NonZeroUsize,
    /// Maximum concurrent runtime observations for one session.
    pub executions_per_session: NonZeroUsize,
    /// Upper bound for server-owned admitted effect tasks.
    pub effect_tasks: NonZeroUsize,
    /// Upper bound for server-owned observation tasks across sessions.
    pub observation_tasks: NonZeroUsize,
    /// Lifetime of one journal ownership lease before renewal.
    pub ownership_lease: Duration,
}

/// Local policy may restrict installed support, never add it. Omitting a
/// capability restriction means the installed and implemented intersection
/// is the server's offer; it does not authorize a principal.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// Opaque server implementation version.
    pub server_version: String,
    /// Optional upper bound on mechanisms advertised.
    pub allowed_capabilities: Option<CapabilitySet>,
    /// Codec and authenticated connection bounds.
    pub connection: ConnectionLimits,
    /// Per-stream replay bounds.
    pub replay: ReplayLimits,
    /// State, receipt and fencing bounds.
    pub admission: AdmissionLimits,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            server_version: env!("CARGO_PKG_VERSION").into(),
            allowed_capabilities: None,
            connection: ConnectionLimits {
                frame_bytes: NonZeroU64::new(1_048_576).unwrap_or(NonZeroU64::MIN),
                offer_items: count(64),
                connections: count(1024),
                attachments_per_session: count(8),
            },
            replay: ReplayLimits {
                events: count(10_000),
                bytes: count(16_777_216),
                consumers: count(64),
            },
            admission: AdmissionLimits {
                receipts_per_session: count(1024),
                receipt_retention: Duration::from_secs(86_400),
                sessions: count(1024),
                executions_per_session: count(256),
                effect_tasks: count(512),
                observation_tasks: count(1024),
                ownership_lease: Duration::from_secs(5),
            },
        }
    }
}

impl ServerConfig {
    /// Check the limits used to build a protocol server without creating one.
    ///
    /// Carrier-specific and runtime composition checks remain separate.
    ///
    /// # Errors
    ///
    /// Returns a configuration error if an advertised or persisted limit
    /// cannot be represented, or a required duration is below one millisecond.
    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validated_limits().map(|_| ())
    }

    pub(crate) fn validated_limits(&self) -> Result<(HelloLimits, i64, i64), ConfigError> {
        let hello = self.hello_limits()?;
        let lease = self.lease_millis()?;
        let retention = self.retention_millis()?;
        if self.admission.effect_tasks.get() > tokio::sync::Semaphore::MAX_PERMITS
            || self.admission.observation_tasks.get() > tokio::sync::Semaphore::MAX_PERMITS
        {
            return Err(ConfigError::Unrepresentable);
        }
        Ok((hello, lease, retention))
    }

    pub(crate) fn hello_limits(&self) -> Result<HelloLimits, ConfigError> {
        Ok(HelloLimits {
            max_frame_bytes: self.connection.frame_bytes.get(),
            replay_buffer_events: u64::try_from(self.replay.events.get())
                .map_err(|_| ConfigError::Unrepresentable)?,
        })
    }

    pub(crate) fn lease_millis(&self) -> Result<i64, ConfigError> {
        positive_millis(self.admission.ownership_lease)
    }

    pub(crate) fn retention_millis(&self) -> Result<i64, ConfigError> {
        positive_millis(self.admission.receipt_retention)
    }
}

fn count(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap_or(NonZeroUsize::MIN)
}

fn positive_millis(value: Duration) -> Result<i64, ConfigError> {
    let millis = i64::try_from(value.as_millis()).map_err(|_| ConfigError::Unrepresentable)?;
    if millis == 0 {
        return Err(ConfigError::ZeroDuration);
    }
    Ok(millis)
}

/// Configuration which cannot be faithfully enforced or advertised.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ConfigError {
    /// Numeric limit exceeds the representation of its consumer.
    #[error("limit does not fit its protocol or storage representation")]
    Unrepresentable,
    /// A required duration was below one millisecond.
    #[error("lease and retention must last at least one millisecond")]
    ZeroDuration,
}
