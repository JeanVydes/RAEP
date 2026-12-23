//! Server composition. Carriers authenticate credentials and transport frames;
//! this owner negotiates connections, admits attachments and runs the protocol.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use raep_ports::DurableSessionJournal;
use raep_types::{
    Attachment, AttachmentId, CapabilitySet, ConnectionId, Control, Domain, DomainIdentity,
    Envelope, FrameId, Hello, HelloLimits, SessionId, StandardCapability,
};

use crate::{
    config::{ConfigError, ServerConfig},
    connection::{ConnectionContext, ConnectionRegistry},
    create_scopes::Bootstrap,
    runtime::RuntimeBinding,
    session::Session,
    tasks::ProtocolTasks,
    ServerError,
};

mod coordinator;
mod negotiation;
mod session_directory;

pub(crate) struct Binding<D: Domain> {
    pub(crate) session: Arc<Session<D>>,
    pub(crate) connection: ConnectionId,
    pub(crate) generation: u64,
}

pub(crate) struct Directory<D: Domain> {
    pub(crate) sessions: BTreeMap<SessionId, Arc<Session<D>>>,
    pub(crate) bindings: BTreeMap<AttachmentId, Binding<D>>,
    pending_creates: usize,
}

impl<D: Domain> Default for Directory<D> {
    fn default() -> Self {
        Self {
            sessions: BTreeMap::new(),
            bindings: BTreeMap::new(),
            pending_creates: 0,
        }
    }
}

/// Immutable server composition. The runtime owns agent effects; the server
/// owns protocol admission, session attachments and delivery.
pub struct ProtocolServer<D: Domain> {
    config: ServerConfig,
    domain: DomainIdentity,
    hello_limits: HelloLimits,
    pub(crate) runtime: Arc<RuntimeBinding<D>>,
    pub(crate) journal: Option<Arc<dyn DurableSessionJournal<D>>>,
    pub(crate) lease_millis: i64,
    pub(crate) retention_millis: i64,
    pub(crate) owner: String,
    pub(crate) bootstrap: Arc<Mutex<Bootstrap<D>>>,
    directory: Arc<Mutex<Directory<D>>>,
    connections: Arc<ConnectionRegistry>,
    pub(crate) tasks: Arc<ProtocolTasks>,
    pub(crate) observers: Arc<ProtocolTasks>,
}

impl<D: Domain> ProtocolServer<D> {
    /// Builds the complete Core from effective limits and a concrete host.
    ///
    /// # Errors
    ///
    /// Returns a configuration error if an advertised or persisted limit
    /// cannot be represented faithfully.
    pub fn with_runtime(
        config: ServerConfig,
        runtime: RuntimeBinding<D>,
    ) -> Result<Self, ConfigError> {
        let (hello_limits, lease_millis, retention_millis) = config.validated_limits()?;
        let domain = D::identity().map_err(|_| ConfigError::Unrepresentable)?;
        let bootstrap =
            raep_core::IdempotencyRegistry::retaining(config.admission.receipts_per_session.get())
                .map_err(|_| ConfigError::Unrepresentable)?;
        let owner = uuid::Uuid::new_v4();
        let bootstrap = Bootstrap::new(*owner.as_bytes(), bootstrap);
        let connections = ConnectionRegistry::new(config.connection.connections);
        let tasks = Arc::new(ProtocolTasks::new(config.admission.effect_tasks));
        let observers = Arc::new(ProtocolTasks::new(config.admission.observation_tasks));
        Ok(Self {
            config,
            domain,
            hello_limits,
            runtime: Arc::new(runtime),
            journal: None,
            lease_millis,
            retention_millis,
            owner: owner.to_string(),
            bootstrap: Arc::new(Mutex::new(bootstrap)),
            directory: Arc::new(Mutex::new(Directory::default())),
            connections: Arc::new(connections),
            tasks,
            observers,
        })
    }

    /// Installs the consumer's journal before handing the server to a carrier.
    #[must_use]
    pub fn with_durable_journal(mut self, journal: Arc<dyn DurableSessionJournal<D>>) -> Self {
        self.journal = Some(journal);
        self
    }

    /// Effective limits. A carrier uses these same codec and connection bounds.
    pub fn config(&self) -> &ServerConfig {
        &self.config
    }

    fn installed(&self) -> CapabilitySet {
        let mut result = self.runtime.capabilities();
        if self.journal.is_some() {
            result.insert(StandardCapability::DurableRecovery);
        } else if self
            .bootstrap
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .installed()
        {
            result.insert(StandardCapability::ScopedCreate);
        }
        result
    }

    /// Advertise actual support and limits, never resource-level authority.
    pub fn hello(&self, now_millis: i64) -> Envelope<Control> {
        let installed = self.installed();
        let effective = self.config.allowed_capabilities.as_ref().map_or_else(
            || installed.clone(),
            |allowed| installed.restricted(allowed),
        );
        Envelope::new(
            FrameId::generate(),
            now_millis,
            (),
            Control::Hello(Hello {
                server_version: self.config.server_version.clone(),
                domain: self.domain.clone(),
                capabilities: effective.advertised(),
                limits: self.hello_limits.clone(),
            }),
        )
    }

    /// Revokes clones of the connection immediately, then releases only the
    /// attachments and consumers owned by this exact connection.
    pub fn release_connection(&self, id: &ConnectionId) {
        self.connections.release_connection(id);
        loop {
            let found = {
                let mut directory = self.directory();
                let key = directory
                    .bindings
                    .iter()
                    .find_map(|(key, binding)| (&binding.connection == id).then(|| key.clone()));
                key.and_then(|key| {
                    directory
                        .bindings
                        .remove(&key)
                        .map(|binding| (key, binding))
                })
            };
            let Some((attachment, binding)) = found else {
                break;
            };
            let mut state = binding.session.state();
            state
                .attachments
                .detach_generation(&attachment, binding.generation);
            state.delivery.unregister_consumer(&attachment);
            drop(state);
            binding.session.wake();
        }
    }

    pub(crate) fn validate_connection(
        &self,
        connection: &ConnectionContext,
        now_millis: i64,
    ) -> Result<(), ServerError> {
        self.connections
            .validate_context(connection, now_millis)
            .map_err(ServerError::from)
    }

    pub(crate) fn directory(&self) -> MutexGuard<'_, Directory<D>> {
        self.directory
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn find_binding(
        &self,
        connection: &ConnectionContext,
        attachment: &AttachmentId,
    ) -> Result<(Arc<Session<D>>, u64), crate::ServerError> {
        let directory = self.directory();
        let binding = directory
            .bindings
            .get(attachment)
            .filter(|binding| &binding.connection == connection.id())
            .ok_or(crate::ServerError::NotAuthorizedAttachment)?;
        Ok((binding.session.clone(), binding.generation))
    }

    fn describe_attachment(
        session: &Session<D>,
        attachment: &AttachmentId,
        generation: u64,
        connection: &ConnectionContext,
    ) -> Result<Attachment, crate::ServerError> {
        let state = session.state();
        state.require_live_fence(crate::control::wall_millis()?)?;
        let mode = state
            .attachments
            .mode_for_generation(attachment, connection.principal(), generation)
            .ok_or(crate::ServerError::NotAuthorizedAttachment)?;
        let high_water = std::num::NonZeroU64::new(state.delivery.high_water());
        Ok(Attachment {
            session: session.id().clone(),
            attachment: attachment.clone(),
            stream: state.delivery.stream().clone(),
            mode,
            high_water,
        })
    }

    /// Revalidates an exact attachment for a carrier subscription. A context
    /// or an attachment alone is never proof of authority.
    ///
    /// # Errors
    ///
    /// Rejects unknown, revoked, or unrelated attachments.
    pub fn attachment(
        &self,
        connection: &ConnectionContext,
        attachment: &AttachmentId,
    ) -> Result<Attachment, raep_types::ProtocolError> {
        self.validate_connection(
            connection,
            crate::control::wall_millis().map_err(ServerError::protocol_error)?,
        )
        .map_err(ServerError::protocol_error)?;
        let (session, generation) = self
            .find_binding(connection, attachment)
            .map_err(|error| error.protocol_error())?;
        Self::describe_attachment(&session, attachment, generation, connection)
            .map_err(|error| error.protocol_error())
    }
}
