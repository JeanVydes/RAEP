//! An owned coordination view for admitted work. This does not create another server.
use super::ProtocolServer;
use raep_types::Domain;

impl<D: Domain> ProtocolServer<D> {
    /// Owned view for one supervised protocol task. All mutable authorities
    /// and slot budgets remain shared with the original composition.
    pub(crate) fn shared_for_task(&self) -> Self {
        Self {
            config: self.config.clone(),
            domain: self.domain.clone(),
            hello_limits: self.hello_limits.clone(),
            runtime: self.runtime.clone(),
            journal: self.journal.clone(),
            lease_millis: self.lease_millis,
            retention_millis: self.retention_millis,
            owner: self.owner.clone(),
            bootstrap: self.bootstrap.clone(),
            directory: self.directory.clone(),
            connections: self.connections.clone(),
            tasks: self.tasks.clone(),
            observers: self.observers.clone(),
        }
    }
}
