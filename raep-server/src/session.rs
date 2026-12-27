//! Per-session protocol state. The host owns execution and memory; RAEP
//! owns attachment authority, admission receipts and delivery sequence.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use raep_ports::{
    InteractionLedger, ObservationCursor, OwnershipLease, PendingExecution, PendingSubmission,
};
use raep_types::{Domain, ExecutionId, SessionId, StreamId};
use tokio::sync::{Notify, Semaphore, SemaphorePermit};

use crate::{
    admission::AdmissionPipeline, attachments::AttachmentSet, config::ServerConfig,
    delivery::SessionDelivery, ServerError,
};

/// A faulted durable stream is never treated as a new volatile stream.
pub(crate) enum PersistenceBinding {
    Volatile,
    Unloaded,
    Owned(OwnershipLease),
    ReloadRequired,
}

pub(crate) struct SessionState<D: Domain> {
    pub(crate) delivery: SessionDelivery<D>,
    pub(crate) attachments: AttachmentSet,
    pub(crate) admission: AdmissionPipeline<D>,
    pub(crate) persistence: PersistenceBinding,
    pub(crate) pending: BTreeMap<ExecutionId, PendingExecution<D>>,
    pub(crate) pending_acks: BTreeMap<ExecutionId, ObservationCursor>,
    pub(crate) submissions: Vec<PendingSubmission<D>>,
    pub(crate) interactions: InteractionLedger<D>,
    pub(crate) starting: usize,
    pub(crate) epoch: u64,
    pub(crate) watching: BTreeSet<ExecutionId>,
    pub(crate) uncertain: BTreeSet<ExecutionId>,
}

impl<D: Domain> SessionState<D> {
    pub(crate) fn require_live_fence(&self, now_millis: i64) -> Result<(), ServerError> {
        match &self.persistence {
            PersistenceBinding::Volatile => Ok(()),
            PersistenceBinding::Owned(lease) if lease.expires_at_millis > now_millis => Ok(()),
            _ => Err(ServerError::LostOwnership),
        }
    }
}

pub(crate) struct Session<D: Domain> {
    id: SessionId,
    state: Mutex<SessionState<D>>,
    delivery_lane: Semaphore,
    ready: Notify,
}

impl<D: Domain> Session<D> {
    pub(crate) fn new(
        id: SessionId,
        config: &ServerConfig,
        durable: bool,
    ) -> Result<Arc<Self>, raep_core::DeliveryError> {
        let stream = StreamId::generate();
        let delivery = SessionDelivery::new(id.clone(), stream, config, 0)?;
        Ok(Arc::new(Self {
            id,
            state: Mutex::new(SessionState {
                delivery,
                attachments: AttachmentSet::new(config.connection.attachments_per_session.get()),
                admission: AdmissionPipeline::new(config.admission.receipts_per_session.get())?,
                persistence: if durable {
                    PersistenceBinding::Unloaded
                } else {
                    PersistenceBinding::Volatile
                },
                pending: BTreeMap::new(),
                pending_acks: BTreeMap::new(),
                submissions: Vec::new(),
                interactions: InteractionLedger::default(),
                starting: 0,
                epoch: 0,
                watching: BTreeSet::new(),
                uncertain: BTreeSet::new(),
            }),
            delivery_lane: Semaphore::new(1),
            ready: Notify::new(),
        }))
    }

    pub(crate) fn id(&self) -> &SessionId {
        &self.id
    }

    /// Short synchronous inspection or publication only. Never await while
    /// holding this guard, including when the host port is ready immediately.
    pub(crate) fn state(&self) -> MutexGuard<'_, SessionState<D>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Permit for bounded per-session journal IO. This is not the data lock;
    /// host work and replay readers do not need to retain it.
    pub(crate) async fn delivery_permit(
        &self,
    ) -> Result<SemaphorePermit<'_>, tokio::sync::AcquireError> {
        self.delivery_lane.acquire().await
    }

    /// Register before checking the current replay window to avoid missing
    /// a publication concurrent with a long-poll or subscriber wait.
    pub(crate) fn ready(&self) -> &Notify {
        &self.ready
    }

    pub(crate) fn wake(&self) {
        self.ready.notify_waiters();
    }
}
