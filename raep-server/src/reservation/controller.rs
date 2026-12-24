//! Local, single-use admission. No application code executes under the lock.
use super::{AdmittedOperation, ReservationOwner, Session};
use crate::session::PersistenceBinding;
use crate::{connection::ConnectionContext, control::wall_millis, dispatch::RequestClock};
use raep_ports::{
    ControllerCheck, ControllerLease, ExecutionControl, InteractionAccess, InvocationContext,
    RuntimeError,
};
use raep_types::{AttachMode, AttachmentId, Domain, ExecutionId, InteractionId};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Weak,
};

/// Owned by the dispatcher, never by the runtime future or its lease clones.
pub(crate) struct ControllerWindow<D: Domain> {
    lease: ControllerLease,
    session: Weak<Session<D>>,
    open: Arc<AtomicBool>,
}

impl<D: Domain> Drop for ControllerWindow<D> {
    fn drop(&mut self) {
        if let Some(session) = self.session.upgrade() {
            let _state = session.state();
            self.open.store(false, Ordering::Relaxed);
        }
    }
}

impl<D: Domain> AdmittedOperation<D> {
    pub(crate) fn controller(
        &self,
        connection: ConnectionContext,
        attachment: AttachmentId,
        generation: u64,
        clock: RequestClock,
    ) -> ControllerWindow<D> {
        // Reload can reset the attachment generation counter. Never substitute
        // the epoch at callback time for the one captured at admission.
        ControllerWindow::new(
            &self.session,
            self.epoch,
            match &self.owner {
                ReservationOwner::Volatile(_) => None,
                ReservationOwner::Durable { fencing_token, .. } => Some(*fencing_token),
            },
            connection,
            attachment,
            generation,
            clock,
        )
    }
}

impl<D: Domain> ControllerWindow<D> {
    // The dispatcher owns this guard until the callback resolves or is
    // cancelled. Its Drop closes the window before receipt settlement.
    pub(crate) async fn deliver(
        self,
        host: &dyn InteractionAccess<D>,
        context: &InvocationContext<D::Resource>,
        interaction: &InteractionId,
        answer: D::InteractionAnswer,
    ) -> Result<(), RuntimeError> {
        let session = self.lease.session().clone();
        let mut callback = host.respond_with_controller(
            context,
            &session,
            interaction,
            answer,
            self.lease.clone(),
        );
        // Declare the guard last: even cancellation closes the window before
        // dropping the application's future. No application destructor runs
        // inside the session critical section.
        let guard = self;
        let result = callback.as_mut().await;
        drop(guard);
        result
    }

    // Consume before calling the handler; neither the guard nor any lock
    // crosses into application code. A later revocation cannot undo admission.
    pub(crate) fn admit_handoff(self) -> Result<(), RuntimeError> {
        self.lease
            .try_admit_once()
            .map(|_| ())
            .ok_or_else(|| RuntimeError::Denied {
                reason: "controller authority unavailable".into(),
            })
    }

    // Only the admitted cancellation request crosses into the host. The
    // host owns its lifecycle mutation and confirmation.
    pub(crate) async fn request_cancel(
        self,
        host: &dyn ExecutionControl<D>,
        context: &InvocationContext<D::Resource>,
        execution: &ExecutionId,
    ) -> Result<(), RuntimeError> {
        self.admit_handoff()?;
        host.cancel(context, execution).await
    }

    fn new(
        session: &Arc<Session<D>>,
        epoch: u64,
        fence: Option<u64>,
        connection: ConnectionContext,
        attachment: AttachmentId,
        generation: u64,
        clock: RequestClock,
    ) -> Self {
        // This bit is always read/written under the same session mutex.
        // It does not need a second lock or a registration in a global table.
        let open = Arc::new(AtomicBool::new(true));
        let available = open.clone();
        let weak = Arc::downgrade(session);
        let lease = ControllerLease::new(session.id().clone(), attachment, move |id, check| {
            let Some(session) = weak.upgrade() else {
                return false;
            };
            let state = session.state();
            let current = match &state.persistence {
                PersistenceBinding::Volatile => None,
                PersistenceBinding::Owned(lease) => Some(lease.fencing_token),
                PersistenceBinding::Unloaded | PersistenceBinding::ReloadRequired => return false,
            };
            if current != fence
                || state.epoch != epoch
                || !state.attachments.accepts_effects()
                || state.attachments.generation_for(
                    id,
                    connection.principal(),
                    &AttachMode::Controller,
                ) != Some(generation)
                || (check == ControllerCheck::AdmitOnce && !available.load(Ordering::Relaxed))
            {
                return false;
            }
            // A success linearizes at this time sample, not at return. The
            // session lock excludes detach, handoff, reload and other claims.
            // The later connection RMW proves revocation had not occurred at
            // the sample; release in between can conservatively reject.
            let (Ok(request), Ok(wall)) = (clock.now(), wall_millis()) else {
                return false;
            };
            let now = request.max(wall);
            if state.require_live_fence(now).is_err() {
                return false;
            }
            match check {
                ControllerCheck::Inspect => connection.check_live(now).is_ok(),
                ControllerCheck::AdmitOnce => {
                    if !connection.admits_at(now) {
                        return false;
                    }
                    available.store(false, Ordering::Relaxed);
                    true
                }
            }
        });
        Self {
            lease,
            session: Arc::downgrade(session),
            open,
        }
    }
}

#[cfg(test)]
mod tests;
