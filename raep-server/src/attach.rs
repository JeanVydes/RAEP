//! Authorized creation and binding of logical session attachments.

use std::sync::{Arc, Mutex, PoisonError};

use raep_core::{Admission, IdempotencyRegistry, OperationKey, Reservation};
use raep_ports::InvocationContext;
use raep_types::{
    AttachAccess, AttachRequest, Attachment, AttachmentId, Request, ResourceRef, Response,
    SessionId, SessionTarget,
};

use crate::{
    admission::OperationReceipt,
    connection::ConnectionContext,
    dispatch::{release, AdmissionBarrier, RequestClock},
    server::{Binding, ProtocolServer},
    session::Session,
    ServerError,
};

impl ProtocolServer {
    pub(crate) async fn attach_request(
        &self,
        connection: &ConnectionContext,
        request: AttachRequest,
        clock: &RequestClock,
        mut barrier: Option<AdmissionBarrier>,
    ) -> Result<Response, ServerError> {
        let session = match &request.target {
            SessionTarget::Existing(id) => {
                if !self
                    .runtime
                    .sessions()
                    .exists(connection.principal(), id)
                    .await?
                {
                    return Err(ServerError::ResourceUnavailable);
                }
                self.session(id)?
            }
            SessionTarget::Create(agent) => {
                if request.after.is_some() || request.access != AttachAccess::AcquireController {
                    return Err(ServerError::InvalidFrame(
                        "invalid initial session attachment".into(),
                    ));
                }
                self.create_session(connection, &request, agent, clock, &mut barrier)
                    .await?
            }
        };
        self.validate_connection(connection, clock.now()?)?;
        self.prepare_session(&session).await?;
        self.validate_connection(connection, clock.now()?)?;
        self.resume_session(&session, connection, clock.now()?)
            .await?;
        self.validate_connection(connection, clock.now()?)?;
        let _lane = session
            .delivery_permit()
            .await
            .map_err(|_| ServerError::SessionClosed)?;
        let response = self.bind_session(connection, &session, request, clock)?;
        release(&mut barrier);
        Ok(Response::Attached(response))
    }

    async fn create_session(
        &self,
        connection: &ConnectionContext,
        request: &AttachRequest,
        agent: &raep_types::AgentId,
        clock: &RequestClock,
        barrier: &mut Option<AdmissionBarrier>,
    ) -> Result<Arc<Session>, ServerError> {
        let key = OperationKey::new(
            connection.principal().clone(),
            ResourceRef::Agent(agent.clone()),
            request.invocation.clone(),
        );
        let receipt = OperationReceipt::new(&Request::Attach(request.clone()), key)?;
        let (reservation, slot, task_slot) = {
            let mut state = self
                .bootstrap
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let now = clock.now()?;
            connection.check_live(now)?;
            let expiry = now
                .checked_sub(self.retention_millis)
                .ok_or(ServerError::InvalidDurableBinding)?;
            state.expire(expiry);
            let retry = match state.inspect(&receipt.key, &receipt.fingerprint)? {
                Some(Admission::Recorded { outcome, .. }) => {
                    return self.recorded_session(outcome);
                }
                Some(Admission::InFlight) => return Err(ServerError::OperationInFlight),
                Some(Admission::Conflict) => return Err(ServerError::IdempotencyConflict),
                Some(Admission::Indeterminate) => true,
                None => false,
                Some(Admission::Reserved(_)) => return Err(ServerError::InvalidDurableBinding),
            };
            let slot = self.reserve_created_session()?;
            let task_slot = self.tasks.reserve()?;
            let decision = if retry {
                state.retry_indeterminate(&receipt.key, &receipt.fingerprint)?
            } else {
                state.admit(&receipt.key, &receipt.fingerprint)?
            };
            match decision {
                Admission::Reserved(value) => (value, slot, task_slot),
                _ => return Err(ServerError::InvalidDurableBinding),
            }
        };
        // The caller may disappear after admission. The supervisor, not
        // its reply future, owns the capacity and stable operation receipt.
        let pending = BootstrapReservation {
            registry: self.bootstrap.clone(),
            reservation: Some(reservation),
        };
        let mut barrier = barrier.take();
        let context = InvocationContext::new(
            receipt.key,
            receipt.fingerprint,
            connection.capabilities().clone(),
        );
        let runtime = self.runtime.clone();
        let agent = agent.clone();
        let clock = *clock;
        let worker = self.tasks.spawn(task_slot, async move {
            release(&mut barrier);
            let id = runtime.sessions().create(&context, &agent).await?;
            let session = slot.materialize(&id)?;
            pending.complete(id, clock.now()?)?;
            Ok::<_, ServerError>(session)
        })?;
        worker.await.map_err(|_| ServerError::Indeterminate)?
    }

    fn bind_session(
        &self,
        connection: &ConnectionContext,
        session: &Arc<Session>,
        request: AttachRequest,
        clock: &RequestClock,
    ) -> Result<Attachment, ServerError> {
        let attachment = AttachmentId::generate();
        let mode = request.access.mode();
        let mut directory = self.directory();
        connection.check_live(clock.now()?)?;
        if directory.bindings.contains_key(&attachment) {
            return Err(ServerError::InvalidDurableBinding);
        }
        let mut state = session.state();
        let state = &mut *state;
        let generation = state
            .delivery
            .bind(
                &mut state.attachments,
                attachment.clone(),
                connection.principal().clone(),
                request.access,
                None,
                request.after.as_ref(),
            )
            .map_err(ServerError::Wire)?;
        let response = Attachment {
            session: session.id().clone(),
            attachment: attachment.clone(),
            stream: state.delivery.stream().clone(),
            mode,
            high_water: std::num::NonZeroU64::new(state.delivery.high_water()),
        };
        directory.bindings.insert(
            attachment,
            Binding {
                session: session.clone(),
                connection: connection.id().clone(),
                generation,
            },
        );
        Ok(response)
    }

    pub(crate) fn detach_request(
        &self,
        connection: &ConnectionContext,
        session: &Session,
        attachment: &AttachmentId,
        generation: u64,
        clock: &RequestClock,
    ) -> Result<(), ServerError> {
        let mut directory = self.directory();
        connection.check_live(clock.now()?)?;
        if !directory.bindings.get(attachment).is_some_and(|binding| {
            &binding.connection == connection.id()
                && binding.generation == generation
                && binding.session.id() == session.id()
        }) {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        let mut state = session.state();
        if !state.attachments.detach_generation(attachment, generation) {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        state.delivery.unregister_consumer(attachment);
        directory.bindings.remove(attachment);
        drop(state);
        session.wake();
        Ok(())
    }
}

struct BootstrapReservation {
    registry: Arc<Mutex<IdempotencyRegistry<SessionId>>>,
    reservation: Option<Reservation>,
}

impl BootstrapReservation {
    fn complete(mut self, session: SessionId, now_millis: i64) -> Result<(), ServerError> {
        let reservation = self
            .reservation
            .as_ref()
            .ok_or(ServerError::Indeterminate)?;
        self.registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .settle(reservation, session, true, now_millis)?;
        self.reservation = None;
        Ok(())
    }
}

impl Drop for BootstrapReservation {
    fn drop(&mut self) {
        if let Some(reservation) = self.reservation.take() {
            self.registry
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .abandon(reservation);
        }
    }
}
