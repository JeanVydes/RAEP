//! Authorized creation and binding of logical session attachments.

use std::sync::{Arc, Mutex, PoisonError};

use raep_core::{Admission, OperationKey, Reservation};
use raep_ports::InvocationContext;
use raep_types::{
    AttachAccess, AttachRequest, Attachment, AttachmentId, Domain, ProtocolError, Request,
    Response, SessionId, SessionTarget,
};

use crate::{
    admission::OperationReceipt,
    connection::ConnectionContext,
    create_scopes::{Bootstrap, LiveCreate},
    dispatch::{release, AdmissionBarrier, RequestClock},
    server::{Binding, ProtocolServer},
    session::Session,
    ServerError,
};

impl<D: Domain> ProtocolServer<D> {
    pub(crate) async fn attach_request(
        &self,
        connection: &ConnectionContext,
        request: AttachRequest<D>,
        clock: &RequestClock,
        mut barrier: Option<AdmissionBarrier>,
    ) -> Result<Response<D>, ServerError> {
        let (session, pin) = match &request.target {
            SessionTarget::Existing(id) => {
                if !self
                    .runtime
                    .sessions()
                    .exists(connection.principal(), id)
                    .await?
                {
                    return Err(ServerError::ResourceUnavailable);
                }
                (self.session(id)?, None)
            }
            SessionTarget::Create(target) | SessionTarget::ScopedCreate { target, .. } => {
                if request.after.is_some() || request.access != AttachAccess::AcquireController {
                    return Err(ServerError::InvalidFrame(
                        "invalid initial session attachment".into(),
                    ));
                }
                self.create_session(connection, &request, target, clock, &mut barrier)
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
        drop(pin); // A replay may release its generation only after binding.
        release(&mut barrier);
        Ok(Response::Attached(response))
    }

    async fn create_session(
        &self,
        connection: &ConnectionContext,
        request: &AttachRequest<D>,
        target: &D::SessionTarget,
        clock: &RequestClock,
        barrier: &mut Option<AdmissionBarrier>,
    ) -> Result<(Arc<Session<D>>, Option<Arc<LiveCreate>>), ServerError> {
        let key = OperationKey::new(
            connection.principal().clone(),
            D::session_target_resource(target),
            request.invocation.clone(),
        );
        let evidence = match &request.target {
            SessionTarget::ScopedCreate { evidence, .. } if self.journal.is_none() => {
                Some(evidence)
            }
            SessionTarget::ScopedCreate { .. } => return Err(ServerError::CapabilityRequired),
            SessionTarget::Create(_) => None,
            SessionTarget::Existing(_) => return Err(ServerError::InvalidDurableBinding),
        };
        let (receipt, pin, reservation, slot, task_slot) = {
            let mut state = self
                .bootstrap
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let now = clock.now()?;
            connection.check_live(now)?;
            if !connection.admits_at(now) {
                return Err(ServerError::Forbidden);
            }
            let pin = state.pin(connection.principal(), target, evidence)?;
            let key = match &pin {
                Some(live) => key.in_lifetime(live.lifetime),
                None => key,
            };
            let receipt = OperationReceipt::new(&Request::Attach(request.clone()), key)?;
            let expiry = now
                .checked_sub(self.retention_millis)
                .ok_or(ServerError::InvalidDurableBinding)?;
            state
                .receipts
                .expire_unless(expiry, |key, _| key.lifetime().is_some());
            let retry = match state.receipts.inspect(&receipt.key, &receipt.fingerprint)? {
                Some(Admission::Recorded { outcome, .. }) => {
                    let id = outcome
                        .as_ref()
                        .map_err(|error| ServerError::Wire(error.clone()))?;
                    return Ok((self.recorded_session(id)?, pin));
                }
                Some(Admission::InFlight) => return Err(ServerError::OperationInFlight),
                Some(Admission::Conflict) => return Err(ServerError::IdempotencyConflict),
                Some(Admission::Indeterminate) if pin.is_some() => {
                    return Err(ServerError::Indeterminate)
                }
                Some(Admission::Indeterminate) => true,
                None => false,
                Some(Admission::Reserved(_)) => return Err(ServerError::InvalidDurableBinding),
            };
            let slot = self.reserve_created_session()?;
            let task_slot = self.tasks.reserve()?;
            let decision = if retry {
                state
                    .receipts
                    .retry_indeterminate(&receipt.key, &receipt.fingerprint)?
            } else {
                state.receipts.admit(&receipt.key, &receipt.fingerprint)?
            };
            match decision {
                Admission::Reserved(value) => (receipt, pin, value, slot, task_slot),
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
        let target = target.clone();
        let clock = *clock;
        let worker_pin = pin.clone();
        let worker = self.tasks.spawn(task_slot, async move {
            release(&mut barrier);
            let id = match runtime.sessions().create(&context, &target).await {
                Ok(id) => id,
                Err(error) if worker_pin.is_some() => {
                    return match crate::effects::EffectFailure::from(error) {
                        crate::effects::EffectFailure::Rejected(reason)
                        | crate::effects::EffectFailure::Pending(reason) => {
                            pending.complete(Err(reason.clone()), clock.now()?)?;
                            Err(ServerError::Wire(reason))
                        }
                        crate::effects::EffectFailure::Indeterminate(reason) => {
                            Err(ServerError::Wire(reason))
                        }
                    };
                }
                Err(error) => return Err(error.into()),
            };
            let session = slot.materialize(&id)?;
            pending.complete(Ok(id), clock.now()?)?;
            drop(worker_pin);
            Ok::<_, ServerError>(session)
        })?;
        let session = worker.await.map_err(|_| ServerError::Indeterminate)??;
        Ok((session, pin))
    }

    fn bind_session(
        &self,
        connection: &ConnectionContext,
        session: &Arc<Session<D>>,
        request: AttachRequest<D>,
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
        session: &Session<D>,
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

struct BootstrapReservation<D: Domain> {
    registry: Arc<Mutex<Bootstrap<D>>>,
    reservation: Option<Reservation<D::Resource>>,
}

impl<D: Domain> BootstrapReservation<D> {
    fn complete(
        mut self,
        outcome: Result<SessionId, ProtocolError>,
        now_millis: i64,
    ) -> Result<(), ServerError> {
        let accepted = outcome.is_ok();
        let reservation = self
            .reservation
            .as_ref()
            .ok_or(ServerError::Indeterminate)?;
        self.registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .receipts
            .settle(reservation, outcome, accepted, now_millis)?;
        self.reservation = None;
        Ok(())
    }
}

impl<D: Domain> Drop for BootstrapReservation<D> {
    fn drop(&mut self) {
        if let Some(reservation) = self.reservation.take() {
            self.registry
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .receipts
                .abandon(reservation);
        }
    }
}
