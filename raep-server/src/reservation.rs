//! One reservation over a volatile or fenced durable session. The store is
//! the receipt authority for a durable session; the local registry is then
//! never consulted for operation admission.

use std::sync::Arc;

use raep_core::Reservation;
use raep_ports::{
    DurableAdmission, DurableSessionJournal, OperationIntent, OperationReservation,
    PendingExecution,
};
use raep_types::{AttachMode, AttachmentId, InvocationOutcome, OperationContractId, Response};

use crate::{
    admission::{Decision, OperationReceipt},
    connection::ConnectionContext,
    effects::EffectFailure,
    server::ProtocolServer,
    session::{PersistenceBinding, Session},
    ServerError,
};

/// An exact attachment verified at the ordered admission boundary, or
/// a prepared submission restored from the authenticated durable journal.
pub(crate) enum AdmissionAuthority<'a> {
    Current {
        connection: &'a ConnectionContext,
        attachment: &'a AttachmentId,
        generation: u64,
        controller_required: bool,
    },
    RecoveredSubmission,
}

pub(crate) enum AdmissionResult {
    Execute(AdmittedOperation),
    Replay(Response),
}

enum ReservationOwner {
    Volatile(Option<Reservation>),
    Durable {
        journal: Arc<dyn DurableSessionJournal>,
        fencing_token: u64,
    },
}

pub(crate) struct AdmittedOperation {
    pub(crate) receipt: OperationReceipt,
    session: Arc<Session>,
    owner: ReservationOwner,
}

impl ProtocolServer {
    pub(crate) async fn reserve_effect(
        &self,
        session: Arc<Session>,
        receipt: OperationReceipt,
        intent: OperationIntent,
        now_millis: i64,
        retry_with_stable_key: bool,
        authority: AdmissionAuthority<'_>,
    ) -> Result<AdmissionResult, ServerError> {
        if self.journal.is_some() {
            self.prepare_session(&session).await?;
        }
        // Controller replacement takes this same permit. Authority is granted
        // here before persisting an intent that can later trigger recovery.
        let _lane = session
            .delivery_permit()
            .await
            .map_err(|_| ServerError::SessionClosed)?;
        let now_millis = now_millis.max(crate::control::wall_millis()?);
        match authority {
            AdmissionAuthority::Current {
                connection,
                attachment,
                generation,
                controller_required,
            } => {
                self.validate_connection(connection, now_millis)?;
                let state = session.state();
                let mode = state
                    .attachments
                    .mode_for_generation(attachment, connection.principal(), generation)
                    .ok_or(ServerError::NotAuthorizedAttachment)?;
                if controller_required && mode != AttachMode::Controller {
                    return Err(ServerError::NotAuthorizedAttachment);
                }
                if state.attachments.is_closed() {
                    return Err(ServerError::SessionClosed);
                }
            }
            AdmissionAuthority::RecoveredSubmission if self.journal.is_some() => {}
            AdmissionAuthority::RecoveredSubmission => {
                return Err(ServerError::InvalidDurableBinding)
            }
        }
        if let Some(journal) = &self.journal {
            let fencing_token = Self::fence(&session)?.ok_or(ServerError::InvalidDurableBinding)?;
            let result = journal
                .reserve_operation(
                    &OperationReservation {
                        session: session.id().clone(),
                        key: receipt.key.clone(),
                        fingerprint: receipt.fingerprint.clone(),
                        now_millis,
                        retention_millis: self.retention_millis,
                        intent,
                        retry_with_stable_key,
                    },
                    fencing_token,
                )
                .await?;
            return match result {
                DurableAdmission::Reserved => Ok(AdmissionResult::Execute(AdmittedOperation {
                    receipt,
                    session: session.clone(),
                    owner: ReservationOwner::Durable {
                        journal: journal.clone(),
                        fencing_token,
                    },
                })),
                DurableAdmission::Replayed { outcome } => Ok(AdmissionResult::Replay(outcome)),
                DurableAdmission::InFlight => Err(ServerError::OperationInFlight),
                DurableAdmission::Indeterminate => Err(ServerError::Indeterminate),
                DurableAdmission::Conflict => Err(ServerError::IdempotencyConflict),
            };
        }
        let decision = {
            let mut state = session.state();
            let expire_before = now_millis
                .checked_sub(self.retention_millis)
                .ok_or(ServerError::InvalidDurableBinding)?;
            let state = &mut *state;
            state.admission.expire(expire_before, &state.pending);
            match state.admission.admit(receipt)? {
                Decision::Indeterminate { receipt } if retry_with_stable_key => {
                    state.admission.retry_indeterminate(receipt)?
                }
                other => other,
            }
        };
        match decision {
            Decision::Execute(receipt, reservation) => {
                Ok(AdmissionResult::Execute(AdmittedOperation {
                    receipt,
                    session: session.clone(),
                    owner: ReservationOwner::Volatile(Some(reservation)),
                }))
            }
            Decision::Replay { outcome, .. } => Ok(AdmissionResult::Replay(outcome)),
            Decision::Duplicate => Err(ServerError::OperationInFlight),
            Decision::Indeterminate { .. } => Err(ServerError::Indeterminate),
        }
    }
}

impl AdmittedOperation {
    pub(crate) async fn settle(
        mut self,
        contract: Option<OperationContractId>,
        result: Result<Response, EffectFailure>,
        now: i64,
    ) -> Result<Response, ServerError> {
        let (outcome, indeterminate) = match result {
            Ok(response) => (response, false),
            Err(EffectFailure::Rejected(error)) => (Response::Rejected(error), false),
            Err(EffectFailure::Indeterminate(error)) => (Response::Rejected(error), true),
        };
        let _lane = self
            .session
            .delivery_permit()
            .await
            .map_err(|_| ServerError::Indeterminate)?;
        match &mut self.owner {
            ReservationOwner::Volatile(reservation) => {
                if indeterminate {
                    if let Some(reservation) = reservation.take() {
                        self.session.state().admission.abandon(reservation);
                    }
                } else {
                    let key = reservation.as_ref().ok_or(ServerError::Indeterminate)?;
                    self.session
                        .state()
                        .admission
                        .settle(key, outcome.clone(), now)?;
                    reservation.take();
                }
            }
            ReservationOwner::Durable {
                journal,
                fencing_token,
            } => {
                let result = if indeterminate {
                    journal
                        .mark_operation_indeterminate(
                            self.session.id(),
                            &self.receipt.key,
                            &self.receipt.fingerprint,
                            *fencing_token,
                        )
                        .await
                } else {
                    journal
                        .settle_operation(
                            self.session.id(),
                            &self.receipt.key,
                            &self.receipt.fingerprint,
                            &outcome,
                            now,
                            *fencing_token,
                        )
                        .await
                };
                if result.is_err() {
                    self.session.state().persistence = PersistenceBinding::ReloadRequired;
                    return Err(ServerError::Indeterminate);
                }
            }
        }
        if let Some(pending) = self.pending(contract, &outcome) {
            let mut state = self.session.state();
            if state.pending.contains_key(&pending.execution_id) {
                return Err(ServerError::Indeterminate);
            }
            state.pending.insert(pending.execution_id.clone(), pending);
        }
        self.session.wake();
        Ok(outcome)
    }

    fn pending(
        &self,
        contract: Option<OperationContractId>,
        outcome: &Response,
    ) -> Option<PendingExecution> {
        let execution = match outcome {
            Response::Accepted(accepted) => &accepted.execution,
            Response::Invoked(InvocationOutcome::Started(execution)) => execution,
            _ => return None,
        };
        Some(PendingExecution {
            contract,
            execution_id: execution.clone(),
            key: self.receipt.key.clone(),
            cursor: None,
            last_lifecycle: None,
            output_cursor: None,
        })
    }
}

impl Drop for AdmittedOperation {
    fn drop(&mut self) {
        if let ReservationOwner::Volatile(reservation) = &mut self.owner {
            if let Some(reservation) = reservation.take() {
                self.session.state().admission.abandon(reservation);
            }
        }
    }
}
