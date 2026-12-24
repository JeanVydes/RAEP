//! Publish a receipt and its projections exactly once under ordered session ownership.
use super::{AdmittedOperation, ReservationOwner};
use crate::{bounds::ReplyLimit, effects::EffectFailure, session::PersistenceBinding, ServerError};
use raep_ports::PendingExecution;
use raep_types::{Domain, DomainIdentity, InvocationOutcome, OperationContractId, Response};

impl<D: Domain> AdmittedOperation<D> {
    pub(crate) async fn settle(
        mut self,
        contract: Option<OperationContractId>,
        reconcile: bool,
        result: Result<Response<D>, EffectFailure>,
        now: i64,
        reply: &ReplyLimit<D>,
    ) -> Result<Response<D>, ServerError> {
        let (outcome, mut indeterminate, reconcile_pending) = match result {
            Ok(response) => (response, false, false),
            Err(EffectFailure::Rejected(error)) => (Response::Rejected(error), false, false),
            Err(EffectFailure::Pending(error)) => (Response::Rejected(error), false, true),
            Err(EffectFailure::Indeterminate(error)) => (Response::Rejected(error), true, false),
        };
        let mut outcome = reply.check(outcome).unwrap_or_else(|| {
            indeterminate = true;
            Response::Rejected(ServerError::Indeterminate.protocol_error())
        });
        let _lane = self
            .session
            .delivery_permit()
            .await
            .map_err(|_| ServerError::Indeterminate)?;
        if self.session.state().epoch != self.epoch {
            return Err(ServerError::LostOwnership);
        }
        let domain = D::identity().map_err(|_| ServerError::Indeterminate)?;
        let mut pending = self.pending(domain, contract, &outcome);
        if pending.as_ref().is_some_and(|next| {
            self.observer.is_none()
                || self
                    .session
                    .state()
                    .pending
                    .contains_key(&next.execution_id)
        }) {
            // A host side effect might have happened. Never commit a success
            // for an execution identity we cannot bind to this operation.
            outcome = Response::Rejected(ServerError::Indeterminate.protocol_error());
            indeterminate = true;
            pending = None;
        }
        match &mut self.owner {
            ReservationOwner::Volatile(reservation) => {
                if indeterminate {
                    if let Some(reservation) = reservation.take() {
                        self.session.state().admission.abandon(reservation);
                    }
                } else {
                    let key = reservation.as_ref().ok_or(ServerError::Indeterminate)?;
                    let mut state = self.session.state();
                    let interactions = if let Some(id) = &self.interaction {
                        let mut next = state.interactions.clone();
                        next.settle(&self.receipt.key, id, &outcome)?;
                        Some(next)
                    } else {
                        None
                    };
                    if reconcile
                        && (reconcile_pending
                            || matches!(
                                &outcome,
                                Response::Invoked(InvocationOutcome::Returned(_))
                            ))
                    {
                        state.admission.settle_reconciled(key, now)?;
                    } else {
                        state.admission.settle(key, outcome.clone(), now)?;
                    }
                    if let Some(interactions) = interactions {
                        state.interactions = interactions;
                    }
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
                } else if self.close
                    && matches!(&outcome, Response::Closed(id) if id == self.session.id())
                {
                    match journal
                        .settle_closed(
                            self.session.id(),
                            &self.receipt.key,
                            &self.receipt.fingerprint,
                            now,
                            *fencing_token,
                        )
                        .await
                    {
                        Ok(raep_ports::CloseSettlement::Confirmed) => Ok(()),
                        Ok(raep_ports::CloseSettlement::RetiredExpired) => {
                            self.session.state().attachments.close();
                            self.session.wake();
                            return Err(ServerError::Indeterminate);
                        }
                        Err(error) => Err(error),
                    }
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
        let mut start = None;
        {
            let mut state = self.session.state();
            if !indeterminate && self.submission.is_some() {
                state.submissions.retain(|p| p.key != self.receipt.key);
            }
            if let Some(pending) = pending {
                let id = pending.execution_id.clone();
                state.watching.insert(id.clone());
                start = Some((self.observer.take().ok_or(ServerError::Indeterminate)?, id));
                state.pending.insert(pending.execution_id.clone(), pending);
            }
            if self.close {
                match &outcome {
                    Response::Closed(_) => state.attachments.close(),
                    Response::Rejected(_) if !indeterminate => state.attachments.cancel_close(),
                    _ => {}
                }
            }
        }
        if let Some((reservation, execution)) = start {
            reservation.start(&self.session, execution)?;
        }
        self.session.wake();
        Ok(outcome)
    }

    fn pending(
        &self,
        domain: DomainIdentity,
        contract: Option<OperationContractId>,
        outcome: &Response<D>,
    ) -> Option<PendingExecution<D>> {
        let execution = match outcome {
            Response::Accepted(accepted) => &accepted.execution,
            Response::Invoked(InvocationOutcome::Started(execution)) => execution,
            _ => return None,
        };
        Some(PendingExecution {
            domain,
            contract,
            execution_id: execution.clone(),
            key: self.receipt.key.clone(),
            cursor: None,
            last_lifecycle: None,
            output_cursor: None,
        })
    }
}

impl<D: Domain> Drop for AdmittedOperation<D> {
    fn drop(&mut self) {
        if self.starts_execution {
            let mut state = self.session.state();
            state.starting = state.starting.saturating_sub(1);
            drop(state);
            self.session.wake();
        }
        if let ReservationOwner::Volatile(reservation) = &mut self.owner {
            if let Some(reservation) = reservation.take() {
                self.session.state().admission.abandon(reservation);
            }
        }
    }
}
