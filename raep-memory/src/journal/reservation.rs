use super::*;
fn admission<D: Domain>(record: &OperationRecord<D>) -> DurableAdmission<D> {
    if let OperationState::Terminal(outcome) = &record.state {
        DurableAdmission::Replayed {
            outcome: outcome.clone(),
        }
    } else if matches!(record.state, OperationState::InFlight) {
        DurableAdmission::InFlight
    } else {
        DurableAdmission::Indeterminate
    }
}

fn expire_terminal_operations<D: Domain>(
    state: &mut State<D>,
    resource: &str,
    now: i64,
    retention: i64,
) -> Result<(), DurableStorageError> {
    if retention <= 0 {
        return Err(DurableStorageError::Backend(
            "operation retention must be positive".to_owned(),
        ));
    }

    let pending: std::collections::BTreeSet<_> = state
        .pending_executions
        .get(resource)
        .into_iter()
        .flat_map(|runs| runs.values())
        .map(|run| &run.key)
        .collect();
    let expired: Vec<_> = state
        .operations
        .iter()
        .filter(|(key, record)| {
            record.session.as_str() == resource
                && !pending.contains(*key)
                && matches!(record.state, OperationState::Terminal(_))
                && record.recorded_at_millis.is_some_and(|time| {
                    time < now
                        .saturating_sub(record.close.map_or(retention, |(_, original)| original))
                })
        })
        .map(|(key, _)| key.clone())
        .collect();
    for key in expired {
        state.operations.remove(&key);
        state.pending_submissions.remove(&key);
    }
    Ok(())
}

impl<D: Domain> State<D> {
    pub(super) fn reserve(
        &mut self,
        reservation: &OperationReservation<D>,
        max_operations: usize,
        fencing_token: u64,
    ) -> Result<DurableAdmission<D>, DurableStorageError> {
        if reservation.retention_millis <= 0 {
            return Err(DurableStorageError::Backend(
                "operation retention must be positive".to_owned(),
            ));
        }
        let key = &reservation.key;
        let fingerprint = &reservation.fingerprint;
        let close = if matches!(reservation.intent, OperationIntent::Close) {
            if key.resource() != &raep_types::ResourceRef::Session(reservation.session.clone())
                || reservation.retry_with_stable_key
            {
                return Err(DurableStorageError::Integrity(
                    "invalid close reservation".into(),
                ));
            }
            Some((fencing_token, reservation.retention_millis))
        } else {
            None
        };
        if let Some(record) = self.operations.get(key) {
            if record.close.is_some() || close.is_some() {
                if record.close.is_some() != close.is_some()
                    || record.session != reservation.session
                    || &record.fingerprint != fingerprint
                {
                    return Ok(DurableAdmission::Conflict);
                }
                if let Some((_, retention)) = record.close {
                    if let Some(at) = record.recorded_at_millis {
                        if at < reservation.now_millis.saturating_sub(retention) {
                            self.operations.remove(key);
                            return Ok(DurableAdmission::EffectLimit);
                        }
                        if at > reservation.now_millis {
                            return Ok(DurableAdmission::EffectLimit);
                        }
                    }
                }
                return Ok(admission(record));
            }
        }
        expire_terminal_operations(
            self,
            reservation.session.as_str(),
            reservation.now_millis,
            reservation.retention_millis,
        )?;
        if let Some(record) = self.operations.get_mut(key) {
            if record.session != reservation.session || &record.fingerprint != fingerprint {
                return Ok(DurableAdmission::Conflict);
            }
            if reservation.retry_with_stable_key
                && record.interaction.is_none()
                && matches!(&record.state, OperationState::Indeterminate)
            {
                if !reservation.allow_effect {
                    return Ok(DurableAdmission::EffectLimit);
                }
                record.state = OperationState::InFlight;
                record.recorded_at_millis = None;
                return Ok(DurableAdmission::Reclaimed);
            }
            return Ok(admission(record));
        }
        if !reservation.allow_effect {
            return Ok(DurableAdmission::EffectLimit);
        }
        let count = self
            .operations
            .values()
            .filter(|record| record.session == reservation.session)
            .count();
        if count >= max_operations {
            return Err(DurableStorageError::Capacity {
                max: max_operations,
            });
        }
        let interaction = if let OperationIntent::RespondInteraction {
            interaction,
            answer,
        } = &reservation.intent
        {
            let Some(ledger) = self.interactions.get_mut(reservation.session.as_str()) else {
                return Ok(DurableAdmission::InteractionDenied(
                    raep_ports::InteractionDenial::NotFound,
                ));
            };
            if let Err(denial) = ledger.claim(key, interaction, answer, reservation.now_millis) {
                return Ok(DurableAdmission::InteractionDenied(denial));
            }
            Some(interaction.clone())
        } else {
            None
        };
        self.operations.insert(
            key.clone(),
            OperationRecord {
                session: reservation.session.clone(),
                interaction,
                close,
                contract: match &reservation.intent {
                    OperationIntent::Invocation { contract } => Some(contract.clone()),
                    OperationIntent::RespondInteraction { .. }
                    | OperationIntent::Close
                    | OperationIntent::Command
                    | OperationIntent::Submission { .. } => None,
                },
                fingerprint: fingerprint.clone(),
                state: OperationState::InFlight,
                recorded_at_millis: None,
            },
        );
        if let OperationIntent::Submission { input, negotiated } = &reservation.intent {
            self.pending_submissions.insert(
                key.clone(),
                PendingSubmission {
                    domain: D::identity().map_err(|_| {
                        DurableStorageError::Integrity("invalid domain identity".into())
                    })?,
                    key: key.clone(),
                    fingerprint: fingerprint.clone(),
                    input: input.as_ref().clone(),
                    negotiated: negotiated.clone(),
                },
            );
        }
        Ok(DurableAdmission::Fresh)
    }
}
