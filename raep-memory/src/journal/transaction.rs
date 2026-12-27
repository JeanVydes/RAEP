use super::*;

// Stage only the session's bounded challenge projection. Publish after all
// fallible pending-execution checks, under the very same journal lock.
pub(crate) fn project_interactions<D: Domain>(
    state: &State<D>,
    entry: &JournalEntry<D>,
    limit: usize,
) -> Result<Option<InteractionLedger<D>>, DurableStorageError> {
    let event = &entry.envelope.message;
    if !matches!(event, raep_types::Event::Interaction(_)) && !event.is_terminal() {
        return Ok(None);
    }
    let mut ledger = state
        .interactions
        .get(entry.session().as_str())
        .cloned()
        .unwrap_or_default();
    ledger.observe(event, limit)?;
    Ok(Some(ledger))
}

pub(crate) fn check_append<D: Domain>(
    state: &State<D>,
    entry: &JournalEntry<D>,
    token: u64,
) -> Result<(), DurableStorageError> {
    entry.validate()?;
    let session = entry.session().as_str();
    ensure_fence(state, session, token)?;
    if state
        .streams
        .get(session)
        .is_some_and(|s| s != entry.stream())
    {
        return Err(DurableStorageError::Integrity("stream changed".into()));
    }
    let expected = expected_sequence(state, session)?;
    if entry.sequence() != expected {
        return Err(DurableStorageError::NonContiguous {
            sequence: entry.sequence(),
            expected,
        });
    }
    Ok(())
}

pub(crate) fn append_validated<D: Domain>(
    state: &mut State<D>,
    entry: JournalEntry<D>,
    max_entries: usize,
) {
    let session = entry.session().as_str().to_owned();
    state
        .streams
        .entry(session.clone())
        .or_insert_with(|| entry.stream().clone());
    state.high_water.insert(session.clone(), entry.sequence());
    let log = state.entries.entry(session).or_default();
    log.push(entry);
    if let Some(excess) = log.len().checked_sub(max_entries) {
        log.drain(..excess);
    }
}

pub(crate) fn apply_observation<D: Domain>(
    state: &mut State<D>,
    entry: &JournalEntry<D>,
) -> Result<(), DurableStorageError> {
    let Some(execution) = entry.envelope.message.execution() else {
        return Ok(());
    };
    let session = entry.session().as_str();
    let Some(pending) = state
        .pending_executions
        .get_mut(session)
        .and_then(|items| items.get_mut(execution))
    else {
        return Err(DurableStorageError::Integrity(
            "execution has no pending receipt".into(),
        ));
    };
    if entry
        .operation
        .as_ref()
        .is_some_and(|key| key != &pending.key)
    {
        return Err(DurableStorageError::Integrity(
            "observation changed its invocation".into(),
        ));
    }
    let cursor = entry.cursor.as_ref().ok_or_else(|| {
        DurableStorageError::Integrity("host observation lacks a checkpoint".into())
    })?;
    pending.advance(&entry.envelope.message, cursor)?;
    if entry.envelope.message.is_terminal() {
        if let Some(index) = state.pending_executions.get_mut(session) {
            index.remove(execution);
        }
        state
            .pending_acks
            .entry(session.to_owned())
            .or_default()
            .insert(execution.clone(), cursor.clone());
    }
    Ok(())
}

pub(crate) fn list_pending_acks<D: Domain>(
    state: &State<D>,
    session: &str,
) -> Vec<PendingObservationAck> {
    state
        .pending_acks
        .get(session)
        .into_iter()
        .flat_map(|items| items.iter())
        .map(|(execution_id, cursor)| PendingObservationAck {
            execution_id: execution_id.clone(),
            cursor: cursor.clone(),
        })
        .collect()
}

pub(crate) fn clear_ack_state<D: Domain>(
    state: &mut State<D>,
    session: &str,
    execution: &ExecutionId,
    cursor: &ObservationCursor,
) {
    let empty = if let Some(items) = state.pending_acks.get_mut(session) {
        if items.get(execution) == Some(cursor) {
            items.remove(execution);
        }
        items.is_empty()
    } else {
        false
    };
    if empty {
        state.pending_acks.remove(session);
    }
}

pub(crate) fn validate_record<'a, D: Domain>(
    state: &'a State<D>,
    session: &SessionId,
    key: &OperationKey<D::Resource>,
    fingerprint: &Fingerprint,
) -> Result<&'a OperationRecord<D>, DurableStorageError> {
    state
        .operations
        .get(key)
        .filter(|record| {
            &record.session == session
                && &record.fingerprint == fingerprint
                && !matches!(record.state, OperationState::Terminal(_))
        })
        .ok_or_else(|| {
            DurableStorageError::Integrity("missing, settled or mismatched reservation".into())
        })
}

pub(crate) fn settle<D: Domain>(
    state: &mut State<D>,
    session: &SessionId,
    key: &OperationKey<D::Resource>,
    fingerprint: &Fingerprint,
    outcome: &Response<D>,
    timestamp_and_capacity: (i64, usize),
    entry: Option<&JournalEntry<D>>,
) -> Result<(), DurableStorageError> {
    let (at, max_operations) = timestamp_and_capacity;
    let record = validate_record(state, session, key, fingerprint)?;
    if entry.is_some() && (record.close.is_some() || matches!(outcome, Response::Closed(_))) {
        return Err(DurableStorageError::Integrity(
            "close receipt cannot append an event".into(),
        ));
    }
    let mut projection = entry
        .map(|e| project_interactions(state, e, max_operations))
        .transpose()?
        .flatten();
    if let Some(id) = &record.interaction {
        let ledger = projection.get_or_insert_with(|| {
            state
                .interactions
                .get(session.as_str())
                .cloned()
                .unwrap_or_default()
        });
        ledger.settle(key, id, outcome)?;
    } else if matches!(outcome, Response::InteractionReceived(_)) {
        return Err(DurableStorageError::Integrity(
            "interaction receipt without claim".into(),
        ));
    }
    let prepared = state.pending_submissions.contains_key(key);
    let accepted = match outcome {
        Response::Accepted(accepted) if prepared => Some(&accepted.execution),
        Response::Invoked(InvocationOutcome::Started(execution)) if record.contract.is_some() => {
            Some(execution)
        }
        Response::Accepted(_) | Response::Invoked(InvocationOutcome::Started(_)) => {
            return Err(DurableStorageError::Integrity(
                "receipt has no matching intent".into(),
            ))
        }
        Response::Rejected(_) => None,
        _ if prepared => {
            return Err(DurableStorageError::Integrity(
                "submission requires execution or rejection".into(),
            ))
        }
        _ => None,
    };
    let contract = record.contract.clone();
    if let Some(execution) = accepted {
        let mut pending = PendingExecution {
            domain: D::identity()
                .map_err(|_| DurableStorageError::Integrity("invalid domain identity".into()))?,
            execution_id: execution.clone(),
            key: key.clone(),
            contract,
            cursor: None,
            output_cursor: None,
            last_lifecycle: None,
        };
        if let Some(event) = entry {
            event.validate_submission(key, outcome)?;
            let cursor = event.cursor.as_ref().ok_or_else(|| {
                DurableStorageError::Integrity("missing initial host checkpoint".into())
            })?;
            pending.advance(&event.envelope.message, cursor)?;
        }
        let index = state
            .pending_executions
            .entry(session.as_str().to_owned())
            .or_default();
        if index.contains_key(execution) {
            return Err(DurableStorageError::Integrity(
                "execution identity reused".into(),
            ));
        }
        if entry.is_some_and(|event| event.envelope.message.is_terminal()) {
            if let Some(cursor) = entry.and_then(|event| event.cursor.as_ref()) {
                state
                    .pending_acks
                    .entry(session.as_str().to_owned())
                    .or_default()
                    .insert(execution.clone(), cursor.clone());
            }
        } else {
            index.insert(execution.clone(), pending);
        }
    } else if let Some(event) = entry {
        apply_observation(state, event)?;
    }
    if let Some(ledger) = projection {
        state
            .interactions
            .insert(session.as_str().to_owned(), ledger);
    }
    state.pending_submissions.remove(key);
    if let Some(record) = state.operations.get_mut(key) {
        record.state = OperationState::Terminal(Box::new(outcome.clone()));
        record.recorded_at_millis = Some(at);
    }
    Ok(())
}

fn expected_sequence<D: Domain>(
    state: &State<D>,
    resource: &str,
) -> Result<u64, DurableStorageError> {
    state
        .high_water
        .get(resource)
        .copied()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| DurableStorageError::Integrity("journal sequence exhausted".to_owned()))
}

impl<D: Domain> MemoryJournal<D> {
    pub(super) fn lock(&self) -> std::sync::MutexGuard<'_, State<D>> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}
