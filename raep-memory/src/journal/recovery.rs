use super::*;
impl<D: Domain> State<D> {
    pub(super) fn recover(
        &mut self,
        session: &str,
        max_entries: usize,
        max_bytes: usize,
        max_operations: usize,
    ) -> Result<JournalRecovery<D>, DurableStorageError> {
        let operation_count = self
            .operations
            .values()
            .filter(|r| r.session.as_str() == session)
            .count();
        if operation_count > max_operations
            || self
                .interactions
                .get(session)
                .is_some_and(|i| i.unresolved_count() > max_operations)
        {
            return Err(DurableStorageError::RecoveryLimit {
                max: max_operations,
            });
        }
        // Snapshot by session and key before changing any operation state.
        let pending = self.pending_work(session, max_operations)?;
        let high_water = self.high_water.get(session).copied().unwrap_or(0);
        let mut entries = Vec::new();
        let mut bytes = 0usize;
        let selected = self.entries.get(session).map_or_else(Vec::new, |entries| {
            entries.iter().rev().take(max_entries).collect::<Vec<_>>()
        });

        for entry in selected {
            let size = serde_json::to_vec(&entry.envelope)
                .map_err(|error| DurableStorageError::Integrity(error.to_string()))?
                .len();
            let total = bytes
                .checked_add(size)
                .ok_or(DurableStorageError::RecoveryLimit { max: max_bytes })?;
            if total > max_bytes {
                if entries.is_empty() {
                    return Err(DurableStorageError::RecoveryLimit { max: max_bytes });
                }
                break;
            }
            bytes = total;
            entries.push(entry.clone());
        }
        entries.reverse();
        let stream = self
            .streams
            .entry(session.to_owned())
            .or_insert_with(StreamId::generate)
            .clone();
        for record in self
            .operations
            .values_mut()
            .filter(|r| r.session.as_str() == session)
        {
            if matches!(record.state, OperationState::InFlight) {
                record.state = OperationState::Indeterminate;
            }
        }
        Ok(JournalRecovery {
            stream,
            high_water,
            entries,
            pending_executions: pending.executions,
            pending_submissions: pending.submissions,
        })
    }

    pub(super) fn pending_work(
        &self,
        session: &str,
        max_operations: usize,
    ) -> Result<raep_ports::PendingWork<D>, DurableStorageError> {
        let executions = self.pending_executions.get(session);
        if executions.is_some_and(|items| items.len() > max_operations) {
            return Err(DurableStorageError::RecoveryLimit {
                max: max_operations,
            });
        }
        let mut pending = self.pending_submissions.values().filter(|item| {
            self.operations
                .get(&item.key)
                .is_some_and(|r| r.session.as_str() == session)
        });
        let submissions = pending.by_ref().take(max_operations).cloned().collect();
        if pending.next().is_some() {
            return Err(DurableStorageError::RecoveryLimit {
                max: max_operations,
            });
        }
        let executions = executions
            .into_iter()
            .flat_map(|items| items.values())
            .cloned()
            .collect();
        Ok(raep_ports::PendingWork {
            executions,
            submissions,
        })
    }
}
