use super::*;
impl State {
    pub(super) fn recover(
        &mut self,
        session: &str,
        max_entries: usize,
        max_bytes: usize,
        max_operations: usize,
    ) -> Result<JournalRecovery, DurableStorageError> {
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
            || self
                .pending_executions
                .get(session)
                .is_some_and(|i| i.len() > max_operations)
        {
            return Err(DurableStorageError::RecoveryLimit {
                max: max_operations,
            });
        }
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
        let pending_executions = self
            .pending_executions
            .get(session)
            .into_iter()
            .flat_map(|items| items.values())
            .take(max_operations)
            .cloned()
            .collect();
        let pending_submissions = self
            .pending_submissions
            .values()
            .filter(|item| {
                self.operations
                    .get(&item.key)
                    .is_some_and(|r| r.session.as_str() == session)
            })
            .take(max_operations)
            .cloned()
            .collect();
        Ok(JournalRecovery {
            stream,
            high_water,
            entries,
            pending_executions,
            pending_submissions,
        })
    }
    pub(super) fn pending_work(
        &self,
        session: &str,
        max_operations: usize,
    ) -> Result<raep_ports::PendingWork, DurableStorageError> {
        let executions = self
            .pending_executions
            .get(session)
            .into_iter()
            .flat_map(|items| items.values())
            .cloned()
            .collect::<Vec<_>>();
        let submissions = self
            .pending_submissions
            .values()
            .filter(|item| {
                self.operations
                    .get(&item.key)
                    .is_some_and(|r| r.session.as_str() == session)
            })
            .cloned()
            .collect::<Vec<_>>();
        if executions.len() > max_operations || submissions.len() > max_operations {
            return Err(DurableStorageError::RecoveryLimit {
                max: max_operations,
            });
        }
        Ok(raep_ports::PendingWork {
            executions,
            submissions,
        })
    }
}
