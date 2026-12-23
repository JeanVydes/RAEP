//! Recovery reads only a bounded replay suffix without reconstructing grants.
use super::*;
impl Session {
    pub fn pending(&self, max: usize) -> Result<PendingWork<ReferenceDomain>, DurableStorageError> {
        if self.executions.len() > max {
            return Err(DurableStorageError::RecoveryLimit { max });
        }
        let mut submissions = vec![];
        for op in &self.operations {
            if let Some((input, negotiated)) = &op.input {
                if submissions.len() >= max {
                    return Err(DurableStorageError::RecoveryLimit { max });
                }
                submissions.push(PendingSubmission::<ReferenceDomain> {
                    domain: ReferenceDomain::identity().unwrap(),
                    key: op.key.clone(),
                    fingerprint: op.fingerprint.clone(),
                    input: input.clone(),
                    negotiated: negotiated.clone(),
                });
            }
        }
        Ok(PendingWork::<ReferenceDomain> {
            executions: self.executions.values().cloned().collect(),
            submissions,
        })
    }
    pub fn recover(
        &mut self,
        max_entries: usize,
        max_bytes: usize,
        max_operations: usize,
    ) -> Result<JournalRecovery<ReferenceDomain>, DurableStorageError> {
        if [max_entries, max_bytes, max_operations].contains(&0) {
            return Err(DurableStorageError::RecoveryLimit { max: 0 });
        }
        if self.operations.len() > max_operations
            || self.interactions.unresolved_count() > max_operations
        {
            return Err(DurableStorageError::RecoveryLimit {
                max: max_operations,
            });
        }
        let pending = self.pending(max_operations)?;
        let mut entries = vec![];
        let mut remaining = max_bytes;
        for entry in self.entries.iter().rev().take(max_entries) {
            let size = serde_json::to_vec(&entry.envelope).map_err(backend)?.len();
            let Some(left) = remaining.checked_sub(size) else {
                if entries.is_empty() {
                    return Err(DurableStorageError::RecoveryLimit { max: max_bytes });
                }
                break;
            };
            remaining = left;
            entries.push(entry.clone());
        }
        entries.reverse();
        for op in &mut self.operations {
            if matches!(op.state, Status::InFlight) {
                op.state = Status::Indeterminate
            }
        }
        Ok(JournalRecovery {
            stream: self.stream.clone(),
            high_water: self.high_water(),
            entries,
            pending_executions: pending.executions,
            pending_submissions: pending.submissions,
        })
    }
}
