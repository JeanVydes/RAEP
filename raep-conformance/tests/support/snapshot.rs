//! Single-transaction snapshot mutations. A rejected change is never persisted.
use super::*;

#[derive(Debug, Default, Serialize, Deserialize)]
pub(super) struct Snapshot {
    pub sessions: BTreeMap<String, Session>,
    pub leases: BTreeMap<String, OwnershipLease>,
    pub next_fence: u64,
}

impl Snapshot {
    pub fn session(
        &mut self,
        id: &SessionId,
        token: u64,
    ) -> Result<&mut Session, DurableStorageError> {
        fence(self, id.as_str(), token)?;
        Ok(self.sessions.entry(id.to_string()).or_default())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Session {
    stream: StreamId,
    entries: Vec<JournalEntry>,
    operations: Vec<Operation>,
    executions: BTreeMap<ExecutionId, PendingExecution>,
}
impl Default for Session {
    fn default() -> Self {
        Self {
            stream: StreamId::generate(),
            entries: vec![],
            operations: vec![],
            executions: BTreeMap::new(),
        }
    }
}
#[derive(Debug, Serialize, Deserialize)]
struct Operation {
    key: OperationKey,
    fingerprint: Fingerprint,
    state: Status,
    input: Option<(raep_types::Message, raep_types::CapabilitySet)>,
    contract: Option<raep_types::OperationContractId>,
}
#[derive(Debug, Serialize, Deserialize)]
enum Status {
    InFlight,
    Indeterminate,
    Terminal {
        outcome: Box<Response>,
        recorded_at: i64,
    },
}
fn integrity(msg: &str) -> DurableStorageError {
    DurableStorageError::Integrity(msg.into())
}
impl Session {
    pub fn contains(&self, key: &OperationKey) -> bool {
        self.operations.iter().any(|r| &r.key == key)
    }
    pub fn high_water(&self) -> u64 {
        self.entries.last().map_or(0, JournalEntry::sequence)
    }
    pub fn append(&mut self, entry: JournalEntry) -> Result<(), DurableStorageError> {
        entry.validate()?;
        if entry.stream() != &self.stream {
            return Err(integrity("wrong stream"));
        }
        let expected = self
            .high_water()
            .checked_add(1)
            .ok_or_else(|| integrity("sequence exhausted"))?;
        if entry.sequence() != expected {
            return Err(DurableStorageError::NonContiguous {
                sequence: entry.sequence(),
                expected,
            });
        }
        if let Some(id) = entry.envelope.message.execution() {
            if let Some(run) = self.executions.get_mut(id) {
                if entry.operation.as_ref().is_some_and(|key| *key != run.key) {
                    return Err(integrity("admission key mismatch"));
                }
                let cursor = entry
                    .cursor
                    .as_ref()
                    .ok_or_else(|| integrity("missing host cursor"))?;
                run.advance(&entry.envelope.message, cursor)?;
                if entry.envelope.message.is_terminal() {
                    self.executions.remove(id);
                }
            } else {
                return Err(integrity("execution not pending"));
            }
        }
        self.entries.push(entry);
        Ok(())
    }
    pub fn reserve(
        &mut self,
        r: &OperationReservation,
    ) -> Result<DurableAdmission, DurableStorageError> {
        if r.retention_millis <= 0 {
            return Err(integrity("nonpositive retention"));
        }
        let cutoff = r.now_millis.saturating_sub(r.retention_millis);
        self.operations.retain(|record| {
            self.executions.values().any(|run| run.key == record.key)
                || !matches!(record.state,Status::Terminal{recorded_at,..} if recorded_at<cutoff)
        });
        if let Some(record) = self.operations.iter_mut().find(|op| op.key == r.key) {
            if record.fingerprint != r.fingerprint {
                return Ok(DurableAdmission::Conflict);
            }
            return Ok(match &record.state {
                Status::InFlight => DurableAdmission::InFlight,
                Status::Indeterminate if r.retry_with_stable_key => {
                    record.state = Status::InFlight;
                    DurableAdmission::Reserved
                }
                Status::Indeterminate => DurableAdmission::Indeterminate,
                Status::Terminal { outcome, .. } => DurableAdmission::Replayed {
                    outcome: outcome.as_ref().clone(),
                },
            });
        }
        if self.operations.len() >= 4096 {
            return Err(DurableStorageError::Capacity { max: 4096 });
        }
        let (input, contract) = match &r.intent {
            OperationIntent::Submission { input, negotiated } => {
                (Some((input.as_ref().clone(), negotiated.clone())), None)
            }
            OperationIntent::Command => (None, None),
            OperationIntent::Invocation { contract } => (None, Some(contract.clone())),
        };
        self.operations.push(Operation {
            key: r.key.clone(),
            fingerprint: r.fingerprint.clone(),
            state: Status::InFlight,
            input,
            contract,
        });
        Ok(DurableAdmission::Reserved)
    }
    fn operation(
        &mut self,
        key: &OperationKey,
        fingerprint: &Fingerprint,
    ) -> Result<&mut Operation, DurableStorageError> {
        self.operations
            .iter_mut()
            .find(|op| {
                &op.key == key
                    && &op.fingerprint == fingerprint
                    && !matches!(op.state, Status::Terminal { .. })
            })
            .ok_or_else(|| integrity("no matching open reservation"))
    }
    pub fn interrupt(
        &mut self,
        key: &OperationKey,
        fingerprint: &Fingerprint,
    ) -> Result<(), DurableStorageError> {
        self.operation(key, fingerprint)?.state = Status::Indeterminate;
        Ok(())
    }

    pub fn settle(
        &mut self,
        key: &OperationKey,
        fingerprint: &Fingerprint,
        outcome: &Response,
        recorded_at: i64,
    ) -> Result<(), DurableStorageError> {
        let operation = self.operation(key, fingerprint)?;
        if matches!(outcome, Response::Accepted(_)) && operation.input.is_none() {
            return Err(integrity("no submitted input"));
        }
        if operation.input.is_some()
            && !matches!(outcome, Response::Accepted(_) | Response::Rejected(_))
        {
            return Err(integrity("submission requires admission or rejection"));
        }
        operation.input = None;
        operation.state = Status::Terminal {
            outcome: Box::new(outcome.clone()),
            recorded_at,
        };
        let started = match outcome {
            Response::Accepted(value) => Some((value.execution.clone(), None)),
            Response::Invoked(raep_types::InvocationOutcome::Started(id)) => Some((
                id.clone(),
                Some(
                    operation
                        .contract
                        .clone()
                        .ok_or_else(|| integrity("missing operation contract"))?,
                ),
            )),
            _ => None,
        };
        if let Some((id, contract)) = started {
            let run = PendingExecution {
                execution_id: id.clone(),
                key: key.clone(),
                cursor: None,
                output_cursor: None,
                last_lifecycle: None,
                contract,
            };
            if self.executions.insert(id, run).is_some() {
                return Err(integrity("already accepted"));
            }
        }
        Ok(())
    }
    pub fn pending(&self, max: usize) -> Result<PendingWork, DurableStorageError> {
        if self.executions.len() > max {
            return Err(DurableStorageError::RecoveryLimit { max });
        }
        let mut submissions = vec![];
        for op in &self.operations {
            if let Some((input, negotiated)) = &op.input {
                if submissions.len() >= max {
                    return Err(DurableStorageError::RecoveryLimit { max });
                }
                submissions.push(PendingSubmission {
                    key: op.key.clone(),
                    fingerprint: op.fingerprint.clone(),
                    input: input.clone(),
                    negotiated: negotiated.clone(),
                });
            }
        }
        Ok(PendingWork {
            executions: self.executions.values().cloned().collect(),
            submissions,
        })
    }
    pub fn recover(
        &mut self,
        max_entries: usize,
        max_bytes: usize,
        max_operations: usize,
    ) -> Result<JournalRecovery, DurableStorageError> {
        if [max_entries, max_bytes, max_operations].contains(&0) {
            return Err(DurableStorageError::RecoveryLimit { max: 0 });
        }
        if self.operations.len() > max_operations {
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
