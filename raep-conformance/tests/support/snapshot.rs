//! Single-transaction snapshot mutations. A rejected change is never persisted.
use super::*;
mod close;
mod recovery;
const MAX_OPERATIONS: usize = 4096;

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Snapshot {
    pub domain: DomainIdentity,
    pub sessions: BTreeMap<String, Session>,
    pub leases: BTreeMap<String, OwnershipLease>,
    pub next_fence: u64,
}

impl Default for Snapshot {
    fn default() -> Self {
        Self {
            domain: ReferenceDomain::identity().unwrap(),
            sessions: BTreeMap::new(),
            leases: BTreeMap::new(),
            next_fence: 0,
        }
    }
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
    entries: Vec<JournalEntry<ReferenceDomain>>,
    interactions: raep_ports::InteractionLedger<ReferenceDomain>,
    operations: Vec<Operation>,
    executions: BTreeMap<ExecutionId, PendingExecution<ReferenceDomain>>,
}
impl Default for Session {
    fn default() -> Self {
        Self {
            stream: StreamId::generate(),
            entries: vec![],
            interactions: raep_ports::InteractionLedger::default(),
            operations: vec![],
            executions: BTreeMap::new(),
        }
    }
}
#[derive(Debug, Serialize, Deserialize)]
struct Operation {
    key: OperationKey<ReferenceResource>,
    fingerprint: Fingerprint,
    state: Status,
    close: Option<(u64, i64)>,
    input: Option<(Message, CapabilitySet)>,
    contract: Option<raep_reference::OperationContractId>,
    interaction: Option<raep_reference::InteractionId>,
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
    pub fn contains(&self, key: &OperationKey<ReferenceResource>) -> bool {
        self.operations.iter().any(|r| &r.key == key)
    }
    pub fn high_water(&self) -> u64 {
        self.entries.last().map_or(0, JournalEntry::sequence)
    }
    pub fn append(
        &mut self,
        entry: JournalEntry<ReferenceDomain>,
    ) -> Result<(), DurableStorageError> {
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
        self.interactions
            .observe(&entry.envelope.message, MAX_OPERATIONS)?;
        self.entries.push(entry);
        Ok(())
    }
    pub fn reserve(
        &mut self,
        r: &OperationReservation<ReferenceDomain>,
        token: u64,
    ) -> Result<DurableAdmission<ReferenceDomain>, DurableStorageError> {
        if matches!(r.intent, OperationIntent::Close)
            && (r.key.resource() != &ResourceRef::Session(r.session.clone())
                || r.retry_with_stable_key)
        {
            return Err(integrity("invalid close reservation"));
        }
        if r.retention_millis <= 0 {
            return Err(integrity("nonpositive retention"));
        }
        if let Some(classification) = self.classify_close(r) {
            return Ok(classification);
        }

        self.operations.retain(|record| {
            self.executions.values().any(|run| run.key == record.key)
                || !matches!(record.state,Status::Terminal{recorded_at,..} if recorded_at < r.now_millis.saturating_sub(record.close.map_or(r.retention_millis, |(_, original)| original)))
        });
        if let Some(record) = self.operations.iter_mut().find(|op| op.key == r.key) {
            if record.fingerprint != r.fingerprint {
                return Ok(DurableAdmission::Conflict);
            }
            return Ok(match &record.state {
                Status::InFlight => DurableAdmission::InFlight,
                Status::Indeterminate
                    if r.retry_with_stable_key && record.interaction.is_none() =>
                {
                    if !r.allow_effect {
                        return Ok(DurableAdmission::EffectLimit);
                    }
                    record.state = Status::InFlight;
                    DurableAdmission::Reclaimed
                }
                Status::Indeterminate => DurableAdmission::Indeterminate,
                Status::Terminal { outcome, .. } => DurableAdmission::Replayed {
                    outcome: outcome.clone(),
                },
            });
        }
        if !r.allow_effect {
            return Ok(DurableAdmission::EffectLimit);
        }
        if self.operations.len() >= MAX_OPERATIONS {
            return Err(DurableStorageError::Capacity {
                max: MAX_OPERATIONS,
            });
        }
        let (input, contract, interaction) = match &r.intent {
            OperationIntent::RespondInteraction {
                interaction,
                answer,
            } => {
                if let Err(reason) =
                    self.interactions
                        .claim(&r.key, interaction, answer, r.now_millis)
                {
                    return Ok(DurableAdmission::InteractionDenied(reason));
                }
                (None, None, Some(interaction.clone()))
            }
            OperationIntent::Submission { input, negotiated } => (
                Some((input.as_ref().clone(), negotiated.clone())),
                None,
                None,
            ),
            OperationIntent::Command | OperationIntent::Close => (None, None, None),
            OperationIntent::Invocation { contract } => (None, Some(contract.clone()), None),
        };
        self.operations.push(Operation {
            key: r.key.clone(),
            fingerprint: r.fingerprint.clone(),
            state: Status::InFlight,
            close: matches!(r.intent, OperationIntent::Close)
                .then_some((token, r.retention_millis)),
            input,
            contract,
            interaction,
        });
        Ok(DurableAdmission::Fresh)
    }
    fn operation(
        &mut self,
        key: &OperationKey<ReferenceResource>,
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
        key: &OperationKey<ReferenceResource>,
        fingerprint: &Fingerprint,
    ) -> Result<(), DurableStorageError> {
        self.operation(key, fingerprint)?.state = Status::Indeterminate;
        Ok(())
    }

    pub fn settle(
        &mut self,
        key: &OperationKey<ReferenceResource>,
        fingerprint: &Fingerprint,
        outcome: &Response,
        timing: (i64, u64),
    ) -> Result<(), DurableStorageError> {
        let (recorded_at, token) = timing;
        self.reject_generic_close(key, outcome, token)?;
        match self.operation(key, fingerprint)?.interaction.clone() {
            Some(id) => self.interactions.settle(key, &id, outcome)?,
            None if matches!(outcome, Response::InteractionReceived(_)) => {
                return Err(integrity("no matching interaction claim"))
            }
            None => {}
        }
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
            Response::Invoked(raep_reference::InvocationOutcome::Started(id)) => Some((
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
            let run = PendingExecution::<ReferenceDomain> {
                domain: ReferenceDomain::identity().unwrap(),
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
}
