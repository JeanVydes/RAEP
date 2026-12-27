//! Checksummed checkpoint and WAL frame encoding for [`super::PersistentJournal`].

use std::collections::BTreeMap;

use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    DurableStorageError, InteractionLedger, JournalEntry, OwnershipLease, PendingExecution,
    PendingObservationAck, PendingSubmission,
};
use raep_types::{
    Domain, DomainIdentity, ExecutionId, InteractionId, OperationContractId, Response, SessionId,
    StreamId,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::journal::{OperationRecord, OperationState, State};

pub(super) const FORMAT_VERSION: u32 = 1;

#[derive(Serialize, Deserialize)]
#[serde(bound = "", deny_unknown_fields)]
pub(super) struct Snapshot<D: Domain> {
    interactions: BTreeMap<String, InteractionLedger<D>>,
    entries: BTreeMap<String, Vec<JournalEntry<D>>>,
    high_water: BTreeMap<String, u64>,
    streams: BTreeMap<String, StreamId>,
    pending_executions: BTreeMap<String, Vec<(ExecutionId, PendingExecution<D>)>>,
    #[serde(default)]
    pending_acks: BTreeMap<String, Vec<PendingObservationAck>>,
    pending_submissions: Vec<(OperationKey<D::Resource>, PendingSubmission<D>)>,
    operations: Vec<(OperationKey<D::Resource>, PersistedOperation<D>)>,
    leases: BTreeMap<String, OwnershipLease>,
    next_fence: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "", deny_unknown_fields)]
struct PersistedOperation<D: Domain> {
    session: SessionId,
    contract: Option<OperationContractId>,
    close: Option<(u64, i64)>,
    interaction: Option<InteractionId>,
    fingerprint: Fingerprint,
    state: PersistedOperationState<D>,
    recorded_at_millis: Option<i64>,
}

#[derive(Serialize, Deserialize)]
#[serde(
    bound = "",
    tag = "kind",
    content = "response",
    rename_all = "snake_case"
)]
enum PersistedOperationState<D: Domain> {
    InFlight,
    Indeterminate,
    Terminal(Box<Response<D>>),
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "", deny_unknown_fields)]
pub(super) struct Envelope<D: Domain> {
    pub(super) format_version: u32,
    pub(super) domain: DomainIdentity,
    pub(super) seq: u64,
    pub(super) sha256: String,
    pub(super) payload: String,
    #[serde(skip)]
    _marker: std::marker::PhantomData<fn() -> D>,
}

impl<D: Domain> Snapshot<D> {
    pub(super) fn from_state(state: &State<D>) -> Self {
        let pending_executions = state
            .pending_executions
            .iter()
            .map(|(session, items)| {
                (
                    session.clone(),
                    items.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                )
            })
            .collect();
        let pending_submissions = state
            .pending_submissions
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let operations = state
            .operations
            .iter()
            .map(|(k, record)| {
                let op_state = match &record.state {
                    OperationState::InFlight => PersistedOperationState::InFlight,
                    OperationState::Indeterminate => PersistedOperationState::Indeterminate,
                    OperationState::Terminal(response) => {
                        PersistedOperationState::Terminal(response.clone())
                    }
                };
                (
                    k.clone(),
                    PersistedOperation {
                        session: record.session.clone(),
                        contract: record.contract.clone(),
                        close: record.close,
                        interaction: record.interaction.clone(),
                        fingerprint: record.fingerprint.clone(),
                        state: op_state,
                        recorded_at_millis: record.recorded_at_millis,
                    },
                )
            })
            .collect();
        let pending_acks = state
            .pending_acks
            .iter()
            .map(|(session, items)| {
                let list = items
                    .iter()
                    .map(|(execution_id, cursor)| PendingObservationAck {
                        execution_id: execution_id.clone(),
                        cursor: cursor.clone(),
                    })
                    .collect();
                (session.clone(), list)
            })
            .collect();
        Self {
            interactions: state.interactions.clone(),
            entries: state.entries.clone(),
            high_water: state.high_water.clone(),
            streams: state.streams.clone(),
            pending_executions,
            pending_acks,
            pending_submissions,
            operations,
            leases: state.leases.clone(),
            next_fence: state.next_fence,
        }
    }

    pub(super) fn into_state(self) -> Result<State<D>, DurableStorageError> {
        let mut pending_executions = BTreeMap::new();
        for (session, items) in self.pending_executions {
            let mut map = BTreeMap::new();
            for (id, value) in items {
                if map.insert(id, value).is_some() {
                    return Err(integrity("duplicate pending execution in journal"));
                }
            }
            pending_executions.insert(session, map);
        }
        let mut pending_submissions = BTreeMap::new();
        for (key, value) in self.pending_submissions {
            if pending_submissions.insert(key, value).is_some() {
                return Err(integrity("duplicate pending submission in journal"));
            }
        }
        let mut operations = BTreeMap::new();
        for (key, record) in self.operations {
            let op_state = match record.state {
                PersistedOperationState::InFlight => OperationState::InFlight,
                PersistedOperationState::Indeterminate => OperationState::Indeterminate,
                PersistedOperationState::Terminal(response) => OperationState::Terminal(response),
            };
            if operations
                .insert(
                    key,
                    OperationRecord {
                        session: record.session,
                        contract: record.contract,
                        close: record.close,
                        interaction: record.interaction,
                        fingerprint: record.fingerprint,
                        state: op_state,
                        recorded_at_millis: record.recorded_at_millis,
                    },
                )
                .is_some()
            {
                return Err(integrity("duplicate operation record in journal"));
            }
        }
        let mut pending_acks = BTreeMap::new();
        for (session, items) in self.pending_acks {
            let mut map = BTreeMap::new();
            for ack in items {
                if map.insert(ack.execution_id, ack.cursor).is_some() {
                    return Err(integrity("duplicate pending ack in journal"));
                }
            }
            if !map.is_empty() {
                pending_acks.insert(session, map);
            }
        }
        Ok(State {
            interactions: self.interactions,
            entries: self.entries,
            high_water: self.high_water,
            streams: self.streams,
            pending_executions,
            pending_acks,
            pending_submissions,
            operations,
            leases: self.leases,
            next_fence: self.next_fence,
        })
    }
}

pub(super) fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

pub(super) fn encode_envelope<D: Domain>(
    seq: u64,
    state: &State<D>,
) -> Result<Vec<u8>, DurableStorageError> {
    let domain = D::identity().map_err(|_| integrity("invalid domain identity"))?;
    let payload = serde_json::to_string(&Snapshot::from_state(state))
        .map_err(|error| DurableStorageError::Backend(error.to_string()))?;
    let sha256 = sha256_hex(payload.as_bytes());
    let envelope = Envelope::<D> {
        format_version: FORMAT_VERSION,
        domain,
        seq,
        sha256,
        payload,
        _marker: std::marker::PhantomData,
    };
    serde_json::to_vec(&envelope).map_err(|error| DurableStorageError::Backend(error.to_string()))
}

pub(super) fn decode_envelope<D: Domain>(
    bytes: &[u8],
) -> Result<(u64, State<D>), DurableStorageError> {
    let envelope: Envelope<D> =
        serde_json::from_slice(bytes).map_err(|error| integrity(&error.to_string()))?;
    if envelope.format_version != FORMAT_VERSION {
        return Err(integrity("unsupported persistent journal format version"));
    }
    let expected_domain = D::identity().map_err(|_| integrity("invalid domain identity"))?;
    if envelope.domain != expected_domain {
        return Err(integrity("persistent journal belongs to another domain"));
    }
    if sha256_hex(envelope.payload.as_bytes()) != envelope.sha256 {
        return Err(integrity("persistent journal checksum mismatch"));
    }
    let snapshot: Snapshot<D> =
        serde_json::from_str(&envelope.payload).map_err(|error| integrity(&error.to_string()))?;
    Ok((envelope.seq, snapshot.into_state()?))
}

pub(super) fn integrity(message: &str) -> DurableStorageError {
    DurableStorageError::Integrity(message.to_owned())
}
