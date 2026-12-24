//! Shared fixture state for operation-recovery tests.
use super::*;
use raep_ports::ObservationCursor;

pub(super) struct Case {
    pub(super) reservation: OperationReservation<ReferenceDomain>,
    pub(super) execution: ExecutionId,
    pub(super) contract: OperationContractId,
    pub(super) stream: StreamId,
}
impl Case {
    pub(super) async fn open(
        journal: &dyn DurableSessionJournal<ReferenceDomain>,
        session: &str,
        token: u64,
    ) -> Self {
        let address = SessionId::new(session).unwrap();
        let contract = OperationContractId {
            name: ExtensionName::new("demo.measure").unwrap(),
            version: ContractVersion::new("1").unwrap(),
        };
        let recovered = journal.recover(session, 1, 4096, 4, token).await.unwrap();
        let principal = Principal {
            subject: SubjectId::new("alice").unwrap(),
            tenant: None,
        };
        Self {
            reservation: OperationReservation::<ReferenceDomain> {
                allow_effect: true,
                session: address.clone(),
                key: OperationKey::<ReferenceResource>::new(
                    principal,
                    ResourceRef::Session(address),
                    InvocationId::new("run").unwrap(),
                ),
                fingerprint: Fingerprint::new([42; 32]),
                now_millis: 100,
                retention_millis: 10,
                intent: OperationIntent::Invocation {
                    contract: contract.clone(),
                },
                retry_with_stable_key: false,
            },
            execution: ExecutionId::new("started").unwrap(),
            contract,
            stream: recovered.stream,
        }
    }
    pub(super) fn entry(&self, n: u64, event: Event) -> JournalEntry<ReferenceDomain> {
        let position = StreamPosition {
            stream: self.stream.clone(),
            sequence: Sequence::new(n).unwrap(),
        };
        let metadata = EventPosition {
            session: self.reservation.session.clone(),
            position,
            request: None,
        };
        JournalEntry::<ReferenceDomain> {
            domain: ReferenceDomain::identity().unwrap(),
            envelope: Envelope::new(FrameId::generate(), 1, metadata, event),
            operation: Some(self.reservation.key.clone()),
            cursor: Some(ObservationCursor::new(format!("checkpoint-{n}")).unwrap()),
        }
    }
    pub(super) fn phase(&self, n: u64, phase: ExecutionLifecycle) -> JournalEntry<ReferenceDomain> {
        self.entry(
            n,
            Event::Execution(ExecutionObservationPayload {
                execution_id: self.execution.clone(),
                observation: ExecutionObservation::Lifecycle(phase),
            }),
        )
    }
    pub(super) fn result(
        &self,
        n: u64,
        contract: OperationContractId,
    ) -> JournalEntry<ReferenceDomain> {
        self.entry(
            n,
            Event::OperationResult(Observed {
                execution: self.execution.clone(),
                value: OperationOutput {
                    contract,
                    output: serde_json::json!(42),
                },
            }),
        )
    }
    pub(super) fn outcome(&self) -> Response {
        Response::Invoked(InvocationOutcome::Started(self.execution.clone()))
    }
    pub(super) fn completed(&self, n: u64) -> JournalEntry<ReferenceDomain> {
        self.phase(
            n,
            ExecutionLifecycle::Settled {
                outcome: ExecutionOutcome::Completed { stop_reason: None },
            },
        )
    }
}
