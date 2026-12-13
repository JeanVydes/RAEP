//! Fenced admission, recovery, and atomic publication through a consumer port.
use super::*;
const NOW: i64 = 1_000_000;
const RETENTION: i64 = 1_000;

impl Suite<'_> {
    fn reservation(&self, intent: OperationIntent) -> OperationReservation {
        let key = OperationKey::new(
            Principal {
                subject: SubjectId::generate(),
                tenant: None,
            },
            ResourceRef::Session(self.session.clone()),
            InvocationId::generate(),
        );
        OperationReservation {
            session: self.session.clone(),
            key,
            fingerprint: Fingerprint::new([1; 32]),
            now_millis: NOW,
            retention_millis: RETENTION,
            intent,
            retry_with_stable_key: false,
            allow_effect: true,
        }
    }
    async fn require(
        &self,
        r: &OperationReservation,
        expected: DurableAdmission,
        label: &'static str,
    ) -> Check {
        let actual = self
            .journal
            .reserve_operation(r, self.token())
            .await
            .map_err(|e| failure(label, e))?;
        expect(
            actual == expected,
            label,
            format!("expected {expected:?}, got {actual:?}"),
        )
    }
    async fn commit(
        &self,
        r: &OperationReservation,
        event: JournalEntry,
        result: &Response,
    ) -> Result<(), DurableStorageError> {
        self.journal
            .append_and_settle_operation(event, &r.key, &r.fingerprint, result, NOW, self.token())
            .await
    }

    pub(super) async fn admission(&self) -> Check<OperationReservation> {
        let input = Message {
            id: MessageId::generate(),
            content: Content::new(vec![ContentPart::Text("conformance input".into())])
                .map_err(|e| failure("submitted content", e))?,
        };
        let negotiated: CapabilitySet = [StandardCapability::ClientTools].into_iter().collect();
        let r = self.reservation(OperationIntent::Submission {
            input: Box::new(input.clone()),
            negotiated: negotiated.clone(),
        });
        self.require(
            &r,
            DurableAdmission::Reserved,
            "atomic operation and input reservation",
        )
        .await?;
        self.require(
            &r,
            DurableAdmission::InFlight,
            "idempotent in-flight admission",
        )
        .await?;
        let divergent = OperationReservation {
            fingerprint: Fingerprint::new([2; 32]),
            intent: OperationIntent::Command,
            ..r.clone()
        };
        self.require(
            &divergent,
            DurableAdmission::Conflict,
            "operation-key conflict",
        )
        .await?;
        self.isolation(&r).await?;
        let recovered = self.recover(4).await?;
        expect(
            matches!(recovered.pending_submissions.as_slice(), [entry] if entry.key==r.key && entry.input==input && entry.negotiated==negotiated && entry.fingerprint==r.fingerprint),
            "prepared operation recovery",
            "wrong input, negotiated mechanisms, fingerprint, or key",
        )?;
        self.require(
            &r,
            DurableAdmission::Indeterminate,
            "interrupted operation fencing",
        )
        .await?;
        self.accept(&r).await?;
        Ok(r)
    }
    async fn isolation(&self, r: &OperationReservation) -> Check {
        let other = SessionId::generate();
        let lease = self
            .journal
            .acquire(other.as_str(), "independent-owner", 120_000)
            .await?;
        let reassigned = OperationReservation {
            session: other.clone(),
            ..r.clone()
        };
        let outcome = self
            .journal
            .reserve_operation(&reassigned, lease.fencing_token)
            .await?;
        expect(
            outcome == DurableAdmission::Conflict,
            "session isolation",
            "a separate fence reassigned an existing identity",
        )?;
        let work = self
            .journal
            .pending_work(other.as_str(), 4, lease.fencing_token)
            .await?;
        expect(
            work.executions.is_empty() && work.submissions.is_empty(),
            "session isolation",
            "a conflicting reservation leaked prepared work",
        )?;
        self.journal
            .remove(other.as_str(), lease.fencing_token)
            .await?;
        self.journal.release(&lease).await?;
        self.require(
            r,
            DurableAdmission::InFlight,
            "original session keeps reservation",
        )
        .await
    }

    async fn accept(&self, r: &OperationReservation) -> Check {
        let outcome = Response::Accepted(ExecutionAccepted {
            execution: self.execution.clone(),
        });
        let mut first = self.phase(1, ExecutionLifecycle::Admitted)?;
        first.operation = Some(r.key.clone());
        let mismatch = Response::Accepted(ExecutionAccepted {
            execution: ExecutionId::generate(),
        });
        let rejected = self.commit(r, first.clone(), &mismatch).await;
        expect(
            matches!(rejected, Err(DurableStorageError::Integrity(_))),
            "atomic submission correlation",
            "mismatched execution accepted",
        )?;
        self.commit(r, first.clone(), &outcome).await?;
        self.require(
            r,
            DurableAdmission::Replayed {
                outcome: Box::new(outcome),
            },
            "settled outcome replay",
        )
        .await?;
        let recovered = self.recover(4).await?;
        expect(
            recovered.pending_submissions.is_empty()
                && matches!(recovered.pending_executions.as_slice(),[run] if run.key==r.key && run.execution_id==self.execution && run.cursor==first.cursor)
                && recovered.entries == [first],
            "accepted submission retirement",
            "receipt, execution, cursor, and event not consistent",
        )
    }

    pub(super) async fn stable_recovery(&self) -> Check {
        let mut r = self.reservation(OperationIntent::Command);
        self.require(
            &r,
            DurableAdmission::Reserved,
            "stable-key operation reservation",
        )
        .await?;
        self.recover(4).await?;
        self.require(
            &r,
            DurableAdmission::Indeterminate,
            "non-idempotent recovery guard",
        )
        .await?;
        r.retry_with_stable_key = true;
        r.allow_effect = false;
        self.require(
            &r,
            DurableAdmission::EffectLimit,
            "stable retry cannot bypass effect limit",
        )
        .await?;
        let divergent = OperationReservation {
            fingerprint: Fingerprint::new([3; 32]),
            ..r.clone()
        };
        self.require(
            &divergent,
            DurableAdmission::Conflict,
            "stable-key recovery conflict",
        )
        .await?;
        r.allow_effect = true;
        self.require(
            &r,
            DurableAdmission::Reserved,
            "stable-key recovery reservation",
        )
        .await?;
        self.require(
            &r,
            DurableAdmission::InFlight,
            "exclusive stable-key recovery",
        )
        .await?;
        let outcome = Response::CancellationRequested(self.execution.clone());
        self.journal
            .settle_operation(
                &self.session,
                &r.key,
                &r.fingerprint,
                &outcome,
                NOW,
                self.token(),
            )
            .await?;
        self.require(
            &r,
            DurableAdmission::Replayed {
                outcome: Box::new(outcome),
            },
            "stable-key result replay",
        )
        .await
    }

    pub(super) async fn atomic_commit(&self) -> Check {
        let contract = OperationContractId {
            name: ExtensionName::new("example.status").map_err(|e| failure("extension name", e))?,
            version: ContractVersion::new("1").map_err(|e| failure("operation version", e))?,
        };
        let r = self.reservation(OperationIntent::Invocation {
            contract: contract.clone(),
        });
        self.require(
            &r,
            DurableAdmission::Reserved,
            "operation event reservation",
        )
        .await?;
        let output = serde_json::json!({"published":true});
        let mut event = self.entry(
            5,
            Event::Extension(ExtensionEvent {
                name: contract.name,
                resource: ResourceRef::Session(self.session.clone()),
                payload: output.clone(),
            }),
        )?;
        let outcome = Response::Invoked(InvocationOutcome::Returned(output));
        event.operation = Some(self.reservation(OperationIntent::Command).key);
        let rejected = self.commit(&r, event.clone(), &outcome).await;
        expect(
            matches!(rejected, Err(DurableStorageError::Integrity(_))),
            "correlated operation commit",
            "mismatched operation key accepted",
        )?;
        self.require(
            &r,
            DurableAdmission::InFlight,
            "atomic operation event commit",
        )
        .await?;
        event.operation = Some(r.key.clone());
        self.commit(&r, event.clone(), &outcome).await?;
        let tail = self.recover(1).await?;
        expect(
            tail.high_water == 5 && tail.entries == [event],
            "atomic event replay",
            "exact correlated extension event is missing",
        )?;
        self.require(
            &r,
            DurableAdmission::Replayed {
                outcome: Box::new(outcome),
            },
            "atomic operation event replay",
        )
        .await
    }

    pub(super) async fn expire(&self, mut r: OperationReservation) -> Check {
        r.now_millis = NOW + RETENTION + 1;
        self.require(&r, DurableAdmission::Reserved, "terminal outcome retention")
            .await
    }
}
