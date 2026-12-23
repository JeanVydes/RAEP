//! Reusable black-box conformance checks for host implementations of the
//! durable session journal port.

use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    BoxFuture, DurableAdmission, DurableSessionJournal, DurableStorageError, JournalEntry,
    OperationIntent, OperationReservation,
};
use raep_ports::{JournalRecovery, ObservationCursor, OwnershipLease};
use raep_reference::*;
mod admission;

/// A failed observable guarantee in the reusable storage suite.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageConformanceError {
    /// Guarantee that failed.
    pub requirement: &'static str,
    /// Backend result or mismatch detail.
    pub detail: String,
}

impl std::fmt::Display for StorageConformanceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.requirement, self.detail)
    }
}

impl std::error::Error for StorageConformanceError {}

fn failure(requirement: &'static str, detail: impl std::fmt::Display) -> StorageConformanceError {
    StorageConformanceError {
        requirement,
        detail: detail.to_string(),
    }
}

fn expect(
    passed: bool,
    requirement: &'static str,
    detail: impl Into<String>,
) -> Result<(), StorageConformanceError> {
    if passed {
        Ok(())
    } else {
        Err(failure(requirement, detail.into()))
    }
}

type Check<T = ()> = Result<T, StorageConformanceError>;
impl From<DurableStorageError> for StorageConformanceError {
    fn from(error: DurableStorageError) -> Self {
        failure("journal operation", error)
    }
}

struct Suite<'a> {
    journal: &'a dyn DurableSessionJournal<ReferenceDomain>,
    session: SessionId,
    stream: StreamId,
    lease: OwnershipLease,
    execution: ExecutionId,
}
impl Suite<'_> {
    fn token(&self) -> u64 {
        self.lease.fencing_token
    }
    fn entry(&self, sequence: u64, message: Event) -> Check<JournalEntry<ReferenceDomain>> {
        let position = StreamPosition {
            stream: self.stream.clone(),
            sequence: Sequence::new(sequence).ok_or_else(|| failure("event sequence", "zero"))?,
        };
        let metadata = EventPosition {
            session: self.session.clone(),
            position,
            request: Some(FrameId::generate()),
        };
        Ok(JournalEntry {
            domain: ReferenceDomain::identity()
                .map_err(|_| failure("domain identity", "invalid reference domain identity"))?,
            envelope: Envelope::new(FrameId::generate(), 1, metadata, message),
            operation: None,
            cursor: None,
        })
    }
    fn phase(
        &self,
        sequence: u64,
        lifecycle: ExecutionLifecycle,
    ) -> Check<JournalEntry<ReferenceDomain>> {
        let event = Event::Execution(ExecutionObservationPayload {
            execution_id: self.execution.clone(),
            observation: ExecutionObservation::Lifecycle(lifecycle),
        });
        let mut entry = self.entry(sequence, event)?;
        entry.cursor = Some(
            ObservationCursor::new(format!("host-state-{sequence}"))
                .map_err(|error| failure("host cursor", error))?,
        );
        Ok(entry)
    }
    async fn recover(&self, max_entries: usize) -> Check<JournalRecovery<ReferenceDomain>> {
        let recovery = self
            .journal
            .recover(
                self.session.as_str(),
                max_entries,
                64 * 1024,
                8,
                self.token(),
            )
            .await?;
        expect(
            recovery.stream == self.stream,
            "stream identity",
            "stream changed during recovery",
        )?;
        Ok(recovery)
    }
    // A receiver-only marker must fail even without a host cursor: omitting
    // the cursor isolates the projection invariant from cursor validation.
    async fn reject_projection(&self) -> Check {
        let entry = self.entry(1, Event::Withheld(Withheld {}))?;
        expect(
            matches!(entry.validate(), Err(DurableStorageError::Integrity(_))),
            "authoritative observation",
            "delivery-only projection passed journal validation",
        )?;
        let result = self.journal.append(entry, self.token()).await;
        expect(
            matches!(result, Err(DurableStorageError::Integrity(_))),
            "projection exclusion",
            "journal accepted a projection or reported the wrong failure",
        )?;
        let after = self.recover(1).await?;
        expect(
            after.high_water == 0 && after.entries.is_empty(),
            "projection atomicity",
            "rejected projection consumed a sequence or changed replay",
        )
    }

    async fn execute(&mut self) -> Check {
        self.reject_projection().await?;
        let submission = self.admission().await?;
        self.stable_recovery().await?;
        let active = self.phase(2, ExecutionLifecycle::Active)?;
        self.journal.append(active.clone(), self.token()).await?;
        let pending = self
            .journal
            .pending_work(self.session.as_str(), 4, self.token())
            .await?;
        expect(
            matches!(pending.executions.as_slice(),[run] if run.execution_id==self.execution && run.key==submission.key && run.cursor==active.cursor),
            "accepted execution reconciliation",
            "wrong active identity or host cursor",
        )?;
        self.check_sequence(&active).await?;
        self.require_live_receipt(&submission).await?;
        let third = self.phase(3, ExecutionLifecycle::Cancelling)?;
        let terminal = self.phase(
            4,
            ExecutionLifecycle::Settled {
                outcome: ExecutionOutcome::Cancelled,
            },
        )?;
        self.journal.append(third.clone(), self.token()).await?;
        self.journal.append(terminal.clone(), self.token()).await?;
        let pending = self
            .journal
            .pending_work(self.session.as_str(), 4, self.token())
            .await?;
        expect(
            pending.executions.is_empty() && pending.submissions.is_empty(),
            "terminal observation reconciliation",
            "finished work remains pending",
        )?;
        let tail = self.recover(2).await?;
        expect(
            tail.high_water == 4 && tail.entries == [third, terminal],
            "bounded ordered replay",
            "did not restore the exact final two entries",
        )?;
        self.atomic_commit().await?;
        self.check_retirement(submission).await
    }

    async fn succession(&self) -> Check {
        let resource = self.session.as_str();
        self.journal.release(&self.lease).await?;
        let next = self
            .journal
            .acquire(resource, "successor-owner", 120_000)
            .await?;
        expect(
            next.fencing_token > self.token(),
            "monotonic ownership fencing",
            "successor received a non-increasing fence",
        )?;
        let stale = self
            .journal
            .append(self.phase(6, ExecutionLifecycle::Active)?, self.token())
            .await;
        expect(
            matches!(stale, Err(DurableStorageError::StaleOwner { .. })),
            "stale-owner rejection",
            format!("old fence not rejected: {stale:?}"),
        )?;
        let stale_remove = self.journal.remove(resource, self.token()).await;
        expect(
            matches!(stale_remove, Err(DurableStorageError::StaleOwner { .. })),
            "fenced retirement",
            "an earlier owner could retire the current session",
        )?;
        let live = self
            .journal
            .recover(resource, 1, 64 * 1024, 4, next.fencing_token)
            .await?;
        expect(
            live.high_water == 5
                && live.stream == self.stream
                && matches!(
                    live.pending_executions.as_slice(),
                    [e] if e.execution_id == self.execution && e.cursor.is_none()
                ),
            "ownership handoff",
            "new owner lost a receipt or inherited an uncommitted observation",
        )?;
        self.journal.remove(resource, next.fencing_token).await?;
        let cleared = self
            .journal
            .recover(resource, 4, 64 * 1024, 4, next.fencing_token)
            .await?;
        expect(
            cleared.high_water == 0
                && cleared.entries.is_empty()
                && cleared.pending_executions.is_empty()
                && cleared.pending_submissions.is_empty()
                && cleared.stream != self.stream,
            "resource retirement",
            "retired state or stream identity remained live",
        )?;
        self.journal.release(&next).await?;
        Ok(())
    }
}

/// Exercise an existing host journal using only its public port. Use a fresh
/// namespace (up to 80 characters) with retention for at least four entries and
/// four operations. The suite writes and removes two isolated sessions.
/// It checks observable state transitions, not physical crash durability or
/// exactly-once execution of a runtime effect. See the journal integration guide.
///
/// # Errors
/// Returns the violated obligation or adapter error. Failure or cancellation
/// can leave a test session for inspection; run only on disposable data.
pub fn run_storage_conformance<'a>(
    journal: &'a dyn DurableSessionJournal<ReferenceDomain>,
    namespace: &'a str,
) -> BoxFuture<'a, Result<(), StorageConformanceError>> {
    Box::pin(async move {
        let session = SessionId::new(format!("suite:{namespace}:{}", SessionId::generate()))
            .map_err(|e| failure("session namespace", e))?;
        let lease = journal
            .acquire(session.as_str(), "conformance-owner", 120_000)
            .await?;
        let renewed = journal
            .acquire(session.as_str(), "conformance-owner", 120_000)
            .await?;
        expect(
            renewed.fencing_token == lease.fencing_token,
            "ownership renewal",
            "same live owner changed fence",
        )?;
        let lease = renewed;
        let blocked = journal
            .acquire(session.as_str(), "competing-owner", 120_000)
            .await;
        expect(
            matches!(blocked, Err(DurableStorageError::LeaseHeld)),
            "exclusive ownership",
            format!("competing owner not rejected: {blocked:?}"),
        )?;
        let initial = journal
            .recover(session.as_str(), 4, 64 * 1024, 4, lease.fencing_token)
            .await?;
        let mut suite = Suite {
            journal,
            session,
            stream: initial.stream,
            lease,
            execution: ExecutionId::generate(),
        };
        suite.execute().await?;
        suite.succession().await
    })
}
