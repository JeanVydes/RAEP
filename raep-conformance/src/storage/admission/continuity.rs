//! Rejected event writes and elapsed retention must not silently re-admit work.
use super::*;

impl Suite<'_> {
    pub(in crate::storage) async fn check_sequence(
        &self,
        active: &JournalEntry<ReferenceDomain>,
    ) -> Check {
        for entry in [
            active.clone(),
            self.phase(4, ExecutionLifecycle::Cancelling)?,
        ] {
            let presented = entry.sequence();
            let result = self.journal.append(entry, self.token()).await;
            expect(
                matches!(result, Err(DurableStorageError::NonContiguous { expected: 3, sequence }) if sequence == presented),
                "contiguous sequence",
                format!("expected to reject sequence {presented} at position 3: {result:?}"),
            )?;
            let after = self.recover(1).await?;
            expect(
                after.high_water == 2
                    && after.entries.as_slice() == std::slice::from_ref(active)
                    && matches!(
                        after.pending_executions.as_slice(),
                        [run] if run.cursor == active.cursor
                            && run.last_lifecycle == Some(ExecutionLifecycle::Active)
                    ),
                "atomic append rejection",
                "a rejected event advanced replay, cursor or lifecycle",
            )?;
        }
        Ok(())
    }

    pub(in crate::storage) async fn require_live_receipt(
        &self,
        r: &OperationReservation<ReferenceDomain>,
    ) -> Check {
        let mut retry = r.clone();
        retry.now_millis = NOW + RETENTION + 1;
        let accepted = Response::Accepted(ExecutionAccepted {
            execution: self.execution.clone(),
        });
        self.require(
            &retry,
            replayed(accepted),
            "active execution survives receipt expiry",
        )
        .await
    }

    pub(in crate::storage) async fn check_retirement(
        &mut self,
        mut r: OperationReservation<ReferenceDomain>,
    ) -> Check {
        r.now_millis = NOW + 2 * RETENTION;
        self.require(&r, DurableAdmission::Fresh, "terminal outcome retention")
            .await?;
        self.journal
            .mark_operation_indeterminate(&self.session, &r.key, &r.fingerprint, self.token())
            .await?;
        r.now_millis = NOW + 3 * RETENTION + 1;
        self.require(
            &r,
            DurableAdmission::Indeterminate,
            "unknown outcome survives receipt expiry",
        )
        .await?;
        // An out-of-band reconciliation found the original effect. A receipt is
        // not a lifecycle observation and must not advance the stream.
        self.execution = ExecutionId::generate();
        let outcome = Response::Accepted(ExecutionAccepted {
            execution: self.execution.clone(),
        });
        self.journal
            .settle_operation(
                &self.session,
                &r.key,
                &r.fingerprint,
                &outcome,
                r.now_millis,
                self.token(),
            )
            .await?;
        let snapshot = self.recover(1).await?;
        expect(
            snapshot.high_water == 5
                && snapshot.pending_submissions.is_empty()
                && matches!(
                    snapshot.pending_executions.as_slice(),
                    [run] if run.execution_id == self.execution
                        && run.key == r.key && run.cursor.is_none()
                        && run.last_lifecycle.is_none()
                ),
            "standalone acceptance",
            "expected one pending execution, no prepared input and no synthetic event",
        )?;
        r.now_millis = NOW + 4 * RETENTION;
        self.require(&r, replayed(outcome), "reconciled receipt replay")
            .await
    }
}
