//! Close receipts preserve the original commitment on an exact second settlement.
use super::*;

impl<D: Domain> State<D> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn settle_receipt_state(
        &mut self,
        session: &SessionId,
        key: &OperationKey<D::Resource>,
        fingerprint: &Fingerprint,
        outcome: &Response<D>,
        recorded_at_millis: i64,
        max_operations: usize,
        fencing_token: u64,
    ) -> Result<(), DurableStorageError> {
        ensure_fence(self, session.as_str(), fencing_token)?;
        if matches!(outcome, Response::Closed(_)) {
            return Err(invalid("positive Close requires dedicated settlement"));
        }
        if let Some(record) = self.operations.get(key) {
            if let Some((original_fence, _)) = record.close {
                if original_fence != fencing_token || !matches!(outcome, Response::Rejected(_)) {
                    return Err(invalid("invalid Close rejection"));
                }
            }
        }
        settle(
            self,
            session,
            key,
            fingerprint,
            outcome,
            (recorded_at_millis, max_operations),
            None,
        )
    }

    pub(crate) fn confirm_closed_state(
        &mut self,
        session: &SessionId,
        key: &OperationKey<D::Resource>,
        fingerprint: &Fingerprint,
        now_millis: i64,
        max_operations: usize,
        fencing_token: u64,
    ) -> Result<CloseSettlement, DurableStorageError> {
        ensure_fence(self, session.as_str(), fencing_token)?;
        if now_millis < 0 {
            return Err(invalid("negative Close settlement time"));
        }
        let record = self
            .operations
            .get(key)
            .ok_or_else(|| invalid("missing Close reservation"))?;
        let (fence, retention) = record
            .close
            .ok_or_else(|| invalid("missing Close intent"))?;
        if fence != fencing_token
            || &record.session != session
            || &record.fingerprint != fingerprint
        {
            return Err(invalid("mismatched Close reservation"));
        }
        let outcome = Response::Closed(session.clone());
        if let OperationState::Terminal(prior) = &record.state {
            if prior.as_ref() != &outcome {
                return Err(invalid("different Close outcome"));
            }
            let at = record
                .recorded_at_millis
                .ok_or_else(|| invalid("missing Close commitment time"))?;
            if now_millis < at {
                return Err(invalid("Close confirmation precedes commitment"));
            }
            if at < now_millis.saturating_sub(retention) {
                self.operations.remove(key);
                return Ok(CloseSettlement::RetiredExpired);
            }
        } else {
            settle(
                self,
                session,
                key,
                fingerprint,
                &outcome,
                (now_millis, max_operations),
                None,
            )?;
        }
        Ok(CloseSettlement::Confirmed)
    }
}

impl<D: Domain> MemoryJournal<D> {
    pub(super) fn settle_receipt<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey<D::Resource>,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response<D>,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            self.lock().settle_receipt_state(
                session,
                key,
                fingerprint,
                outcome,
                recorded_at_millis,
                self.max_operations.get(),
                fencing_token,
            )
        })
    }

    pub(super) fn confirm_closed(
        &self,
        session: &SessionId,
        key: &OperationKey<D::Resource>,
        fingerprint: &Fingerprint,
        now_millis: i64,
        fencing_token: u64,
    ) -> Result<CloseSettlement, DurableStorageError> {
        self.lock().confirm_closed_state(
            session,
            key,
            fingerprint,
            now_millis,
            self.max_operations.get(),
            fencing_token,
        )
    }
}

fn invalid(message: &str) -> DurableStorageError {
    DurableStorageError::Integrity(message.to_owned())
}
