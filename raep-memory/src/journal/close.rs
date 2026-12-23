//! Close receipts preserve the original commitment on an exact second settlement.
use super::*;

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
            let mut state = self.lock();
            ensure_fence(&state, session.as_str(), fencing_token)?;
            if matches!(outcome, Response::Closed(_)) {
                return Err(invalid("positive Close requires dedicated settlement"));
            }
            if let Some(record) = state.operations.get(key) {
                if let Some((original_fence, _)) = record.close {
                    if original_fence != fencing_token || !matches!(outcome, Response::Rejected(_))
                    {
                        return Err(invalid("invalid Close rejection"));
                    }
                }
            }
            settle(
                &mut state,
                session,
                key,
                fingerprint,
                outcome,
                (recorded_at_millis, self.max_operations.get()),
                None,
            )?;
            Ok(())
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
        let mut state = self.lock();
        ensure_fence(&state, session.as_str(), fencing_token)?;
        if now_millis < 0 {
            return Err(invalid("negative Close settlement time"));
        }
        let record = state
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
                state.operations.remove(key);
                return Ok(CloseSettlement::RetiredExpired);
            }
        } else {
            settle(
                &mut state,
                session,
                key,
                fingerprint,
                &outcome,
                (now_millis, self.max_operations.get()),
                None,
            )?;
        }
        Ok(CloseSettlement::Confirmed)
    }
}

fn invalid(message: &str) -> DurableStorageError {
    DurableStorageError::Integrity(message.to_owned())
}
