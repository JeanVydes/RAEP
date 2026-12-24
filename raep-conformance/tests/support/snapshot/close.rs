//! Close-only receipt validation for the crash-test snapshot adapter.
use super::*;

impl Session {
    pub(super) fn classify_close(
        &mut self,
        r: &OperationReservation<ReferenceDomain>,
    ) -> Option<DurableAdmission<ReferenceDomain>> {
        let record = self.operations.iter().find(|op| op.key == r.key)?;
        let close = matches!(r.intent, OperationIntent::Close);
        if !close && record.close.is_none() {
            return None;
        }
        if record.close.is_some() != close || record.fingerprint != r.fingerprint {
            return Some(DurableAdmission::Conflict);
        }
        let Some((_, retention)) = record.close else {
            return Some(DurableAdmission::Conflict);
        };
        if matches!(&record.state, Status::Terminal { recorded_at, .. }
            if *recorded_at < r.now_millis.saturating_sub(retention))
        {
            self.operations.retain(|op| op.key != r.key);
            return Some(DurableAdmission::EffectLimit);
        }
        Some(match &record.state {
            Status::InFlight => DurableAdmission::InFlight,
            Status::Indeterminate => DurableAdmission::Indeterminate,
            Status::Terminal {
                outcome,
                recorded_at,
            } if *recorded_at <= r.now_millis => DurableAdmission::Replayed {
                outcome: outcome.clone(),
            },
            Status::Terminal { .. } => DurableAdmission::EffectLimit,
        })
    }

    pub fn prevent_close_append(
        &self,
        key: &OperationKey<ReferenceResource>,
        outcome: &Response,
    ) -> Result<(), DurableStorageError> {
        if matches!(outcome, Response::Closed(_))
            || self
                .operations
                .iter()
                .any(|op| &op.key == key && op.close.is_some())
        {
            return Err(integrity("close receipt cannot append an event"));
        }
        Ok(())
    }

    pub(super) fn reject_generic_close(
        &self,
        key: &OperationKey<ReferenceResource>,
        outcome: &Response,
        token: u64,
    ) -> Result<(), DurableStorageError> {
        if matches!(outcome, Response::Closed(_)) {
            return Err(integrity("positive Close requires dedicated settlement"));
        }
        if let Some((fence, _)) = self
            .operations
            .iter()
            .find(|op| &op.key == key)
            .and_then(|op| op.close)
        {
            if fence != token || !matches!(outcome, Response::Rejected(_)) {
                return Err(integrity("invalid Close rejection"));
            }
        }
        Ok(())
    }

    pub(in crate::support) fn settle_closed(
        &mut self,
        session: &SessionId,
        key: &OperationKey<ReferenceResource>,
        fingerprint: &Fingerprint,
        now: i64,
        token: u64,
    ) -> Result<CloseSettlement, DurableStorageError> {
        if now < 0 {
            return Err(integrity("negative Close settlement time"));
        }
        let op = self
            .operations
            .iter_mut()
            .find(|op| &op.key == key && &op.fingerprint == fingerprint)
            .ok_or_else(|| integrity("missing Close reservation"))?;
        let (fence, retention) = op.close.ok_or_else(|| integrity("missing Close intent"))?;
        if fence != token || key.resource() != &ResourceRef::Session(session.clone()) {
            return Err(integrity("mismatched Close reservation"));
        }
        let closed = Response::Closed(session.clone());
        if let Status::Terminal {
            outcome,
            recorded_at,
        } = &op.state
        {
            if outcome.as_ref() != &closed || now < *recorded_at {
                return Err(integrity("invalid Close confirmation"));
            }
            if *recorded_at < now.saturating_sub(retention) {
                self.operations.retain(|op| &op.key != key);
                return Ok(CloseSettlement::RetiredExpired);
            }
        } else {
            op.state = Status::Terminal {
                outcome: Box::new(closed),
                recorded_at: now,
            };
        }
        Ok(CloseSettlement::Confirmed)
    }
}
