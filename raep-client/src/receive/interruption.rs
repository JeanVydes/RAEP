//! A retained-range report must apply to this exact reader.
use crate::*;
use raep_types::*;
impl<D: Domain, C: Carrier<D>> Client<D, C> {
    pub(super) fn validate_gap(
        error: &ProtocolError,
        stream: Option<&StreamId>,
        received: u64,
    ) -> Result<bool, ClientError> {
        let expired = error.code == ErrorCode::Standard(StandardErrorCode::ReplayUnavailable);
        if !expired && error.replay_gap.is_some() {
            return Err(ClientError::Protocol);
        }
        if let Some(gap) = &error.replay_gap {
            if stream.is_some_and(|expected| expected != &gap.stream) {
                return Err(ClientError::StreamReplaced);
            }
            if gap.earliest > gap.high_water || gap.high_water.map_or(0, Sequence::get) < received {
                return Err(ClientError::Protocol);
            }
        }
        Ok(expired)
    }

    pub(super) fn interrupt(
        &mut self,
        notice: &DeliveryInterrupted,
    ) -> Result<Delivery, ClientError> {
        let binding = self.binding.as_ref().ok_or(ClientError::Attachment)?;
        if notice.attachment != binding.attachment || self.interrupted {
            return Err(ClientError::Attachment);
        }
        let expired = Self::validate_gap(
            &notice.error,
            Some(&binding.stream),
            self.tracker.received_cursor(),
        )?;
        if expired && notice.error.replay_gap.is_none() {
            return Err(ClientError::Protocol);
        }
        self.tracker.mark_discontinuity()?;
        self.interrupted = true;
        self.replay = None;
        Ok(if expired {
            Delivery::ReplayExpired {
                resume_from: self.tracker.confirmed_cursor(),
            }
        } else {
            Delivery::Interrupted
        })
    }
}
