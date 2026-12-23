//! The projection of unsettled submissions is shared by direct retries and
//! durable recovery. It is never reconstructed from the current peer.
use super::{AdmittedOperation, OperationIntent, OperationReceipt, Session};
use raep_ports::{DurableAdmission, InvocationContext, PendingSubmission};
use raep_types::{CapabilitySet, Domain};

/// Only a reclaimed durable submission requires receipt-only dispatch.
pub(crate) enum SubmissionPath {
    Dispatch,
    Reconcile,
}

/// Under the session permit, the journal's atomic decision must agree
/// with the prepared projection. Never redispatch an inconsistent record.
pub(super) fn path<D: Domain>(
    session: &Session<D>,
    result: &DurableAdmission<D>,
    receipt: &OperationReceipt<D>,
    intent: &OperationIntent<D>,
) -> Result<SubmissionPath, super::ServerError> {
    let OperationIntent::Submission { input, .. } = intent else {
        return Ok(SubmissionPath::Dispatch);
    };
    let mut state = session.state();
    let prior = state.submissions.iter().find(|p| p.key == receipt.key);
    match (result, prior) {
        (DurableAdmission::Fresh, None) => Ok(SubmissionPath::Dispatch),
        (DurableAdmission::Reclaimed, Some(p))
            if p.fingerprint == receipt.fingerprint && &p.input == input.as_ref() =>
        {
            Ok(SubmissionPath::Reconcile)
        }
        _ => {
            state.persistence = crate::session::PersistenceBinding::ReloadRequired;
            Err(super::ServerError::InvalidDurableBinding)
        }
    }
}

/// Called only after successful reservation, under the ordered session permit.
pub(super) fn bind<D: Domain>(
    session: &Session<D>,
    receipt: &OperationReceipt<D>,
    intent: &OperationIntent<D>,
) -> Option<Box<CapabilitySet>> {
    let OperationIntent::Submission { input, negotiated } = intent else {
        return None;
    };
    let mut state = session.state();
    if let Some(existing) = state
        .submissions
        .iter()
        .find(|pending| pending.key == receipt.key)
    {
        return Some(Box::new(existing.negotiated.clone()));
    }
    state.submissions.push(PendingSubmission {
        key: receipt.key.clone(),
        fingerprint: receipt.fingerprint.clone(),
        input: input.as_ref().clone(),
        negotiated: negotiated.clone(),
    });
    Some(Box::new(negotiated.clone()))
}

impl<D: Domain> AdmittedOperation<D> {
    pub(crate) fn context(&self, peer: &CapabilitySet) -> InvocationContext<D::Resource> {
        InvocationContext::new(
            self.receipt.key.clone(),
            self.receipt.fingerprint.clone(),
            self.submission.as_deref().unwrap_or(peer).clone(),
        )
    }
}
