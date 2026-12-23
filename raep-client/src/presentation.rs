//! Client-side semantic view revision tracking; a projection is not authority.
use raep_types::{Domain, ValidatedView};

/// One bounded view in a single authorized stream generation. Discard when
/// the session, principal or stream generation changes. No historical views
/// or independent permission flags are retained.
#[derive(Debug)]
pub struct ViewProjection<D: Domain>(ValidatedView<D>);

/// A delivered revision cannot be reconciled with this projection.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum ViewUpdateError {
    /// A resource cannot be redirected by reusing a view ID.
    #[error("different view identity or resource")]
    WrongTarget,
    /// One revision must denote exactly one document.
    #[error("conflicting content for the same view revision")]
    Conflict,
}

impl<D: Domain> ViewProjection<D> {
    /// Establishes the baseline from a checked view.
    pub fn new(view: ValidatedView<D>) -> Self {
        Self(view)
    }
    /// Latest accepted document after limits and revision checks.
    pub fn current(&self) -> &ValidatedView<D> {
        &self.0
    }
    /// Updates only for a newer revision. Exact replay and stale revisions
    /// leave the projection unchanged and return false.
    ///
    /// # Errors
    /// A changed identity or divergent duplicate is rejected without mutation.
    pub fn apply(&mut self, next: ValidatedView<D>) -> Result<bool, ViewUpdateError> {
        let current = self.0.as_view();
        let incoming = next.as_view();
        if current.id != incoming.id || current.resource != incoming.resource {
            return Err(ViewUpdateError::WrongTarget);
        }
        if current.revision == incoming.revision && current != incoming {
            return Err(ViewUpdateError::Conflict);
        }
        if current.revision >= incoming.revision {
            return Ok(false);
        }
        self.0 = next;
        Ok(true)
    }
}
