#![warn(missing_docs)]

//! Semantic presentation: views a service exposes without knowing which
//! client renders them.
//!
//! RAEP owns view identity, revision ordering, resource correlation,
//! authorization, delivery, replay, operation-reference checking and the
//! outer wire bounds. Each domain owns its presentation vocabulary through
//! [`Domain::Presentation`](crate::Domain::Presentation) and must validate it
//! through the mandatory [`PresentationVocabulary`](crate::PresentationVocabulary)
//! boundary.
//!
//! A view is data, never executable code. A client renders what its domain
//! knows, can always invoke an authorized operation even if it renders
//! nothing, and never trusts a decoded [`View`] before wrapping it in
//! [`ValidatedView`].

mod validation;
pub use validation::{PresentationError, PresentationLimits};

use crate::{
    Domain, DomainSchema, OperationReference, PresentationVocabulary, ResourceRef, ViewId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// One semantic view of a resource.
///
/// Raw wire projection; require [`ValidatedView`] before rendering under
/// negotiated limits. The domain owns `root` and `fallback`.
#[derive(Serialize, Deserialize, schemars::JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
pub struct View<D: Domain> {
    /// View identity, stable across revisions.
    pub id: ViewId,
    /// Resource the view presents.
    pub resource: ResourceRef<D::Resource>,
    /// Revision; a client discards older revisions.
    pub revision: u64,
    /// Human-readable title supplied by the domain.
    pub title: Option<String>,
    /// Accessible summary of the whole view supplied by the domain.
    pub accessible_label: Option<String>,
    /// Root domain presentation value.
    pub root: D::Presentation,
    /// Metadata the client does not render.
    pub metadata: BTreeMap<String, Value>,
    /// Domain-supplied alternative shown when the root cannot be represented.
    pub fallback: Option<Box<D::Presentation>>,
}

/// A view that satisfied explicit limits when it was constructed.
///
/// The limits are supplied at the boundary because only the deployment knows
/// them: [`PresentationLimits::default`] documents a typical profile, not a
/// negotiated policy. Decode with [`ValidatedView::from_json`] or
/// [`ValidatedView::from_bytes`]; the inner [`View`] is then safe to render.
///
/// The type deliberately has no `Deserialize`: decoding without the limits a
/// deployment negotiated would silently substitute the default profile.
/// Construction always calls the domain's mandatory validation.
#[derive(Serialize)]
#[serde(transparent)]
#[serde(bound(serialize = ""))]
pub struct ValidatedView<D: Domain>(View<D>);

impl<D: Domain> ValidatedView<D> {
    /// Exact operation references to check against the authorized catalog.
    /// Includes every operation reported by the domain root and fallback, with
    /// the exact resource each reference targets.
    pub fn operations(&self) -> Vec<OperationReference<D::Resource>> {
        let mut operations = self.0.root.operations(&self.0.resource);
        if let Some(fallback) = &self.0.fallback {
            operations.extend(fallback.operations(&self.0.resource));
        }
        operations
    }

    /// Validates an already-constructed view under explicit limits.
    ///
    /// # Errors
    ///
    /// Returns [`PresentationError`] describing the first violated bound.
    pub fn new(view: View<D>, limits: &PresentationLimits) -> Result<Self, PresentationError> {
        view.validate(limits)?;
        Ok(Self(view))
    }

    /// Decodes and validates a JSON view under explicit limits.
    ///
    /// # Errors
    ///
    /// Returns [`PresentationError::Invalid`] when the document does not
    /// decode, and the bound error when it decodes but violates a limit.
    pub fn from_json(
        document: &str,
        limits: &PresentationLimits,
    ) -> Result<Self, PresentationError> {
        Self::from_bytes(document.as_bytes(), limits)
    }

    /// Decodes and validates a JSON view under explicit limits.
    ///
    /// The document is rejected before decoding when it already exceeds
    /// `max_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`PresentationError::Invalid`] when the document does not
    /// decode, and the bound error when it decodes but violates a limit.
    pub fn from_bytes(
        document: &[u8],
        limits: &PresentationLimits,
    ) -> Result<Self, PresentationError> {
        if document.len() > limits.max_bytes {
            return Err(PresentationError::TooLarge {
                bytes: document.len(),
            });
        }
        let raw: View<D> =
            serde_json::from_slice(document).map_err(|error| PresentationError::Invalid {
                reason: error.to_string(),
            })?;
        Self::new(raw, limits)
    }

    /// Returns the validated view.
    pub fn as_view(&self) -> &View<D> {
        &self.0
    }

    /// Consumes the wrapper and returns the validated view.
    pub fn into_view(self) -> View<D> {
        self.0
    }
}

/// What a client knows about one view at a given revision.
///
/// A view is revisioned: a client discards a view whose revision it has already
/// passed, and a request that names an old revision is answered with the current
/// one so the client can resynchronize instead of mixing two snapshots.
#[derive(Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
#[serde(bound(serialize = ""))]
pub enum ViewOutcome<D: Domain> {
    /// The current view.
    Current {
        /// The validated view, boxed so one large view does not size every
        /// outcome.
        view: Box<ValidatedView<D>>,
    },
    /// The client already holds this revision or a newer one.
    NotModified {
        /// Revision the client holds.
        revision: u64,
    },
    /// There is no view for the resource.
    NotFound,
    /// The requested revision is older than what the runtime retains.
    StaleRevision {
        /// Oldest retained revision.
        oldest: u64,
        /// Current revision.
        current: u64,
    },
    /// The runtime cannot serve presentation right now.
    Unavailable {
        /// Whether the client may retry.
        retryable: bool,
    },
}

impl<D: Domain> ViewOutcome<D> {
    /// Returns whether the outcome ends the exchange without a new view.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::NotModified { .. } | Self::NotFound | Self::StaleRevision { .. }
        )
    }
}

impl<D: Domain> Clone for View<D> {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            resource: self.resource.clone(),
            revision: self.revision,
            title: self.title.clone(),
            accessible_label: self.accessible_label.clone(),
            root: self.root.clone(),
            metadata: self.metadata.clone(),
            fallback: self.fallback.clone(),
        }
    }
}

impl<D: Domain> Clone for ValidatedView<D> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<D: Domain> Clone for ViewOutcome<D> {
    fn clone(&self) -> Self {
        match self {
            Self::Current { view } => Self::Current { view: view.clone() },
            Self::NotModified { revision } => Self::NotModified {
                revision: *revision,
            },
            Self::NotFound => Self::NotFound,
            Self::StaleRevision { oldest, current } => Self::StaleRevision {
                oldest: *oldest,
                current: *current,
            },
            Self::Unavailable { retryable } => Self::Unavailable {
                retryable: *retryable,
            },
        }
    }
}

impl<D: Domain> PartialEq for View<D> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.resource == other.resource
            && self.revision == other.revision
            && self.title == other.title
            && self.accessible_label == other.accessible_label
            && self.root == other.root
            && self.metadata == other.metadata
            && self.fallback == other.fallback
    }
}

impl<D: Domain> PartialEq for ValidatedView<D> {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl<D: Domain> PartialEq for ViewOutcome<D> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Current { view: a }, Self::Current { view: b }) => a == b,
            (Self::NotModified { revision: a }, Self::NotModified { revision: b }) => a == b,
            (Self::NotFound, Self::NotFound) => true,
            (
                Self::StaleRevision {
                    oldest: ao,
                    current: ac,
                },
                Self::StaleRevision {
                    oldest: bo,
                    current: bc,
                },
            ) => ao == bo && ac == bc,
            (Self::Unavailable { retryable: a }, Self::Unavailable { retryable: b }) => a == b,
            _ => false,
        }
    }
}

impl<D: Domain> std::fmt::Debug for View<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::domain::debug_serialized(self, formatter)
    }
}

impl<D: Domain> std::fmt::Debug for ValidatedView<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::domain::debug_serialized(self, formatter)
    }
}

impl<D: Domain> std::fmt::Debug for ViewOutcome<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        crate::domain::debug_serialized(self, formatter)
    }
}
