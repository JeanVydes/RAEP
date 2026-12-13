#![warn(missing_docs)]

//! Semantic presentation: views a service exposes without knowing which
//! client renders them.
//!
//! A view is data, never executable code. A client renders what it knows,
//! falls back for what it does not, and can always invoke an authorized
//! operation even if it renders nothing. Every collection and string is
//! bounded, and validation rejects a view that exceeds a bound instead of
//! truncating it silently.
//!
//! A decoded [`View`] is untrusted wire data. Require [`ValidatedView::new`]
//! before rendering, or decode and validate together with [`ValidatedView::from_bytes`]
//! using the recipient's explicit limits.

mod components;
mod validation;
pub use components::{Component, FieldKind, FormField, StatusLevel};
pub use validation::{PresentationError, PresentationLimits};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// One semantic view of a resource.
///
/// Raw wire projection; require [ValidatedView] before rendering under negotiated limits.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct View {
    /// View identity, stable across revisions.
    pub id: crate::ViewId,
    /// Resource the view presents.
    pub resource: crate::ResourceRef,
    /// Revision; a client discards older revisions.
    pub revision: u64,
    /// Human-readable title.
    pub title: Option<String>,
    /// Accessible summary of the whole view.
    pub accessible_label: Option<String>,
    /// Root component.
    pub root: Component,
    /// Metadata the client does not render.
    pub metadata: BTreeMap<String, Value>,
    /// Shown when a client does not support `root`.
    pub fallback: Option<Box<Component>>,
}

/// A view that satisfied explicit limits when it was decoded.
///
/// The limits are supplied at the boundary because only the deployment knows
/// them: [`PresentationLimits::default`] documents a typical profile, not a
/// negotiated policy. Decode with [`ValidatedView::from_json`] or
/// [`ValidatedView::from_bytes`]; the inner [`View`] is then safe to render.
///
/// The type deliberately has no `Deserialize`: decoding without the limits a
/// deployment negotiated would silently substitute the default profile.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ValidatedView(View);

impl ValidatedView {
    /// Exact contract references to check against the authorized catalog.
    /// Includes forms and actions nested inside containers or the fallback;
    /// all target this view's resource. Work is bounded by validation.
    pub fn operations(&self) -> Vec<&crate::OperationContractId> {
        let mut operations = Vec::new();
        let mut pending = vec![&self.0.root];
        pending.extend(self.0.fallback.as_deref());
        while let Some(node) = pending.pop() {
            match node {
                Component::Action { operation, .. } | Component::Form { operation, .. } => {
                    operations.push(operation);
                }
                Component::Group { children, .. }
                | Component::List {
                    items: children, ..
                } => {
                    pending.extend(children);
                }
                Component::Properties { entries } => {
                    pending.extend(entries.iter().map(|(_, value)| value));
                }
                Component::Table { rows, .. } => pending.extend(rows.iter().flatten()),
                Component::Text { .. }
                | Component::Markdown { .. }
                | Component::Progress { .. }
                | Component::Status { .. }
                | Component::Metric { .. }
                | Component::Series { .. }
                | Component::Artifact { .. }
                | Component::Unknown => {}
            }
        }
        operations
    }

    /// Validates an already-constructed view under explicit limits.
    ///
    /// # Errors
    ///
    /// Returns [`PresentationError`] describing the first violated bound.
    pub fn new(view: View, limits: &PresentationLimits) -> Result<Self, PresentationError> {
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
        let raw: View =
            serde_json::from_slice(document).map_err(|error| PresentationError::Invalid {
                reason: error.to_string(),
            })?;
        Self::new(raw, limits)
    }

    /// Returns the validated view.
    pub fn as_view(&self) -> &View {
        &self.0
    }

    /// Consumes the wrapper and returns the validated view.
    pub fn into_view(self) -> View {
        self.0
    }
}

/// What a client knows about one view at a given revision.
///
/// A view is revisioned: a client discards a view whose revision it has already
/// passed, and a request that names an old revision is answered with the current
/// one so the client can resynchronize instead of mixing two snapshots.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ViewOutcome {
    /// The current view.
    Current {
        /// The validated view, boxed so one large view does not size every
        /// outcome.
        view: Box<ValidatedView>,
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

impl ViewOutcome {
    /// Returns whether the outcome ends the exchange without a new view.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::NotModified { .. } | Self::NotFound | Self::StaleRevision { .. }
        )
    }
}
