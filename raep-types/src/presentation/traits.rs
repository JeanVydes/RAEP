//! Trait implementations for presentation values with redacted diagnostics.
use super::{ValidatedView, View, ViewOutcome};
use crate::Domain;
use serde::ser::Serializer;
use serde::Serialize;
use std::fmt;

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
        Self {
            view: self.view.clone(),
            operations: self.operations.clone(),
        }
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
        self.view == other.view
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

impl<D: Domain> Serialize for ValidatedView<D> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.view.serialize(serializer)
    }
}

impl<D: Domain> fmt::Debug for View<D> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("View")
            .field("id", &self.id)
            .field("resource", &self.resource)
            .field("revision", &self.revision)
            .field("title", &self.title.as_ref().map(|_| "<redacted>"))
            .field(
                "accessible_label",
                &self.accessible_label.as_ref().map(|_| "<redacted>"),
            )
            .field("root", &"<domain presentation>")
            .field("metadata_entries", &self.metadata.len())
            .field("fallback", &self.fallback.is_some())
            .finish()
    }
}

impl<D: Domain> fmt::Debug for ValidatedView<D> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValidatedView")
            .field("view", &self.view)
            .field("operations", &self.operations.len())
            .finish()
    }
}

impl<D: Domain> fmt::Debug for ViewOutcome<D> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Current { view } => formatter
                .debug_struct("ViewOutcome::Current")
                .field("view", view)
                .finish(),
            Self::NotModified { revision } => formatter
                .debug_struct("ViewOutcome::NotModified")
                .field("revision", revision)
                .finish(),
            Self::NotFound => formatter.write_str("ViewOutcome::NotFound"),
            Self::StaleRevision { oldest, current } => formatter
                .debug_struct("ViewOutcome::StaleRevision")
                .field("oldest", oldest)
                .field("current", current)
                .finish(),
            Self::Unavailable { retryable } => formatter
                .debug_struct("ViewOutcome::Unavailable")
                .field("retryable", retryable)
                .finish(),
        }
    }
}
