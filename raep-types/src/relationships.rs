#![warn(missing_docs)]

//! Resource relationships and scoped grants.
//!
//! A relationship says how two resources are connected (a child, a
//! dependency, a membership). A grant says what one principal may do to one
//! resource. **They are independent**: a parent relationship never implies
//! visibility, mutation or cancellation authority, and a grant never creates
//! a relationship.
//!
//! These primitives let trees, DAGs, peer networks, independent workers and
//! custom orchestrators describe their organization without RAEP prescribing
//! one.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// How one resource relates to another.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RelationshipKind {
    /// The target was created by the source.
    Child,
    /// The target must finish before the source proceeds.
    Dependency,
    /// The target is a member of the source's group.
    Membership,
    /// The target mirrors the source (federation).
    Mirror,
}

/// One directed relationship.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Relationship {
    /// Source resource.
    pub from: String,
    /// Target resource.
    pub to: String,
    /// Kind of edge.
    pub kind: RelationshipKind,
    /// Optional provenance the runtime chose to expose.
    pub provenance: Option<String>,
}

/// One scoped grant: a principal may perform an operation on a resource.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Grant {
    /// Resource the grant applies to.
    pub resource: String,
    /// Operation it allows, or `*`.
    pub operation: String,
    /// Whether holders of the grant may pass it to a delegate.
    pub delegable: bool,
    /// Expiry in Unix milliseconds, if any.
    pub expires_at: Option<i64>,
}

/// A bounded set of relationships and grants for one resource.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ResourceLinks {
    /// Outgoing relationships.
    pub relationships: Vec<Relationship>,
    /// Grants on this resource.
    pub grants: BTreeMap<String, Vec<Grant>>,
}

impl ResourceLinks {
    /// Records a relationship. Duplicates are ignored.
    pub fn relate(&mut self, relationship: Relationship) {
        if !self.relationships.contains(&relationship) {
            self.relationships.push(relationship);
        }
    }

    /// Records a grant for a principal.
    pub fn grant(&mut self, principal: impl Into<String>, grant: Grant) {
        self.grants.entry(principal.into()).or_default().push(grant);
    }

    /// Returns whether a principal holds a grant for an operation now.
    ///
    /// A relationship is deliberately not consulted: it grants nothing.
    pub fn permits(&self, principal: &str, operation: &str, now: i64) -> bool {
        self.grants.get(principal).is_some_and(|grants| {
            grants.iter().any(|grant| {
                (grant.operation == operation || grant.operation == "*")
                    && grant.expires_at.is_none_or(|expiry| now < expiry)
            })
        })
    }
}
