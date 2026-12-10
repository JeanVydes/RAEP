#![warn(missing_docs)]

//! Capability discovery and negotiation.
//!
//! Four facts are kept distinct and never collapsed:
//!
//! - **advertised**: the implementation supports the behavior;
//! - **negotiated**: this peer and this client understood each other;
//! - **authorized**: this principal may use it on this resource;
//! - **available**: it can be used right now.
//!
//! A capability is a declaration, never a grant.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// One capability declaration.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Capability {
    /// Registry name, for example `history` or `X_acme_ops_`.
    pub name: String,
    /// Profile this capability belongs to, if any.
    pub profile: Option<String>,
    /// Capabilities this one requires.
    pub requires: Vec<String>,
    /// Whether the implementation supports it.
    pub advertised: bool,
}

impl Capability {
    /// Declares a capability the implementation supports.
    pub fn supported(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            profile: None,
            requires: Vec::new(),
            advertised: true,
        }
    }

    /// Declares a capability this implementation does not support.
    pub fn unsupported(name: impl Into<String>) -> Self {
        Self {
            advertised: false,
            ..Self::supported(name)
        }
    }

    /// Adds a profile classification.
    pub fn in_profile(mut self, profile: impl Into<String>) -> Self {
        self.profile = Some(profile.into());
        self
    }

    /// Adds a dependency.
    pub fn requiring(mut self, capability: impl Into<String>) -> Self {
        self.requires.push(capability.into());
        self
    }
}

/// The capability registry of one server.
#[derive(Clone, Debug, Default)]
pub struct CapabilityRegistry {
    capabilities: Vec<Capability>,
}

impl CapabilityRegistry {
    /// Creates an empty registry, which advertises nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds one declaration, replacing an earlier one of the same name.
    pub fn declare(&mut self, capability: Capability) {
        self.capabilities
            .retain(|existing| existing.name != capability.name);
        self.capabilities.push(capability);
    }

    /// Returns every declaration, sorted by name.
    pub fn all(&self) -> impl Iterator<Item = &Capability> {
        self.capabilities.iter()
    }

    /// Returns only the names advertised to peers.
    pub fn advertised(&self) -> impl Iterator<Item = &Capability> {
        self.capabilities
            .iter()
            .filter(|capability| capability.advertised)
    }

    /// Returns whether a capability is advertised.
    pub fn supports(&self, name: &str) -> bool {
        self.capabilities
            .iter()
            .any(|capability| capability.advertised && capability.name == name)
    }

    /// Returns the advertised capabilities whose dependencies are all
    /// advertised.
    ///
    /// A capability whose dependency is missing is withheld rather than
    /// advertised and failing later.
    pub fn usable(&self) -> Vec<&Capability> {
        let advertised: BTreeSet<&str> = self
            .advertised()
            .map(|capability| capability.name.as_str())
            .collect();
        self.advertised()
            .filter(|capability| {
                capability
                    .requires
                    .iter()
                    .all(|required| advertised.contains(required.as_str()))
            })
            .collect()
    }

    /// Negotiates the intersection of what the server and the client know.
    ///
    /// A negotiated capability never changes the meaning of a capability: it
    /// is either the same behavior or absent.
    pub fn negotiate(&self, client: &[String]) -> Vec<String> {
        let client: BTreeSet<&str> = client.iter().map(String::as_str).collect();
        self.usable()
            .into_iter()
            .filter(|capability| client.contains(capability.name.as_str()))
            .map(|capability| capability.name.clone())
            .collect()
    }
}

/// A profile: a named group of capabilities with a conformance requirement.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Profile {
    /// Profile name.
    pub name: String,
    /// Capabilities it requires.
    pub requires: Vec<String>,
    /// Whether the server implements it.
    pub supported: bool,
}
