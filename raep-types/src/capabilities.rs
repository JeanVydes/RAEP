use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
macro_rules! capabilities {
($($name:ident => $wire:literal [$($dep:ident),*] $doc:literal;)+)=>{
/// Optional mechanisms. Core and transport bindings do not appear here.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize, JsonSchema)]
pub enum StandardCapability {$(#[doc=$doc] #[serde(rename=$wire)] $name,)+}
impl StandardCapability {
/// All optional capabilities in declaration order.
pub const ALL:&'static [Self]= &[$(Self::$name,)+];
/// Exact, case-sensitive wire spelling.
pub const fn as_str(self)->&'static str {match self {$(Self::$name=>$wire,)+}}
/// Only exact standard names are accepted.
pub fn parse(s:&str)->Option<Self>{match s {$($wire=>Some(Self::$name),)+ _=>None}}
/// Optional dependencies beyond Core.
pub const fn requires(self)->&'static [Self]{match self {$(Self::$name=>&[$(Self::$dep),*],)+}}
/// Normative purpose of this mechanism.
pub const fn description(self)->&'static str{match self {$(Self::$name=>$doc,)+}}
}
}
}
capabilities! {
DurableRecovery=>"durable_recovery" [] "Recover protocol continuity across server restarts.";
Steering=>"steering" [] "Address input to active work and observe its application.";
ClientTools=>"client_tools" [] "Request tool execution from an authorized client.";
StreamingInput=>"streaming_input" [] "Submit input incrementally.";
ContentTransfer=>"content_transfer" [] "Transfer bounded content fragments.";
Presentation=>"presentation" [] "Publish semantic resource views.";
ScopedCreate=>"scoped_create" [] "Create a session with verified host-issued admission evidence.";
}

/// An offer may include future standard names. Dotted names are explicit extensions.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum AdvertisedCapability {
    /// Recognized optional protocol behavior.
    Known(StandardCapability),
    /// Explicit host extension.
    Extension(ExtensionName),
    /// Forward-compatible vocabulary, ignored by negotiation.
    UnknownStandard(UnknownCapabilityName),
}

/// Operational support, not an authority grant. Unknown names are unrepresentable.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CapabilitySet {
    standard: BTreeSet<StandardCapability>,
    extensions: BTreeSet<ExtensionName>,
}
impl FromIterator<StandardCapability> for CapabilitySet {
    fn from_iter<I: IntoIterator<Item = StandardCapability>>(iter: I) -> Self {
        Self {
            standard: iter.into_iter().collect(),
            ..Self::default()
        }
    }
}
impl CapabilitySet {
    /// A server with only Core mechanisms.
    pub fn new() -> Self {
        Self::default()
    }
    /// Declare installed optional support. Returns whether it was new.
    pub fn insert(&mut self, c: StandardCapability) -> bool {
        self.standard.insert(c)
    }
    /// Declare a recognized extension. Returns whether it was new.
    pub fn insert_extension(&mut self, name: ExtensionName) -> bool {
        self.extensions.insert(name)
    }
    /// Check membership without interpreting wire spellings.
    pub fn contains(&self, c: StandardCapability) -> bool {
        self.standard.contains(&c)
    }
    /// Check an exact extension name.
    pub fn contains_extension(&self, name: &ExtensionName) -> bool {
        self.extensions.contains(name)
    }
    /// Whether every requirement in this set is met by the other set.
    pub fn is_subset(&self, other: &Self) -> bool {
        self.standard.is_subset(&other.standard) && self.extensions.is_subset(&other.extensions)
    }
    /// Return a deterministic negotiation offer.
    pub fn advertised(&self) -> Vec<AdvertisedCapability> {
        self.standard
            .iter()
            .copied()
            .map(AdvertisedCapability::Known)
            .chain(
                self.extensions
                    .iter()
                    .cloned()
                    .map(AdvertisedCapability::Extension),
            )
            .collect()
    }
    /// Installed support restricted by configuration, with dependency closure.
    pub fn restricted(&self, allowed: &Self) -> Self {
        let mut result = Self {
            standard: self
                .standard
                .intersection(&allowed.standard)
                .copied()
                .collect(),
            extensions: self
                .extensions
                .intersection(&allowed.extensions)
                .cloned()
                .collect(),
        };
        loop {
            let missing = result
                .standard
                .iter()
                .copied()
                .find(|c| !c.requires().iter().all(|d| result.contains(*d)));
            let Some(c) = missing else {
                return result;
            };
            result.standard.remove(&c);
        }
    }
    /// Restrict installed support by configuration and peer offer. Repeatedly drop
    /// capabilities missing any dependency. A future standard name never confers authority.
    pub fn negotiate(&self, allowed: &Self, peer: &[AdvertisedCapability]) -> Self {
        let mut offered = Self::new();
        for c in peer {
            match c {
                AdvertisedCapability::Known(c) => {
                    offered.insert(*c);
                }
                AdvertisedCapability::Extension(n) if self.contains_extension(n) => {
                    offered.insert_extension(n.clone());
                }
                AdvertisedCapability::Extension(_) | AdvertisedCapability::UnknownStandard(_) => {}
            }
        }
        self.restricted(allowed).restricted(&offered)
    }
}
