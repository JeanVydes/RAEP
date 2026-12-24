#![warn(missing_docs)]

//! Application vocabulary supplied by the consumer of the protocol.
//!
//! RAEP owns identities, ordering, authority, bounds, delivery and replay.
//! The domain owns the meaning and structure of its agents, resources,
//! messages, tools, reasoning, usage, activities, interactions and
//! presentation. None of these associated types has a default vocabulary.

use crate::{
    CapabilitySet, ContractVersion, ExtensionName, IdentifierError, OperationContractId,
    PresentationBudget, PresentationError, PresentationLimits, ResourceRef,
};
use schemars::JsonSchema;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::hash::Hash;

mod schema;
pub use schema::DomainSchema;

/// A domain value carried on the wire.
///
/// The bounds are limited to what communication and protocol state need:
/// cloning and equality for in-process delivery/replay, serialization for the
/// wire and durable journal, and thread-safety for async workers and shared
/// server state. Debug and schema generation are not required to communicate.
/// No default, ordering, hashing or numeric interpretation is imposed on a
/// domain value.
pub trait DomainValue:
    Clone + PartialEq + Serialize + DeserializeOwned + Send + Sync + 'static
{
}

impl<T> DomainValue for T where
    T: Clone + PartialEq + Serialize + DeserializeOwned + Send + Sync + 'static
{
}

/// Stable identity and exact version of a domain vocabulary.
///
/// `name` identifies the semantic domain independently of the RAEP wire
/// version. `version` is an opaque exact vocabulary version, never compared
/// as an ordered or “latest” string. Compatibility between versions is an
/// explicit domain decision, not a JSON Schema hash.
#[derive(
    Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize, JsonSchema,
)]
#[serde(deny_unknown_fields)]
pub struct DomainIdentity {
    /// Namespaced domain name, independent of the RAEP wire version.
    pub name: ExtensionName,
    /// Exact vocabulary version.
    pub version: ContractVersion,
}

impl DomainIdentity {
    /// Binds one domain name to one exact vocabulary version.
    pub fn new(name: ExtensionName, version: ContractVersion) -> Self {
        Self { name, version }
    }
}

/// A domain-defined interaction challenge.
///
/// The typed `accepts` contract is mandatory: the protocol calls it before a
/// challenge can be claimed, so a host cannot omit compatibility validation.
pub trait InteractionChallenge: DomainValue {
    /// Answer accepted by this challenge.
    type Answer: DomainValue;

    /// Delivery route this challenge commits to. The protocol rejects an
    /// answer whose [`InteractionRoute`] differs from this original route.
    fn route(&self) -> InteractionRoute;

    /// Checks semantic compatibility between the challenge and an answer,
    /// independent of authority, expiry and correlation.
    fn accepts(&self, answer: &Self::Answer) -> bool;
}

/// Exact operation reference carried by a presentation, including its target
/// resource. RAEP validates the contract and authorizes `resource`, never only
/// the view's own resource.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OperationReference<R> {
    /// Exact operation contract name and version.
    pub contract: OperationContractId,
    /// Resource the represented action targets.
    pub resource: ResourceRef<R>,
}

impl<R> std::fmt::Debug for OperationReference<R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OperationReference")
            .field("contract", &self.contract)
            .field("resource", &self.resource)
            .finish()
    }
}

/// A domain-defined presentation vocabulary.
///
/// RAEP owns view identity, revision ordering, resource binding, authorization,
/// delivery, replay, operation-reference checks and overall byte limits.
/// The domain validates its own structure and reports every operation
/// reference, with its exact target resource, that it contains.
pub trait PresentationVocabulary: DomainValue {
    /// Resource vocabulary of this presentation.
    type Resource;

    /// Validates the domain vocabulary against the caller's limits.
    ///
    /// The implementation owns all component-specific depth, node, string,
    /// item and semantic checks. It charges its nodes to `budget`, which is
    /// shared by root and fallback for the complete view. Returning `Ok(())`
    /// asserts that this value satisfies its vocabulary limits.
    ///
    /// # Errors
    /// Returns the first domain or structural bound violated.
    fn validate(
        &self,
        limits: &PresentationLimits,
        budget: &mut PresentationBudget,
    ) -> Result<(), PresentationError>;

    /// Exact operation references that must be checked against the registry,
    /// negotiated capabilities and caller authorization. References without a
    /// more specific target must use `default_resource` (the view's resource).
    ///
    /// Completeness is a domain obligation: RAEP cannot inspect an opaque
    /// presentation value to discover an omitted operation reference.
    fn operations(
        &self,
        default_resource: &ResourceRef<Self::Resource>,
    ) -> Vec<OperationReference<Self::Resource>>;
}

/// Where an accepted interaction answer is delivered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InteractionRoute {
    /// Ordinary answer delivered through [`Domain`]'s interaction port.
    Application,
    /// Client-tool settlement delivered through the client-tools port.
    ClientTools,
}

/// The complete application vocabulary used by one RAEP deployment.
///
/// Implementations are static vocabulary declarations, not runtimes, service
/// locators or policy engines: they hold no host state, perform no I/O and
/// never grant authority. RAEP owns authentication, authorization, admission,
/// lifecycle, ordering, replay and recovery. The methods on this trait are
/// pure projections and semantic predicates used at those protocol boundaries;
/// none replaces an authority decision.
pub trait Domain: Sized + 'static {
    /// Stable identity and exact version of this domain vocabulary.
    ///
    /// # Errors
    /// Returns an identifier error if the declared name or version is invalid.
    fn identity() -> Result<DomainIdentity, IdentifierError>;

    /// Whether this domain accepts a peer's declared domain identity.
    ///
    /// The default requires exact equality of `name` and `version`. A domain
    /// that intentionally accepts another version must override this with an
    /// explicit bidirectional compatibility contract covering every payload
    /// it may exchange; returning true does not authorize any operation.
    /// Returning false rejects negotiation before a connection can admit
    /// domain-dependent requests.
    fn compatible_with(peer: &DomainIdentity) -> bool {
        Self::identity().is_ok_and(|local| peer == &local)
    }

    /// Public agent representation returned by discovery.
    type Agent: DomainValue;
    /// Stable identity of an agent.
    type AgentId: DomainValue;
    /// Application resource vocabulary.
    ///
    /// `Eq`, `Hash`, `Ord`, serialization and deserialization MUST describe
    /// the same semantic resource identity consistently and deterministically.
    /// RAEP uses these implementations directly; it cannot enforce their
    /// coherence for an arbitrary host type.
    type Resource: DomainValue + Eq + Hash + Ord;
    /// Applicability class of an application resource.
    type ResourceKind: DomainValue;
    /// Domain-specific target of a session creation.
    type SessionTarget: DomainValue;

    /// Identity of a message addressed by incremental input.
    type MessageId: DomainValue;
    /// Complete submitted message.
    type Message: DomainValue;
    /// Incremental observation of message output.
    type MessageEvent: DomainValue;
    /// Ordered content carried by steering and resource projection.
    type Content: DomainValue;
    /// One incremental content fragment.
    type ContentPart: DomainValue;

    /// Identity of one tool call.
    type ToolCallId: DomainValue;
    /// Public description of a tool call.
    type ToolCall: DomainValue;
    /// Public progress detail of one tool call.
    type ToolProgress: DomainValue;
    /// Outcome of one tool call.
    type ToolResult: DomainValue;

    /// Publicly exposable reasoning value.
    type Reasoning: DomainValue;
    /// Measured usage value.
    type Usage: DomainValue;
    /// One observable activity.
    type Activity: DomainValue;

    /// Interaction challenge vocabulary.
    type InteractionRequest: InteractionChallenge<Answer = Self::InteractionAnswer>;
    /// Interaction answer vocabulary.
    type InteractionAnswer: DomainValue;
    /// Presentation root vocabulary.
    type Presentation: PresentationVocabulary<Resource = Self::Resource>;

    /// Minimal agent identity accessor for discovery and host correlation.
    fn agent_id(agent: &Self::Agent) -> &Self::AgentId;

    /// Applicability class of one domain resource.
    fn resource_kind(resource: &Self::Resource) -> Self::ResourceKind;

    /// Resource an attach target acts on for authorization and fingerprints.
    fn session_target_resource(target: &Self::SessionTarget) -> ResourceRef<Self::Resource>;

    /// Resource references carried by a submitted message.
    fn message_resource_references(message: &Self::Message) -> Vec<ResourceRef<Self::Resource>>;

    /// Resource references carried by ordered content.
    fn content_resource_references(content: &Self::Content) -> Vec<ResourceRef<Self::Resource>>;

    /// Resource references carried by one content fragment.
    fn content_part_resource_references(
        part: &Self::ContentPart,
    ) -> Vec<ResourceRef<Self::Resource>>;

    /// Resource references carried by one interaction answer.
    fn interaction_answer_resource_references(
        answer: &Self::InteractionAnswer,
    ) -> Vec<ResourceRef<Self::Resource>>;

    /// Whether a submitted message only uses negotiated capabilities.
    fn message_supported(message: &Self::Message, negotiated: &CapabilitySet) -> bool;

    /// Whether ordered content only uses negotiated capabilities.
    fn content_supported(content: &Self::Content, negotiated: &CapabilitySet) -> bool;

    /// Whether one content fragment only uses negotiated capabilities.
    fn content_part_supported(part: &Self::ContentPart, negotiated: &CapabilitySet) -> bool;

    /// Whether an interaction challenge only uses negotiated capabilities.
    fn interaction_request_supported(
        request: &Self::InteractionRequest,
        negotiated: &CapabilitySet,
    ) -> bool;

    /// Whether an interaction answer only uses negotiated capabilities.
    fn interaction_answer_supported(
        answer: &Self::InteractionAnswer,
        negotiated: &CapabilitySet,
    ) -> bool;

    /// Delivery route of one accepted interaction answer.
    fn interaction_answer_route(answer: &Self::InteractionAnswer) -> InteractionRoute;
}
