#![warn(missing_docs)]

//! Application vocabulary supplied by the consumer of the protocol.
//!
//! RAEP owns identities, ordering, authority, bounds, delivery and replay.
//! The domain owns the meaning and structure of its agents, resources,
//! messages, tools, reasoning, usage, activities, interactions and
//! presentation. None of these associated types has a default vocabulary.

use crate::{
    CapabilitySet, OperationContractId, PresentationError, PresentationLimits, ResourceRef,
};
use schemars::JsonSchema;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::fmt::Debug;
use std::hash::Hash;

/// A domain value carried on the wire.
///
/// The bounds are limited to what the protocol actually needs: cloning and
/// equality for in-process protocol state, serialization for the wire and
/// the async worker boundary. No default, ordering, hashing or numeric
/// interpretation is imposed on a domain value.
pub trait DomainValue:
    Clone + Debug + PartialEq + Serialize + DeserializeOwned + JsonSchema + Send + Sync + 'static
{
}

impl<T> DomainValue for T where
    T: Clone
        + Debug
        + PartialEq
        + Serialize
        + DeserializeOwned
        + JsonSchema
        + Send
        + Sync
        + 'static
{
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
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OperationReference<R> {
    /// Exact operation contract name and version.
    pub contract: OperationContractId,
    /// Resource the represented action targets.
    pub resource: ResourceRef<R>,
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
    /// # Errors
    /// Returns the first domain or structural bound violated.
    fn validate(&self, limits: &PresentationLimits) -> Result<(), PresentationError>;

    /// Exact operation references that must be checked against the registry,
    /// negotiated capabilities and caller authorization. References without a
    /// more specific target must use `default_resource` (the view's resource).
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
    /// Public agent representation returned by discovery.
    type Agent: DomainValue;
    /// Stable identity of an agent.
    type AgentId: DomainValue;
    /// Application resource vocabulary.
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
