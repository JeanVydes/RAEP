//! Reference application domain for RAEP examples, conformance fixtures and
//! compatibility tests.
//!
//! This crate intentionally lives outside RAEP and is not published. It defines
//! a rich agent/chat vocabulary and re-exports the protocol types specialized
//! for [`ReferenceDomain`] so consumers can use the ordinary RAEP mechanisms
//! without teaching the protocol about messages, tools, reasoning or widgets.
//! Production protocol crates never depend on it.
#![warn(missing_docs)]

pub use raep_types::*;

mod activity;
mod assembly;
mod domain;
mod ids;
mod interaction;
mod message;
mod presentation;
mod tool;
mod usage;

pub use activity::*;
pub use assembly::*;
pub use domain::*;
pub use ids::*;
pub use interaction::*;
pub use message::*;
pub use presentation::*;
pub use tool::*;
pub use usage::*;

/// Reference opened interaction.
pub type InteractionOpened = raep_types::InteractionOpened<InteractionRequest>;
/// Reference interaction event.
pub type InteractionEvent = raep_types::InteractionEvent<InteractionRequest>;
/// Reference tool observation lifecycle.
pub type ToolObservation =
    raep_types::ToolObservation<ToolCallId, ToolCall, ToolProgress, ToolResult>;
/// Reference activities set.
pub type ActivitySet = raep_types::ActivitySet<Activity>;

/// RAEP frame for the reference domain.
pub type Frame = raep_types::Frame<ReferenceDomain>;
/// RAEP request for the reference domain.
pub type Request = raep_types::Request<ReferenceDomain>;
/// RAEP response for the reference domain.
pub type Response = raep_types::Response<ReferenceDomain>;
/// RAEP event for the reference domain.
pub type Event = raep_types::Event<ReferenceDomain>;
/// RAEP view for the reference domain.
pub type View = raep_types::View<ReferenceDomain>;
/// Validated RAEP view for the reference domain.
pub type ValidatedView = raep_types::ValidatedView<ReferenceDomain>;
/// RAEP view outcome for the reference domain.
pub type ViewOutcome = raep_types::ViewOutcome<ReferenceDomain>;
/// Resource reference for the reference domain.
pub type ResourceRef = raep_types::ResourceRef<ReferenceResource>;
/// Resource kind for the reference domain.
pub type ResourceKind = raep_types::ResourceKind<ReferenceResourceKind>;
/// Session creation target for the reference domain.
pub type SessionTarget = raep_types::SessionTarget<AgentId>;
/// Agent descriptor for the reference domain.
pub type AgentDescriptor = raep_types::AgentDescriptor<Agent, ResourceRef>;
/// Discovery result for the reference domain.
pub type DiscoveryResult = raep_types::DiscoveryResult<ReferenceDomain>;
/// Operation descriptor for the reference domain.
pub type OperationDescriptor = raep_types::OperationDescriptor<ReferenceResourceKind>;
/// Attach request for the reference domain.
pub type AttachRequest = raep_types::AttachRequest<ReferenceDomain>;
/// Resource request for the reference domain.
pub type ResourceRequest = raep_types::ResourceRequest<ReferenceDomain>;
/// Resource result for the reference domain.
pub type ResourceResult = raep_types::ResourceResult<ReferenceDomain>;
/// Submit request for the reference domain.
pub type SubmitRequest = raep_types::SubmitRequest<ReferenceDomain>;
/// Invoke request for the reference domain.
pub type InvokeRequest = raep_types::InvokeRequest<ReferenceDomain>;
/// Interaction response request for the reference domain.
pub type InteractionResponse = raep_types::InteractionResponse<InteractionAnswer>;
/// Steer request for the reference domain.
pub type SteerRequest = raep_types::SteerRequest<ReferenceDomain>;
/// Stream input request for the reference domain.
pub type StreamInputRequest = raep_types::StreamInputRequest<ReferenceDomain>;
/// Transfer request for the reference domain.
pub type TransferRequest = raep_types::TransferRequest<ReferenceDomain>;
/// Extension event for the reference domain.
pub type ExtensionEvent = raep_types::ExtensionEvent<ReferenceResource>;
/// Execution observation for the reference domain.
pub type ExecutionObservation = raep_types::ExecutionObservation<Activity>;
/// Execution observation payload for the reference domain.
pub type ExecutionObservationPayload = raep_types::ExecutionObservationPayload<Activity>;
/// Incremental input chunk for the reference domain.
pub type InputChunk = raep_types::InputChunk<ContentPart>;
