//! Opt-in JSON Schema generation capability for domains.
use crate::Domain;
use schemars::JsonSchema;

/// Opt-in schema-generation capability for a [`Domain`].
///
/// Participating in RAEP communication does not require implementing this
/// trait. It is used only by `StandardFrameKind::payload_schema<D>()` and the
/// reference schema generator; every associated value must implement
/// [`JsonSchema`](schemars::JsonSchema) to generate its machine-readable schema.
pub trait DomainSchema:
    Domain<
    Agent: JsonSchema,
    AgentId: JsonSchema,
    Resource: JsonSchema,
    ResourceKind: JsonSchema,
    SessionTarget: JsonSchema,
    MessageId: JsonSchema,
    Message: JsonSchema,
    MessageEvent: JsonSchema,
    Content: JsonSchema,
    ContentPart: JsonSchema,
    ToolCallId: JsonSchema,
    ToolCall: JsonSchema,
    ToolProgress: JsonSchema,
    ToolResult: JsonSchema,
    Reasoning: JsonSchema,
    Usage: JsonSchema,
    Activity: JsonSchema,
    InteractionRequest: JsonSchema,
    InteractionAnswer: JsonSchema,
    Presentation: JsonSchema,
>
{
}

impl<D: Domain> DomainSchema for D
where
    D: Domain,
    D::Agent: JsonSchema,
    D::AgentId: JsonSchema,
    D::Resource: JsonSchema,
    D::ResourceKind: JsonSchema,
    D::SessionTarget: JsonSchema,
    D::MessageId: JsonSchema,
    D::Message: JsonSchema,
    D::MessageEvent: JsonSchema,
    D::Content: JsonSchema,
    D::ContentPart: JsonSchema,
    D::ToolCallId: JsonSchema,
    D::ToolCall: JsonSchema,
    D::ToolProgress: JsonSchema,
    D::ToolResult: JsonSchema,
    D::Reasoning: JsonSchema,
    D::Usage: JsonSchema,
    D::Activity: JsonSchema,
    D::InteractionRequest: JsonSchema,
    D::InteractionAnswer: JsonSchema,
    D::Presentation: JsonSchema,
{
}
