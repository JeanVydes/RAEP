use super::StandardFrameKind;
use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Event messages for one domain.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(tag = "type", content = "payload", deny_unknown_fields)]
pub enum Event<D: Domain> {
    /// Advance delivery at an undisclosed event without revealing its body or request.
    #[serde(rename = "event.withheld")]
    Withheld(Withheld),
    /// Publish execution lifecycle or activity.
    #[serde(rename = "event.execution")]
    Execution(ExecutionObservationPayload<D::Activity>),
    /// Publish visible output incrementally.
    #[serde(rename = "event.message")]
    Message(Observed<D::MessageEvent>),
    /// Observe a tool call.
    #[serde(rename = "event.tool")]
    Tool(Observed<DomainToolObservation<D>>),
    /// Show only host-exposed reasoning.
    #[serde(rename = "event.reasoning")]
    Reasoning(Observed<D::Reasoning>),
    /// Report an interaction.
    #[serde(rename = "event.interaction")]
    Interaction(Observed<InteractionEvent<D::InteractionRequest>>),
    /// Publish measured usage.
    #[serde(rename = "event.usage")]
    Usage(Observed<D::Usage>),
    /// Deliver validated output of prolonged work.
    #[serde(rename = "event.operation_result")]
    OperationResult(Observed<OperationOutput>),
    /// Report a change in steering state.
    #[serde(rename = "event.steering")]
    Steering(SteeringUpdate),
    /// Publish a versioned semantic view.
    #[serde(rename = "event.presentation")]
    Presentation(View<D>),
    /// Publish an explicit extension observation.
    #[serde(rename = "event.extension")]
    Extension(ExtensionEvent<D::Resource>),
}

impl<D: Domain> super::sealed::Sealed for Event<D> {}
impl<D: Domain> super::WireMessage for Event<D> {
    type Metadata = EventPosition;
    fn frame_kind(&self) -> StandardFrameKind {
        match self {
            Self::Withheld(_) => StandardFrameKind::EventWithheld,
            Self::Execution(_) => StandardFrameKind::EventExecution,
            Self::Message(_) => StandardFrameKind::EventMessage,
            Self::Tool(_) => StandardFrameKind::EventTool,
            Self::Reasoning(_) => StandardFrameKind::EventReasoning,
            Self::Interaction(_) => StandardFrameKind::EventInteraction,
            Self::Usage(_) => StandardFrameKind::EventUsage,
            Self::OperationResult(_) => StandardFrameKind::EventOperationResult,
            Self::Steering(_) => StandardFrameKind::EventSteering,
            Self::Presentation(_) => StandardFrameKind::EventPresentation,
            Self::Extension(_) => StandardFrameKind::EventExtension,
        }
    }
}

impl<D: Domain> Event<D> {
    /// Execution associated with this observation, if any.
    pub fn execution(&self) -> Option<&ExecutionId> {
        match self {
            Self::Withheld(_) => None,
            Self::Execution(p) => Some(&p.execution_id),
            Self::Message(p) => Some(&p.execution),
            Self::Tool(p) => Some(&p.execution),
            Self::Reasoning(p) => Some(&p.execution),
            Self::Interaction(p) => Some(&p.execution),
            Self::Usage(p) => Some(&p.execution),
            Self::OperationResult(p) => Some(&p.execution),
            Self::Steering(p) => Some(&p.execution),
            Self::Presentation(v) => match &v.resource {
                ResourceRef::Execution(id) => Some(id),
                _ => None,
            },
            Self::Extension(e) => match &e.resource {
                ResourceRef::Execution(id) => Some(id),
                _ => None,
            },
        }
    }
    /// True only on authoritative settlement, never because an output or ACK arrived.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Execution(p) if p.observation.is_terminal())
    }
}

impl<D: Domain> Clone for Event<D> {
    fn clone(&self) -> Self {
        match self {
            Self::Withheld(value) => Self::Withheld(value.clone()),
            Self::Execution(value) => Self::Execution(value.clone()),
            Self::Message(value) => Self::Message(value.clone()),
            Self::Tool(value) => Self::Tool(value.clone()),
            Self::Reasoning(value) => Self::Reasoning(value.clone()),
            Self::Interaction(value) => Self::Interaction(value.clone()),
            Self::Usage(value) => Self::Usage(value.clone()),
            Self::OperationResult(value) => Self::OperationResult(value.clone()),
            Self::Steering(value) => Self::Steering(value.clone()),
            Self::Presentation(value) => Self::Presentation(value.clone()),
            Self::Extension(value) => Self::Extension(value.clone()),
        }
    }
}

impl<D: Domain> PartialEq for Event<D> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Withheld(a), Self::Withheld(b)) => a == b,
            (Self::Execution(a), Self::Execution(b)) => a == b,
            (Self::Message(a), Self::Message(b)) => a == b,
            (Self::Tool(a), Self::Tool(b)) => a == b,
            (Self::Reasoning(a), Self::Reasoning(b)) => a == b,
            (Self::Interaction(a), Self::Interaction(b)) => a == b,
            (Self::Usage(a), Self::Usage(b)) => a == b,
            (Self::OperationResult(a), Self::OperationResult(b)) => a == b,
            (Self::Steering(a), Self::Steering(b)) => a == b,
            (Self::Presentation(a), Self::Presentation(b)) => a == b,
            (Self::Extension(a), Self::Extension(b)) => a == b,
            _ => false,
        }
    }
}

impl<D: Domain> std::fmt::Debug for Event<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Withheld(value) => formatter
                .debug_tuple("Event::Withheld")
                .field(value)
                .finish(),
            Self::Execution(value) => formatter
                .debug_tuple("Event::Execution")
                .field(value)
                .finish(),
            Self::Message(value) => formatter
                .debug_tuple("Event::Message")
                .field(value)
                .finish(),
            Self::Tool(value) => formatter.debug_tuple("Event::Tool").field(value).finish(),
            Self::Reasoning(value) => formatter
                .debug_tuple("Event::Reasoning")
                .field(value)
                .finish(),
            Self::Interaction(value) => formatter
                .debug_tuple("Event::Interaction")
                .field(value)
                .finish(),
            Self::Usage(value) => formatter.debug_tuple("Event::Usage").field(value).finish(),
            Self::OperationResult(observed) => formatter
                .debug_struct("Event::OperationResult")
                .field("execution", &observed.execution)
                .field("contract", &observed.value.contract)
                .field("output", &"<redacted>")
                .finish(),
            Self::Steering(value) => formatter
                .debug_tuple("Event::Steering")
                .field(value)
                .finish(),
            Self::Presentation(value) => formatter
                .debug_tuple("Event::Presentation")
                .field(value)
                .finish(),
            Self::Extension(value) => formatter
                .debug_tuple("Event::Extension")
                .field(value)
                .finish(),
        }
    }
}
