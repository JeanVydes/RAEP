//! A second domain with no AI-agent, inference, message-part, reasoning or
//! token vocabulary. Its presentation is a widget dashboard, not RAEP UI types.
use raep_types::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Marker for the service-operations domain.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ServiceDomain;

/// Public service front, not an AI agent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceFront {
    /// Stable service identity.
    pub service: String,
    /// Deployment region.
    pub region: String,
}

/// Domain resources: services and support tickets.
#[derive(
    Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ServiceResource {
    /// An infrastructure service.
    Service(String),
    /// A support ticket.
    Ticket(String),
}

/// Applicability class of a service resource.
#[derive(
    Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ServiceResourceKind {
    /// Service class.
    Service,
    /// Ticket class.
    Ticket,
}

/// Session creation target: a service and channel, not an AI agent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceRequest {
    /// Service name.
    pub service: String,
    /// Requested channel.
    pub channel: String,
}

/// One fragment of a service message or document.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceFragment {
    /// Fragment text.
    pub text: String,
    /// Optional domain resource reference.
    pub reference: Option<ResourceRef<ServiceResource>>,
}

/// Complete submitted service message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceMessage {
    /// Message identity used by streaming input.
    pub id: String,
    /// Ordered fragments.
    pub fragments: Vec<ServiceFragment>,
}

/// Visible service content.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceDocument {
    /// Ordered fragments.
    pub fragments: Vec<ServiceFragment>,
}

/// Incremental progress observation for a service message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceProgress {
    /// Human-readable stage label.
    pub label: String,
    /// Completion percentage, bounded by the domain validator.
    pub percent: u8,
}

/// Domain-defined tool call: a maintenance job.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceJob {
    /// Job identity.
    pub id: String,
    /// Job name.
    pub name: String,
}

/// Domain-defined tool progress detail.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceJobProgress {
    /// Current stage.
    pub stage: String,
}

/// Domain-defined tool result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceJobResult {
    /// Whether the job succeeded.
    pub ok: bool,
    /// Bounded diagnostic summary.
    pub summary: String,
}

/// Domain reasoning/note value.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceNote {
    /// Note text.
    pub text: String,
}

/// Domain usage value, measured in operations rather than tokens.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceMeter {
    /// Operations performed.
    pub operations: u64,
}

/// Domain-defined activity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceActivity {
    /// Activity label.
    pub label: String,
}

/// Domain interaction challenge.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceChallenge {
    /// Action the answer must address.
    pub action: String,
    /// Public detail.
    pub detail: String,
}

/// Domain interaction answer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceDecision {
    /// Action being decided.
    pub action: String,
    /// Whether the action is accepted.
    pub accept: bool,
}

impl InteractionChallenge for ServiceChallenge {
    type Answer = ServiceDecision;

    fn accepts(&self, answer: &Self::Answer) -> bool {
        self.action == answer.action
    }
}

/// A dashboard widget tree, deliberately unrelated to `raep_reference::Component`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "widget", rename_all = "snake_case")]
pub enum ServiceWidget {
    /// Percent gauge.
    Gauge {
        /// Gauge label.
        label: String,
        /// Completion percentage, 0..=100.
        percent: u8,
    },
    /// A rack with nested slots.
    Rack {
        /// Rack title.
        title: String,
        /// Ordered slots.
        slots: Vec<RackSlot>,
    },
    /// A banner message.
    Banner {
        /// Banner text.
        text: String,
    },
    /// A discoverable operation control.
    Command {
        /// Operation contract to invoke.
        operation: OperationContractId,
        /// Control caption.
        caption: String,
    },
}

/// One slot inside a rack.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RackSlot {
    /// Slot name.
    pub name: String,
    /// Nested widget.
    pub widget: Box<ServiceWidget>,
}

impl Domain for ServiceDomain {
    type Agent = ServiceFront;
    type AgentId = String;
    type Resource = ServiceResource;
    type ResourceKind = ServiceResourceKind;
    type SessionTarget = ServiceRequest;

    type MessageId = String;
    type Message = ServiceMessage;
    type MessageEvent = ServiceProgress;
    type Content = ServiceDocument;
    type ContentPart = ServiceFragment;

    type ToolCallId = String;
    type ToolCall = ServiceJob;
    type ToolProgress = ServiceJobProgress;
    type ToolResult = ServiceJobResult;

    type Reasoning = ServiceNote;
    type Usage = ServiceMeter;
    type Activity = ServiceActivity;

    type InteractionRequest = ServiceChallenge;
    type InteractionAnswer = ServiceDecision;
    type Presentation = ServiceWidget;

    fn agent_id(agent: &Self::Agent) -> &Self::AgentId {
        &agent.service
    }

    fn resource_kind(resource: &Self::Resource) -> Self::ResourceKind {
        match resource {
            ServiceResource::Service(_) => ServiceResourceKind::Service,
            ServiceResource::Ticket(_) => ServiceResourceKind::Ticket,
        }
    }

    fn session_target_resource(target: &Self::SessionTarget) -> ResourceRef<Self::Resource> {
        ResourceRef::Domain(ServiceResource::Service(target.service.clone()))
    }

    fn message_resource_references(message: &Self::Message) -> Vec<ResourceRef<Self::Resource>> {
        message
            .fragments
            .iter()
            .filter_map(|fragment| fragment.reference.clone())
            .collect()
    }

    fn content_resource_references(content: &Self::Content) -> Vec<ResourceRef<Self::Resource>> {
        content
            .fragments
            .iter()
            .filter_map(|fragment| fragment.reference.clone())
            .collect()
    }

    fn content_part_resource_references(
        part: &Self::ContentPart,
    ) -> Vec<ResourceRef<Self::Resource>> {
        part.reference.iter().cloned().collect()
    }

    fn interaction_answer_resource_references(
        _answer: &Self::InteractionAnswer,
    ) -> Vec<ResourceRef<Self::Resource>> {
        Vec::new()
    }

    fn message_supported(_message: &Self::Message, _negotiated: &CapabilitySet) -> bool {
        true
    }

    fn content_supported(_content: &Self::Content, _negotiated: &CapabilitySet) -> bool {
        true
    }

    fn content_part_supported(_part: &Self::ContentPart, _negotiated: &CapabilitySet) -> bool {
        true
    }

    fn interaction_request_supported(
        _request: &Self::InteractionRequest,
        _negotiated: &CapabilitySet,
    ) -> bool {
        true
    }

    fn interaction_answer_supported(
        _answer: &Self::InteractionAnswer,
        _negotiated: &CapabilitySet,
    ) -> bool {
        true
    }

    fn interaction_answer_route(_answer: &Self::InteractionAnswer) -> InteractionRoute {
        InteractionRoute::Application
    }
}
