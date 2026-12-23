//! A second domain with no AI-agent, inference, message-part, reasoning or
//! token vocabulary. Its presentation is a widget dashboard, not RAEP UI types.
use raep_types::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

mod implementation;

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
    /// Whether this challenge routes to the client-tools port.
    #[serde(default)]
    pub client_tools: bool,
}

/// Domain interaction answer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ServiceDecision {
    /// Action being decided.
    pub action: String,
    /// Whether the action is accepted.
    pub accept: bool,
    /// Whether this answer routes to the client-tools port.
    #[serde(default)]
    pub client_tools: bool,
    /// Optional resource reference carried by the answer.
    #[serde(default)]
    pub resource: Option<ResourceRef<ServiceResource>>,
}

impl InteractionChallenge for ServiceChallenge {
    type Answer = ServiceDecision;

    fn route(&self) -> InteractionRoute {
        if self.client_tools {
            InteractionRoute::ClientTools
        } else {
            InteractionRoute::Application
        }
    }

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
        /// Optional target resource; absent means the view's resource.
        #[serde(default)]
        resource: Option<ResourceRef<ServiceResource>>,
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
