use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Session event tied to a particular execution.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Observed<T> {
    /// Execution identity, independent of request correlation.
    pub execution: ExecutionId,
    /// Host-published observation associated with this execution.
    pub value: T,
}

/// Final output, validated against this exact contract before publication.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OperationOutput {
    /// Exact discovered operation and contract version.
    pub contract: OperationContractId,
    /// Value validated against the registered output schema.
    pub output: serde_json::Value,
}

/// Opaque named event, bounded by the frame limit.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtensionEvent<R> {
    /// Case-sensitive public name.
    pub name: ExtensionName,
    /// Target to authorize independently of the calling session.
    pub resource: ResourceRef<R>,
    /// Extension-owned JSON subject to the carrier frame bound.
    pub payload: serde_json::Value,
}

/// One pending request with a hard expiry.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InteractionOpened<Q> {
    /// Stable identifier within its typed domain.
    pub id: InteractionId,
    /// Exclusive expiry in Unix milliseconds.
    pub expires_at_ms: i64,
    /// Domain-defined challenge defining the permitted answer.
    pub request: Q,
}

/// Extension-owned challenge or response.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtensionInteraction {
    /// Case-sensitive public name.
    pub name: ExtensionName,
    /// Extension-owned JSON subject to the carrier frame bound.
    pub payload: serde_json::Value,
}

/// An immediate result or an observable execution with eventual output.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum InvocationOutcome<T> {
    /// Returned variant.
    Returned(T),
    /// Started variant.
    Started(ExecutionId),
}

/// Tool lifecycle observations, not instructions to run a tool.
///
/// `I` is the domain tool-call identity, `C` the call, `P` the progress detail
/// and `R` the result. RAEP owns the observable lifecycle and delivery; the
/// domain owns every field.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolObservation<I, C, P, R> {
    /// A tool call was requested.
    Requested(C),
    /// A tool call started.
    Started(I),
    /// A tool call reported domain-defined progress.
    Progress {
        /// Call identity.
        id: I,
        /// Domain-defined progress detail.
        detail: P,
    },
    /// A tool call settled with a domain-defined result.
    Settled {
        /// Call identity.
        id: I,
        /// Domain-defined final result.
        result: R,
    },
}

/// Tool observation specialized to one domain's tool vocabulary.
pub type DomainToolObservation<D> = ToolObservation<
    <D as crate::Domain>::ToolCallId,
    <D as crate::Domain>::ToolCall,
    <D as crate::Domain>::ToolProgress,
    <D as crate::Domain>::ToolResult,
>;

/// Interaction changes on the parent execution.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum InteractionEvent<Q> {
    /// Opened variant.
    Opened(InteractionOpened<Q>),
    /// Resolved variant.
    Resolved(InteractionId),
    /// Expired variant.
    Expired(InteractionId),
    /// Cancelled variant.
    Cancelled(InteractionId),
}

/// Steering acceptance is distinct from application.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum SteeringState {
    /// Accepted variant.
    Accepted,
    /// Deferred variant.
    Deferred,
    /// Applied variant.
    Applied,
    /// Rejected variant.
    Rejected,
}

impl SteeringState {
    /// Whether a final steering disposition was reported.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Applied | Self::Rejected)
    }
}

impl<T> std::fmt::Debug for Observed<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Observed")
            .field("execution", &self.execution)
            .field("value", &"<redacted>")
            .finish()
    }
}

impl std::fmt::Debug for OperationOutput {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OperationOutput")
            .field("contract", &self.contract)
            .field("output", &"<redacted>")
            .finish()
    }
}

impl<R> std::fmt::Debug for ExtensionEvent<R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExtensionEvent")
            .field("name", &self.name)
            .field("resource", &self.resource)
            .field("payload", &"<redacted>")
            .finish()
    }
}

impl<Q> std::fmt::Debug for InteractionOpened<Q> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InteractionOpened")
            .field("id", &self.id)
            .field("expires_at_ms", &self.expires_at_ms)
            .field("request", &"<domain request>")
            .finish()
    }
}

impl std::fmt::Debug for ExtensionInteraction {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExtensionInteraction")
            .field("name", &self.name)
            .field("payload", &"<redacted>")
            .finish()
    }
}

impl<T> std::fmt::Debug for InvocationOutcome<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Returned(_) => formatter.write_str("InvocationOutcome::Returned(<redacted>)"),
            Self::Started(execution) => formatter
                .debug_tuple("InvocationOutcome::Started")
                .field(execution)
                .finish(),
        }
    }
}

impl<I, C, P, R> std::fmt::Debug for ToolObservation<I, C, P, R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Requested(_) => "ToolObservation::Requested(<redacted>)",
            Self::Started(_) => "ToolObservation::Started(<redacted>)",
            Self::Progress { .. } => "ToolObservation::Progress(<redacted>)",
            Self::Settled { .. } => "ToolObservation::Settled(<redacted>)",
        };
        formatter.write_str(name)
    }
}

impl<Q> std::fmt::Debug for InteractionEvent<Q> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Opened(opened) => formatter
                .debug_tuple("InteractionEvent::Opened")
                .field(opened)
                .finish(),
            Self::Resolved(id) => formatter
                .debug_tuple("InteractionEvent::Resolved")
                .field(id)
                .finish(),
            Self::Expired(id) => formatter
                .debug_tuple("InteractionEvent::Expired")
                .field(id)
                .finish(),
            Self::Cancelled(id) => formatter
                .debug_tuple("InteractionEvent::Cancelled")
                .field(id)
                .finish(),
        }
    }
}
