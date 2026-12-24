use super::StandardFrameKind;
use crate::*;

impl StandardFrameKind {
    /// Draft 2020-12 payload contract for a concrete domain.
    pub fn payload_schema<D: DomainSchema>(self) -> schemars::Schema {
        match self {
            Self::RequestDiscover => schemars::schema_for!(DiscoverRequest),
            Self::RequestAttach => schemars::schema_for!(AttachRequest<D>),
            Self::RequestDetach => schemars::schema_for!(DetachRequest),
            Self::RequestClose => schemars::schema_for!(CloseRequest),
            Self::RequestResource => schemars::schema_for!(ResourceRequest<D>),
            Self::RequestPresentation => schemars::schema_for!(ResourceRequest<D>),
            Self::RequestSubmit => schemars::schema_for!(SubmitRequest<D>),
            Self::RequestCancel => schemars::schema_for!(CancelRequest),
            Self::RequestInvoke => schemars::schema_for!(InvokeRequest<D>),
            Self::RequestRespondInteraction => {
                schemars::schema_for!(InteractionResponse<D::InteractionAnswer>)
            }
            Self::RequestSteer => schemars::schema_for!(SteerRequest<D>),
            Self::RequestStreamInput => schemars::schema_for!(StreamInputRequest<D>),
            Self::RequestTransfer => schemars::schema_for!(TransferRequest<D>),
            Self::ResponseDiscovery => schemars::schema_for!(DiscoveryResult<D>),
            Self::ResponseAttached => schemars::schema_for!(Attachment),
            Self::ResponseDetached => schemars::schema_for!(AttachmentId),
            Self::ResponseClosed => schemars::schema_for!(SessionId),
            Self::ResponseResource => schemars::schema_for!(ResourceResult<D>),
            Self::ResponsePresentation => schemars::schema_for!(View<D>),
            Self::ResponseAccepted => schemars::schema_for!(ExecutionAccepted),
            Self::ResponseCancellationRequested => schemars::schema_for!(ExecutionId),
            Self::ResponseInvoked => schemars::schema_for!(InvocationOutcome<serde_json::Value>),
            Self::ResponseInteractionReceived => schemars::schema_for!(InteractionId),
            Self::ResponseSteered => schemars::schema_for!(SteeringUpdate),
            Self::ResponseInputReceived => schemars::schema_for!(D::MessageId),
            Self::ResponseTransferred => schemars::schema_for!(ResourceId),
            Self::ResponseRejected => schemars::schema_for!(ProtocolError),
            Self::EventWithheld => schemars::schema_for!(Withheld),
            Self::EventExecution => schemars::schema_for!(ExecutionObservationPayload<D::Activity>),
            Self::EventMessage => schemars::schema_for!(Observed<D::MessageEvent>),
            Self::EventTool => schemars::schema_for!(
                Observed<
                    ToolObservation<D::ToolCallId, D::ToolCall, D::ToolProgress, D::ToolResult>,
                >
            ),
            Self::EventReasoning => schemars::schema_for!(Observed<D::Reasoning>),
            Self::EventInteraction => {
                schemars::schema_for!(Observed<InteractionEvent<D::InteractionRequest>>)
            }
            Self::EventUsage => schemars::schema_for!(Observed<D::Usage>),
            Self::EventOperationResult => schemars::schema_for!(Observed<OperationOutput>),
            Self::EventSteering => schemars::schema_for!(SteeringUpdate),
            Self::EventPresentation => schemars::schema_for!(View<D>),
            Self::EventExtension => schemars::schema_for!(ExtensionEvent<D::Resource>),
            Self::ControlHello => schemars::schema_for!(Hello),
            Self::ControlNegotiate => schemars::schema_for!(Negotiate),
            Self::ControlWelcome => schemars::schema_for!(Welcome),
            Self::ControlAck => schemars::schema_for!(Ack),
            Self::ControlHeartbeat => schemars::schema_for!(Heartbeat),
            Self::ControlDeliveryInterrupted => schemars::schema_for!(DeliveryInterrupted),
            Self::ControlReplay => schemars::schema_for!(Replay),
        }
    }
}
