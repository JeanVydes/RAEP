use super::Direction;
use crate::StandardCapability;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

mod schema;

macro_rules! frame_kinds {
    ($($dir:ident {$($kind:ident $wire:literal ($cap:expr) $doc:literal;)+})+)=>{
        /// Standard wire names and their normative metadata.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize, JsonSchema)]
        pub enum StandardFrameKind {
            $($(
                #[doc=$doc]
                #[serde(rename=$wire)]
                $kind,
            )+)+
        }
        impl StandardFrameKind {
            /// All known discriminators in declaration order.
            pub const ALL: &'static [Self] = &[$($(Self::$kind,)+)+];
            /// Exact discriminator.
            pub const fn as_str(self) -> &'static str {
                match self { $($(Self::$kind => $wire,)+)+ }
            }
            /// Purpose of this message.
            pub const fn description(self) -> &'static str {
                match self { $($(Self::$kind => $doc,)+)+ }
            }
            /// Family owning this payload.
            pub const fn direction(self) -> Direction {
                match self { $($(Self::$kind => Direction::$dir,)+)+ }
            }
            /// Required mechanism for the frame family. Nested content may require additional checks.
            pub const fn capability(self) -> Option<StandardCapability> {
                match self { $($(Self::$kind => $cap,)+)+ }
            }
        }
    };
}

frame_kinds! {
    Request {
        RequestDiscover "request.discover" (None) "Discover public agents and contracts.";
        RequestAttach "request.attach" (None) "Bind to a new or existing session.";
        RequestDetach "request.detach" (None) "Release this attachment.";
        RequestClose "request.close" (None) "Request closure of a session.";
        RequestResource "request.resource" (None) "Retrieve an authorized resource projection.";
        RequestPresentation "request.presentation" (Some(StandardCapability::Presentation)) "Read the current semantic view of an authorized resource.";
        RequestSubmit "request.submit" (None) "Submit one complete input.";
        RequestCancel "request.cancel" (None) "Request execution cancellation.";
        RequestInvoke "request.invoke" (None) "Invoke an exact extension contract.";
        RequestRespondInteraction "request.respond_interaction" (None) "Reply to one pending interaction.";
        RequestSteer "request.steer" (Some(StandardCapability::Steering)) "Address input to active work.";
        RequestStreamInput "request.stream_input" (Some(StandardCapability::StreamingInput)) "Deliver input incrementally.";
        RequestTransfer "request.transfer" (Some(StandardCapability::ContentTransfer)) "Transfer a bounded fragment.";
    }
    Response {
        ResponseDiscovery "response.discovery" (None) "Return visible public descriptors.";
        ResponseAttached "response.attached" (None) "Report an authorized binding.";
        ResponseDetached "response.detached" (None) "Confirm binding removal.";
        ResponseClosed "response.closed" (None) "Confirm session closure.";
        ResponseResource "response.resource" (None) "Return public resource content.";
        ResponsePresentation "response.presentation" (Some(StandardCapability::Presentation)) "Return the requested semantic view without creating a subscription.";
        ResponseAccepted "response.accepted" (None) "Confirm execution admission.";
        ResponseCancellationRequested "response.cancellation_requested" (None) "Confirm the request, not cancellation itself.";
        ResponseInvoked "response.invoked" (None) "Return a value or execution identity.";
        ResponseInteractionReceived "response.interaction_received" (None) "Confirm accepted response.";
        ResponseSteered "response.steered" (Some(StandardCapability::Steering)) "Report steering milestone.";
        ResponseInputReceived "response.input_received" (Some(StandardCapability::StreamingInput)) "Confirm input fragment.";
        ResponseTransferred "response.transferred" (Some(StandardCapability::ContentTransfer)) "Confirm transfer.";
        ResponseRejected "response.rejected" (None) "Reject the correlated request.";
    }
    Event {
        EventWithheld "event.withheld" (None) "Advance delivery at an undisclosed event without revealing its body or request.";
        EventExecution "event.execution" (None) "Publish execution lifecycle or activity.";
        EventMessage "event.message" (None) "Publish visible output incrementally.";
        EventTool "event.tool" (None) "Observe a tool call.";
        EventReasoning "event.reasoning" (None) "Show only host-exposed reasoning.";
        EventInteraction "event.interaction" (None) "Report an interaction.";
        EventUsage "event.usage" (None) "Publish measured usage.";
        EventOperationResult "event.operation_result" (None) "Deliver validated output of prolonged work.";
        EventSteering "event.steering" (Some(StandardCapability::Steering)) "Report a change in steering state.";
        EventPresentation "event.presentation" (Some(StandardCapability::Presentation)) "Publish a versioned semantic view.";
        EventExtension "event.extension" (None) "Publish an explicit extension observation.";
    }
    Control {
        ControlHello "control.hello" (None) "Offer server capabilities and limits.";
        ControlNegotiate "control.negotiate" (None) "Identify client and offer support.";
        ControlWelcome "control.welcome" (None) "Establish negotiated support.";
        ControlAck "control.ack" (None) "Acknowledge a delivered position.";
        ControlHeartbeat "control.heartbeat" (None) "Signal liveness.";
        ControlDeliveryInterrupted "control.delivery_interrupted" (None) "Server to client only: stop delivery on the named attachment without settling any request.";
        ControlReplay "control.replay" (None) "Resume a retained stream.";
    }
}
