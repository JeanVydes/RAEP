use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

mod sealed {
    pub trait Sealed {}
}
/// A closed family of wire messages. Only the message determines its discriminator.
pub trait WireMessage: sealed::Sealed {
    /// Required metadata for this direction.
    type Metadata: Clone
        + std::fmt::Debug
        + PartialEq
        + Serialize
        + serde::de::DeserializeOwned
        + JsonSchema;
    /// Determine the discriminator, never read it from an independent field.
    fn frame_kind(&self) -> StandardFrameKind;
}
/// Incompatible protocol baseline. No implicit downgrade.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum WireVersion {
    /// Typed envelope baseline.
    #[serde(rename = "2.0")]
    V2,
}
/// Serialized protocol baseline.
pub const WIRE_VERSION: &str = "2.0";

/// Mandatory correlation for every response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Correlation {
    /// Frame being answered; mandatory even for rejections.
    pub request: FrameId,
}

/// Session stream position and optional originating request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EventPosition {
    /// Logical session independent of the current transport.
    pub session: SessionId,
    /// Stream and sequence allocated by the single sequencing authority.
    pub position: StreamPosition,
    /// Originating request frame, if the observation was solicited.
    pub request: Option<FrameId>,
}

/// Timestamp in Unix milliseconds. Direction determines metadata.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Header<T> {
    /// Negotiated protocol baseline.
    pub version: WireVersion,
    /// Stable identifier within its typed domain.
    pub id: FrameId,
    /// Sender time in Unix milliseconds; not a source of ordering.
    pub timestamp: i64,
    /// Direction-specific correlation or sequencing data; null for requests and control.
    pub metadata: T,
}

/// A typed frame with the exact header required by the message family.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(bound = "M: JsonSchema")]
pub struct Envelope<M: WireMessage> {
    /// Common and direction-specific metadata.
    pub header: Header<M::Metadata>,
    /// Adjacent-tagged concrete message.
    pub message: M,
}
impl<M: WireMessage> Envelope<M> {
    /// Construct an envelope using the current protocol baseline.
    pub fn new(id: FrameId, timestamp: i64, metadata: M::Metadata, message: M) -> Self {
        Self {
            header: Header {
                version: WireVersion::V2,
                id,
                timestamp,
                metadata,
            },
            message,
        }
    }
}

/// Empty delivery projection for an event the current recipient may not see.
/// Preserves ordering without identifying its kind, resource or execution.
/// Not a host observation, a journal entry, or evidence of settlement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Withheld {}

impl Envelope<Event> {
    /// Project this envelope for one recipient only. The authoritative event
    /// is never replaced in retention. Preserve the stream position, not the
    /// originating request, so even a withheld event can be acknowledged.
    pub fn withheld(mut self) -> Self {
        self.header.metadata.request = None;
        self.message = Event::Withheld(Withheld {});
        self
    }
}

macro_rules! frames{
($($dir:ident ($metadata:ty){$($kind:ident $variant:ident ($payload:ty) => $name:literal $cap:expr, $doc:literal;)+})+)=>{
/// Protocol message family (not a transport direction).
#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize,JsonSchema)]
#[serde(rename_all="snake_case")]
pub enum Direction{$(#[doc=stringify!($dir)] $dir,)+}
/// Transport boundary. Disjoint message names make the family unambiguous.
#[derive(Clone,Debug,PartialEq,Serialize,Deserialize,JsonSchema)]
#[serde(untagged)]
pub enum Frame{$(#[doc=stringify!($dir)] $dir(Envelope<$dir>),)+}
impl Frame{
/// The unique message kind.
pub fn frame_kind(&self)->StandardFrameKind{match self{$(Self::$dir(e)=>e.message.frame_kind(),)+}}
/// Unique sender identity of this frame.
pub fn id(&self)->&FrameId{match self{$(Self::$dir(e)=>&e.header.id,)+}}
}
/// Standard wire names and their normative metadata.
#[derive(Clone,Copy,Debug,PartialEq,Eq,Hash,Ord,PartialOrd,Serialize,Deserialize,JsonSchema)]
pub enum StandardFrameKind{$($(#[doc=$doc] #[serde(rename=$name)] $kind,)+)+}
impl StandardFrameKind{
/// All known discriminators in declaration order.
pub const ALL:&'static [Self]=&[$($(Self::$kind,)+)+];
/// Exact discriminator.
pub const fn as_str(self)->&'static str{match self{$($(Self::$kind=>$name,)+)+}}
/// Purpose of this message.
pub const fn description(self)->&'static str{match self{$($(Self::$kind=>$doc,)+)+}}
/// Family owning this payload.
pub const fn direction(self)->Direction{match self{$($(Self::$kind=>Direction::$dir,)+)+}}
/// Required mechanism for the frame family. Nested content may require additional checks.
pub const fn capability(self)->Option<StandardCapability>{match self{$($(Self::$kind=>$cap,)+)+}}
/// Draft 2020-12 payload contract.
pub fn payload_schema(self)->schemars::Schema{match self{$($(Self::$kind=>schemars::schema_for!($payload),)+)+}}
}
$(
#[doc=concat!(stringify!($dir)," messages. Each variant owns its exact payload.")]
#[derive(Clone,Debug,PartialEq,Serialize,Deserialize,JsonSchema)]
#[serde(tag="type",content="payload",deny_unknown_fields)]
pub enum $dir{$(#[doc=$doc] #[serde(rename=$name)] $variant($payload),)+}
impl sealed::Sealed for $dir{}
impl WireMessage for $dir{
type Metadata=$metadata;
fn frame_kind(&self)->StandardFrameKind{match self{$(Self::$variant(_)=>StandardFrameKind::$kind,)+}}
}
impl From<Envelope<$dir>> for Frame{fn from(value:Envelope<$dir>)->Self{Self::$dir(value)}}
)+
}
}
frames! {
Request(()){
RequestDiscover Discover(DiscoverRequest) => "request.discover" None, "Discover public agents and contracts.";
RequestAttach Attach(AttachRequest) => "request.attach" None, "Bind to a new or existing session.";
RequestDetach Detach(DetachRequest) => "request.detach" None, "Release this attachment.";
RequestClose Close(CloseRequest) => "request.close" None, "Request closure of a session.";
RequestResource Resource(ResourceRequest) => "request.resource" None, "Retrieve an authorized resource projection.";
RequestPresentation Presentation(ResourceRequest) => "request.presentation" Some(StandardCapability::Presentation), "Read the current semantic view of an authorized resource.";
RequestSubmit Submit(SubmitRequest) => "request.submit" None, "Submit one complete input.";
RequestCancel Cancel(CancelRequest) => "request.cancel" None, "Request execution cancellation.";
RequestInvoke Invoke(InvokeRequest) => "request.invoke" None, "Invoke an exact extension contract.";
RequestRespondInteraction RespondInteraction(InteractionResponse) => "request.respond_interaction" None, "Reply to one pending interaction.";
RequestSteer Steer(SteerRequest) => "request.steer" Some(StandardCapability::Steering), "Address input to active work.";
RequestStreamInput StreamInput(StreamInputRequest) => "request.stream_input" Some(StandardCapability::StreamingInput), "Deliver input incrementally.";
RequestTransfer Transfer(TransferRequest) => "request.transfer" Some(StandardCapability::ContentTransfer), "Transfer a bounded fragment.";
}
Response(Correlation){
ResponseDiscovery Discovery(DiscoveryResult) => "response.discovery" None, "Return visible public descriptors.";
ResponseAttached Attached(Attachment) => "response.attached" None, "Report an authorized binding.";
ResponseDetached Detached(AttachmentId) => "response.detached" None, "Confirm binding removal.";
ResponseClosed Closed(SessionId) => "response.closed" None, "Confirm session closure.";
ResponseResource Resource(ResourceResult) => "response.resource" None, "Return public resource content.";
ResponsePresentation Presentation(View) => "response.presentation" Some(StandardCapability::Presentation), "Return the requested semantic view without creating a subscription.";
ResponseAccepted Accepted(ExecutionAccepted) => "response.accepted" None, "Confirm execution admission.";
ResponseCancellationRequested CancellationRequested(ExecutionId) => "response.cancellation_requested" None, "Confirm the request, not cancellation itself.";
ResponseInvoked Invoked(InvocationOutcome<serde_json::Value>) => "response.invoked" None, "Return a value or execution identity.";
ResponseInteractionReceived InteractionReceived(InteractionId) => "response.interaction_received" None, "Confirm accepted response.";
ResponseSteered Steered(SteeringUpdate) => "response.steered" Some(StandardCapability::Steering), "Report steering milestone.";
ResponseInputReceived InputReceived(MessageId) => "response.input_received" Some(StandardCapability::StreamingInput), "Confirm input fragment.";
ResponseTransferred Transferred(ResourceId) => "response.transferred" Some(StandardCapability::ContentTransfer), "Confirm transfer.";
ResponseRejected Rejected(ProtocolError) => "response.rejected" None, "Reject the correlated request.";
}
Event(EventPosition){
EventWithheld Withheld(Withheld) => "event.withheld" None, "Advance delivery at an undisclosed event without revealing its body or request.";
EventExecution Execution(ExecutionObservationPayload) => "event.execution" None, "Publish execution lifecycle or activity.";
EventMessage Message(Observed<MessageEvent>) => "event.message" None, "Publish visible output incrementally.";
EventTool Tool(Observed<ToolObservation>) => "event.tool" None, "Observe a tool call.";
EventReasoning Reasoning(Observed<Reasoning>) => "event.reasoning" None, "Show only host-exposed reasoning.";
EventInteraction Interaction(Observed<InteractionEvent>) => "event.interaction" None, "Report an interaction.";
EventUsage Usage(Observed<UsageObservation>) => "event.usage" None, "Publish measured usage.";
EventOperationResult OperationResult(Observed<OperationOutput>) => "event.operation_result" None, "Deliver validated output of prolonged work.";
EventSteering Steering(SteeringUpdate) => "event.steering" Some(StandardCapability::Steering), "Report a change in steering state.";
EventPresentation Presentation(View) => "event.presentation" Some(StandardCapability::Presentation), "Publish a versioned semantic view.";
EventExtension Extension(ExtensionEvent) => "event.extension" None, "Publish an explicit extension observation.";
}
Control(()){
ControlHello Hello(Hello) => "control.hello" None, "Offer server capabilities and limits.";
ControlNegotiate Negotiate(Negotiate) => "control.negotiate" None, "Identify client and offer support.";
ControlWelcome Welcome(Welcome) => "control.welcome" None, "Establish negotiated support.";
ControlAck Ack(Ack) => "control.ack" None, "Acknowledge a delivered position.";
ControlHeartbeat Heartbeat(Heartbeat) => "control.heartbeat" None, "Signal liveness.";
ControlDeliveryInterrupted DeliveryInterrupted(DeliveryInterrupted) => "control.delivery_interrupted" None, "Server to client only: stop delivery on the named attachment without settling any request.";
ControlReplay Replay(Replay) => "control.replay" None, "Resume a retained stream.";
}
}
impl Request {
    /// Standard capability for the frame or its scoped creation target.
    /// Other nested payload requirements and authorization are independent.
    #[must_use]
    pub fn required_standard_capability(&self) -> Option<StandardCapability> {
        if matches!(
            self,
            Self::Attach(AttachRequest {
                target: SessionTarget::ScopedCreate { .. },
                ..
            })
        ) {
            Some(StandardCapability::ScopedCreate)
        } else {
            self.frame_kind().capability()
        }
    }

    /// Return the requested attachment address, without treating it as proof.
    pub fn attachment(&self) -> Option<&AttachmentId> {
        Some(match self {
            Request::Discover(_) | Request::Attach(_) => return None,
            Request::Detach(r) => &r.attachment,
            Request::Close(r) => &r.attachment,
            Request::Resource(r) | Request::Presentation(r) => &r.attachment,
            Request::Submit(r) => &r.attachment,
            Request::Cancel(r) => &r.attachment,
            Request::Invoke(r) => &r.attachment,
            Request::RespondInteraction(r) => &r.attachment,
            Request::Steer(r) => &r.attachment,
            Request::StreamInput(r) => &r.attachment,
            Request::Transfer(r) => &r.attachment,
        })
    }
}
impl Event {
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
        matches!(self,Self::Execution(p) if p.observation.is_terminal())
    }
}
