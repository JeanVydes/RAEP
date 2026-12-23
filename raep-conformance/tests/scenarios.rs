#![cfg(test)]
//! Exercise live attachment authority, retention and settlement via the public client.
#[path = "support/auth.rs"]
mod auth;
#[path = "support/ws.rs"]
mod ws;

use raep_client::Client;
use raep_conformance::{
    reference_runtime::ReferenceRuntime,
    scenarios::{check_client_tool, check_replay, TraceError},
};
use raep_reference::MessageAssembler;
use raep_reference::*;
use raep_server::{ProtocolServer, ServerConfig};
use std::{
    net::SocketAddr,
    num::NonZeroUsize,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::task::JoinSet;
use ws::{attach, connect, connect_carrier, receive, request, response, Connection};

async fn serve(host: &ReferenceRuntime, config: ServerConfig) -> (SocketAddr, JoinSet<()>) {
    serve_with_journal(host, config, None).await
}

async fn serve_with_journal(
    host: &ReferenceRuntime,
    config: ServerConfig,
    journal: Option<std::sync::Arc<raep_memory::MemoryJournal<ReferenceDomain>>>,
) -> (SocketAddr, JoinSet<()>) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    host.advance_to(i64::try_from(now).unwrap());
    let server = ProtocolServer::<ReferenceDomain>::with_runtime(config, host.binding()).unwrap();
    let server = match journal {
        Some(journal) => server.with_durable_journal(journal),
        None => server,
    };
    let state = raep_http::shared_state(server, auth::AllowAlice, auth::Authenticator, 32).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        axum::serve(listener, raep_http::router(state))
            .await
            .unwrap()
    });
    (address, tasks)
}

async fn call(client: &mut Connection, message: Request) -> Response {
    let id = client.send(request(message)).await.unwrap();
    response(client, id).await
}

async fn create(client: &mut Connection) -> Attachment {
    let target = SessionTarget::Create(AgentId::new("demo").unwrap());
    let Response::Attached(binding) = call(client, Request::Attach(attach(target))).await else {
        panic!("create was rejected")
    };
    binding
}

async fn observe(client: &mut Connection, session: &SessionId) -> Response {
    let mut target = attach(SessionTarget::Existing(session.clone()));
    target.access = AttachAccess::Observe;
    call(client, Request::Attach(target)).await
}

fn submission(binding: &Attachment) -> Request {
    Request::Submit(SubmitRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        message: Message {
            id: MessageId::generate(),
            content: Content::new(vec![ContentPart::Text("sample".into())]).unwrap(),
        },
    })
}

async fn event(client: &mut Connection) -> Envelope<Event> {
    let received = receive(client).await;
    client.confirm_processed(&received).unwrap();
    let Frame::Event(envelope) = received.frame else {
        panic!("event expected")
    };
    envelope
}

async fn through_settlement(client: &mut Connection) -> Vec<Envelope<Event>> {
    let mut trace = Vec::new();
    let mut output = MessageAssembler::new(
        client.attachment().unwrap(),
        client.cursor().map(|position| position.sequence),
        NonZeroUsize::new(4).unwrap(),
        NonZeroUsize::new(4096).unwrap(),
    );
    let mut completed = None;
    for _ in 0..32 {
        let received = receive(client).await;
        if let Some(message) = output.apply(&received).unwrap() {
            assert!(completed.replace(message).is_none());
        }
        client.confirm_processed(&received).unwrap();
        let Frame::Event(item) = received.frame else {
            panic!("expected an observation")
        };
        let settled = item.message.is_terminal();
        trace.push(item);
        if settled {
            let message = completed.expect("terminal frame must not synthesize output");
            assert_eq!(
                trace.last().unwrap().message.execution(),
                Some(&message.execution)
            );
            assert_eq!(
                message.value.content.as_slice(),
                &[ContentPart::Text("café!".into())]
            );
            return trace;
        }
    }
    panic!("fixture exceeded its observation bound without settling")
}

#[tokio::test]
async fn one_observer_ack_cannot_trim_another_observers_replay() {
    let host = ReferenceRuntime::new();
    let (address, mut tasks) = serve(&host, ServerConfig::default()).await;
    let mut writer = connect(address).await;
    let mut slow = connect(address).await;
    let binding = create(&mut writer).await;
    assert!(matches!(
        observe(&mut slow, &binding.session).await,
        Response::Attached(_)
    ));
    let submit = submission(&binding);
    let receipt = call(&mut writer, submit.clone()).await;
    assert!(matches!(receipt, Response::Accepted(_)));
    let live = through_settlement(&mut writer).await;
    assert!(writer.acknowledge_confirmed(3).await.unwrap().is_some());
    // The correlated retry is a barrier behind the writer's ACK.
    assert_eq!(call(&mut writer, submit).await, receipt);
    assert_eq!(host.execution_count(), 1);
    let mut fresh = connect(address).await;
    assert!(matches!(
        observe(&mut fresh, &binding.session).await,
        Response::Attached(_)
    ));
    let replay = through_settlement(&mut fresh).await;
    check_replay(&live, &replay).unwrap();
    assert_eq!(
        check_replay(&live, replay.iter().skip(1)),
        Err(TraceError::Replay)
    );
    check_replay(&live, &through_settlement(&mut slow).await).unwrap();
    tasks.shutdown().await;
}

#[tokio::test]
async fn truncated_origin_rejects_takeover_without_revoking_the_current_controller() {
    let host = ReferenceRuntime::new();
    let mut config = ServerConfig::default();
    config.replay.events = NonZeroUsize::new(8).unwrap();
    let (address, mut tasks) = serve(&host, config).await;
    let mut writer = connect(address).await;
    let binding = create(&mut writer).await;
    let mut last = None;
    for _ in 0..3 {
        assert!(matches!(
            call(&mut writer, submission(&binding)).await,
            Response::Accepted(_)
        ));
        let trace = through_settlement(&mut writer).await;
        last = trace.last().map(|e| e.header.metadata.position.sequence);
        writer.acknowledge_confirmed(3).await.unwrap();
    }
    let mut contender = connect(address).await;
    let mut takeover = attach(SessionTarget::Existing(binding.session.clone()));
    takeover.access = AttachAccess::ReplaceController {
        expected: binding.attachment.clone(),
    };
    let Response::Rejected(error) = call(&mut contender, Request::Attach(takeover)).await else {
        panic!("lost origin must not be treated as an empty replay")
    };
    assert_eq!(
        error.code,
        ErrorCode::Standard(StandardErrorCode::ReplayUnavailable)
    );
    let gap = error.replay_gap.unwrap();
    assert_eq!(gap.stream, binding.stream);
    assert_eq!(gap.high_water, last);
    assert!(gap.earliest.is_none_or(|n| n.get() > 1));
    assert!(matches!(
        call(&mut writer, submission(&binding)).await,
        Response::Accepted(_)
    ));
    tasks.shutdown().await;
}

async fn challenge(client: &mut Connection, trace: &mut Vec<Event>) -> (InteractionId, ToolCallId) {
    for _ in 0..16 {
        let item = event(client).await;
        trace.push(item.message);
        if let Some(Event::Interaction(Observed {
            value: InteractionEvent::Opened(open),
            ..
        })) = trace.last()
        {
            let InteractionRequest::ClientTool(call) = &open.request else {
                panic!("not a client tool")
            };
            return (open.id.clone(), call.id.clone());
        }
    }
    panic!("no client tool requested")
}

fn answer(binding: &Attachment, id: &InteractionId, settlement: ToolSettlement) -> Request {
    Request::RespondInteraction(InteractionResponse {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        interaction: id.clone(),
        answer: InteractionAnswer::ClientTool(settlement),
    })
}

#[tokio::test]
async fn client_tool_reply_must_match_once_and_late_cancel_cannot_reopen_work() {
    let host = ReferenceRuntime::client_tools();
    let (address, mut tasks) = serve(&host, ServerConfig::default()).await;
    let offer = Negotiate {
        client: ClientId::generate(),
        domain: ReferenceDomain::identity().unwrap(),
        capabilities: vec![AdvertisedCapability::Known(StandardCapability::ClientTools)],
    };
    let mut client: Connection = Client::connect(connect_carrier(address).await, offer, 8)
        .await
        .unwrap()
        .into();
    let binding = create(&mut client).await;
    let Response::Accepted(receipt) = call(&mut client, submission(&binding)).await else {
        panic!("submit failed")
    };
    let mut trace = Vec::new();
    let (id, tool) = challenge(&mut client, &mut trace).await;
    let result = ToolResult::Success(
        Content::new(vec![ContentPart::Text("computed by the client".into())]).unwrap(),
    );
    let wrong = ToolSettlement {
        id: ToolCallId::generate(),
        result: result.clone(),
    };
    assert!(matches!(
        call(&mut client, answer(&binding, &id, wrong)).await,
        Response::Rejected(_)
    ));
    let reply = ToolSettlement { id: tool, result };
    let accepted = call(&mut client, answer(&binding, &id, reply.clone())).await;
    assert_eq!(accepted, Response::InteractionReceived(id.clone()));
    trace.extend(
        through_settlement(&mut client)
            .await
            .into_iter()
            .map(|event| event.message),
    );
    check_client_tool(&trace, &receipt.execution, &id, &reply).unwrap();
    let cancel = Request::Cancel(CancelRequest {
        attachment: binding.attachment,
        invocation: InvocationId::generate(),
        execution: receipt.execution,
    });
    let Response::Rejected(error) = call(&mut client, cancel).await else {
        panic!("late cancel must fail")
    };
    assert!(matches!(
        error.code,
        ErrorCode::Standard(
            StandardErrorCode::Conflict
                | StandardErrorCode::InvalidPrecondition
                | StandardErrorCode::NotFound
        )
    ));
    assert_eq!(host.execution_count(), 1);
    tasks.shutdown().await;
}

#[path = "scenarios/close.rs"]
mod close;
