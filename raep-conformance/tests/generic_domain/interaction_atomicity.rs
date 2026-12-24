//! Full server-level interaction races on the second domain.
use super::*;
use axum::http::StatusCode;
use http_peer::ServicePeer;

fn answer(peer: &ServicePeer, interaction: InteractionId) -> Request<ServiceDomain> {
    Request::RespondInteraction(InteractionResponse {
        attachment: peer.binding.attachment.clone(),
        invocation: InvocationId::generate(),
        interaction,
        answer: ServiceDecision {
            action: "confirm".into(),
            accept: true,
            client_tools: false,
            resource: None,
        },
    })
}

async fn open_interaction(
    peer: &ServicePeer,
) -> (ExecutionId, InteractionOpened<ServiceChallenge>) {
    let execution = peer
        .submit(ServiceMessage {
            id: "svc-race".into(),
            fragments: vec![ServiceFragment {
                text: "run".into(),
                reference: None,
            }],
        })
        .await;
    let events = peer
        .wait_events(|events| {
            events.iter().any(|event| {
                matches!(
                    &event.message,
                    Event::Interaction(Observed {
                        value: InteractionEvent::Opened(_),
                        ..
                    })
                )
            })
        })
        .await;
    let opened = events
        .iter()
        .find_map(|event| match &event.message {
            Event::Interaction(Observed {
                value: InteractionEvent::Opened(opened),
                ..
            }) => Some(opened.clone()),
            _ => None,
        })
        .unwrap();
    (execution, opened)
}

#[tokio::test]
async fn concurrent_answers_claim_once_and_runtime_runs_once() {
    let host = ServiceHost::new();
    let peer = ServicePeer::start(&host).await;
    let (execution, opened) = open_interaction(&peer).await;

    let (first, second) = tokio::join!(
        peer.exchange(answer(&peer, opened.id.clone())),
        peer.exchange(answer(&peer, opened.id.clone()))
    );
    let results = [first, second];
    assert_eq!(
        results
            .iter()
            .filter(|(status, response)| {
                *status == StatusCode::OK
                    && matches!(response, Response::InteractionReceived(id) if id == &opened.id)
            })
            .count(),
        1
    );
    assert_eq!(
        results
            .iter()
            .filter(|(status, response)| {
                *status == StatusCode::CONFLICT
                    && matches!(
                        response,
                        Response::Rejected(error)
                            if error.code
                                == ErrorCode::Standard(StandardErrorCode::Conflict)
                    )
            })
            .count(),
        1
    );
    assert_eq!(host.answer_count(), 1);
    assert!(host.is_settled(&execution));
}

#[tokio::test]
async fn definitive_runtime_failure_reopens_the_challenge_for_a_new_invocation() {
    let host = ServiceHost::new();
    let peer = ServicePeer::start(&host).await;
    let (execution, opened) = open_interaction(&peer).await;

    host.fail_next_answer();
    let (status, rejected) = peer.exchange(answer(&peer, opened.id.clone())).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert!(matches!(
        rejected,
        Response::Rejected(error)
            if error.code == ErrorCode::Standard(StandardErrorCode::BackendFailure)
    ));
    assert_eq!(host.answer_count(), 0);
    assert!(!host.is_settled(&execution));

    let accepted = peer.call(answer(&peer, opened.id.clone())).await;
    assert_eq!(accepted, Response::InteractionReceived(opened.id));
    assert_eq!(host.answer_count(), 1);
    assert!(host.is_settled(&execution));
}

#[tokio::test]
async fn uncertain_runtime_outcome_leaves_the_challenge_claimed_fail_closed() {
    let host = ServiceHost::new();
    let peer = ServicePeer::start(&host).await;
    let (execution, opened) = open_interaction(&peer).await;

    host.uncertain_next_answer();
    let (status, rejected) = peer.exchange(answer(&peer, opened.id.clone())).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(matches!(
        rejected,
        Response::Rejected(error)
            if error.code == ErrorCode::Standard(StandardErrorCode::Indeterminate)
    ));
    assert_eq!(host.answer_count(), 0);
    assert!(!host.is_settled(&execution));

    // The uncertain answer may have taken effect. Never reopen or execute the
    // challenge a second time; a new answer receives a typed conflict.
    let (status, rejected) = peer.exchange(answer(&peer, opened.id)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(matches!(
        rejected,
        Response::Rejected(error)
            if error.code == ErrorCode::Standard(StandardErrorCode::Conflict)
    ));
    assert_eq!(host.answer_count(), 0);
}
