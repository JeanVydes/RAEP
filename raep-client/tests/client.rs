//! Behavior of the reusable client through its public boundaries.

use raep_client::{
    Carrier, Client, ClientError, ConnectError, Correlated, Correlation, Delivery, NextError,
    ReconnectError, SendError, StreamTracker,
};
use raep_types::{CancelTurn, Envelope, FrameId, FrameType, StandardFrameType};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

// -- driving async carriers in tests -------------------------------------------
//
// `raep-client` deliberately depends on no executor, so the tests poll the
// futures themselves with a no-op waker. Every carrier below is ready on its
// first poll; that is exactly what a test double should be.

fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

// -- carriers ------------------------------------------------------------------

/// The test's handle on what the client will receive next.
///
/// It is shared with the carrier so a test can script a frame after the client
/// already owns the carrier.
#[derive(Clone, Default)]
struct Inbound(Arc<Mutex<VecDeque<Envelope<Value>>>>);

impl Inbound {
    fn push(&self, frame: Envelope<Value>) {
        if let Ok(mut queue) = self.0.lock() {
            queue.push_back(frame);
        }
    }

    fn pop(&self) -> Option<Envelope<Value>> {
        self.0.lock().ok()?.pop_front()
    }
}

struct ScriptedCarrier {
    inbound: Inbound,
    outbound: Arc<Mutex<Vec<Envelope<Value>>>>,
    shutdowns: Arc<Mutex<usize>>,
}

impl ScriptedCarrier {
    fn new(inbound: Inbound) -> Self {
        Self {
            inbound,
            outbound: Arc::new(Mutex::new(Vec::new())),
            shutdowns: Arc::new(Mutex::new(0)),
        }
    }
}

impl Carrier for ScriptedCarrier {
    type Error = Infallible;

    async fn send(&mut self, envelope: Envelope<Value>) -> Result<(), Self::Error> {
        if let Ok(mut outbound) = self.outbound.lock() {
            outbound.push(envelope);
        }
        Ok(())
    }

    async fn recv(&mut self) -> Result<Option<Envelope<Value>>, Self::Error> {
        Ok(self.inbound.pop())
    }

    async fn shutdown(&mut self) -> Result<(), Self::Error> {
        if let Ok(mut shutdowns) = self.shutdowns.lock() {
            *shutdowns += 1;
        }
        Ok(())
    }
}

/// A carrier whose send always fails, like a closed socket.
struct FailingSendCarrier {
    inbound: Inbound,
}

#[derive(Debug)]
struct CarrierGone;

impl std::fmt::Display for CarrierGone {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("carrier is gone")
    }
}

impl std::error::Error for CarrierGone {}

impl Carrier for FailingSendCarrier {
    type Error = CarrierGone;

    async fn send(&mut self, _envelope: Envelope<Value>) -> Result<(), Self::Error> {
        Err(CarrierGone)
    }

    async fn recv(&mut self) -> Result<Option<Envelope<Value>>, Self::Error> {
        Ok(self.inbound.pop())
    }
}

/// A carrier whose send never completes, like a stalled socket.
struct StalledSendCarrier {
    inbound: Inbound,
}

/// A carrier whose first shutdown stalls so the client can be dropped mid-close.
struct StalledShutdownCarrier {
    inbound: Inbound,
    attempts: Arc<Mutex<usize>>,
}

impl Carrier for StalledShutdownCarrier {
    type Error = Infallible;

    async fn send(&mut self, _envelope: Envelope<Value>) -> Result<(), Self::Error> {
        Ok(())
    }

    async fn recv(&mut self) -> Result<Option<Envelope<Value>>, Self::Error> {
        Ok(self.inbound.pop())
    }

    async fn shutdown(&mut self) -> Result<(), Self::Error> {
        let stalled = if let Ok(mut attempts) = self.attempts.lock() {
            *attempts += 1;
            *attempts == 1
        } else {
            false
        };
        if stalled {
            std::future::pending().await
        }
        Ok(())
    }
}

impl Carrier for StalledSendCarrier {
    type Error = Infallible;

    async fn send(&mut self, _envelope: Envelope<Value>) -> Result<(), Self::Error> {
        std::future::pending().await
    }

    async fn recv(&mut self) -> Result<Option<Envelope<Value>>, Self::Error> {
        Ok(self.inbound.pop())
    }
}

fn hello() -> Envelope<Value> {
    Envelope::new(
        FrameType::Standard(StandardFrameType::Hello),
        json!({
            "server_version": "test",
            "wire_versions": ["1.0"],
            "capabilities": ["transport.ws", "history", "presentation"],
            "limits": {}
        }),
        0,
    )
}

/// A connected client plus the handle that scripts its inbound frames.
fn connected() -> (Client<ScriptedCarrier>, Inbound) {
    let inbound = Inbound::default();
    inbound.push(hello());
    let carrier = ScriptedCarrier::new(inbound.clone());
    let client = block_on(Client::connect(carrier, &["history".to_owned()], 16)).unwrap();
    (client, inbound)
}

fn request(id: &str) -> Envelope<Value> {
    let mut envelope = Envelope::new(
        FrameType::Standard(StandardFrameType::UserInput),
        json!({"text": "hello"}),
        0,
    );
    envelope.id = FrameId::new(id).unwrap();
    envelope
}

fn answer(reference: &str) -> Envelope<Value> {
    let mut envelope = Envelope::new(
        FrameType::Standard(StandardFrameType::OperationResult),
        json!({"result": {"kind": "acknowledged", "last_seq": 0}, "replayed": false}),
        0,
    );
    envelope.reference = Some(FrameId::new(reference).unwrap());
    envelope
}

#[test]
fn related_events_do_not_consume_the_terminal_request_correlation() {
    let (mut client, inbound) = connected();
    let id = block_on(client.send(request("req-1"))).unwrap();
    let mut accepted = sequenced(1, json!({"execution_id": "exec-1"}));
    accepted.kind = FrameType::Standard(StandardFrameType::UserInputAccepted);
    accepted.reference = Some(id.clone());
    inbound.push(accepted);

    let event = block_on(client.receive()).unwrap().unwrap();
    assert_eq!(
        event.correlation,
        Correlated::RelatedEvent {
            request: id.clone(),
            event: event.frame.id.clone(),
        }
    );
    assert_eq!(client.pending(), 1);

    inbound.push(answer("req-1"));
    let result = block_on(client.receive()).unwrap().unwrap();
    assert_eq!(
        result.correlation,
        Correlated::Answer {
            request: id,
            answer: result.frame.id.clone(),
        }
    );
    assert_eq!(client.pending(), 0);
}

#[test]
fn job_finished_event_resolves_the_cancel_request_correlation() {
    let (mut client, inbound) = connected();
    let id = block_on(client.send(request("cancel-job"))).unwrap();
    let mut finished = sequenced(1, json!({"status":"KILLED"}));
    finished.kind = FrameType::Standard(StandardFrameType::JobFinished);
    finished.reference = Some(id.clone());
    finished.job_id = Some(raep_types::JobId::new("job-1").unwrap());
    inbound.push(finished);

    let event = block_on(client.receive()).unwrap().unwrap();
    assert_eq!(
        event.correlation,
        Correlated::Answer {
            request: id,
            answer: event.frame.id.clone(),
        }
    );
    assert_eq!(client.pending(), 0);
}

fn sequenced(sequence: u64, payload: Value) -> Envelope<Value> {
    let mut frame = Envelope::new(
        FrameType::Standard(StandardFrameType::SessionState),
        payload,
        0,
    );
    frame.seq = Some(sequence);
    frame
}

// -- handshake and connection --------------------------------------------------

#[test]
fn connect_negotiates_the_intersection_and_requires_a_shared_version() {
    let inbound = Inbound::default();
    inbound.push(hello());
    let client = block_on(Client::connect(
        ScriptedCarrier::new(inbound),
        &["history".to_owned()],
        16,
    ))
    .unwrap();
    assert_eq!(client.handshake().negotiated, vec!["history"]);
    assert!(client.handshake().has("history"));
    assert!(!client.handshake().has("presentation"));

    let mut incompatible = hello();
    incompatible.payload["wire_versions"] = json!(["2.0"]);
    let inbound = Inbound::default();
    inbound.push(incompatible);
    assert!(matches!(
        block_on(Client::connect(ScriptedCarrier::new(inbound), &[], 16)),
        Err(ConnectError::VersionMismatch { .. })
    ));

    assert!(matches!(
        block_on(Client::connect(
            ScriptedCarrier::new(Inbound::default()),
            &[],
            16
        )),
        Err(ConnectError::MissingHello)
    ));
}

#[test]
fn a_connection_level_frame_is_unsequenced_and_never_a_gap() {
    let (mut client, inbound) = connected();
    inbound.push(hello());
    let processed = block_on(client.receive()).unwrap().unwrap();
    assert_eq!(processed.delivery, Delivery::Unsequenced);
    assert_eq!(client.cursor(), 0);
}

#[test]
fn receive_correlates_an_answer_with_its_request() {
    let (mut client, inbound) = connected();
    let id = block_on(client.send(request("req-1"))).unwrap();
    assert_eq!(id, FrameId::new("req-1").unwrap());
    assert_eq!(client.pending(), 1);
    inbound.push(answer("req-1"));
    let processed = block_on(client.receive()).unwrap().unwrap();
    assert_eq!(
        processed.correlation,
        Correlated::Answer {
            request: FrameId::new("req-1").unwrap(),
            answer: processed.frame.id.clone(),
        }
    );
    assert_eq!(client.pending(), 0);
    assert!(block_on(client.receive()).unwrap().is_none());
}

#[test]
fn a_failed_send_leaves_no_pending_correlation() {
    let inbound = Inbound::default();
    inbound.push(hello());
    let mut client = block_on(Client::connect(
        FailingSendCarrier {
            inbound: inbound.clone(),
        },
        &[],
        16,
    ))
    .unwrap();
    let error = block_on(client.send(request("req-1"))).unwrap_err();
    assert!(matches!(error, SendError::Carrier(_)));
    assert_eq!(client.pending(), 0);
    // A failed transport is no longer used for reads; it must be replaced.
    inbound.push(answer("req-1"));
    assert!(matches!(
        block_on(client.receive()),
        Err(NextError::Client(ClientError::NotConnected))
    ));
}

#[test]
fn a_cancelled_send_leaves_no_pending_correlation() {
    let inbound = Inbound::default();
    inbound.push(hello());
    let mut client = block_on(Client::connect(
        StalledSendCarrier {
            inbound: inbound.clone(),
        },
        &[],
        16,
    ))
    .unwrap();
    {
        // The carrier never completes the send, so this future is dropped
        // mid-flight: the reservation must not survive it.
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        let mut send = std::pin::pin!(client.send(request("req-1")));
        assert!(send.as_mut().poll(&mut context).is_pending());
    }
    assert_eq!(client.pending(), 0);
    assert!(matches!(
        block_on(client.receive()),
        Err(NextError::Client(ClientError::NotConnected))
    ));
}

// -- correlation ---------------------------------------------------------------

#[test]
fn a_request_is_correlated_with_its_answer() {
    let mut correlation = Correlation::new(4).unwrap();
    let request = FrameId::new("req-1").unwrap();
    correlation.track(request.clone()).unwrap();
    let answer = FrameId::new("ans-1").unwrap();
    assert_eq!(
        correlation.observe(Some(&request), || answer.clone()),
        Correlated::Answer {
            request: request.clone(),
            answer
        }
    );
    assert!(correlation.is_empty());
    assert!(matches!(
        correlation.observe(Some(&request), FrameId::generate),
        Correlated::UnknownReference { .. }
    ));
}

#[test]
fn correlation_capacity_is_explicit_backpressure_not_silent_loss() {
    let mut correlation = Correlation::new(2).unwrap();
    let first = FrameId::new("req-1").unwrap();
    correlation.track(first.clone()).unwrap();
    correlation.track(FrameId::new("req-2").unwrap()).unwrap();
    assert_eq!(
        correlation.track(FrameId::new("req-3").unwrap()),
        Err(ClientError::CorrelationFull { capacity: 2 })
    );
    assert_eq!(correlation.len(), 2);
    // Nothing was evicted: the oldest request still correlates.
    assert!(matches!(
        correlation.observe(Some(&first), FrameId::generate),
        Correlated::Answer { .. }
    ));
    // Releasing a slot admits the next request.
    correlation.forget(&FrameId::new("req-2").unwrap());
    assert!(correlation.track(FrameId::new("req-3").unwrap()).is_ok());
}

#[test]
fn forgetting_releases_a_slot_and_reports_whether_it_was_pending() {
    let mut correlation = Correlation::new(1).unwrap();
    let id = FrameId::new("req-1").unwrap();
    assert!(!correlation.forget(&id));
    correlation.track(id.clone()).unwrap();
    assert!(correlation.forget(&id));
    assert!(correlation.is_empty());
    assert!(!correlation.forget(&id));
}

// -- delivery ------------------------------------------------------------------

#[test]
fn delivery_detects_gaps_and_duplicates() {
    let mut tracker = StreamTracker::new(0, 8).unwrap();
    let frame = sequenced(1, json!({}));
    assert_eq!(
        tracker.accept(&frame, 0),
        Ok(Delivery::Deliver { sequence: 1 })
    );
    assert_eq!(
        tracker.accept(&frame, 0),
        Ok(Delivery::Duplicate { sequence: 1 })
    );
    assert_eq!(
        tracker.accept(&sequenced(3, json!({})), 0),
        Ok(Delivery::Gap {
            resume_from: 0,
            next: 3
        })
    );
    // The receive cursor advanced, while the application cursor did not.
    assert_eq!(tracker.received_cursor(), 1);
    assert_eq!(tracker.cursor(), 0);
    tracker.confirm(1).unwrap();
    assert_eq!(tracker.cursor(), 1);
}

#[test]
fn application_confirmation_is_separate_and_contiguous() {
    let mut tracker = StreamTracker::new(0, 4).unwrap();
    tracker.accept(&sequenced(1, json!({"n": 1})), 0).unwrap();
    tracker.accept(&sequenced(2, json!({"n": 2})), 0).unwrap();
    assert_eq!(tracker.received_cursor(), 2);
    assert_eq!(tracker.confirmed_cursor(), 0);
    assert_eq!(
        tracker.confirm(2),
        Err(ClientError::ConfirmationGap {
            requested: 2,
            expected: 1
        })
    );
    assert_eq!(
        tracker.confirm(3),
        Err(ClientError::ConfirmationAhead {
            requested: 3,
            received: 2
        })
    );
    tracker.confirm(1).unwrap();
    tracker.confirm(1).unwrap();
    tracker.confirm(2).unwrap();
    assert_eq!(tracker.resume_request().from_sequence, 2);
}

#[test]
fn unconfirmed_events_apply_backpressure_without_advancing_the_cursor() {
    let mut tracker = StreamTracker::new(0, 1).unwrap();
    tracker.accept(&sequenced(1, json!({})), 0).unwrap();
    assert_eq!(
        tracker.accept(&sequenced(2, json!({})), 0),
        Err(ClientError::ConfirmationBackpressure)
    );
    assert_eq!(tracker.received_cursor(), 1);
    tracker.confirm(1).unwrap();
    assert_eq!(
        tracker.accept(&sequenced(2, json!({})), 0),
        Ok(Delivery::Deliver { sequence: 2 })
    );
}

#[test]
fn replay_discontinuity_discards_unconfirmed_delivery_for_replay() {
    let (mut client, inbound) = connected();
    inbound.push(sequenced(1, json!({"n": 1})));
    let first = block_on(client.receive()).unwrap().unwrap();
    client.confirm_processed(&first).unwrap();
    inbound.push(sequenced(2, json!({"n": 2})));
    let unconfirmed = block_on(client.receive()).unwrap().unwrap();
    assert_eq!(unconfirmed.delivery, Delivery::Deliver { sequence: 2 });
    inbound.push(Envelope::new(
        FrameType::Standard(StandardFrameType::Error),
        json!({"code": "REPLAY_UNAVAILABLE"}),
        0,
    ));
    let discontinuity = block_on(client.receive()).unwrap().unwrap();
    assert_eq!(
        discontinuity.delivery,
        Delivery::ReplayExpired { resume_from: 1 }
    );
    assert_eq!(client.received_cursor(), 1);
    assert_eq!(client.confirmed_cursor(), 1);
    assert_eq!(client.resume_request().from_sequence, 1);
    inbound.push(sequenced(2, json!({"n": 2})));
    assert_eq!(
        block_on(client.receive()).unwrap().unwrap().delivery,
        Delivery::Deliver { sequence: 2 }
    );
}

#[test]
fn acknowledgements_use_only_application_confirmed_sequence() {
    let inbound = Inbound::default();
    inbound.push(hello());
    let carrier = ScriptedCarrier::new(inbound.clone());
    let outbound = carrier.outbound.clone();
    let mut client = block_on(Client::connect(carrier, &[], 4)).unwrap();
    inbound.push(sequenced(1, json!({})));
    let event = block_on(client.receive()).unwrap().unwrap();
    let session = raep_types::SessionId::new("session-A").unwrap();
    let attachment = FrameId::new("attach-opaque-7").unwrap();
    assert_eq!(
        block_on(client.acknowledge_confirmed(&session, attachment.as_str(), 1)).unwrap(),
        None
    );
    client.confirm_processed(&event).unwrap();
    let ack_id = block_on(client.acknowledge_confirmed(&session, attachment.as_str(), 2))
        .unwrap()
        .unwrap();
    assert_eq!(
        block_on(client.acknowledge_confirmed(&session, attachment.as_str(), 3)).unwrap(),
        None
    );
    let sent = outbound.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].kind, FrameType::Standard(StandardFrameType::Ack));
    assert_eq!(sent[0].payload["last_seq"], 1);
    assert_eq!(sent[0].payload["consumer_id"], "attach-opaque-7");
    assert_eq!(sent[0].session_id, "session-A");
    assert_eq!(sent[0].id, ack_id);
}

#[test]
fn raw_acknowledgement_requires_a_stable_consumer_and_confirmed_cursor() {
    let inbound = Inbound::default();
    inbound.push(hello());
    let carrier = ScriptedCarrier::new(inbound);
    let outbound = carrier.outbound.clone();
    let mut client = block_on(Client::connect(carrier, &[], 4)).unwrap();
    let mut ack = Envelope::new(
        FrameType::Standard(StandardFrameType::Ack),
        json!({"last_seq": 1, "consumer_id": "attach-7"}),
        0,
    );
    ack.session_id = "session-A".to_owned();
    assert!(matches!(
        block_on(client.send(ack)),
        Err(SendError::Client(ClientError::AcknowledgementAhead {
            requested: 1,
            confirmed: 0
        }))
    ));
    let mut missing_consumer = Envelope::new(
        FrameType::Standard(StandardFrameType::Ack),
        json!({"last_seq": 0}),
        0,
    );
    missing_consumer.session_id = "session-A".to_owned();
    assert!(matches!(
        block_on(client.send(missing_consumer)),
        Err(SendError::Client(ClientError::InvalidAcknowledgement))
    ));
    assert!(outbound.lock().unwrap().is_empty());
}

#[test]
fn reconnect_negotiates_then_attaches_from_the_confirmed_cursor() {
    let old_inbound = Inbound::default();
    old_inbound.push(hello());
    let old_carrier = ScriptedCarrier::new(old_inbound.clone());
    let old_shutdowns = old_carrier.shutdowns.clone();
    let mut client = block_on(Client::connect(old_carrier, &["history".to_owned()], 8)).unwrap();
    let request_id = block_on(client.send(request("operation-opaque-9"))).unwrap();
    old_inbound.push(sequenced(1, json!({"state": "ACTIVE"})));
    let event = block_on(client.receive()).unwrap().unwrap();
    client.confirm_processed(&event).unwrap();

    let new_inbound = Inbound::default();
    new_inbound.push(hello());
    let new_carrier = ScriptedCarrier::new(new_inbound);
    let outbound = new_carrier.outbound.clone();
    let session = raep_types::SessionId::new("session/opaque:7").unwrap();
    let attach = raep_types::SessionAttach {
        agent_id: "agent".to_owned(),
        agent_override: None,
        create_if_missing: Some(false),
        mode: None,
        takeover: None,
        resume_from_seq: None,
        capabilities: None,
        client_info: None,
        options: None,
    };
    let attachment_id = block_on(client.reconnect(new_carrier, &session, attach, 10)).unwrap();
    assert_eq!(client.generation(), 1);
    assert_eq!(client.confirmed_cursor(), 1);
    assert_eq!(client.handshake().negotiated, vec!["history"]);
    assert_eq!(*old_shutdowns.lock().unwrap(), 1);
    assert_eq!(client.take_unresolved_requests(), vec![request_id]);
    block_on(client.acknowledge_confirmed(&session, attachment_id.as_str(), 11)).unwrap();
    let sent = outbound.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(
        sent[0].kind,
        FrameType::Standard(StandardFrameType::SessionAttach)
    );
    assert_eq!(sent[0].session_id, "session/opaque:7");
    assert_eq!(sent[0].payload["resume_from_seq"], 1);
    assert_eq!(sent[1].kind, FrameType::Standard(StandardFrameType::Ack));
    assert_eq!(sent[1].payload["last_seq"], 1);
    assert_eq!(sent[1].payload["consumer_id"], attachment_id.as_str());
}

#[test]
fn shutdown_is_idempotent_and_blocks_io_and_reconnect() {
    let inbound = Inbound::default();
    inbound.push(hello());
    let carrier = ScriptedCarrier::new(inbound);
    let shutdowns = carrier.shutdowns.clone();
    let mut client = block_on(Client::connect(carrier, &[], 4)).unwrap();
    block_on(client.shutdown()).unwrap();
    block_on(client.shutdown()).unwrap();
    assert_eq!(*shutdowns.lock().unwrap(), 1);
    assert!(matches!(
        block_on(client.send(request("after-shutdown"))),
        Err(SendError::Client(ClientError::Shutdown))
    ));
    assert!(matches!(
        block_on(client.receive()),
        Err(NextError::Client(ClientError::Shutdown))
    ));
    let replacement = ScriptedCarrier::new(Inbound::default());
    let session = raep_types::SessionId::new("session").unwrap();
    let attach = raep_types::SessionAttach {
        agent_id: "agent".to_owned(),
        agent_override: None,
        create_if_missing: None,
        mode: None,
        takeover: None,
        resume_from_seq: None,
        capabilities: None,
        client_info: None,
        options: None,
    };
    assert!(matches!(
        block_on(client.reconnect(replacement, &session, attach, 0)),
        Err(ReconnectError::Client(ClientError::Shutdown))
    ));
}

#[test]
fn canceled_shutdown_can_be_retried_without_reopening_io() {
    let inbound = Inbound::default();
    inbound.push(hello());
    let attempts = Arc::new(Mutex::new(0));
    let mut client = block_on(Client::connect(
        StalledShutdownCarrier {
            inbound,
            attempts: attempts.clone(),
        },
        &[],
        4,
    ))
    .unwrap();
    {
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        let mut shutdown = std::pin::pin!(client.shutdown());
        assert!(shutdown.as_mut().poll(&mut context).is_pending());
    }
    assert!(!client.is_shutdown());
    assert!(matches!(
        block_on(client.receive()),
        Err(NextError::Client(ClientError::NotConnected))
    ));
    block_on(client.shutdown()).unwrap();
    assert!(client.is_shutdown());
    assert_eq!(*attempts.lock().unwrap(), 2);
}

#[test]
fn cancellation_preserves_opaque_turn_identifier() {
    let inbound = Inbound::default();
    inbound.push(hello());
    let carrier = ScriptedCarrier::new(inbound);
    let outbound = carrier.outbound.clone();
    let mut client = block_on(Client::connect(carrier, &[], 4)).unwrap();
    let session = raep_types::SessionId::new("session").unwrap();
    let turn = raep_types::TurnId::new("provider/run:opaque-7").unwrap();
    block_on(client.cancel_turn(
        &session,
        turn.clone(),
        CancelTurn {
            reason: Some("user".to_owned()),
        },
        4,
    ))
    .unwrap();
    let sent = outbound.lock().unwrap();
    assert_eq!(
        sent[0].kind,
        FrameType::Standard(StandardFrameType::CancelTurn)
    );
    assert_eq!(sent[0].turn_id.as_ref(), Some(&turn));
}

#[test]
fn two_frames_with_one_sequence_and_different_payloads_are_a_conflict() {
    let mut tracker = StreamTracker::new(0, 8).unwrap();
    let delivered = sequenced(1, json!({"status": "ACTIVE"}));
    assert_eq!(
        tracker.accept(&delivered, 0),
        Ok(Delivery::Deliver { sequence: 1 })
    );
    tracker.confirm(1).unwrap();
    let conflicting = sequenced(1, json!({"status": "CLOSED"}));
    assert_eq!(
        tracker.accept(&conflicting, 0),
        Err(ClientError::ConflictingDuplicate { sequence: 1 })
    );
    // A redelivery of the exact same frame is still an ordinary duplicate.
    assert_eq!(
        tracker.accept(&delivered, 0),
        Ok(Delivery::Duplicate { sequence: 1 })
    );
    assert_eq!(tracker.cursor(), 1);
}

#[test]
fn a_sequence_older_than_the_window_is_not_reported_as_a_seen_duplicate() {
    let mut tracker = StreamTracker::new(0, 2).unwrap();
    let oldest = sequenced(1, json!({"event": 1}));
    tracker.accept(&oldest, 0).unwrap();
    tracker.confirm(1).unwrap();
    tracker
        .accept(&sequenced(2, json!({"event": 2})), 0)
        .unwrap();
    tracker.confirm(2).unwrap();
    tracker
        .accept(&sequenced(3, json!({"event": 3})), 0)
        .unwrap();
    tracker.confirm(3).unwrap();
    assert_eq!(tracker.retained(), 2);
    assert_eq!(
        tracker.accept(&oldest, 0),
        Ok(Delivery::Expired { sequence: 1 })
    );
    assert_eq!(tracker.cursor(), 3);
}

#[test]
fn a_frame_from_a_superseded_generation_is_stale_and_does_not_advance_the_cursor() {
    let mut tracker = StreamTracker::new(0, 8).unwrap();
    assert_eq!(
        tracker.accept(&sequenced(1, json!({})), 0),
        Ok(Delivery::Deliver { sequence: 1 })
    );
    tracker.confirm(1).unwrap();
    tracker.replace_stream().unwrap();
    assert_eq!(tracker.generation(), 1);
    // A frame still tagged with generation 0 is stale.
    assert_eq!(
        tracker.accept(&sequenced(2, json!({})), 0),
        Ok(Delivery::StaleGeneration { generation: 0 })
    );
    assert_eq!(tracker.cursor(), 1);
    assert_eq!(tracker.retained(), 0);
    // The current generation continues the stream.
    assert_eq!(
        tracker.accept(&sequenced(2, json!({})), 1),
        Ok(Delivery::Deliver { sequence: 2 })
    );
}

#[test]
fn an_unsequenced_connection_frame_is_not_a_gap() {
    let mut tracker = StreamTracker::new(4, 8).unwrap();
    let frame = Envelope::new(
        FrameType::Standard(StandardFrameType::Error),
        json!({"code": "internal"}),
        0,
    );
    assert_eq!(tracker.accept(&frame, 0), Ok(Delivery::Unsequenced));
    assert_eq!(tracker.cursor(), 4);
}

#[test]
fn deduplication_state_is_bounded() {
    let mut tracker = StreamTracker::new(0, 2).unwrap();
    for sequence in 1..=5 {
        tracker.accept(&sequenced(sequence, json!({})), 0).unwrap();
        tracker.confirm(sequence).unwrap();
    }
    assert_eq!(tracker.retained(), 2);
    assert_eq!(tracker.cursor(), 5);
}

#[test]
fn a_replaced_stream_keeps_the_cursor_so_gaps_stay_visible() {
    let mut tracker = StreamTracker::new(7, 8).unwrap();
    tracker.replace_stream().unwrap();
    assert_eq!(tracker.generation(), 1);
    assert_eq!(
        tracker.accept(&sequenced(9, json!({})), 1),
        Ok(Delivery::Gap {
            resume_from: 7,
            next: 9
        })
    );
    assert_eq!(tracker.resume_request().from_sequence, 7);
    assert_eq!(tracker.resume_request().generation, 1);
}

#[test]
fn a_zero_capacity_is_rejected() {
    assert_eq!(
        StreamTracker::new(0, 0).unwrap_err(),
        ClientError::InvalidCapacity
    );
    assert_eq!(
        Correlation::new(0).unwrap_err(),
        ClientError::InvalidCapacity
    );
}
