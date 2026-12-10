//! Behavior of the reusable client through its public boundaries.

use raep_client::{
    Carrier, Client, ClientError, ConnectError, Correlated, Correlation, Delivery, SendError,
    StreamTracker,
};
use raep_types::{Envelope, FrameId, FrameType, StandardFrameType};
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
    outbound: Vec<Envelope<Value>>,
}

impl ScriptedCarrier {
    fn new(inbound: Inbound) -> Self {
        Self {
            inbound,
            outbound: Vec::new(),
        }
    }
}

impl Carrier for ScriptedCarrier {
    type Error = Infallible;

    async fn send(&mut self, envelope: Envelope<Value>) -> Result<(), Self::Error> {
        self.outbound.push(envelope);
        Ok(())
    }

    async fn recv(&mut self) -> Result<Option<Envelope<Value>>, Self::Error> {
        Ok(self.inbound.pop())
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
    let mut envelope = Envelope::new(FrameType::Standard(StandardFrameType::Ack), json!({}), 0);
    envelope.reference = Some(FrameId::new(reference).unwrap());
    envelope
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
    // Nothing is pending, so an answer to that id is an unknown reference.
    inbound.push(answer("req-1"));
    let processed = block_on(client.receive()).unwrap().unwrap();
    assert!(matches!(
        processed.correlation,
        Correlated::UnknownReference { .. }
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
    inbound.push(answer("req-1"));
    let processed = block_on(client.receive()).unwrap().unwrap();
    assert!(matches!(
        processed.correlation,
        Correlated::UnknownReference { .. }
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
            resume_from: 1,
            next: 3
        })
    );
    // A gap never advances the resume cursor.
    assert_eq!(tracker.cursor(), 1);
}

#[test]
fn two_frames_with_one_sequence_and_different_payloads_are_a_conflict() {
    let mut tracker = StreamTracker::new(0, 8).unwrap();
    let delivered = sequenced(1, json!({"status": "ACTIVE"}));
    assert_eq!(
        tracker.accept(&delivered, 0),
        Ok(Delivery::Deliver { sequence: 1 })
    );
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
    tracker
        .accept(&sequenced(2, json!({"event": 2})), 0)
        .unwrap();
    tracker
        .accept(&sequenced(3, json!({"event": 3})), 0)
        .unwrap();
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
