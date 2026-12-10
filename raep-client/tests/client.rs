use raep_client::{Carrier, Client, ConnectError, Correlation, Delivery, StreamTracker};
use raep_types::{Envelope, FrameType, StandardFrameType};
use serde_json::{json, Value};

struct ScriptedCarrier {
    inbound: std::collections::VecDeque<Envelope<Value>>,
    outbound: Vec<Envelope<Value>>,
}

impl Carrier for ScriptedCarrier {
    type Error = std::convert::Infallible;

    fn send(&mut self, envelope: Envelope<Value>) -> Result<(), Self::Error> {
        self.outbound.push(envelope);
        Ok(())
    }

    fn recv(&mut self) -> Result<Option<Envelope<Value>>, Self::Error> {
        Ok(self.inbound.pop_front())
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

#[test]
fn connect_negotiates_the_intersection_and_requires_a_shared_version() {
    let carrier = ScriptedCarrier {
        inbound: [hello()].into(),
        outbound: Vec::new(),
    };
    let client = Client::connect(carrier, &["history".to_owned()], 16).unwrap();
    assert_eq!(client.handshake().negotiated, vec!["history"]);
    assert!(client.handshake().has("history"));
    assert!(!client.handshake().has("presentation"));

    let mut incompatible = hello();
    incompatible.payload["wire_versions"] = json!(["2.0"]);
    let carrier = ScriptedCarrier {
        inbound: [incompatible].into(),
        outbound: Vec::new(),
    };
    assert!(matches!(
        Client::connect(carrier, &[], 16),
        Err(ConnectError::VersionMismatch { .. })
    ));
}

#[test]
fn a_request_is_correlated_with_its_answer() {
    let mut correlation = Correlation::new(4).unwrap();
    let request = raep_types::FrameId::new("req-1").unwrap();
    correlation.track(request.clone());
    let answer = raep_types::FrameId::new("ans-1").unwrap();
    assert_eq!(
        correlation.observe(Some(&request), || answer.clone()),
        raep_client::Correlated::Answer {
            request: request.clone(),
            answer
        }
    );
    assert!(correlation.is_empty());
    assert!(matches!(
        correlation.observe(Some(&request), raep_types::FrameId::generate),
        raep_client::Correlated::UnknownReference { .. }
    ));
}

#[test]
fn correlation_is_bounded() {
    let mut correlation = Correlation::new(2).unwrap();
    for index in 0..5 {
        correlation.track(raep_types::FrameId::new(format!("req-{index}")).unwrap());
    }
    assert_eq!(correlation.len(), 2);
}

#[test]
fn delivery_detects_gaps_and_duplicates() {
    let mut tracker = StreamTracker::new(0, 8).unwrap();
    let mut frame = Envelope::new(
        FrameType::Standard(StandardFrameType::SessionState),
        json!({}),
        0,
    );
    frame.seq = Some(1);
    assert_eq!(
        tracker.accept(&frame),
        Ok(Delivery::Deliver { sequence: 1 })
    );
    assert_eq!(
        tracker.accept(&frame),
        Ok(Delivery::Duplicate { sequence: 1 })
    );
    frame.seq = Some(3);
    assert_eq!(
        tracker.accept(&frame),
        Ok(Delivery::Gap {
            resume_from: 1,
            next: 3
        })
    );
    // A gap never advances the resume cursor.
    assert_eq!(tracker.cursor(), 1);
}

#[test]
fn deduplication_state_is_bounded() {
    let mut tracker = StreamTracker::new(0, 2).unwrap();
    for sequence in 1..=5 {
        let mut frame = Envelope::new(
            FrameType::Standard(StandardFrameType::SessionState),
            json!({}),
            0,
        );
        frame.seq = Some(sequence);
        tracker.accept(&frame).unwrap();
    }
    assert_eq!(tracker.retained(), 2);
    assert_eq!(tracker.cursor(), 5);
}

#[test]
fn a_replaced_stream_keeps_the_cursor_so_gaps_stay_visible() {
    let mut tracker = StreamTracker::new(7, 8).unwrap();
    tracker.replace_stream().unwrap();
    assert_eq!(tracker.generation(), 1);
    let mut frame = Envelope::new(
        FrameType::Standard(StandardFrameType::SessionState),
        json!({}),
        0,
    );
    frame.seq = Some(9);
    assert!(matches!(tracker.accept(&frame), Ok(Delivery::Gap { .. })));
    assert_eq!(tracker.resume_request().from_sequence, 7);
}
