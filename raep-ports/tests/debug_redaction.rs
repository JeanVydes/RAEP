#![cfg(test)]
//! Debug output is structural and redacted; serialization remains the only
//! representation of opaque domain values.
#[path = "debug_redaction/domain.rs"]
mod domain;
use domain::*;
use raep_core::{Fingerprint, OperationKey};
use raep_ports::*;
use raep_types::*;

fn assert_redacted(text: String) {
    for marker in [
        "SECRET-WIRE",
        "RESOURCE-SECRET",
        "RESOURCE-REF-SECRET",
        "JSON-SECRET",
        "OUTPUT-SECRET",
        "OPERATION-TARGET-SECRET",
        "DOMAIN-DEBUG-MARKER",
    ] {
        assert!(!text.contains(marker), "leaked {marker}: {text}");
    }
}

#[test]
fn wire_values_are_serialized_but_never_exposed_through_debug() {
    let request = Request::<SecretDomain>::Invoke(InvokeRequest {
        attachment: AttachmentId::generate(),
        invocation: InvocationId::generate(),
        contract: OperationContractId {
            name: ExtensionName::new("secret.action").unwrap(),
            version: ContractVersion::new("1").unwrap(),
        },
        resource: resource(),
        input: serde_json::json!({"password": "JSON-SECRET"}),
    });
    assert!(serde_json::to_string(&request)
        .unwrap()
        .contains("JSON-SECRET"));
    assert_redacted(format!("{request:?}"));

    let submitted = Request::<SecretDomain>::Submit(SubmitRequest {
        attachment: AttachmentId::generate(),
        invocation: InvocationId::generate(),
        message: Secret("SECRET-WIRE".into()),
    });
    assert!(serde_json::to_string(&submitted)
        .unwrap()
        .contains("SECRET-WIRE"));
    assert_redacted(format!("{submitted:?}"));

    let response = Response::<SecretDomain>::Resource(ResourceResult {
        resource: resource(),
        content: Secret("SECRET-WIRE".into()),
    });
    assert!(serde_json::to_string(&response)
        .unwrap()
        .contains("SECRET-WIRE"));
    assert_redacted(format!("{response:?}"));

    let invoked = Response::<SecretDomain>::Invoked(InvocationOutcome::Returned(
        serde_json::json!({"token":"OUTPUT-SECRET"}),
    ));
    assert!(serde_json::to_string(&invoked)
        .unwrap()
        .contains("OUTPUT-SECRET"));
    assert_redacted(format!("{invoked:?}"));

    let frame = Frame::<SecretDomain>::Response(Envelope::new(
        FrameId::generate(),
        0,
        Correlation {
            request: FrameId::generate(),
        },
        invoked,
    ));
    assert!(serde_json::to_string(&frame)
        .unwrap()
        .contains("OUTPUT-SECRET"));
    assert_redacted(format!("{frame:?}"));

    let event = Event::<SecretDomain>::Message(Observed {
        execution: ExecutionId::generate(),
        value: Secret("SECRET-WIRE".into()),
    });
    assert!(serde_json::to_string(&event)
        .unwrap()
        .contains("SECRET-WIRE"));
    assert_redacted(format!("{event:?}"));

    let view = View::<SecretDomain> {
        id: ViewId::generate(),
        resource: resource(),
        revision: 1,
        title: Some("SECRET-WIRE".into()),
        accessible_label: Some("SECRET-WIRE".into()),
        root: SecretPresentation,
        metadata: [("SECRET-WIRE".into(), serde_json::json!("JSON-SECRET"))]
            .into_iter()
            .collect(),
        fallback: None,
    };
    assert_redacted(format!("{view:?}"));
    let validated =
        ValidatedView::<SecretDomain>::new(view.clone(), &PresentationLimits::default()).unwrap();
    assert_redacted(format!("{validated:?}"));
    assert_redacted(format!("{:?}", validated.operations()[0]));
    assert!(serde_json::to_string(&view)
        .unwrap()
        .contains("SECRET-WIRE"));
}

#[test]
fn journal_and_pending_debug_output_is_redacted() {
    let principal = Principal {
        subject: SubjectId::generate(),
        tenant: None,
    };
    let key = OperationKey::<Secret>::new(principal, resource(), InvocationId::generate());
    let event = Event::<SecretDomain>::Message(Observed {
        execution: ExecutionId::generate(),
        value: Secret("SECRET-WIRE".into()),
    });
    let entry = JournalEntry::<SecretDomain> {
        domain: SecretDomain::identity().unwrap(),
        envelope: Envelope::new(
            FrameId::generate(),
            0,
            EventPosition {
                session: SessionId::generate(),
                position: StreamPosition {
                    stream: StreamId::generate(),
                    sequence: Sequence::new(1).unwrap(),
                },
                request: None,
            },
            event.clone(),
        ),
        operation: Some(key.clone()),
        cursor: Some(ObservationCursor::new("cursor".into()).unwrap()),
    };
    assert_redacted(format!("{entry:?}"));
    assert_redacted(format!("{key:?}"));

    let pending_execution = PendingExecution::<SecretDomain> {
        domain: SecretDomain::identity().unwrap(),
        contract: None,
        execution_id: ExecutionId::generate(),
        key: key.clone(),
        cursor: None,
        last_lifecycle: None,
        output_cursor: None,
    };
    assert_redacted(format!("{pending_execution:?}"));

    let pending_submission = PendingSubmission::<SecretDomain> {
        domain: SecretDomain::identity().unwrap(),
        key: key.clone(),
        fingerprint: Fingerprint::new([0; 32]),
        negotiated: CapabilitySet::new(),
        input: Secret("SECRET-WIRE".into()),
    };
    assert_redacted(format!("{pending_submission:?}"));

    let reservation = OperationReservation::<SecretDomain> {
        allow_effect: true,
        session: SessionId::generate(),
        key,
        fingerprint: Fingerprint::new([0; 32]),
        now_millis: 0,
        retention_millis: 1,
        intent: OperationIntent::Submission {
            input: Box::new(Secret("SECRET-WIRE".into())),
            negotiated: CapabilitySet::new(),
        },
        retry_with_stable_key: false,
    };
    assert_redacted(format!("{reservation:?}"));
    assert_redacted(format!("{:?}", reservation.intent));

    let intent = OperationIntent::<SecretDomain>::RespondInteraction {
        interaction: InteractionId::generate(),
        answer: Box::new(Secret("SECRET-WIRE".into())),
    };
    assert_redacted(format!("{intent:?}"));

    let mut ledger = InteractionLedger::<SecretDomain>::default();
    ledger
        .observe(
            &Event::<SecretDomain>::Interaction(Observed {
                execution: ExecutionId::generate(),
                value: InteractionEvent::Opened(InteractionOpened {
                    id: InteractionId::generate(),
                    expires_at_ms: 10,
                    request: SecretChallenge,
                }),
            }),
            4,
        )
        .unwrap();
    assert_redacted(format!("{ledger:?}"));
}
