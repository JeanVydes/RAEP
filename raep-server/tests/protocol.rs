//! Transport-independent regression checks on the production admission and delivery owners.
use raep_core::{DeliveryError, OperationKey};
use raep_server::{
    admission::{AdmissionPipeline, Decision, OperationReceipt},
    attachments::AttachmentSet,
    delivery::SessionDelivery,
    ServerConfig, ServerError,
};
use raep_types::*;
use serde_json::json;

fn principal() -> Principal {
    Principal {
        subject: SubjectId::new("alice").unwrap(),
        tenant: None,
    }
}
fn stream(capacity: usize, start: u64) -> SessionDelivery {
    let mut limits = ServerConfig::default();
    limits.replay.events = capacity.try_into().unwrap();
    SessionDelivery::new(SessionId::generate(), StreamId::generate(), &limits, start).unwrap()
}
fn event() -> Event {
    Event::Execution(ExecutionObservationPayload {
        execution_id: ExecutionId::generate(),
        observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Active),
    })
}
fn emit(s: &mut SessionDelivery) -> StreamPosition {
    let frame = s.prepare(event(), None, 0).unwrap();
    let position = frame.header.metadata.position.clone();
    s.publish(frame).unwrap();
    position
}

#[test]
fn failed_storage_does_not_burn_sequence_or_publish_a_phantom_event() {
    let mut s = stream(4, 0);
    let candidate = s.prepare(event(), None, 1).unwrap();
    assert_eq!(s.high_water(), 0);
    assert_eq!(s.oldest_retained(), None);
    assert_eq!(emit(&mut s).sequence.get(), 1);
    assert!(matches!(
        s.publish(candidate),
        Err(DeliveryError::NonContiguous { .. })
    ));
    assert_eq!(s.high_water(), 1);
    let exhausted = stream(4, u64::MAX);
    assert_eq!(
        exhausted.prepare(event(), None, 1),
        Err(DeliveryError::SequenceExhausted)
    );
}

#[test]
fn restored_suffix_is_bound_to_the_exact_session_stream_and_snapshot() {
    let mut live = stream(4, 0);
    emit(&mut live);
    let second = live.prepare(event(), None, 0).unwrap();
    live.publish(second.clone()).unwrap();
    let third = live.prepare(event(), None, 0).unwrap();
    let mut restored = SessionDelivery::new(
        live.session().clone(),
        live.stream().clone(),
        &ServerConfig::default(),
        3,
    )
    .unwrap();
    assert_eq!(
        stream(4, 3).restore(second.clone()),
        Err(DeliveryError::WrongStream)
    );
    restored.restore(second).unwrap();
    assert_eq!(
        restored.finish_restore(),
        Err(DeliveryError::IncompleteRecovery)
    );
    restored.restore(third).unwrap();
    restored.finish_restore().unwrap();
    assert_eq!(emit(&mut restored).sequence.get(), 4);
}

#[test]
fn only_emitted_events_can_be_acknowledged_and_one_reader_cannot_evict_anothers_data() {
    let mut s = stream(4, 0);
    let mut bindings = AttachmentSet::new(2);
    let a = AttachmentId::generate();
    let b = AttachmentId::generate();
    let first = s
        .bind(
            &mut bindings,
            a.clone(),
            principal(),
            AttachAccess::Observe,
            None,
            None,
        )
        .unwrap();
    let second = s
        .bind(
            &mut bindings,
            b.clone(),
            principal(),
            AttachAccess::Observe,
            None,
            None,
        )
        .unwrap();
    let position = emit(&mut s);
    assert_eq!(s.events(&bindings, &a, first, 1).unwrap().len(), 1);
    assert!(s.acknowledge(&bindings, &a, first, &position).is_err());
    s.record_emitted(&mut bindings, &a, first, &position)
        .unwrap();
    s.acknowledge(&bindings, &a, first, &position).unwrap();
    assert_eq!(s.oldest_retained(), Some(1));
    assert_eq!(s.events(&bindings, &b, second, 1).unwrap().len(), 1);
    s.record_emitted(&mut bindings, &b, second, &position)
        .unwrap();
    s.acknowledge(&bindings, &b, second, &position).unwrap();
    assert_eq!(s.oldest_retained(), None);
    let gap = s.replay(&mut bindings, &a, first, None).unwrap_err();
    assert_eq!(
        gap.code,
        ErrorCode::Standard(StandardErrorCode::ReplayUnavailable)
    );
    assert_eq!(gap.replay_gap.unwrap().high_water, Some(position.sequence));
}

#[test]
fn future_foreign_and_evicted_cursors_cannot_displace_authority() {
    let mut s = stream(1, 0);
    let mut bindings = AttachmentSet::new(2);
    let a = AttachmentId::generate();
    let b = AttachmentId::generate();
    s.bind(
        &mut bindings,
        a.clone(),
        principal(),
        AttachAccess::AcquireController,
        None,
        None,
    )
    .unwrap();
    let first = emit(&mut s);
    let second = emit(&mut s);
    let future = StreamPosition {
        stream: s.stream().clone(),
        sequence: Sequence::new(3).unwrap(),
    };
    let foreign = StreamPosition {
        stream: StreamId::generate(),
        sequence: first.sequence,
    };
    for cursor in [Some(&future), Some(&foreign), None] {
        let error = s
            .bind(
                &mut bindings,
                b.clone(),
                principal(),
                AttachAccess::ReplaceController {
                    expected: a.clone(),
                },
                None,
                cursor,
            )
            .unwrap_err();
        if cursor.is_none() {
            assert_eq!(error.replay_gap.unwrap().earliest, Some(second.sequence))
        }
        assert!(bindings.holds_control(&a));
        assert!(!bindings.contains(&b));
    }
    assert!(s
        .bind(
            &mut bindings,
            b.clone(),
            principal(),
            AttachAccess::ReplaceController {
                expected: AttachmentId::generate()
            },
            None,
            Some(&first)
        )
        .is_err());
    let generation = s
        .bind(
            &mut bindings,
            b.clone(),
            principal(),
            AttachAccess::ReplaceController {
                expected: a.clone(),
            },
            None,
            Some(&first),
        )
        .unwrap();
    assert!(bindings.holds_control(&b));
    assert!(!bindings.holds_control(&a));
    assert_eq!(s.events(&bindings, &b, generation, 2).unwrap().len(), 1);
}

#[test]
fn a_rebound_reader_cannot_inherit_an_older_writers_ack_ceiling() {
    let mut s = stream(4, 0);
    let mut bindings = AttachmentSet::new(1);
    let id = AttachmentId::generate();
    let old = s
        .bind(
            &mut bindings,
            id.clone(),
            principal(),
            AttachAccess::Observe,
            None,
            None,
        )
        .unwrap();
    let first = emit(&mut s);
    let second = emit(&mut s);
    for p in [&first, &second] {
        s.record_emitted(&mut bindings, &id, old, p).unwrap();
    }
    let new = s
        .bind(
            &mut bindings,
            id.clone(),
            principal(),
            AttachAccess::Observe,
            Some(old),
            Some(&first),
        )
        .unwrap();
    assert!(s.record_emitted(&mut bindings, &id, old, &second).is_err());
    assert!(s.acknowledge(&bindings, &id, old, &second).is_err());
    assert!(s.acknowledge(&bindings, &id, new, &second).is_err());
    s.record_emitted(&mut bindings, &id, new, &second).unwrap();
    s.acknowledge(&bindings, &id, new, &second).unwrap();
}

fn invocation(input: serde_json::Value, version: &str) -> OperationReceipt {
    let resource = ResourceRef::Session(SessionId::new("demo").unwrap());
    let invocation = InvocationId::new("key").unwrap();
    let contract = OperationContractId {
        name: ExtensionName::new("example.lookup").unwrap(),
        version: ContractVersion::new(version).unwrap(),
    };
    let request = Request::Invoke(InvokeRequest {
        attachment: AttachmentId::generate(),
        invocation: invocation.clone(),
        resource: resource.clone(),
        contract,
        input,
    });
    OperationReceipt::new(
        &request,
        OperationKey::new(principal(), resource, invocation),
    )
    .unwrap()
}

#[test]
fn stable_invocation_replays_over_a_new_attachment_but_changed_semantics_conflict() {
    let mut admission = AdmissionPipeline::new(3).unwrap();
    let first = invocation(json!({"b":"x\u{0}y","a":true}), "1");
    let retry = invocation(json!({"a":true,"b":"x\u{0}y"}), "1");
    assert_eq!(first, retry);
    let Decision::Execute(_, reservation) = admission.admit(first).unwrap() else {
        panic!("must admit")
    };
    assert_eq!(admission.admit(retry.clone()).unwrap(), Decision::Duplicate);
    let result = Response::Invoked(InvocationOutcome::Returned(json!("result")));
    admission.settle(&reservation, result.clone(), 123).unwrap();
    assert!(
        matches!(admission.admit(retry).unwrap(),Decision::Replay{outcome,..} if outcome==result)
    );
    for changed in [
        invocation(json!({"a":true,"b":"xy"}), "1"),
        invocation(json!({"a":true,"b":"x\u{0}y"}), "2"),
    ] {
        assert!(matches!(
            admission.admit(changed),
            Err(ServerError::IdempotencyConflict)
        ));
    }
}

#[test]
fn frame_limit_is_applied_before_storage_and_when_recovering_a_larger_peers_stream() {
    let live = stream(2, 0);
    let frame = live.prepare(event(), None, 0).unwrap();
    let size = serde_json::to_vec(&frame).unwrap().len();
    let mut config = ServerConfig::default();
    config.connection.frame_bytes = u64::try_from(size - 1).unwrap().try_into().unwrap();
    let mut small =
        SessionDelivery::new(live.session().clone(), live.stream().clone(), &config, 0).unwrap();
    assert!(matches!(
        small.prepare(event(), None, 0),
        Err(DeliveryError::FrameLimit { .. })
    ));
    assert!(matches!(
        small.publish(frame.clone()),
        Err(DeliveryError::FrameLimit { .. })
    ));
    assert_eq!(small.high_water(), 0);
    let mut restricted =
        SessionDelivery::new(live.session().clone(), live.stream().clone(), &config, 1).unwrap();
    assert!(matches!(
        restricted.restore(frame.clone()),
        Err(DeliveryError::FrameLimit { .. })
    ));
    config.connection.frame_bytes = u64::try_from(size).unwrap().try_into().unwrap();
    config.replay.bytes = size.try_into().unwrap();
    let mut exact =
        SessionDelivery::new(live.session().clone(), live.stream().clone(), &config, 0).unwrap();
    exact.publish(frame).unwrap();
    emit(&mut exact);
    assert_eq!(exact.oldest_retained(), Some(2));
}
