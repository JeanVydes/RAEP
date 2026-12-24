//! A takeover between two writes must not advance the observer's watermark.
use super::current_projection;
use raep_reference::*;
use raep_server::{attachments::AttachmentSet, delivery::SessionDelivery, ServerConfig};

#[test]
fn controller_batch_suffix_is_discarded_and_repulled_as_observer() {
    let mut delivery: SessionDelivery<ReferenceDomain> = SessionDelivery::new(
        SessionId::generate(),
        StreamId::generate(),
        &ServerConfig::default(),
        0,
    )
    .unwrap();
    let mut bindings = AttachmentSet::new(2);
    let principal = Principal {
        subject: SubjectId::generate(),
        tenant: None,
    };
    let id = AttachmentId::generate();
    let generation = delivery
        .bind(
            &mut bindings,
            id.clone(),
            principal.clone(),
            AttachAccess::AcquireController,
            None,
            None,
        )
        .unwrap();
    let mode = |bindings: &AttachmentSet| {
        bindings
            .mode_for_generation(&id, &principal, generation)
            .unwrap()
    };
    let mut projection = mode(&bindings);
    for _ in 0..2 {
        let event = Event::Execution(ExecutionObservationPayload {
            execution_id: ExecutionId::generate(),
            observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Active),
        });
        let frame = delivery.prepare(event, None, 0).unwrap();
        delivery.publish(frame).unwrap();
    }
    let mut batch = delivery
        .events(&bindings, &id, generation, 2)
        .unwrap()
        .into_iter();
    let first =
        current_projection(&mut projection, mode(&bindings), batch.next().unwrap()).unwrap();
    delivery
        .record_emitted(
            &mut bindings,
            &id,
            generation,
            &first.header.metadata.position,
        )
        .unwrap();
    delivery
        .bind(
            &mut bindings,
            AttachmentId::generate(),
            principal.clone(),
            AttachAccess::ReplaceController {
                expected: id.clone(),
            },
            None,
            None,
        )
        .unwrap();
    let second = batch.next().unwrap();
    let position = second.header.metadata.position.clone();
    assert!(current_projection(&mut projection, mode(&bindings), second).is_none());
    assert_eq!(projection, AttachMode::Observer);
    assert!(delivery
        .acknowledge(&bindings, &id, generation, &position)
        .is_err());
    let mut fresh = delivery.events(&bindings, &id, generation, 2).unwrap();
    assert_eq!(fresh.len(), 1);
    let retried =
        current_projection(&mut projection, mode(&bindings), fresh.pop().unwrap()).unwrap();
    assert_eq!(retried.header.metadata.position, position);
}
