#![cfg(test)]
//! Reference-domain message assembly remains a consumer projection over the
//! generic RAEP client, not a protocol-owned message vocabulary.
use raep_client::{Correlated, Delivery, Processed};
use raep_reference::*;
use raep_reference::{AssemblyError, MessageAssembler};
use serde_json::json;
use std::num::NonZeroUsize;

fn attachment() -> Attachment {
    Attachment {
        attachment: AttachmentId::generate(),
        stream: StreamId::generate(),
        session: SessionId::generate(),
        high_water: None,
        mode: AttachMode::Observer,
    }
}

fn frame(binding: &Attachment, sequence: u64, event: Event) -> Processed<ReferenceDomain> {
    Processed {
        frame: Frame::Event(Envelope::new(
            FrameId::generate(),
            0,
            EventPosition {
                session: binding.session.clone(),
                position: StreamPosition {
                    stream: binding.stream.clone(),
                    sequence: Sequence::new(sequence).unwrap(),
                },
                request: None,
            },
            event,
        )),
        generation: 0,
        correlation: Correlated::Event,
        delivery: Delivery::Deliver { sequence },
    }
}

fn output(
    binding: &Attachment,
    sequence: u64,
    execution: &ExecutionId,
    value: MessageEvent,
) -> Processed<ReferenceDomain> {
    frame(
        binding,
        sequence,
        Event::Message(Observed {
            execution: execution.clone(),
            value,
        }),
    )
}

#[test]
fn utf8_offsets_closed_ids_and_redelivery_preserve_each_part() {
    let b = attachment();
    let id = MessageId::generate();
    let run = ExecutionId::generate();
    let mut a = MessageAssembler::new(&b, None, NonZeroUsize::MIN, NonZeroUsize::new(512).unwrap());
    let event = |n, value| output(&b, n, &run, value);
    let open = MessageEvent::Opened(id.clone());
    let close = MessageEvent::Closed(id.clone());
    let add = |index, part| {
        MessageEvent::PartAdded(PartAdded {
            message: id.clone(),
            index,
            part,
        })
    };
    let delta = |index, offset| {
        MessageEvent::PartDelta(PartDelta {
            message: id.clone(),
            index,
            offset,
            text: "!".into(),
        })
    };
    let text = ContentPart::Text("é".into());
    let structured = ContentPart::Structured(json!({"field":"é"}));
    assert_eq!(a.apply(&event(1, open.clone())), Ok(None));
    assert_eq!(
        a.apply(&event(2, close.clone())),
        Err(AssemblyError::Lifecycle)
    );
    assert_eq!(
        a.apply(&event(2, add(1, text.clone()))),
        Err(AssemblyError::Index)
    );
    assert_eq!(a.apply(&event(2, add(0, text.clone()))), Ok(None));
    assert_eq!(a.apply(&event(3, add(0, text))), Err(AssemblyError::Index));
    assert_eq!(a.apply(&event(3, add(1, structured.clone()))), Ok(None));
    assert_eq!(a.apply(&event(4, delta(1, 0))), Err(AssemblyError::Delta));
    assert_eq!(a.apply(&event(4, delta(0, 1))), Err(AssemblyError::Delta));
    let mut append = event(4, delta(0, 2));
    assert_eq!(a.apply(&append), Ok(None));
    append.delivery = Delivery::Duplicate { sequence: 4 };
    assert_eq!(a.apply(&append), Ok(None));
    assert_eq!(a.apply(&event(5, delta(0, 2))), Err(AssemblyError::Delta));
    let assembled = a.apply(&event(5, close.clone())).unwrap().unwrap();
    assert_eq!(assembled.execution, run);
    assert_eq!(assembled.value.id, id);
    assert_eq!(
        assembled.value.content.as_slice(),
        &[ContentPart::Text("é!".into()), structured]
    );
    for next in [open, close, delta(0, 3)] {
        assert_eq!(a.apply(&event(6, next)), Err(AssemblyError::Lifecycle));
    }
    assert_eq!(a.remaining_bytes(), 512);
}

#[test]
fn skipped_positions_wrong_stream_and_other_executions_cannot_modify_output() {
    let b = attachment();
    let run = ExecutionId::generate();
    let id = MessageId::generate();
    let mut a = MessageAssembler::new(&b, None, NonZeroUsize::MIN, NonZeroUsize::new(512).unwrap());
    let open = MessageEvent::Opened(id.clone());
    let part = MessageEvent::PartAdded(PartAdded {
        message: id,
        index: 0,
        part: ContentPart::Text("ok".into()),
    });
    a.apply(&output(&b, 1, &run, open)).unwrap();
    let mut wrong = output(&attachment(), 1, &run, part.clone());
    wrong.delivery = Delivery::Duplicate { sequence: 1 };
    assert_eq!(a.apply(&wrong), Err(AssemblyError::Stream));
    let mut later = output(&b, 3, &run, part.clone());
    assert_eq!(a.apply(&later), Err(AssemblyError::Gap));
    later.delivery = Delivery::Gap {
        resume_from: 1,
        next: 3,
    };
    assert_eq!(a.apply(&later), Err(AssemblyError::Gap));
    assert_eq!(
        a.apply(&output(&b, 2, &ExecutionId::generate(), part.clone())),
        Err(AssemblyError::Lifecycle)
    );
    assert_eq!(
        a.apply(&frame(&b, 2, Event::Withheld(Withheld {}))),
        Ok(None)
    );
    assert_eq!(a.apply(&output(&b, 3, &run, part)), Ok(None));
}

#[test]
fn byte_and_identity_limits_survive_failed_updates_and_release_on_cancellation() {
    let b = attachment();
    let run = ExecutionId::generate();
    let other = ExecutionId::generate();
    let id = MessageId::generate();
    let text = ContentPart::Text("hello".into());
    let bytes = serde_json::to_vec(&text).unwrap().len();
    let mut a = MessageAssembler::new(
        &b,
        None,
        NonZeroUsize::MIN,
        NonZeroUsize::new(bytes).unwrap(),
    );
    let add = |part| {
        output(
            &b,
            2,
            &run,
            MessageEvent::PartAdded(PartAdded {
                message: id.clone(),
                index: 0,
                part,
            }),
        )
    };
    let next = |n| output(&b, n, &other, MessageEvent::Opened(MessageId::generate()));
    a.apply(&output(&b, 1, &run, MessageEvent::Opened(id.clone())))
        .unwrap();
    assert_eq!(a.apply(&next(2)), Err(AssemblyError::Capacity));
    assert_eq!(
        a.apply(&add(ContentPart::Structured(json!("far too large")))),
        Err(AssemblyError::Capacity)
    );
    a.apply(&add(text)).unwrap();
    let extra = MessageEvent::PartDelta(PartDelta {
        message: id,
        index: 0,
        offset: 5,
        text: "!".into(),
    });
    assert_eq!(
        a.apply(&output(&b, 3, &run, extra)),
        Err(AssemblyError::Capacity)
    );
    let settle = Event::Execution(ExecutionObservationPayload {
        execution_id: run,
        observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
            outcome: ExecutionOutcome::Cancelled,
        }),
    });
    assert_eq!(a.apply(&frame(&b, 3, settle)), Ok(None));
    assert_eq!(a.remaining_bytes(), bytes);
    assert_eq!(a.apply(&next(4)), Ok(None));
}
