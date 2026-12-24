#![cfg(test)]
//! SSE codec conformance: incremental decoding, bounds, and framing.

use raep_reference::*;
use raep_transport::{SseCodec, SseDecoder, SseError, SseEvent, SseRecord};

#[path = "codecs/fragmentation.rs"]
mod fragmentation;
fn envelope(sequence: u64) -> Envelope<Event> {
    Envelope::new(
        FrameId::generate(),
        1,
        EventPosition {
            session: SessionId::generate(),
            position: StreamPosition {
                stream: StreamId::generate(),
                sequence: Sequence::new(sequence).unwrap_or(Sequence::MIN),
            },
            request: None,
        },
        Event::Execution(ExecutionObservationPayload {
            execution_id: ExecutionId::generate(),
            observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Active),
        }),
    )
}

#[test]
fn an_invalid_id_is_reported_not_silently_dropped() {
    let mut decoder = SseDecoder::default();
    assert_eq!(
        decoder.feed(b"id: not-a-number\ndata: x\n\n"),
        Err(SseError::InvalidId("not-a-number".to_owned()))
    );
}

#[test]
fn a_complete_oversized_record_in_one_chunk_is_rejected() {
    // 21 bytes, complete in a single chunk: the old decoder only checked the
    // bound when no delimiter was found, so this record bypassed the limit.
    let mut decoder = SseDecoder::with_limit(16);
    assert_eq!(
        decoder.feed(b"data: 0123456789abcd\n\n"),
        Err(SseError::RecordTooLarge { limit: 16 })
    );
}

#[test]
fn an_incomplete_oversized_record_is_rejected() {
    let mut decoder = SseDecoder::with_limit(16);
    assert_eq!(
        decoder.feed(b"data: 0123456789abcde"),
        Err(SseError::RecordTooLarge { limit: 16 })
    );
}

#[test]
fn the_limit_is_inclusive() {
    let record = b"data: x\n\n";
    let mut exact = SseDecoder::with_limit(record.len());
    assert_eq!(exact.feed(record).unwrap().len(), 1);

    let mut too_small = SseDecoder::with_limit(record.len().saturating_sub(1));
    assert_eq!(
        too_small.feed(record),
        Err(SseError::RecordTooLarge {
            limit: record.len().saturating_sub(1)
        })
    );
}

#[test]
fn the_decoder_buffer_is_bounded() {
    let mut decoder = SseDecoder::with_limit(16);
    // 15 bytes buffered, still incomplete.
    decoder.feed(b"data: 012345678").unwrap();
    // The next byte fills the bound without completing the record.
    assert_eq!(
        decoder.feed(b"9"),
        Err(SseError::RecordTooLarge { limit: 16 })
    );
    // After the failure the decoder can continue with a fresh record.
    let records = decoder.feed(b"data: ok\n\n").unwrap();
    assert_eq!(records.len(), 1);
}

#[test]
fn one_chunk_may_hold_more_than_the_limit_in_small_records() {
    let mut decoder = SseDecoder::with_limit(16);
    let records = decoder.feed(b"data: a\n\ndata: b\n\ndata: c\n\n").unwrap();
    assert_eq!(records.len(), 3);
}

#[test]
fn an_envelope_round_trips_through_the_codec() {
    let envelope = envelope(3);
    let codec = SseCodec::default();
    let text = codec.encode(&envelope).unwrap();
    assert!(text.starts_with("id: 3\nevent: event.execution\ndata: "));
    let mut decoder = SseDecoder::default();
    let records = decoder.feed(text.as_bytes()).unwrap();
    let SseRecord::Event(event) = &records[0] else {
        panic!("expected an event");
    };
    let decoded = codec.decode::<ReferenceDomain>(event).unwrap();
    assert_eq!(decoded, envelope);
}

#[test]
fn an_id_that_disagrees_with_the_envelope_seq_is_a_mismatch() {
    let codec = SseCodec::default();
    let envelope = envelope(7);
    let event = SseEvent {
        id: Some(8),
        event: "event.execution".to_owned(),
        data: serde_json::to_string(&envelope).unwrap(),
        retry: None,
    };
    assert_eq!(
        codec.decode::<ReferenceDomain>(&event),
        Err(SseError::EnvelopeMismatch {
            field: "id".to_owned(),
            expected: "7".to_owned(),
            actual: "8".to_owned(),
        })
    );
}

#[test]
fn a_missing_sse_id_cannot_become_an_implicit_resume_cursor() {
    let codec = SseCodec::default();
    let envelope = envelope(1);
    let event = SseEvent {
        id: None,
        event: "event.execution".to_owned(),
        data: serde_json::to_string(&envelope).unwrap(),
        retry: None,
    };
    assert_eq!(
        codec.decode::<ReferenceDomain>(&event),
        Err(SseError::EnvelopeMismatch {
            field: "id".to_owned(),
            expected: "1".to_owned(),
            actual: "<none>".to_owned(),
        })
    );
}

#[test]
fn an_event_name_that_disagrees_with_the_envelope_type_is_a_mismatch() {
    let codec = SseCodec::default();
    let envelope = envelope(1);
    let event = SseEvent {
        id: Some(1),
        event: "TOKEN_DELTA".to_owned(),
        data: serde_json::to_string(&envelope).unwrap(),
        retry: None,
    };
    assert_eq!(
        codec.decode::<ReferenceDomain>(&event),
        Err(SseError::EnvelopeMismatch {
            field: "event".to_owned(),
            expected: "event.execution".to_owned(),
            actual: "TOKEN_DELTA".to_owned(),
        })
    );
}

#[test]
fn text_bindings_share_frame_shape_and_enforce_size_before_decode() {
    let frame = Frame::Event(envelope(4));
    let raw = serde_json::to_vec(&frame).unwrap();
    let codec = raep_transport::WebSocketCodec::new(raw.len());
    assert_eq!(codec.decode_text::<ReferenceDomain>(&raw).unwrap(), frame);
    let small = raep_transport::WebSocketCodec::new(raw.len().saturating_sub(1));
    assert!(matches!(
        small.decode_text::<ReferenceDomain>(&raw),
        Err(raep_transport::WebSocketError::FrameTooLarge { .. })
    ));
}

#[test]
fn the_prelude_decodes_into_a_retry_and_a_comment() {
    let mut decoder = SseDecoder::default();
    let records = decoder
        .feed(SseCodec::default().prelude().as_bytes())
        .unwrap();
    assert_eq!(
        records[0],
        SseRecord::Retry(raep_transport::DEFAULT_RETRY_MS)
    );
    assert_eq!(records[1], SseRecord::Comment("keepalive".to_owned()));
}

#[test]
fn records_completed_before_a_failure_are_not_lost() {
    use raep_transport::{SseDecoder, SseError, SseRecord};
    let mut decoder = SseDecoder::with_limit(16);
    // One complete record, then a record that can never complete in 16 bytes.
    let input = b"data: ok\n\ndata: this record is far too long\n\n";
    let (records, error) = decoder.feed_partial(input).unwrap();
    assert_eq!(records.len(), 1, "the complete record is kept");
    assert!(matches!(records[0], SseRecord::Event(_)));
    assert!(matches!(error, Some(SseError::RecordTooLarge { .. })));
    // The decoder is reset and can serve a fresh stream.
    let next = decoder.feed(b"data: next\n\n").unwrap();
    assert_eq!(next.len(), 1);
}

#[test]
fn a_record_exactly_at_the_bound_is_accepted() {
    use raep_transport::{SseDecoder, SseRecord};
    // "data: x\n\n" is 9 bytes; use a bound of exactly 9.
    let mut decoder = SseDecoder::with_limit(9);
    let records = decoder.feed(b"data: x\n\n").unwrap();
    assert!(matches!(records.as_slice(), [SseRecord::Event(_)]));
}

#[test]
fn invalid_utf8_in_a_decoded_record_is_explicit() {
    use raep_transport::{SseDecoder, SseError};
    let mut decoder = SseDecoder::default();
    let error = decoder.feed(b"data: \xff\xfe\n\n").unwrap_err();
    assert!(matches!(error, SseError::InvalidUtf8));
}

#[test]
fn retry_and_data_in_one_block_keep_the_event() {
    use raep_transport::{SseCodec, SseRecord};
    let record = SseCodec::default()
        .parse_record("retry: 2000\ndata: hello\n\n")
        .unwrap();
    match record {
        SseRecord::Event(event) => {
            assert_eq!(event.data, "hello");
            assert_eq!(event.retry, Some(2000));
        }
        other => panic!("expected an event, got {other:?}"),
    }
}

#[test]
fn the_codec_rejects_an_oversized_envelope_data_field() {
    use raep_transport::{SseCodec, SseError, SseEvent};
    let codec = SseCodec::with_limit(16);
    let event = SseEvent {
        id: None,
        event: "HELLO".to_owned(),
        data: "x".repeat(17),
        retry: None,
    };
    assert_eq!(
        codec.decode::<ReferenceDomain>(&event),
        Err(SseError::RecordTooLarge { limit: 16 })
    );
}

#[test]
fn a_full_size_json_frame_survives_sse_framing_without_relaxing_payload_limits() {
    let mut frame = envelope(u64::MAX);
    let mut fill = |count: usize| {
        if let Event::Execution(value) = &mut frame.message {
            value.observation = ExecutionObservation::UnknownState {
                state: "x".repeat(count),
            };
        }
        frame.clone()
    };
    let codec = SseCodec::default();
    let overhead = codec.event(&fill(0)).unwrap().data.len();
    let full = fill(codec.max_data_bytes().checked_sub(overhead).unwrap());
    let raw = codec.encode(&full).unwrap();
    assert!(raw.len() > codec.max_data_bytes());
    let records = SseDecoder::default().feed(raw.as_bytes()).unwrap();
    let Some(SseRecord::Event(record)) = records.first() else {
        panic!("expected SSE data");
    };
    assert_eq!(record.data.len(), codec.max_data_bytes());
    assert_eq!(codec.decode::<ReferenceDomain>(record).unwrap(), full);
    let small = SseCodec::with_limit(codec.max_data_bytes().saturating_sub(1));
    assert!(small.decoder().feed(raw.as_bytes()).is_ok());
    assert!(matches!(
        small.decode::<ReferenceDomain>(record),
        Err(SseError::RecordTooLarge { .. })
    ));
}
