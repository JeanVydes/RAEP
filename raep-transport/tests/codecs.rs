//! SSE codec conformance: incremental decoding, bounds, and framing.

use raep_transport::{SseCodec, SseDecoder, SseError, SseEvent, SseRecord};
use raep_types::{Envelope, FrameType, StandardFrameType};

fn event(id: u64, name: &str, data: &str) -> String {
    format!("id: {id}\nevent: {name}\ndata: {data}\n\n")
}

/// Feeds every byte as its own chunk.
fn feed_byte_at_a_time(text: &[u8]) -> Result<Vec<SseRecord>, SseError> {
    let mut decoder = SseDecoder::default();
    let mut records = Vec::new();
    for byte in text {
        records.extend(decoder.feed(std::slice::from_ref(byte))?);
    }
    Ok(records)
}

/// Feeds the text in two chunks split at `split`.
fn feed_split(text: &[u8], split: usize) -> Result<Vec<SseRecord>, SseError> {
    let mut decoder = SseDecoder::default();
    let mut records = decoder.feed(&text[..split])?;
    records.extend(decoder.feed(&text[split..])?);
    Ok(records)
}

fn envelope(kind: StandardFrameType, seq: Option<u64>) -> Envelope<serde_json::Value> {
    let mut envelope = Envelope::new(
        FrameType::Standard(kind),
        serde_json::json!({"status": "ACTIVE"}),
        1,
    );
    envelope.seq = seq;
    envelope
}

#[test]
fn a_record_split_at_every_boundary_decodes_the_same() {
    let text = event(7, "SESSION_STATE", "{\"type\":\"X\"}");
    let whole = feed_split(text.as_bytes(), text.len()).unwrap();
    assert_eq!(
        whole,
        vec![SseRecord::Event(SseEvent {
            id: Some(7),
            event: "SESSION_STATE".to_owned(),
            data: "{\"type\":\"X\"}".to_owned(),
            retry: None,
        })]
    );
    for split in 0..=text.len() {
        assert_eq!(
            feed_split(text.as_bytes(), split).unwrap(),
            whole,
            "split at {split}"
        );
    }
    assert_eq!(feed_byte_at_a_time(text.as_bytes()).unwrap(), whole);
}

#[test]
fn a_multi_record_stream_is_independent_of_every_split_point() {
    // Mixed endings, several records, a comment and a retry.
    let text = "id: 1\r\nevent: SESSION_STATE\r\ndata: alpha\r\n\r\ndata: beta\n\n\
                : note\n\nretry: 1500\n\ndata: gamma\r\r";
    let whole = feed_split(text.as_bytes(), text.len()).unwrap();
    assert_eq!(whole.len(), 5);
    for split in 0..=text.len() {
        assert_eq!(
            feed_split(text.as_bytes(), split).unwrap(),
            whole,
            "split at {split}"
        );
    }
    assert_eq!(feed_byte_at_a_time(text.as_bytes()).unwrap(), whole);
}

#[test]
fn split_utf8_code_points_decode_the_same() {
    let data = "héllo → 🙂";
    let text = format!("event: TOKEN_DELTA\ndata: {data}\n\n");
    let expected = vec![SseRecord::Event(SseEvent {
        id: None,
        event: "TOKEN_DELTA".to_owned(),
        data: data.to_owned(),
        retry: None,
    })];
    for split in 0..=text.len() {
        assert_eq!(
            feed_split(text.as_bytes(), split).unwrap(),
            expected,
            "split at {split}"
        );
    }
    assert_eq!(feed_byte_at_a_time(text.as_bytes()).unwrap(), expected);
}

#[test]
fn lf_crlf_cr_and_mixed_endings_are_equivalent() {
    let lf = "event: A\ndata: one\ndata: two\n\n";
    let crlf = "event: A\r\ndata: one\r\ndata: two\r\n\r\n";
    let cr = "event: A\rdata: one\rdata: two\r\r";
    let mixed = "event: A\r\ndata: one\ndata: two\r\r\n";
    for text in [lf, crlf, cr, mixed] {
        let records = feed_byte_at_a_time(text.as_bytes()).unwrap();
        assert_eq!(
            records,
            vec![SseRecord::Event(SseEvent {
                id: None,
                event: "A".to_owned(),
                data: "one\ntwo".to_owned(),
                retry: None,
            })],
            "input {text:?}"
        );
    }
}

#[test]
fn multiple_data_lines_join_with_newlines() {
    let mut decoder = SseDecoder::default();
    let records = decoder.feed(b"data: {\"a\":\ndata: 1}\n\n").unwrap();
    match &records[0] {
        SseRecord::Event(event) => assert_eq!(event.data, "{\"a\":\n1}"),
        other => panic!("unexpected record {other:?}"),
    }
}

#[test]
fn several_records_in_one_chunk_are_all_returned() {
    let mut decoder = SseDecoder::default();
    let records = decoder.feed(b"data: a\n\ndata: b\n\ndata: c\n\n").unwrap();
    let data: Vec<&str> = records
        .iter()
        .map(|record| match record {
            SseRecord::Event(event) => event.data.as_str(),
            other => panic!("unexpected record {other:?}"),
        })
        .collect();
    assert_eq!(data, vec!["a", "b", "c"]);
}

#[test]
fn comments_retry_and_unknown_fields_are_tolerated() {
    let mut decoder = SseDecoder::default();
    let records = decoder
        .feed(b": keepalive\n\nretry: 1500\n\nfoo: ignored\ndata: x\n\n")
        .unwrap();
    assert_eq!(records[0], SseRecord::Comment("keepalive".to_owned()));
    assert_eq!(records[1], SseRecord::Retry(1500));
    match &records[2] {
        SseRecord::Event(event) => assert_eq!(event.data, "x"),
        other => panic!("unexpected record {other:?}"),
    }
}

#[test]
fn retry_and_data_in_one_block_keep_both() {
    let mut decoder = SseDecoder::default();
    let records = decoder.feed(b"retry: 2500\ndata: payload\n\n").unwrap();
    assert_eq!(
        records,
        vec![SseRecord::Event(SseEvent {
            id: None,
            event: "message".to_owned(),
            data: "payload".to_owned(),
            retry: Some(2500),
        })]
    );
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

    let mut too_small = SseDecoder::with_limit(record.len() - 1);
    assert_eq!(
        too_small.feed(record),
        Err(SseError::RecordTooLarge {
            limit: record.len() - 1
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
fn invalid_utf8_is_an_explicit_error() {
    let mut decoder = SseDecoder::default();
    assert_eq!(decoder.feed(b"data: \xff\n\n"), Err(SseError::InvalidUtf8));
}

#[test]
fn a_utf8_code_point_split_across_chunks_is_not_an_error() {
    let mut decoder = SseDecoder::default();
    assert!(decoder.feed(b"data: \xC3").unwrap().is_empty());
    let records = decoder.feed(b"\xA9\n\n").unwrap();
    assert_eq!(
        records,
        vec![SseRecord::Event(SseEvent {
            id: None,
            event: "message".to_owned(),
            data: "é".to_owned(),
            retry: None,
        })]
    );
}

#[test]
fn eof_with_a_partial_record_is_reported_by_finish() {
    let mut decoder = SseDecoder::default();
    assert!(decoder.feed(b"data: partial").unwrap().is_empty());
    assert_eq!(
        decoder.finish().unwrap(),
        Some(SseRecord::Event(SseEvent {
            id: None,
            event: "message".to_owned(),
            data: "partial".to_owned(),
            retry: None,
        }))
    );
    // Nothing is left behind.
    assert_eq!(decoder.finish().unwrap(), None);
}

#[test]
fn eof_after_a_complete_record_has_nothing_pending() {
    let mut decoder = SseDecoder::default();
    assert_eq!(decoder.feed(b"data: x\n\n").unwrap().len(), 1);
    assert_eq!(decoder.finish().unwrap(), None);
}

#[test]
fn an_envelope_round_trips_through_the_codec() {
    let envelope = envelope(StandardFrameType::SessionState, Some(3));
    let codec = SseCodec::default();
    let text = codec.encode(&envelope).unwrap();
    assert!(text.starts_with("id: 3\nevent: SESSION_STATE\ndata: "));
    let mut decoder = SseDecoder::default();
    let records = decoder.feed(text.as_bytes()).unwrap();
    let SseRecord::Event(event) = &records[0] else {
        panic!("expected an event");
    };
    let decoded = codec.decode(event).unwrap();
    assert_eq!(decoded.seq, Some(3));
    assert_eq!(decoded.payload, serde_json::json!({"status": "ACTIVE"}));
}

#[test]
fn an_id_that_disagrees_with_the_envelope_seq_is_a_mismatch() {
    let codec = SseCodec::default();
    let envelope = envelope(StandardFrameType::SessionState, Some(7));
    let event = SseEvent {
        id: Some(8),
        event: "SESSION_STATE".to_owned(),
        data: serde_json::to_string(&envelope).unwrap(),
        retry: None,
    };
    assert_eq!(
        codec.decode(&event),
        Err(SseError::EnvelopeMismatch {
            field: "id".to_owned(),
            expected: "7".to_owned(),
            actual: "8".to_owned(),
        })
    );
}

#[test]
fn an_id_without_an_envelope_seq_is_a_mismatch() {
    let codec = SseCodec::default();
    let envelope = envelope(StandardFrameType::SessionState, None);
    let event = SseEvent {
        id: Some(1),
        event: "SESSION_STATE".to_owned(),
        data: serde_json::to_string(&envelope).unwrap(),
        retry: None,
    };
    assert_eq!(
        codec.decode(&event),
        Err(SseError::EnvelopeMismatch {
            field: "id".to_owned(),
            expected: "<none>".to_owned(),
            actual: "1".to_owned(),
        })
    );
}

#[test]
fn an_event_name_that_disagrees_with_the_envelope_type_is_a_mismatch() {
    let codec = SseCodec::default();
    let envelope = envelope(StandardFrameType::SessionState, None);
    let event = SseEvent {
        id: None,
        event: "TOKEN_DELTA".to_owned(),
        data: serde_json::to_string(&envelope).unwrap(),
        retry: None,
    };
    assert_eq!(
        codec.decode(&event),
        Err(SseError::EnvelopeMismatch {
            field: "event".to_owned(),
            expected: "SESSION_STATE".to_owned(),
            actual: "TOKEN_DELTA".to_owned(),
        })
    );
}

#[test]
fn an_extension_type_name_is_open_and_not_compared() {
    let codec = SseCodec::default();
    let mut envelope = Envelope::new(
        FrameType::Extension("acme.custom".to_owned()),
        serde_json::json!({}),
        1,
    );
    envelope.seq = Some(4);
    let text = codec.encode(&envelope).unwrap();
    assert!(text.contains("event: acme.custom\n"));
    let mut decoder = SseDecoder::default();
    let records = decoder.feed(text.as_bytes()).unwrap();
    let SseRecord::Event(event) = &records[0] else {
        panic!("expected an event");
    };
    assert_eq!(codec.decode(event).unwrap().kind, envelope.kind);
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
fn every_fragmentation_of_one_record_decodes_identically() {
    use raep_transport::{SseDecoder, SseRecord};
    let input = b"id: 42\nevent: HELLO\ndata: {\"a\":1}\n\n".to_vec();
    for split in 0..=input.len() {
        let mut decoder = SseDecoder::default();
        let mut records = decoder.feed(&input[..split]).unwrap();
        records.extend(decoder.feed(&input[split..]).unwrap());
        assert_eq!(records.len(), 1, "split at {split}");
        assert!(
            matches!(records[0], SseRecord::Event(_)),
            "split at {split}"
        );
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
        codec.decode(&event),
        Err(SseError::RecordTooLarge { limit: 16 })
    );
}
