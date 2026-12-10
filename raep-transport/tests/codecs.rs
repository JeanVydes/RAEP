use raep_transport::{SseCodec, SseDecoder, SseError, SseRecord};

fn event(id: u64, data: &str) -> String {
    format!("id: {id}\nevent: SESSION_STATE\ndata: {data}\n\n")
}

#[test]
fn a_record_split_at_every_boundary_decodes_the_same() {
    let text = event(7, "{\"type\":\"X\"}");
    for split in 0..=text.len() {
        let mut decoder = SseDecoder::default();
        let first = decoder.feed(&text.as_bytes()[..split]).unwrap();
        let second = decoder.feed(&text.as_bytes()[split..]).unwrap();
        let records: Vec<SseRecord> = first.into_iter().chain(second).collect();
        assert_eq!(
            records,
            vec![SseRecord::Event(raep_transport::SseEvent {
                id: Some(7),
                event: "SESSION_STATE".to_owned(),
                data: "{\"type\":\"X\"}".to_owned(),
            })],
            "split at {split}"
        );
    }
}

#[test]
fn crlf_and_lf_are_equivalent() {
    let lf = "event: A\ndata: one\n\n";
    let crlf = "event: A\r\ndata: one\r\n\r\n";
    for text in [lf, crlf] {
        let mut decoder = SseDecoder::default();
        let records = decoder.feed(text.as_bytes()).unwrap();
        assert_eq!(records.len(), 1);
        match &records[0] {
            SseRecord::Event(event) => {
                assert_eq!(event.event, "A");
                assert_eq!(event.data, "one");
            }
            other => panic!("unexpected record {other:?}"),
        }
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
fn an_invalid_id_is_reported_not_silently_dropped() {
    let mut decoder = SseDecoder::default();
    assert_eq!(
        decoder.feed(b"id: not-a-number\ndata: x\n\n"),
        Err(SseError::InvalidId("not-a-number".to_owned()))
    );
}

#[test]
fn the_decoder_buffer_is_bounded() {
    let mut decoder = SseDecoder::with_limit(16);
    decoder.feed(b"data: 0123456789").unwrap();
    assert_eq!(
        decoder.feed(&[b'x'; 16]),
        Err(SseError::RecordTooLarge { limit: 16 })
    );
    // After the failure the decoder can continue with a fresh record.
    let records = decoder.feed(b"data: ok\n\n").unwrap();
    assert_eq!(records.len(), 1);
}

#[test]
fn an_envelope_round_trips_through_the_codec() {
    let envelope = raep_types::Envelope::new(
        raep_types::FrameType::Standard(raep_types::StandardFrameType::SessionState),
        serde_json::json!({"status": "ACTIVE"}),
        1,
    );
    let codec = SseCodec;
    let text = codec.encode(&envelope).unwrap();
    let mut decoder = SseDecoder::default();
    let records = decoder.feed(text.as_bytes()).unwrap();
    let SseRecord::Event(event) = &records[0] else {
        panic!("expected an event");
    };
    assert_eq!(
        codec.decode(event).unwrap().payload,
        serde_json::json!({"status": "ACTIVE"})
    );
}
