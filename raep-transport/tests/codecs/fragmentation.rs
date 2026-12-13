use super::*;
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
    let (left, right) = text.split_at(split);
    let mut records = decoder.feed(left)?;
    records.extend(decoder.feed(right)?);
    Ok(records)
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
