#![warn(missing_docs)]

//! Server-Sent Events framing.
//!
//! The decoder is incremental: bytes may arrive split at any boundary, and a
//! record is produced only when it is complete. It follows the framing rules
//! of the SSE specification that RAEP relies on: LF, CRLF and CR line endings
//! (recognized at byte level, so a boundary between CR and LF never matters),
//! several `data:` lines joined with LF, comment lines, unknown fields
//! ignored, and a buffer bounded in bytes so a peer cannot grow memory without
//! limit.
//!
//! Scanning is linear in the bytes received: the decoder remembers how far it
//! has already searched for a record terminator and how much of the buffer it
//! has consumed, so neither fragmented input nor many records in one chunk
//! rescan or recopy earlier bytes.
//!
//! SSE text is UTF-8. Invalid UTF-8 is an explicit [`SseError::InvalidUtf8`]
//! error, never a lossy replacement.

use raep_types::{Envelope, FrameType};
use serde_json::Value;
use thiserror::Error;

/// Default SSE retry hint from the RFC.
pub const DEFAULT_RETRY_MS: u64 = 2_000;

/// Default maximum bytes retained for one record.
pub const DEFAULT_MAX_RECORD_BYTES: usize = 1024 * 1024;

/// One server-sent event carrying a complete RAEP envelope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SseEvent {
    /// Envelope sequence, when present.
    pub id: Option<u64>,
    /// SSE event name, normally the envelope type.
    pub event: String,
    /// Complete JSON envelope.
    pub data: String,
    /// Retry hint sent in the same block, when present.
    ///
    /// SSE allows a `retry` field next to `data`; it is kept here instead of
    /// being dropped or replacing the event.
    pub retry: Option<u64>,
}

/// SSE stream control record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SseRecord {
    /// Browser retry hint, from a block with a `retry` field and no data.
    Retry(u64),
    /// Comment or keepalive line.
    Comment(String),
    /// Protocol event.
    Event(SseEvent),
}

/// SSE encoding or decoding failure.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum SseError {
    /// An envelope could not be serialized.
    #[error("invalid RAEP SSE envelope: {0}")]
    InvalidJson(String),
    /// An SSE event contained invalid JSON.
    #[error("invalid RAEP SSE data: {0}")]
    InvalidData(String),
    /// An event had no data field.
    #[error("SSE event is missing data")]
    MissingData,
    /// An event id was not a sequence number.
    #[error("invalid SSE event id: {0}")]
    InvalidId(String),
    /// A record carried bytes that are not UTF-8.
    #[error("SSE record is not valid UTF-8")]
    InvalidUtf8,
    /// One record exceeded the buffer bound.
    #[error("SSE record exceeds {limit} bytes")]
    RecordTooLarge {
        /// Configured bound.
        limit: usize,
    },
    /// The SSE framing and the embedded RAEP envelope disagreed.
    #[error("SSE {field} {actual:?} does not match the envelope's {expected:?}")]
    EnvelopeMismatch {
        /// The SSE field, `id` or `event`.
        field: String,
        /// Value carried by the envelope.
        expected: String,
        /// Value carried by the SSE field.
        actual: String,
    },
}

/// Encodes RAEP events according to the SSE binding.
#[derive(Clone, Debug)]
pub struct SseCodec {
    max_data_bytes: usize,
}

impl Default for SseCodec {
    fn default() -> Self {
        Self {
            max_data_bytes: DEFAULT_MAX_RECORD_BYTES,
        }
    }
}

impl SseCodec {
    /// Creates a codec that accepts envelopes up to `max_data_bytes`.
    pub fn with_limit(max_data_bytes: usize) -> Self {
        Self {
            max_data_bytes: max_data_bytes.max(1),
        }
    }

    /// Returns the largest envelope this codec accepts, in bytes.
    pub fn max_data_bytes(&self) -> usize {
        self.max_data_bytes
    }

    /// Creates the initial retry and keepalive records.
    pub fn prelude(&self) -> String {
        format!("retry: {DEFAULT_RETRY_MS}\n\n: keepalive\n\n")
    }

    /// Encodes one envelope as one SSE event.
    ///
    /// The SSE `id` is the envelope `seq` and the SSE `event` name is the
    /// envelope type; the `data` line is the whole envelope.
    ///
    /// # Errors
    ///
    /// Returns [`SseError::InvalidJson`] when the envelope cannot be
    /// serialized.
    pub fn encode(&self, envelope: &Envelope<Value>) -> Result<String, SseError> {
        let data = serde_json::to_string(envelope)
            .map_err(|error| SseError::InvalidJson(error.to_string()))?;
        let event = wire_type_name(&envelope.kind)?;
        let id = envelope
            .seq
            .map(|sequence| format!("id: {sequence}\n"))
            .unwrap_or_default();
        Ok(format!("{id}event: {event}\ndata: {data}\n\n"))
    }

    /// Decodes one complete SSE event into an envelope.
    ///
    /// When the framing carries an `id`, it must equal the envelope `seq`.
    /// When the envelope is a known (standard) frame type, the `event` name
    /// must equal its wire name; extension type names are open and are not
    /// compared.
    ///
    /// # Errors
    ///
    /// Returns [`SseError::InvalidData`] when the data is not a RAEP envelope,
    /// [`SseError::EnvelopeMismatch`] when the framing disagrees with it, and
    /// [`SseError::InvalidJson`] when the frame type cannot be named.
    pub fn decode(&self, event: &SseEvent) -> Result<Envelope<Value>, SseError> {
        if event.data.len() > self.max_data_bytes {
            return Err(SseError::RecordTooLarge {
                limit: self.max_data_bytes,
            });
        }
        let envelope: Envelope<Value> = serde_json::from_str(&event.data)
            .map_err(|error| SseError::InvalidData(error.to_string()))?;
        if let Some(id) = event.id {
            if envelope.seq != Some(id) {
                return Err(SseError::EnvelopeMismatch {
                    field: "id".to_owned(),
                    expected: envelope
                        .seq
                        .map(|sequence| sequence.to_string())
                        .unwrap_or_else(|| "<none>".to_owned()),
                    actual: id.to_string(),
                });
            }
        }
        if matches!(&envelope.kind, FrameType::Standard(_)) {
            let expected = wire_type_name(&envelope.kind)?;
            if event.event != expected {
                return Err(SseError::EnvelopeMismatch {
                    field: "event".to_owned(),
                    expected,
                    actual: event.event.clone(),
                });
            }
        }
        Ok(envelope)
    }

    /// Parses one complete SSE block into a record.
    ///
    /// Lines may end in LF, CRLF or CR, also mixed within one block. A field
    /// value loses one optional leading space, a line without a colon is a
    /// field with an empty value, unknown fields are ignored, and a line
    /// starting with `:` is a comment.
    ///
    /// One block is one record, with one model for blocks carrying several
    /// fields: data makes it an [`SseRecord::Event`], which keeps its id,
    /// event name and any retry hint; a retry without data is
    /// [`SseRecord::Retry`]; a comment alone is [`SseRecord::Comment`].
    ///
    /// # Errors
    ///
    /// Returns [`SseError::InvalidId`] for a non-numeric id,
    /// [`SseError::InvalidData`] for a malformed retry value, and
    /// [`SseError::MissingData`] for a block with nothing dispatchable, such
    /// as an id-only block.
    pub fn parse_record(&self, block: &str) -> Result<SseRecord, SseError> {
        let mut id = None;
        let mut event = String::new();
        let mut data: Vec<String> = Vec::new();
        let mut retry = None;
        let mut comment = None;
        for line in block.split(['\r', '\n']) {
            if line.is_empty() {
                continue;
            }
            let (field, value) = line.split_once(':').unwrap_or((line, ""));
            let value = value.strip_prefix(' ').unwrap_or(value);
            match field {
                "id" => {
                    id = Some(
                        value
                            .parse()
                            .map_err(|_| SseError::InvalidId(value.to_owned()))?,
                    );
                }
                "event" => event = value.to_owned(),
                "data" => data.push(value.to_owned()),
                "retry" => {
                    if !value.bytes().all(|byte| byte.is_ascii_digit()) {
                        return Err(SseError::InvalidData(format!(
                            "invalid retry value: {value:?}"
                        )));
                    }
                    retry = Some(value.parse().map_err(|_| {
                        SseError::InvalidData(format!("invalid retry value: {value:?}"))
                    })?);
                }
                "" => comment = Some(value.to_owned()),
                _ => {}
            }
        }
        if !data.is_empty() {
            return Ok(SseRecord::Event(SseEvent {
                id,
                event: if event.is_empty() {
                    "message".to_owned()
                } else {
                    event
                },
                data: data.join("\n"),
                retry,
            }));
        }
        if let Some(retry) = retry {
            return Ok(SseRecord::Retry(retry));
        }
        if let Some(comment) = comment {
            return Ok(SseRecord::Comment(comment));
        }
        Err(SseError::MissingData)
    }
}

/// The wire name of a frame type: the SCREAMING_SNAKE_CASE name of a standard
/// frame, or the namespaced extension name, as serialized by its owner.
fn wire_type_name(kind: &FrameType) -> Result<String, SseError> {
    match serde_json::to_value(kind) {
        Ok(Value::String(name)) => Ok(name),
        Ok(other) => Err(SseError::InvalidJson(format!(
            "frame type {other} is not a string"
        ))),
        Err(error) => Err(SseError::InvalidJson(error.to_string())),
    }
}

/// Incremental SSE decoder.
///
/// Bytes are fed as they arrive; complete records are returned in order. The
/// buffer holds at most `max_record_bytes` bytes of one record, its
/// terminating blank line included: a record that would need more is rejected
/// with [`SseError::RecordTooLarge`] as soon as that is known, whether it is
/// complete or still incomplete.
///
/// A blank line whose last CR is the last buffered byte is dispatched
/// immediately, counting the CR as one separator byte: if the LF of a CRLF
/// arrives later it becomes a leading empty line of the next block, which the
/// field parser ignores.
///
/// After an error the decoder is reset to an empty buffer, so it can be used
/// for a fresh stream. [`SseDecoder::feed`] discards records completed earlier
/// in the failing call; [`SseDecoder::feed_partial`] returns them with the
/// error so no decoded data is lost.
#[derive(Clone, Debug)]
pub struct SseDecoder {
    buffer: Vec<u8>,
    /// Bytes at the front of `buffer` already consumed.
    start: usize,
    /// Bytes at the front of `buffer` already searched for a terminator.
    scan: usize,
    /// Start of a line ending that ends exactly at `scan`, if any.
    pending_line_end: Option<usize>,
    max_record_bytes: usize,
    #[cfg(test)]
    examined: usize,
    #[cfg(test)]
    copied: usize,
}

impl Default for SseDecoder {
    fn default() -> Self {
        Self::with_limit(DEFAULT_MAX_RECORD_BYTES)
    }
}

impl SseDecoder {
    /// Creates a decoder with an explicit record bound in bytes.
    pub fn with_limit(max_record_bytes: usize) -> Self {
        Self {
            buffer: Vec::new(),
            start: 0,
            scan: 0,
            pending_line_end: None,
            max_record_bytes: max_record_bytes.max(1),
            #[cfg(test)]
            examined: 0,
            #[cfg(test)]
            copied: 0,
        }
    }

    /// Feeds bytes and returns every record they completed.
    ///
    /// Incoming bytes are copied only while they fit in the remaining budget,
    /// and complete records are drained before more are accepted, so one feed
    /// can carry many records without exceeding the bound.
    ///
    /// # Errors
    ///
    /// Returns [`SseError::RecordTooLarge`] when a record reaches the bound,
    /// [`SseError::InvalidUtf8`] when a record is not UTF-8 and the other
    /// [`SseError`] variants for malformed fields.
    pub fn feed(&mut self, bytes: &[u8]) -> Result<Vec<SseRecord>, SseError> {
        match self.feed_partial(bytes)? {
            (records, Some(error)) => {
                // The documented contract: a failed feed returns the error and
                // discards the records decoded in the same call. Callers that
                // must keep them use `feed_partial`.
                let _ = records;
                Err(error)
            }
            (records, None) => Ok(records),
        }
    }

    /// Feeds bytes and returns every completed record alongside the error that
    /// stopped the stream, if any.
    ///
    /// The records completed before the failure are returned with it, so a
    /// caller never loses already decoded data. After an error the decoder is
    /// reset and a further feed starts a fresh stream.
    ///
    /// # Errors
    ///
    /// This method itself never returns `Err`; the failure is the second value.
    pub fn feed_partial(
        &mut self,
        bytes: &[u8],
    ) -> Result<(Vec<SseRecord>, Option<SseError>), SseError> {
        let mut records = Vec::new();
        let mut input = bytes;
        while !input.is_empty() {
            let room = self.max_record_bytes.saturating_sub(self.pending_bytes());
            let (chunk, rest) = input.split_at(input.len().min(room));
            self.buffer.extend_from_slice(chunk);
            input = rest;
            match self.drain_records() {
                Ok(completed) => records.extend(completed),
                Err(error) => return Ok((records, Some(error))),
            }
            if self.pending_bytes() >= self.max_record_bytes {
                // The buffered record fills the bound and is still not
                // complete: its terminator would push it over.
                self.reset();
                return Ok((
                    records,
                    Some(SseError::RecordTooLarge {
                        limit: self.max_record_bytes,
                    }),
                ));
            }
        }
        Ok((records, None))
    }

    /// Ends the stream and returns its trailing record, if any.
    ///
    /// Closing the stream is a dispatch boundary: a block that never got its
    /// blank line is parsed as a final record, because silently dropping the
    /// last event hides truncation. A caller that wants the strict
    /// `EventSource` behavior can drop the decoder without calling this.
    ///
    /// # Errors
    ///
    /// Returns [`SseError::InvalidUtf8`] or a field error for a truncated
    /// record.
    pub fn finish(&mut self) -> Result<Option<SseRecord>, SseError> {
        let pending = self.buffer.get(self.start..).unwrap_or_default().to_vec();
        self.reset();
        if pending.iter().all(u8::is_ascii_whitespace) {
            return Ok(None);
        }
        self.parse_block(&pending).map(Some)
    }

    /// Unconsumed bytes held for the current record.
    fn pending_bytes(&self) -> usize {
        self.buffer.len().saturating_sub(self.start)
    }

    /// Parses every complete record currently in the buffer.
    fn drain_records(&mut self) -> Result<Vec<SseRecord>, SseError> {
        let mut records = Vec::new();
        while let Some(terminator) = self.find_record_end() {
            let block = self.take_record(terminator);
            if block.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            match self.parse_block(&block) {
                Ok(record) => records.push(record),
                Err(error) => return self.fail(error),
            }
        }
        Ok(records)
    }

    /// Returns the end of the first complete record and its separator length.
    ///
    /// A terminator is a blank line: two line endings in a row, where a line
    /// ending is LF, CRLF or CR. Scanning resumes where the previous call
    /// stopped, so an incomplete buffer is never searched twice.
    fn find_record_end(&mut self) -> Option<Terminator> {
        let mut index = self.scan;
        // Start of the line ending that ends exactly at `index`, if any: any
        // ending found at `index` is then adjacent and forms a blank line.
        let mut previous = self.pending_line_end;
        loop {
            let Some(byte) = self.buffer.get(index).copied() else {
                self.scan = index;
                self.pending_line_end = previous;
                return None;
            };
            self.note_examined();
            let length = match byte {
                b'\n' => 1,
                b'\r' => match self.buffer.get(index.saturating_add(1)) {
                    Some(b'\n') => 2,
                    Some(_) => 1,
                    None => {
                        // The CR is a line ending; whether an LF follows only
                        // changes its length. If an ending already ended here,
                        // the blank line is certain now.
                        if let Some(start) = previous {
                            self.scan = index.saturating_add(1);
                            self.pending_line_end = None;
                            return Some(Terminator {
                                block_end: start,
                                separator: index.saturating_sub(start).saturating_add(1),
                            });
                        }
                        // Re-examine this CR when the next byte arrives.
                        self.scan = index;
                        self.pending_line_end = None;
                        return None;
                    }
                },
                _ => {
                    previous = None;
                    index = index.saturating_add(1);
                    continue;
                }
            };
            if let Some(start) = previous {
                self.scan = index.saturating_add(length);
                self.pending_line_end = None;
                return Some(Terminator {
                    block_end: start,
                    separator: index.saturating_sub(start).saturating_add(length),
                });
            }
            previous = Some(index);
            index = index.saturating_add(length);
        }
    }

    /// Removes one record and its separator from the buffer.
    ///
    /// The consumed prefix is only a cursor; it is compacted away once it is
    /// at least as large as the remainder, so draining many records is
    /// amortized linear instead of recopying the remainder per record.
    fn take_record(&mut self, terminator: Terminator) -> Vec<u8> {
        let block_end = terminator.block_end.min(self.buffer.len());
        let start = self.start.min(block_end);
        let block = self
            .buffer
            .get(start..block_end)
            .unwrap_or_default()
            .to_vec();
        self.start = block_end
            .saturating_add(terminator.separator)
            .min(self.buffer.len());
        self.scan = self.start;
        self.pending_line_end = None;
        self.compact();
        block
    }

    /// Drops the consumed prefix when it is at least as large as the rest.
    fn compact(&mut self) {
        if self.start == 0 || self.start < self.pending_bytes() {
            return;
        }
        let consumed = self.start.min(self.buffer.len());
        self.note_copied(consumed);
        self.buffer.drain(..consumed);
        self.start = 0;
        self.scan = self.scan.saturating_sub(consumed);
    }

    /// Parses one block, requiring it to be UTF-8.
    fn parse_block(&self, block: &[u8]) -> Result<SseRecord, SseError> {
        let text = std::str::from_utf8(block).map_err(|_| SseError::InvalidUtf8)?;
        SseCodec::default().parse_record(text)
    }

    /// Clears all buffered state.
    fn reset(&mut self) {
        self.buffer.clear();
        self.start = 0;
        self.scan = 0;
        self.pending_line_end = None;
    }

    /// Clears the buffered state after an error and returns the error.
    fn fail<T>(&mut self, error: SseError) -> Result<T, SseError> {
        self.reset();
        Err(error)
    }

    /// Counts one examined byte in test builds, to prove linear scanning.
    #[inline]
    fn note_examined(&mut self) {
        #[cfg(test)]
        {
            self.examined = self.examined.saturating_add(1);
        }
    }

    /// Counts bytes moved by compaction in test builds, to prove that draining
    /// stays amortized linear.
    #[inline]
    fn note_copied(&mut self, _bytes: usize) {
        #[cfg(test)]
        {
            self.copied = self.copied.saturating_add(_bytes);
        }
    }
}

/// The position of a record terminator in the buffer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Terminator {
    /// Buffer index where the block ends.
    block_end: usize,
    /// Separator bytes following the block.
    separator: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One byte per feed must not rescan the buffer: the quadratic decoder
    /// examined roughly half of the square of the input length.
    #[test]
    fn scanning_is_linear_across_single_byte_feeds() {
        let mut decoder = SseDecoder::with_limit(64 * 1024);
        let payload = vec![b'x'; 8 * 1024];
        for byte in &payload {
            decoder.feed(std::slice::from_ref(byte)).unwrap();
        }
        assert!(
            decoder.examined <= payload.len().saturating_mul(2),
            "examined {} bytes for a {} byte record",
            decoder.examined,
            payload.len()
        );
    }

    /// Many records in one chunk must not recopy the remainder per record:
    /// the quadratic decoder drained the front each time.
    #[test]
    fn draining_many_records_does_not_recopy_the_remainder() {
        let mut decoder = SseDecoder::with_limit(64 * 1024);
        let mut input = Vec::new();
        for _ in 0..1000 {
            input.extend_from_slice(b"data: x\n\n");
        }
        let records = decoder.feed(&input).unwrap();
        assert_eq!(records.len(), 1000);
        assert!(
            decoder.copied <= input.len().saturating_mul(2),
            "compaction copied {} bytes of a {} byte input",
            decoder.copied,
            input.len()
        );
    }
}
