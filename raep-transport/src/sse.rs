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

use raep_types::{Domain, Envelope, Event, WireMessage};
use thiserror::Error;

/// Default SSE retry hint from the RFC.
pub const DEFAULT_RETRY_MS: u64 = 2_000;

// One canonical RAEP record adds three field prefixes, a 20-digit id,
// a static event discriminator and up to four CRLF line endings. These
// bytes do not count against the negotiated JSON frame limit.
const FRAMING_BYTES: usize = 128;

/// Default maximum bytes retained for one framed record, including SSE fields.
pub const DEFAULT_MAX_RECORD_BYTES: usize = crate::DEFAULT_MAX_FRAME_BYTES + FRAMING_BYTES;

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
            max_data_bytes: crate::DEFAULT_MAX_FRAME_BYTES,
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

    /// Builds a bounded incremental reader with space for SSE framing.
    /// Pass event records to [`Self::decode`] to enforce the JSON limit too.
    pub fn decoder(&self) -> SseDecoder {
        SseDecoder::with_limit(self.max_data_bytes.saturating_add(FRAMING_BYTES))
    }

    /// Creates the initial retry and keepalive records.
    pub fn prelude(&self) -> String {
        format!("retry: {DEFAULT_RETRY_MS}\n\n: keepalive\n\n")
    }

    /// Encodes a retained event. Its SSE id is local to the authenticated
    /// attachment stream; the complete stream position remains in the data.
    pub fn encode<D: Domain>(&self, envelope: &Envelope<Event<D>>) -> Result<String, SseError> {
        let event = self.event(envelope)?;
        let id = envelope.header.metadata.position.sequence;
        Ok(format!(
            "id: {id}\nevent: {}\ndata: {}\n\n",
            event.event, event.data
        ))
    }

    /// Encodes the bounded data and framing fields for a streaming writer.
    pub fn event<D: Domain>(&self, envelope: &Envelope<Event<D>>) -> Result<SseEvent, SseError> {
        let data =
            serde_json::to_string(envelope).map_err(|e| SseError::InvalidJson(e.to_string()))?;
        if data.len() > self.max_data_bytes {
            return Err(SseError::RecordTooLarge {
                limit: self.max_data_bytes,
            });
        }
        Ok(SseEvent {
            id: Some(envelope.header.metadata.position.sequence.get()),
            event: envelope.message.frame_kind().as_str().into(),
            data,
            retry: None,
        })
    }

    /// Decode a single event. A missing or mismatched sequence or discriminator
    /// is never silently accepted as a different observation.
    pub fn decode<D: Domain>(&self, event: &SseEvent) -> Result<Envelope<Event<D>>, SseError> {
        if event.data.len() > self.max_data_bytes {
            return Err(SseError::RecordTooLarge {
                limit: self.max_data_bytes,
            });
        }
        let envelope: Envelope<Event<D>> =
            serde_json::from_str(&event.data).map_err(|e| SseError::InvalidData(e.to_string()))?;
        let sequence = envelope.header.metadata.position.sequence;
        if event.id != Some(sequence.get()) {
            return Err(SseError::EnvelopeMismatch {
                field: "id".into(),
                expected: sequence.to_string(),
                actual: event
                    .id
                    .map_or_else(|| "<none>".into(), |id| id.to_string()),
            });
        }
        let expected = envelope.message.frame_kind().as_str();
        if event.event != expected {
            return Err(SseError::EnvelopeMismatch {
                field: "event".into(),
                expected: expected.into(),
                actual: event.event.clone(),
            });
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

mod decoder;
pub use decoder::SseDecoder;
