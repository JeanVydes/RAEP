#![warn(missing_docs)]

//! Server-Sent Events framing.
//!
//! The decoder is incremental: bytes may arrive split at any boundary, and a
//! record is produced only when it is complete. It follows the framing rules
//! of the SSE specification that RAEP relies on: LF, CRLF and CR line
//! endings, several `data:` lines joined with LF, comment lines, unknown
//! fields ignored, and a bounded buffer so a peer cannot grow memory without
//! limit.

use raep_types::Envelope;
use serde_json::Value;
use thiserror::Error;

/// Default SSE retry hint from the RFC.
pub const DEFAULT_RETRY_MS: u64 = 2_000;

/// Default maximum bytes retained for one incomplete record.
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
}

/// SSE stream control record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SseRecord {
    /// Browser retry hint.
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
    /// One record exceeded the buffer bound.
    #[error("SSE record exceeds {limit} bytes")]
    RecordTooLarge {
        /// Configured bound.
        limit: usize,
    },
}

/// Encodes RAEP events according to the SSE binding.
#[derive(Clone, Debug, Default)]
pub struct SseCodec;

impl SseCodec {
    /// Creates the initial retry and keepalive records.
    pub fn prelude(&self) -> String {
        format!("retry: {DEFAULT_RETRY_MS}\n\n: keepalive\n\n")
    }

    /// Encodes one envelope as one SSE event.
    ///
    /// # Errors
    ///
    /// Returns [`SseError::InvalidJson`] when the envelope cannot be
    /// serialized.
    pub fn encode(&self, envelope: &Envelope<Value>) -> Result<String, SseError> {
        let data = serde_json::to_string(envelope)
            .map_err(|error| SseError::InvalidJson(error.to_string()))?;
        let event = serde_json::to_value(&envelope.kind)
            .ok()
            .and_then(|value| value.as_str().map(str::to_owned))
            .unwrap_or_else(|| "message".to_owned());
        let id = envelope
            .seq
            .map(|sequence| format!("id: {sequence}\n"))
            .unwrap_or_default();
        Ok(format!("{id}event: {event}\ndata: {data}\n\n"))
    }

    /// Decodes one complete SSE event into an envelope.
    ///
    /// # Errors
    ///
    /// Returns [`SseError::InvalidData`] when the data is not a RAEP envelope.
    pub fn decode(&self, event: &SseEvent) -> Result<Envelope<Value>, SseError> {
        serde_json::from_str(&event.data).map_err(|error| SseError::InvalidData(error.to_string()))
    }

    /// Parses one complete SSE block into a record.
    ///
    /// # Errors
    ///
    /// Returns [`SseError`] for invalid ids, retry values or missing data.
    pub fn parse_record(&self, block: &str) -> Result<SseRecord, SseError> {
        let mut id = None;
        let mut event = "message".to_owned();
        let mut data: Vec<String> = Vec::new();
        let mut retry = None;
        let mut comment = None;
        for line in block.lines() {
            let line = line.trim_end_matches('\r');
            if let Some(value) = line.strip_prefix("id:") {
                id = Some(
                    value
                        .trim()
                        .parse()
                        .map_err(|_| SseError::InvalidId(value.trim().to_owned()))?,
                );
            } else if let Some(value) = line.strip_prefix("event:") {
                event = value.trim().to_owned();
            } else if let Some(value) = line.strip_prefix("data:") {
                data.push(value.strip_prefix(' ').unwrap_or(value).to_owned());
            } else if let Some(value) = line.strip_prefix("retry:") {
                retry = Some(
                    value
                        .trim()
                        .parse()
                        .map_err(|_| SseError::InvalidData("invalid retry value".to_owned()))?,
                );
            } else if let Some(value) = line.strip_prefix(':') {
                comment = Some(value.trim().to_owned());
            }
        }
        if let Some(retry) = retry {
            return Ok(SseRecord::Retry(retry));
        }
        if data.is_empty() {
            if let Some(comment) = comment {
                return Ok(SseRecord::Comment(comment));
            }
            return Err(SseError::MissingData);
        }
        Ok(SseRecord::Event(SseEvent {
            id,
            event,
            data: data.join("\n"),
        }))
    }
}

/// Incremental SSE decoder.
///
/// Bytes are fed as they arrive; complete records are returned in order.
#[derive(Clone, Debug)]
pub struct SseDecoder {
    buffer: Vec<u8>,
    max_record_bytes: usize,
}

impl Default for SseDecoder {
    fn default() -> Self {
        Self::with_limit(DEFAULT_MAX_RECORD_BYTES)
    }
}

impl SseDecoder {
    /// Creates a decoder with an explicit incomplete-record bound.
    pub fn with_limit(max_record_bytes: usize) -> Self {
        Self {
            buffer: Vec::new(),
            max_record_bytes: max_record_bytes.max(1),
        }
    }

    /// Feeds bytes and returns every record they completed.
    ///
    /// # Errors
    ///
    /// Returns [`SseError::RecordTooLarge`] when one incomplete record grows
    /// past the bound; the buffer is then cleared so the stream can continue.
    pub fn feed(&mut self, bytes: &[u8]) -> Result<Vec<SseRecord>, SseError> {
        self.buffer.extend_from_slice(bytes);
        let mut records = Vec::new();
        loop {
            let Some((end, skip)) = self.find_record_end() else {
                if self.buffer.len() > self.max_record_bytes {
                    self.buffer.clear();
                    return Err(SseError::RecordTooLarge {
                        limit: self.max_record_bytes,
                    });
                }
                return Ok(records);
            };
            let block: Vec<u8> = self.buffer.drain(..end).collect();
            self.buffer.drain(..skip);
            let block = String::from_utf8_lossy(&block);
            if block.trim().is_empty() {
                continue;
            }
            records.push(SseCodec.parse_record(&block)?);
        }
    }

    /// Returns the end of the first complete record and how many separator
    /// bytes follow the block.
    fn find_record_end(&self) -> Option<(usize, usize)> {
        let mut index = 0;
        while index < self.buffer.len() {
            let byte = self.buffer.get(index)?;
            if *byte == b'\n' {
                if self.buffer.get(index + 1) == Some(&b'\n') {
                    return Some((index, 2));
                }
                if self.buffer.get(index + 1) == Some(&b'\r')
                    && self.buffer.get(index + 2) == Some(&b'\n')
                {
                    return Some((index, 3));
                }
            } else if *byte == b'\r' {
                if self.buffer.get(index + 1) == Some(&b'\r') {
                    return Some((index, 2));
                }
                if self.buffer.get(index + 1) == Some(&b'\n')
                    && self.buffer.get(index + 2) == Some(&b'\n')
                {
                    return Some((index, 3));
                }
                if self.buffer.get(index + 1) == Some(&b'\n')
                    && self.buffer.get(index + 2) == Some(&b'\r')
                    && self.buffer.get(index + 3) == Some(&b'\n')
                {
                    return Some((index, 4));
                }
            }
            index += 1;
        }
        None
    }
}
