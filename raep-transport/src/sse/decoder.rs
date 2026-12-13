//! Incremental, bounded record decoding.
use super::{SseCodec, SseError, SseRecord, DEFAULT_MAX_RECORD_BYTES};
mod scan;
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
