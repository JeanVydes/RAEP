//! Amortized linear scanning and compaction independent of the record codec.
use super::SseDecoder;
impl SseDecoder {
    /// Returns the end of the first complete record and its separator length.
    ///
    /// A terminator is a blank line: two line endings in a row, where a line
    /// ending is LF, CRLF or CR. Scanning resumes where the previous call
    /// stopped, so an incomplete buffer is never searched twice.
    pub(super) fn find_record_end(&mut self) -> Option<Terminator> {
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
    pub(super) fn take_record(&mut self, terminator: Terminator) -> Vec<u8> {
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
pub(super) struct Terminator {
    /// Buffer index where the block ends.
    block_end: usize,
    /// Separator bytes following the block.
    separator: usize,
}
