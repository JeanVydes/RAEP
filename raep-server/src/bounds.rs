//! Count the effective encoded size without building a second frame buffer.

use raep_types::{Correlation, Domain, Envelope, FrameId, Response};
use serde::Serialize;
use std::io::{self, Write};

pub(crate) fn encoded_size(value: &impl Serialize, limit: usize) -> Option<usize> {
    struct Count {
        bytes: usize,
        limit: usize,
    }

    impl Write for Count {
        fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
            let total = self
                .bytes
                .checked_add(buffer.len())
                .filter(|size| *size <= self.limit)
                .ok_or_else(|| io::Error::other("encoded frame exceeds effective limit"))?;
            self.bytes = total;
            Ok(buffer.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut count = Count { bytes: 0, limit };
    serde_json::to_writer(&mut count, value).ok()?;
    Some(count.bytes)
}

/// Envelope budget used before an effect receipt is persisted. The longest
/// possible timestamp leaves room for the actual carrier send time.
pub(crate) struct ReplyLimit<D: Domain> {
    pub(crate) request: FrameId,
    pub(crate) bytes: usize,
    pub(crate) _domain: std::marker::PhantomData<fn() -> D>,
}

impl<D: Domain> ReplyLimit<D> {
    pub(crate) fn new(request: FrameId, bytes: usize) -> Self {
        Self {
            request,
            bytes,
            _domain: std::marker::PhantomData::<fn() -> D>,
        }
    }

    pub(crate) fn check(&self, outcome: Response<D>) -> Option<Response<D>> {
        let frame = Envelope::new(
            FrameId::generate(),
            i64::MIN,
            Correlation {
                request: self.request.clone(),
            },
            outcome,
        );
        encoded_size(&frame, self.bytes).map(|_| frame.message)
    }
}

#[cfg(test)]
mod tests {
    use super::encoded_size;

    #[test]
    fn accounts_for_encoded_utf8_and_escapes_at_the_exact_boundary() {
        let value = "café\n";
        let length = serde_json::to_vec(value).unwrap().len();
        assert_eq!(encoded_size(&value, length), Some(length));
        assert_eq!(encoded_size(&value, length.checked_sub(1).unwrap()), None);
    }
}
