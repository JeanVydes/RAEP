//! Bound the intermediate record queue independently of HTTP chunk boundaries.
use crate::{http::failure, Error, Result};
use bytes::Bytes;
use raep_transport::{SseCodec, SseDecoder, SseError, SseRecord};
use raep_types::{Domain, Frame};

pub(super) struct Events<D: Domain> {
    _domain: std::marker::PhantomData<fn() -> D>,
    response: reqwest::Response,
    decoder: SseDecoder,
    codec: SseCodec,
    chunk: Bytes,
    records: std::vec::IntoIter<SseRecord>,
    failure: Option<SseError>,
}

impl<D: Domain> Events<D> {
    pub(super) fn new(response: reqwest::Response, limit: usize) -> Self {
        let codec = SseCodec::with_limit(limit);
        Self {
            _domain: std::marker::PhantomData,
            response,
            decoder: codec.decoder(),
            codec,
            chunk: Bytes::new(),
            records: Vec::new().into_iter(),
            failure: None,
        }
    }

    pub(super) async fn next(&mut self) -> Result<Frame<D>> {
        loop {
            for record in self.records.by_ref() {
                match record {
                    SseRecord::Event(event) => {
                        return self
                            .codec
                            .decode::<D>(&event)
                            .map(Frame::Event)
                            .map_err(decode_error)
                    }
                    SseRecord::Retry(_) | SseRecord::Comment(_) => {}
                }
            }
            if let Some(error) = self.failure.take() {
                return Err(decode_error(error));
            }
            if self.chunk.is_empty() {
                // EOF is not a commit boundary for a truncated event. Preserve
                // the application cursor and require a new authenticated GET.
                self.chunk = self
                    .response
                    .chunk()
                    .await
                    .map_err(failure)?
                    .ok_or(Error::Interrupted)?;
            }
            let fragment = self.chunk.split_to(self.chunk.len().min(4096));
            let (records, error) = self.decoder.feed_partial(&fragment).map_err(decode_error)?;
            self.records = records.into_iter();
            self.failure = error;
        }
    }
}

fn decode_error(error: SseError) -> Error {
    if matches!(error, SseError::RecordTooLarge { .. }) {
        Error::Capacity
    } else {
        Error::Protocol
    }
}
