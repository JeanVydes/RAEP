#![warn(missing_docs)]

//! Canonical request identity for idempotent admission.
//!
//! A request fingerprint covers everything that changes an operation's
//! effect and nothing that legitimately varies on retry. The envelope id,
//! timestamp and untrusted extension metadata are excluded; the wire version,
//! frame type, resource scope and payload are included.
//!
//! The fingerprint goes through the open extension boundary, so it is
//! canonicalized first: object keys are sorted and no insignificant JSON
//! whitespace survives.

use raep_core::{Fingerprint, OperationKey};
use raep_types::{Domain, Request, WireMessage, WireVersion};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::io::{self, Write};

/// Serialized byte ceiling for the complete canonical tuple.
pub const MAX_FINGERPRINT_INPUT_BYTES: usize = 8 * 1024 * 1024;

/// Failure to produce a stable semantic digest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FingerprintError {
    /// The invocation does not match its authenticated key.
    InvalidBinding,
    /// The request does not perform an admitted effect.
    NotAnEffect,
    /// Invalid or excessively nested input.
    Unrepresentable,
    /// Input crossed the digest byte ceiling.
    TooLarge,
}

struct BoundedDigest {
    digest: Sha256,
    remaining: usize,
}
impl Write for BoundedDigest {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or_else(|| io::Error::other("digest limit"))?;
        self.digest.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Stable tuple of version, exact wire discriminator, resource and semantic
/// payload. The principal and invocation are independent identity components.
/// No transport ID, timestamp or renewable attachment enters this digest.
pub fn request_fingerprint<D: Domain>(
    request: &Request<D>,
    key: &OperationKey<D::Resource>,
) -> Result<Fingerprint, FingerprintError> {
    match request {
        Request::Attach(r) => match (&r.target, key.lifetime()) {
            (raep_types::SessionTarget::ScopedCreate { target, .. }, Some(lifetime))
                if key.resource() == &D::session_target_resource(target) =>
            {
                // The normalized namespace, not the bearer proof, defines the effect.
                digest(
                    request,
                    key,
                    &r.invocation,
                    ("scoped_create", lifetime, &r.access, &r.after),
                )
            }
            (raep_types::SessionTarget::ScopedCreate { .. }, _) | (_, Some(_)) => {
                Err(FingerprintError::InvalidBinding)
            }
            (_, None) => digest(
                request,
                key,
                &r.invocation,
                (&r.target, &r.access, &r.after),
            ),
        },
        _ if key.lifetime().is_some() => Err(FingerprintError::InvalidBinding),
        Request::Submit(r) => digest(request, key, &r.invocation, &r.message),
        Request::Cancel(r) => digest(request, key, &r.invocation, &r.execution),
        Request::Close(r) => digest(request, key, &r.invocation, ()),
        Request::Invoke(r) => digest(
            request,
            key,
            &r.invocation,
            (&r.contract, &r.resource, &r.input),
        ),
        Request::RespondInteraction(r) => {
            digest(request, key, &r.invocation, (&r.interaction, &r.answer))
        }
        Request::Steer(r) => digest(request, key, &r.invocation, (&r.execution, &r.content)),
        Request::StreamInput(r) => {
            digest(request, key, &r.invocation, (&r.message, r.index, &r.chunk))
        }
        Request::Transfer(r) => digest(
            request,
            key,
            &r.invocation,
            (&r.resource, r.offset, &r.chunk),
        ),
        Request::Discover(_)
        | Request::Detach(_)
        | Request::Resource(_)
        | Request::Presentation(_) => Err(FingerprintError::NotAnEffect),
    }
}

fn digest<D: Domain>(
    request: &Request<D>,
    key: &OperationKey<D::Resource>,
    invocation: &raep_types::InvocationId,
    args: impl Serialize,
) -> Result<Fingerprint, FingerprintError> {
    if invocation != key.invocation() {
        return Err(FingerprintError::InvalidBinding);
    }
    let domain = D::identity().map_err(|_| FingerprintError::Unrepresentable)?;
    let mut writer = BoundedDigest {
        digest: Sha256::new(),
        remaining: MAX_FINGERPRINT_INPUT_BYTES,
    };
    let mut payload = serde_json::to_value((
        WireVersion::V3,
        domain,
        request.frame_kind(),
        key.resource(),
        args,
    ))
    .map_err(|_| FingerprintError::Unrepresentable)?;
    payload.sort_all_objects();
    serde_json::to_writer(&mut writer, &payload).map_err(|e| {
        if e.is_io() {
            FingerprintError::TooLarge
        } else {
            FingerprintError::Unrepresentable
        }
    })?;
    Ok(Fingerprint::new(writer.digest.finalize().into()))
}
