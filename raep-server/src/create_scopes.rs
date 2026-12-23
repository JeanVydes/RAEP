//! Host-provisioned, volatile Create scopes. Only the original Create and its
//! attachment bind belong to this scope; this is not authority over the session.
use crate::{ConfigError, ProtocolServer, RuntimeBinding, ServerConfig, ServerError};
use raep_core::{AdmissionLifetime, IdempotencyRegistry};
use raep_types::{AdmissionEvidence, Domain, Principal, ProtocolError, SessionId};
use sha2::{Digest, Sha256};
use std::{
    num::NonZeroU64,
    sync::{Arc, Mutex, PoisonError, Weak},
};

pub(crate) struct LiveCreate {
    pub(crate) lifetime: AdmissionLifetime,
    // Compare only fixed-size digests, never secret prefixes. The digest
    // cannot be presented as the bearer proof.
    digest: [u8; 32],
}

struct Lane<D: Domain> {
    principal: Principal,
    target: D::SessionTarget,
    retired: u64,
    current: Option<Arc<LiveCreate>>,
}

pub(crate) struct Bootstrap<D: Domain> {
    pub(crate) receipts: IdempotencyRegistry<Result<SessionId, ProtocolError>, D::Resource>,
    instance: [u8; 16],
    lanes: Box<[Lane<D>]>,
}

impl<D: Domain> Bootstrap<D> {
    pub(crate) fn new(
        instance: [u8; 16],
        receipts: IdempotencyRegistry<Result<SessionId, ProtocolError>, D::Resource>,
    ) -> Self {
        Self {
            instance,
            receipts,
            lanes: Box::default(),
        }
    }

    pub(crate) fn installed(&self) -> bool {
        !self.lanes.is_empty()
    }

    pub(crate) fn pin(
        &self,
        principal: &Principal,
        target: &D::SessionTarget,
        evidence: Option<&AdmissionEvidence>,
    ) -> Result<Option<Arc<LiveCreate>>, ServerError> {
        let Some(proof) = evidence else {
            return if self
                .lanes
                .iter()
                .any(|l| &l.principal == principal && &l.target == target)
            {
                Err(ServerError::Forbidden)
            } else {
                Ok(None)
            };
        };
        let bytes: &[u8; 44] = proof
            .as_bytes()
            .try_into()
            .map_err(|_| ServerError::Forbidden)?;
        let (index, _) = bytes
            .split_first_chunk::<4>()
            .ok_or(ServerError::Forbidden)?;
        let lane = usize::try_from(u32::from_be_bytes(*index))
            .ok()
            .and_then(|i| self.lanes.get(i))
            .filter(|l| &l.principal == principal && &l.target == target)
            .ok_or(ServerError::Forbidden)?;
        let live = lane.current.as_ref().ok_or(ServerError::Forbidden)?;
        let digest: [u8; 32] = Sha256::digest(bytes).into();
        if digest != live.digest {
            return Err(ServerError::Forbidden);
        }
        Ok(Some(live.clone()))
    }
}

/// Server and administrative handles returned by scoped Create composition.
pub type ScopedCreateSetup<D> = (ProtocolServer<D>, Box<[CreateScopeAdmin<D>]>);

/// Host-local administrative capability for one immutable principal + target lane.
/// It cannot be obtained from discovery, a public lifetime, or a peer connection.
pub struct CreateScopeAdmin<D: Domain> {
    bootstrap: Weak<Mutex<Bootstrap<D>>>,
    slot: u32,
}

/// Outcome of an administrative retirement, not an assertion about an effect.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Retirement {
    /// The current generation was quiescent; its settled Create receipts were released.
    Retired,
    /// The same instance and lane have already advanced past that issued generation.
    AlreadyRetired,
}

/// Failures of host-local issuance/retirement; no public peer receives these details.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum CreateScopeError {
    /// The original volatile issuer no longer exists.
    #[error("create scope no longer exists")]
    Unavailable,
    /// An issued generation has not been retired.
    #[error("current generation must be retired first")]
    Current,
    /// A caller supplied a different, future, or never-issued generation.
    #[error("generation is not owned by this scope")]
    WrongLifetime,
    /// A Create is still in flight, binding an attachment or has an unknown outcome.
    #[error("create outcome or final bind remains outstanding")]
    Busy,
    /// No successor can be issued without recycling identity.
    #[error("scope generation exhausted")]
    Exhausted,
}

impl<D: Domain> CreateScopeAdmin<D> {
    /// Issue original evidence for explicit secure delivery by the host.
    /// Never rotates implicitly, including when issuance's reply was lost.
    pub fn issue(&self) -> Result<(AdmissionLifetime, AdmissionEvidence), CreateScopeError> {
        let owner = self
            .bootstrap
            .upgrade()
            .ok_or(CreateScopeError::Unavailable)?;
        let mut state = owner.lock().unwrap_or_else(PoisonError::into_inner);
        let instance = state.instance;
        let slot = usize::try_from(self.slot).map_err(|_| CreateScopeError::Unavailable)?;
        let lane = state
            .lanes
            .get_mut(slot)
            .ok_or(CreateScopeError::Unavailable)?;
        if lane.current.is_some() {
            return Err(CreateScopeError::Current);
        }
        let next = lane
            .retired
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or(CreateScopeError::Exhausted)?;
        let lifetime = AdmissionLifetime::new(instance, self.slot, next);
        let mut bytes = Vec::with_capacity(44);
        bytes.extend_from_slice(&self.slot.to_be_bytes());
        bytes.extend_from_slice(&instance);
        bytes.extend_from_slice(&next.get().to_be_bytes());
        bytes.extend_from_slice(uuid::Uuid::new_v4().as_bytes());
        let digest = Sha256::digest(&bytes).into();
        let proof = AdmissionEvidence::new(bytes).map_err(|_| CreateScopeError::Unavailable)?;
        lane.current = Some(Arc::new(LiveCreate { lifetime, digest }));
        Ok((lifetime, proof))
    }

    /// Read the current *non-authorizing* namespace on this administrative handle.
    /// A lost issuance reply can be recovered by comparing and retiring this
    /// exact lifetime; no original proof, result or fresh admission is disclosed.
    pub fn current_lifetime(&self) -> Result<Option<AdmissionLifetime>, CreateScopeError> {
        let owner = self
            .bootstrap
            .upgrade()
            .ok_or(CreateScopeError::Unavailable)?;
        let state = owner.lock().unwrap_or_else(PoisonError::into_inner);
        let index = usize::try_from(self.slot).map_err(|_| CreateScopeError::Unavailable)?;
        let lane = state
            .lanes
            .get(index)
            .ok_or(CreateScopeError::Unavailable)?;
        Ok(lane.current.as_ref().map(|live| live.lifetime))
    }

    /// Retire one original lifetime, releasing only its confirmed Create receipts.
    /// Outstanding effects, uncertainty and bind continuations fail closed.
    pub fn retire(&self, lifetime: AdmissionLifetime) -> Result<Retirement, CreateScopeError> {
        let owner = self
            .bootstrap
            .upgrade()
            .ok_or(CreateScopeError::Unavailable)?;
        let mut state = owner.lock().unwrap_or_else(PoisonError::into_inner);
        let slot = usize::try_from(self.slot).map_err(|_| CreateScopeError::Unavailable)?;
        if lifetime != AdmissionLifetime::new(state.instance, self.slot, lifetime.generation()) {
            return Err(CreateScopeError::WrongLifetime);
        }
        let Bootstrap {
            lanes, receipts, ..
        } = &mut *state;
        let lane = lanes.get_mut(slot).ok_or(CreateScopeError::Unavailable)?;
        if lifetime.generation().get() <= lane.retired {
            return Ok(Retirement::AlreadyRetired);
        }
        let current = lane
            .current
            .as_ref()
            .filter(|v| v.lifetime == lifetime)
            .ok_or(CreateScopeError::WrongLifetime)?;
        if Arc::strong_count(current) != 1 || !receipts.release_settled_lifetime(&lifetime) {
            return Err(CreateScopeError::Busy);
        }
        lane.current = None;
        lane.retired = lifetime.generation().get();
        Ok(Retirement::Retired)
    }
}

impl<D: Domain> ProtocolServer<D> {
    /// Compose fixed volatile scoped Create lanes before any connection is admitted.
    /// The host must retain the *complete* invocation key at its effect boundary.
    /// Non-configured principal/target pairs continue using ordinary Create. A durable
    /// journal is incompatible: if subsequently installed the server does not offer
    /// scoped Create, and managed pairs still cannot use an unscoped fallback.
    pub fn with_scoped_creates(
        config: ServerConfig,
        runtime: RuntimeBinding<D>,
        assignments: Vec<(Principal, D::SessionTarget)>,
    ) -> Result<ScopedCreateSetup<D>, ConfigError> {
        u32::try_from(assignments.len()).map_err(|_| ConfigError::Unrepresentable)?;
        let server = Self::with_runtime(config, runtime)?;
        let mut handles = Vec::with_capacity(assignments.len());
        let mut lanes = Vec::with_capacity(assignments.len());
        for (index, (principal, target)) in assignments.into_iter().enumerate() {
            handles.push(CreateScopeAdmin {
                bootstrap: Arc::downgrade(&server.bootstrap),
                slot: u32::try_from(index).map_err(|_| ConfigError::Unrepresentable)?,
            });
            lanes.push(Lane {
                principal,
                target,
                retired: 0,
                current: None,
            });
        }
        server
            .bootstrap
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .lanes = lanes.into();
        Ok((server, handles.into()))
    }
}
