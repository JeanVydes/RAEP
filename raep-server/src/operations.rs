//! Exact contract registration and the only dynamic handler boundary.
use crate::{request_policy::requires_controller, reservation::ControllerWindow};
use jsonschema::JSONSchema;
use raep_ports::{BoxFuture, InvocationContext, OperationHandler, RuntimeError};
use raep_types::{
    CapabilitySet, Domain, InvocationMode, InvocationOutcome, InvokeRequest, OperationContractId,
    OperationDescriptor, ResourceRef, StandardCapability, ValidatedView,
};
use schemars::{generate::SchemaSettings, JsonSchema};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use thiserror::Error;

/// Registration and dispatch errors classified by the point of possible effect.
#[derive(Debug, Error)]
pub enum OperationError {
    /// Contract descriptor or schema cannot be compiled.
    #[error("invalid operation descriptor or schema")]
    InvalidSchema,
    /// An exact contract is already installed.
    #[error("duplicate operation contract")]
    Duplicate,
    /// Host registry bound reached.
    #[error("operation registry full")]
    Capacity,
    /// No such exact contract in this binding.
    #[error("unknown operation contract")]
    Unknown,
    /// The requested resource kind is not supported by this contract.
    #[error("incompatible operation resource")]
    Resource,
    /// The required capabilities are not negotiated.
    #[error("operation requirements not negotiated")]
    Capability,
    /// Rejected before the host was called.
    #[error("invalid operation input")]
    Input,
    /// A handler returned a value or mode inconsistent with its contract.
    /// The effect may already have occurred: do not repeat the call.
    #[error("invalid result after operation dispatch")]
    Output,
    /// A host error retains the runtime's reconciliation semantics.
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
}

mod validation;
use validation::{bounded, compile};

type DispatchResult = Result<InvocationOutcome<Value>, OperationError>;
trait Erased<D: Domain>: Send + Sync {
    fn call<'a>(
        &'a self,
        ctx: &'a InvocationContext<D::Resource>,
        resource: &'a ResourceRef<D::Resource>,
        input: Value,
        admission: Option<ControllerWindow<D>>,
    ) -> BoxFuture<'a, DispatchResult>;
}
impl<D, H> Erased<D> for H
where
    D: Domain,
    H: OperationHandler<D>,
    H::Input: DeserializeOwned + Send,
    H::Output: Serialize,
{
    fn call<'a>(
        &'a self,
        ctx: &'a InvocationContext<D::Resource>,
        resource: &'a ResourceRef<D::Resource>,
        input: Value,
        admission: Option<ControllerWindow<D>>,
    ) -> BoxFuture<'a, DispatchResult> {
        Box::pin(async move {
            let typed = serde_json::from_value(input).map_err(|_| OperationError::Input)?;
            if let Some(window) = admission {
                window.admit_handoff()?;
            }
            match self.invoke(ctx, resource, typed).await? {
                InvocationOutcome::Returned(value) => serde_json::to_value(value)
                    .map(InvocationOutcome::Returned)
                    .map_err(|_| OperationError::Output),
                InvocationOutcome::Started(id) => Ok(InvocationOutcome::Started(id)),
            }
        })
    }
}
struct Entry<D: Domain> {
    descriptor: OperationDescriptor<D::ResourceKind>,
    input: JSONSchema,
    output: JSONSchema,
    handler: Box<dyn Erased<D>>,
}

/// Single heterogeneous registry. Registration takes exclusive access; the
/// runtime exposes only a shared reference after composition.
pub struct OperationRegistry<D: Domain> {
    offers: CapabilitySet,
    entries: BTreeMap<OperationContractId, Entry<D>>,
    capacity: usize,
    max_schema_bytes: usize,
    max_payload_bytes: usize,
}
impl<D: Domain> OperationRegistry<D> {
    /// Creates an empty catalog with explicit local resource limits.
    pub fn new(capacity: usize, max_schema_bytes: usize, max_payload_bytes: usize) -> Self {
        Self {
            offers: CapabilitySet::new(),
            entries: BTreeMap::new(),
            capacity,
            max_schema_bytes,
            max_payload_bytes,
        }
    }
    /// Derives the actual input and output wire schemas before registration.
    ///
    /// # Errors
    /// Rejects invalid schemas, duplicate contract IDs and over-capacity catalogs.
    pub fn register<H>(&mut self, handler: H) -> Result<(), OperationError>
    where
        H: OperationHandler<D> + 'static,
        H::Input: DeserializeOwned + Send + JsonSchema,
        H::Output: Serialize + JsonSchema,
    {
        let mut descriptor = handler.descriptor();
        descriptor.input_schema = SchemaSettings::draft2020_12()
            .into_generator()
            .into_root_schema_for::<H::Input>()
            .into();
        descriptor.output_schema = SchemaSettings::draft2020_12()
            .for_serialize()
            .into_generator()
            .into_root_schema_for::<H::Output>()
            .into();
        self.install(descriptor, Box::new(handler))
    }
    /// Registers an external host adapter using its explicit wire schemas.
    ///
    /// # Errors
    /// The same schema and registry constraints apply as for typed handlers.
    pub fn register_dynamic<H>(&mut self, handler: H) -> Result<(), OperationError>
    where
        H: OperationHandler<D, Input = Value, Output = Value> + 'static,
    {
        self.install(handler.descriptor(), Box::new(handler))
    }
    fn install(
        &mut self,
        descriptor: OperationDescriptor<D::ResourceKind>,
        handler: Box<dyn Erased<D>>,
    ) -> Result<(), OperationError> {
        if self.entries.contains_key(&descriptor.id) {
            return Err(OperationError::Duplicate);
        }
        if self.entries.len() >= self.capacity {
            return Err(OperationError::Capacity);
        }
        descriptor
            .validate(self.max_schema_bytes)
            .map_err(|_| OperationError::InvalidSchema)?;
        let input = compile(&descriptor.input_schema)?;
        let output = compile(&descriptor.output_schema)?;
        self.entries.insert(
            descriptor.id.clone(),
            Entry {
                descriptor,
                input,
                output,
                handler,
            },
        );
        Ok(())
    }
    /// Offers a named extension mechanism backed by this installed contract.
    /// An offer is neither authorization nor a claim about other versions:
    /// callers must still discover and address the exact operation. Returns
    /// false for a name already offered.
    ///
    /// # Errors
    /// A missing contract cannot supply a mechanism.
    pub fn offer_extension(&mut self, id: &OperationContractId) -> Result<bool, OperationError> {
        if !self.entries.contains_key(id) {
            return Err(OperationError::Unknown);
        }
        Ok(self.offers.insert_extension(id.name.clone()))
    }
    pub(crate) fn offers(&self) -> &CapabilitySet {
        &self.offers
    }
    /// Exact lookup. No fallback to a different version.
    pub fn get(&self, id: &OperationContractId) -> Option<&OperationDescriptor<D::ResourceKind>> {
        self.entries.get(id).map(|entry| &entry.descriptor)
    }
    /// Installed metadata, before the server applies caller visibility.
    pub fn descriptors(&self) -> impl Iterator<Item = &OperationDescriptor<D::ResourceKind>> {
        self.entries.values().map(|entry| &entry.descriptor)
    }
    /// Resolves every operation reported by the domain presentation against
    /// the very same contracts used for dispatch. A valid view is not a grant.
    ///
    /// # Errors
    /// Rejects unavailable capabilities, unknown versions and inapplicable targets.
    pub fn validate_view(
        &self,
        view: &ValidatedView<D>,
        negotiated: &CapabilitySet,
    ) -> Result<(), OperationError> {
        if !negotiated.contains(StandardCapability::Presentation) {
            return Err(OperationError::Capability);
        }
        for reference in view.operations() {
            self.applicable(&reference.contract, &reference.resource, negotiated)?;
        }
        Ok(())
    }

    fn applicable(
        &self,
        id: &OperationContractId,
        resource: &ResourceRef<D::Resource>,
        negotiated: &CapabilitySet,
    ) -> Result<&Entry<D>, OperationError> {
        let entry = self.entries.get(id).ok_or(OperationError::Unknown)?;
        if !entry.descriptor.requires.is_subset(negotiated) {
            return Err(OperationError::Capability);
        }
        if !entry
            .descriptor
            .resources
            .contains(&raep_types::resource_kind::<D>(resource))
        {
            return Err(OperationError::Resource);
        }
        Ok(entry)
    }

    /// Checks a delayed result against the contract from its accepted execution.
    ///
    /// # Errors
    /// An unknown contract or invalid output requires reconciliation.
    pub fn validate_output(
        &self,
        id: &OperationContractId,
        value: &Value,
    ) -> Result<(), OperationError> {
        let entry = self.entries.get(id).ok_or(OperationError::Unknown)?;
        if !bounded(value, self.max_payload_bytes) || !entry.output.is_valid(value) {
            return Err(OperationError::Output);
        }
        Ok(())
    }
    /// Called only by the authenticated and admitted dispatcher.
    pub(crate) async fn invoke(
        &self,
        ctx: &InvocationContext<D::Resource>,
        request: &InvokeRequest<D>,
        controller: impl FnOnce() -> ControllerWindow<D>,
    ) -> DispatchResult {
        let entry = self.applicable(&request.contract, &request.resource, ctx.negotiated())?;
        let descriptor = &entry.descriptor;
        if ctx.invocation() != &request.invocation
            || ctx.key().resource() != &request.resource
            || !bounded(&request.input, self.max_payload_bytes)
            || !entry.input.is_valid(&request.input)
        {
            return Err(OperationError::Input);
        }
        // Only a non-retryable Invoke is known to be fresh at this boundary.
        // A stable-key retry may be reconciling an earlier uncertain effect.
        let guarded = requires_controller(descriptor)
            && descriptor.idempotency == raep_types::Idempotency::None;
        let outcome = entry
            .handler
            .call(
                ctx,
                &request.resource,
                request.input.clone(),
                guarded.then(controller),
            )
            .await?;
        match (&descriptor.mode, &outcome) {
            (InvocationMode::Immediate, InvocationOutcome::Returned(value)) => {
                self.validate_output(&descriptor.id, value)?
            }
            (InvocationMode::Asynchronous, InvocationOutcome::Started(_)) => {}
            _ => return Err(OperationError::Output),
        }
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests;
