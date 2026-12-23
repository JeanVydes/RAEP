//! Typed operation execution and read-only reconciliation.
use super::{InvocationContext, ResourceRef, RuntimeError, RuntimeFuture};

/// Contract authored by one runtime extension. Only wire registration adds
/// serialization and schema constraints to the associated types.
pub trait OperationSpec {
    /// Validated data received by this handler.
    type Input;
    /// Immediate result or final value of a started execution.
    type Output;
    /// Public metadata. For typed registration, both schemas are generated
    /// from the associated types rather than trusted from the descriptor.
    fn descriptor(&self) -> raep_types::OperationDescriptor;
}

/// Handler shared by concurrent callers. The server authenticates, authorizes
/// and admits before dispatch. The future borrows the invocation and resource,
/// owns the validated input and is Send. Dropping it cannot reverse an effect;
/// report uncertainty with [`RuntimeError::OutcomeUnknown`]. For request-key
/// idempotency, persist a stable result before returning. Non-idempotent calls
/// are never automatically repeated after an ambiguous result.
pub trait OperationHandler: OperationSpec + Send + Sync {
    /// Returns a typed result or the execution that will publish it.
    fn invoke<'a>(
        &'a self,
        context: &'a InvocationContext,
        resource: &'a ResourceRef,
        input: Self::Input,
    ) -> RuntimeFuture<'a, raep_types::InvocationOutcome<Self::Output>>;

    /// Read the original result without admitting or repeating any effect.
    /// Used only by explicitly reconciled registrations. Missing or expired
    /// evidence must fail closed.
    fn reconcile<'a>(
        &'a self,
        _context: &'a InvocationContext,
        _resource: &'a ResourceRef,
        _input: Self::Input,
    ) -> RuntimeFuture<'a, raep_types::InvocationOutcome<Self::Output>> {
        Box::pin(async { Err(RuntimeError::Unsupported) })
    }
}
