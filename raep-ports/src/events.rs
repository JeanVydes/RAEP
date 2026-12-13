#![warn(missing_docs)]

use crate::{Recovery, RuntimeError};
use std::any::Any;
use std::error::Error;

/// Error contract implemented by every adapter boundary.
pub trait AdapterError: Error + Send + Sync + 'static {
    /// Reports whether the operation definitely failed or must be reconciled.
    ///
    /// Adapters with an opaque error type default to `Reconcile`: a transport
    /// error alone cannot prove that the runtime did not apply the operation.
    fn recovery(&self) -> Recovery;
}

impl<T> AdapterError for T
where
    T: Error + Send + Sync + 'static,
{
    fn recovery(&self) -> Recovery {
        (self as &dyn Any)
            .downcast_ref::<RuntimeError>()
            .map(RuntimeError::recovery)
            .unwrap_or(Recovery::Reconcile)
    }
}

/// Clock port for deterministic application behavior.
pub trait Clock {
    /// Returns Unix epoch milliseconds.
    fn now_millis(&self) -> i64;
}
