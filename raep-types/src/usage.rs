#![warn(missing_docs)]

//! Portable usage observations.
//!
//! Missing information is absent, never zero: a runtime that cannot count
//! tokens reports nothing instead of fabricating a number. Every field says
//! who measured it, because provider-reported, host-measured and estimated
//! values are not interchangeable.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Who produced one usage value.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageSource {
    /// The model provider reported it.
    Provider,
    /// The host measured it.
    Host,
    /// The host estimated it.
    Estimated,
}

/// One measured quantity with its provenance.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Measured {
    /// The value.
    pub value: u64,
    /// Who measured it.
    pub source: UsageSource,
}

/// A monetary amount in a named currency.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Money {
    /// Decimal amount as a string to avoid floating-point rounding.
    pub amount: String,
    /// ISO 4217 code.
    pub currency: String,
}

/// Usage for one turn, execution or attempt.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageObservation {
    /// Input tokens.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<Measured>,
    /// Output tokens.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<Measured>,
    /// Input tokens served from a cache.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cached_tokens: Option<Measured>,
    /// Reasoning tokens, when the provider reports them separately.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<Measured>,
    /// Tool calls counted by the runtime.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Measured>,
    /// Wall-clock duration of the execution.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<Measured>,
    /// Time spent queued before execution.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue_ms: Option<Measured>,
    /// Time spent waiting on a provider.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_ms: Option<Measured>,
    /// Time spent in tool execution.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_ms: Option<Measured>,
    /// Cost, when the runtime can attribute it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost: Option<Money>,
    /// Runtime-specific additional dimensions.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extra: Option<Value>,
}
