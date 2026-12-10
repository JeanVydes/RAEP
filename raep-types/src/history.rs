#![warn(missing_docs)]

//! Bounded item pagination for history and other long resources.
//!
//! This profile complements turn-based history pages: a very large turn or a
//! long-running session is walkable one bounded item at a time. The cursor is
//! opaque and server-defined; clients echo it verbatim and it conveys no
//! authority. Every continuation outcome is explicit, so a client never
//! silently restarts from the beginning.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::fmt;

/// A server-defined opaque continuation token.
///
/// The invariant (non-empty, at most [`Cursor::MAX_LEN`] characters) holds for
/// every value: the field is private and deserialization goes through
/// [`Cursor::new`], so an empty or oversized cursor from the wire fails to
/// decode instead of reaching a request.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct Cursor(String);

impl<'de> Deserialize<'de> for Cursor {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::new(value).map_err(serde::de::Error::custom)
    }
}

impl Cursor {
    /// Largest accepted cursor, in characters.
    pub const MAX_LEN: usize = 2048;

    /// Creates a cursor from server-encoded text.
    ///
    /// # Errors
    ///
    /// Returns [`PaginationError::InvalidCursor`] when it is empty or longer
    /// than [`Cursor::MAX_LEN`].
    pub fn new(value: impl Into<String>) -> Result<Self, PaginationError> {
        let value = value.into();
        if value.is_empty() || value.chars().count() > Self::MAX_LEN {
            return Err(PaginationError::InvalidCursor);
        }
        Ok(Self(value))
    }

    /// Returns the cursor text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Why a pagination request was refused before any item was returned.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PaginationError {
    /// The cursor is malformed or longer than the bound.
    InvalidCursor,
    /// The item limit is zero or above the negotiated maximum.
    InvalidLimit,
    /// The byte limit is zero or above the negotiated maximum.
    InvalidByteLimit,
}

impl fmt::Display for PaginationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCursor => {
                formatter.write_str("cursor is empty or longer than the accepted maximum")
            }
            Self::InvalidLimit => {
                formatter.write_str("item limit is zero or above the negotiated maximum")
            }
            Self::InvalidByteLimit => {
                formatter.write_str("byte limit is zero or above the negotiated maximum")
            }
        }
    }
}

impl std::error::Error for PaginationError {}

/// One request for a bounded page.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct HistoryPageRequest {
    /// Continue after this cursor; absent starts from the newest item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Cursor>,
    /// Maximum items in this page.
    pub limit: u64,
    /// Maximum serialized bytes in this page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
    /// Page in the given order; the server may support only one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<PageOrder>,
    /// Include rewound items.
    #[serde(default)]
    pub include_rewound: bool,
}

/// The ordering of a page.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PageOrder {
    /// Oldest item first.
    Ascending,
    /// Newest item first.
    Descending,
}

impl HistoryPageRequest {
    /// Validates the request against the bounds the server negotiated.
    ///
    /// The cursor needs no re-validation: [`Cursor`] can only hold a value the
    /// wire boundary already accepted.
    ///
    /// # Errors
    ///
    /// Returns [`PaginationError`] for an unusable limit.
    pub fn validate(&self, max_items: u64, max_bytes: u64) -> Result<(), PaginationError> {
        if self.limit == 0 || self.limit > max_items {
            return Err(PaginationError::InvalidLimit);
        }
        if let Some(bytes) = self.max_bytes {
            if bytes == 0 || bytes > max_bytes {
                return Err(PaginationError::InvalidByteLimit);
            }
        }
        Ok(())
    }
}

/// One item of a page.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PageItem {
    /// Stable item identifier.
    pub id: String,
    /// Item kind, for example `message` or `tool_call`.
    pub kind: String,
    /// Bounded content.
    pub content: Value,
    /// Creation time in Unix milliseconds.
    pub created_at: i64,
    /// Whether the content was cut to fit a bound.
    #[serde(default)]
    pub truncated: bool,
}

/// The outcome of a page request.
///
/// A page, an empty end and every recoverable failure are distinct variants:
/// a stale cursor is never an empty page, and an unsupported archive never
/// looks like the end of history.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum HistoryPageOutcome {
    /// A page of items.
    Page {
        /// Items in the requested order.
        items: Vec<PageItem>,
        /// Continuation for the next page; absent at end of history.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next: Option<Cursor>,
        /// History revision this page was read from.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        revision: Option<u64>,
    },
    /// A page that could hold no item because the limits were too small.
    EmptyPage {
        /// The minimum bytes one item needs.
        minimum_item_bytes: u64,
    },
    /// The cursor no longer applies: rewind, compaction or a foreign cursor.
    StaleCursor,
    /// The cursor belongs to another resource or snapshot.
    ForeignCursor,
    /// One complete item is larger than the byte limit.
    ItemTooLarge {
        /// Identifier of the oversized item.
        item_id: String,
        /// Its serialized size.
        bytes: u64,
    },
    /// The requested archive is not available through this profile.
    ArchivedHistoryUnsupported,
    /// The runtime cannot serve history right now.
    Unavailable {
        /// Whether the client may retry.
        retryable: bool,
    },
}

impl HistoryPageOutcome {
    /// Returns whether the outcome ends the walk.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Page { next: None, .. }
                | Self::StaleCursor
                | Self::ForeignCursor
                | Self::ArchivedHistoryUnsupported
        )
    }
}

/// A history revision bound to one page walk.
///
/// A cursor carries the revision it was issued at; a page read at another
/// revision answers [`HistoryPageOutcome::StaleCursor`] instead of mixing
/// two snapshots.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct HistoryRevision(pub u64);
