use super::{Control, Envelope, Event, Request, Response, WireMessage};
use crate::{Domain, DomainSchema, FrameId, StandardFrameKind};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Protocol message family (not a transport direction).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Request direction.
    Request,
    /// Response direction.
    Response,
    /// Event direction.
    Event,
    /// Control direction.
    Control,
}

/// Transport boundary. Disjoint message names make the family unambiguous.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(untagged)]
pub enum Frame<D: Domain> {
    /// Request direction.
    Request(Envelope<Request<D>>),
    /// Response direction.
    Response(Envelope<Response<D>>),
    /// Event direction.
    Event(Envelope<Event<D>>),
    /// Control direction.
    Control(Envelope<Control>),
}

impl<D: Domain> Frame<D> {
    /// The unique message kind.
    pub fn frame_kind(&self) -> StandardFrameKind {
        match self {
            Self::Request(e) => e.message.frame_kind(),
            Self::Response(e) => e.message.frame_kind(),
            Self::Event(e) => e.message.frame_kind(),
            Self::Control(e) => e.message.frame_kind(),
        }
    }
    /// Unique sender identity of this frame.
    pub fn id(&self) -> &FrameId {
        match self {
            Self::Request(e) => &e.header.id,
            Self::Response(e) => &e.header.id,
            Self::Event(e) => &e.header.id,
            Self::Control(e) => &e.header.id,
        }
    }
}

impl<D: Domain> From<Envelope<Request<D>>> for Frame<D> {
    fn from(value: Envelope<Request<D>>) -> Self {
        Self::Request(value)
    }
}
impl<D: Domain> From<Envelope<Response<D>>> for Frame<D> {
    fn from(value: Envelope<Response<D>>) -> Self {
        Self::Response(value)
    }
}
impl<D: Domain> From<Envelope<Event<D>>> for Frame<D> {
    fn from(value: Envelope<Event<D>>) -> Self {
        Self::Event(value)
    }
}
impl<D: Domain> From<Envelope<Control>> for Frame<D> {
    fn from(value: Envelope<Control>) -> Self {
        Self::Control(value)
    }
}

impl<D: Domain> Clone for Frame<D> {
    fn clone(&self) -> Self {
        match self {
            Self::Request(value) => Self::Request(value.clone()),
            Self::Response(value) => Self::Response(value.clone()),
            Self::Event(value) => Self::Event(value.clone()),
            Self::Control(value) => Self::Control(value.clone()),
        }
    }
}

impl<D: Domain> PartialEq for Frame<D> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Request(a), Self::Request(b)) => a == b,
            (Self::Response(a), Self::Response(b)) => a == b,
            (Self::Event(a), Self::Event(b)) => a == b,
            (Self::Control(a), Self::Control(b)) => a == b,
            _ => false,
        }
    }
}

impl<D: Domain> std::fmt::Debug for Frame<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Request(value) => formatter
                .debug_tuple("Frame::Request")
                .field(value)
                .finish(),
            Self::Response(value) => formatter
                .debug_tuple("Frame::Response")
                .field(value)
                .finish(),
            Self::Event(value) => formatter.debug_tuple("Frame::Event").field(value).finish(),
            Self::Control(value) => formatter
                .debug_tuple("Frame::Control")
                .field(value)
                .finish(),
        }
    }
}
