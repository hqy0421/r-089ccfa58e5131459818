use std::error::Error;
use std::fmt::{Display, Formatter};

/// Errors are separated by the layer that owns the violated contract.  The
/// numeric close code is stable because captures and callers persist it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProtocolError {
    Truncated(&'static str),
    MalformedVarint,
    NonCanonicalVarint,
    UnsupportedVersion(u8),
    UnknownFrame(u8),
    FrameLimitExceeded,
    InvalidRange { start: u64, end: u64 },
    RangeLimitExceeded,
    FlowControl {
        scope: &'static str,
        attempted: u64,
        limit: u64,
    },
    FinalSizeChanged { previous: u64, received: u64 },
    ConflictingData { stream_id: u64, offset: u64 },
    StreamClosed(u64),
    StreamReset { stream_id: u64, code: u64 },
    ConnectionClosed { code: u64, reason: String },
    ConnectionIdMismatch { expected: u64, received: u64 },
    PacketNumberRegression { largest: u64, received: u64 },
    InvalidTransition { object: &'static str, detail: String },
    InvalidCapture(String),
    Io(String),
}

impl ProtocolError {
    pub fn close_code(&self) -> u64 {
        match self {
            Self::FlowControl { .. } => 0x03,
            Self::FinalSizeChanged { .. } => 0x06,
            Self::ConflictingData { .. } => 0x0a,
            Self::FrameLimitExceeded | Self::RangeLimitExceeded => 0x0b,
            Self::ConnectionIdMismatch { .. } => 0x0c,
            Self::UnsupportedVersion(_) => 0x0d,
            Self::ConnectionClosed { code, .. } => *code,
            _ => 0x01,
        }
    }
}

impl Display for ProtocolError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Truncated(what) => write!(f, "truncated {what}"),
            Self::MalformedVarint => write!(f, "malformed variable integer"),
            Self::NonCanonicalVarint => write!(f, "non-canonical variable integer"),
            Self::UnsupportedVersion(version) => write!(f, "unsupported wire version {version}"),
            Self::UnknownFrame(tag) => write!(f, "unknown frame tag 0x{tag:02x}"),
            Self::FrameLimitExceeded => write!(f, "packet frame limit exceeded"),
            Self::InvalidRange { start, end } => write!(f, "invalid range {start}..{end}"),
            Self::RangeLimitExceeded => write!(f, "range limit exceeded"),
            Self::FlowControl {
                scope,
                attempted,
                limit,
            } => write!(f, "{scope} flow control attempted {attempted} past limit {limit}"),
            Self::FinalSizeChanged { previous, received } => {
                write!(f, "final size changed from {previous} to {received}")
            }
            Self::ConflictingData { stream_id, offset } => {
                write!(f, "stream {stream_id} has conflicting data at offset {offset}")
            }
            Self::StreamClosed(id) => write!(f, "stream {id} is closed"),
            Self::StreamReset { stream_id, code } => {
                write!(f, "stream {stream_id} was reset with code {code}")
            }
            Self::ConnectionClosed { code, reason } => {
                write!(f, "connection closed with code {code}: {reason}")
            }
            Self::ConnectionIdMismatch { expected, received } => {
                write!(f, "connection id mismatch: expected {expected}, received {received}")
            }
            Self::PacketNumberRegression { largest, received } => {
                write!(f, "packet number {received} regressed behind {largest}")
            }
            Self::InvalidTransition { object, detail } => {
                write!(f, "invalid {object} transition: {detail}")
            }
            Self::InvalidCapture(detail) => write!(f, "invalid capture: {detail}"),
            Self::Io(detail) => write!(f, "io error: {detail}"),
        }
    }
}

impl Error for ProtocolError {}

impl From<std::io::Error> for ProtocolError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value.to_string())
    }
}

pub type Result<T> = std::result::Result<T, ProtocolError>;

