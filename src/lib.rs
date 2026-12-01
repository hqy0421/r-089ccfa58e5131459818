//! StreamBraid is a small, deterministic multi-stream transport intended for
//! applications that own both ends of a loopback UDP path.
//!
//! The crate deliberately keeps wire encoding, received ranges, flow control,
//! loss recovery, connection orchestration, and stream state in separate
//! production modules.  The boundaries are part of the correctness contract:
//! a packet acknowledgement is not a stream acknowledgement, retransmission
//! does not consume fresh flow-control credit, and closing one direction of a
//! stream does not close the other direction or the connection.

pub mod codec;
pub mod error;
pub mod flow;
pub mod loss;
pub mod ranges;
pub mod session;
pub mod stream;

pub use error::{ProtocolError, Result};

/// Current wire format. Version one remains readable for stored captures.
pub const WIRE_VERSION: u8 = 2;
/// Largest packet accepted by the loopback transport.
pub const MAX_DATAGRAM_SIZE: usize = 1200;
/// Hard guard against a packet expanding into unbounded frame metadata.
pub const MAX_FRAMES_PER_PACKET: usize = 64;

