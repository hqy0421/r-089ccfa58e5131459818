use std::ops::Range;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectionEvent {
    StreamOpened { stream_id: u64 },
    StreamReadable { stream_id: u64, contiguous_end: u64 },
    StreamFinished { stream_id: u64, final_size: u64 },
    StreamReset { stream_id: u64, code: u64, final_size: u64 },
    StreamDataAcknowledged { stream_id: u64, range: Range<u64> },
    PacketAcknowledged { packet_number: u64 },
    PacketLost { packet_number: u64 },
    CreditRaised { stream_id: Option<u64>, maximum: u64 },
    ConnectionClosed { code: u64, reason: String },
}

