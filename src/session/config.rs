use crate::MAX_DATAGRAM_SIZE;

#[derive(Clone, Debug)]
pub struct SessionConfig {
    pub connection_send_limit: u64,
    pub stream_send_limit: u64,
    pub connection_receive_window: u64,
    pub stream_receive_window: u64,
    pub maximum_stream_ranges: usize,
    pub maximum_hole_bytes: u64,
    pub maximum_packet_ranges: usize,
    pub maximum_ack_ranges: usize,
    pub maximum_datagram_size: usize,
    pub initial_rtt_micros: u64,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            connection_send_limit: 64 * 1024,
            stream_send_limit: 16 * 1024,
            connection_receive_window: 64 * 1024,
            stream_receive_window: 16 * 1024,
            maximum_stream_ranges: 128,
            maximum_hole_bytes: 32 * 1024,
            maximum_packet_ranges: 256,
            maximum_ack_ranges: 32,
            maximum_datagram_size: MAX_DATAGRAM_SIZE,
            initial_rtt_micros: 100_000,
        }
    }
}

