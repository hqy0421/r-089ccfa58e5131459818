use crate::codec::frame::Frame;
use crate::codec::varint::{decode_varint, encode_varint};
use crate::error::{ProtocolError, Result};
use crate::{MAX_DATAGRAM_SIZE, MAX_FRAMES_PER_PACKET, WIRE_VERSION};

const MAGIC: [u8; 2] = *b"SB";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PacketHeader {
    pub version: u8,
    pub connection_id: u64,
    pub packet_number: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Packet {
    pub header: PacketHeader,
    pub frames: Vec<Frame>,
}

impl Packet {
    pub fn new(connection_id: u64, packet_number: u64, frames: Vec<Frame>) -> Self {
        Self {
            header: PacketHeader {
                version: WIRE_VERSION,
                connection_id,
                packet_number,
            },
            frames,
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        if self.frames.len() > MAX_FRAMES_PER_PACKET {
            return Err(ProtocolError::FrameLimitExceeded);
        }
        let mut out = Vec::with_capacity(128);
        out.extend_from_slice(&MAGIC);
        out.push(self.header.version);
        encode_varint(self.header.connection_id, &mut out);
        encode_varint(self.header.packet_number, &mut out);
        encode_varint(self.frames.len() as u64, &mut out);
        match self.header.version {
            1 => {
                for frame in &self.frames {
                    // Legacy packets have no per-frame envelope. The legacy
                    // decoder therefore relies on each known frame's fields.
                    let mut body = Vec::new();
                    frame.encode_v1(&mut body);
                    out.extend_from_slice(&body);
                }
            }
            2 => {
                for frame in &self.frames {
                    frame.encode_v2(&mut out);
                }
            }
            version => return Err(ProtocolError::UnsupportedVersion(version)),
        }
        if out.len() > MAX_DATAGRAM_SIZE {
            return Err(ProtocolError::InvalidCapture(format!(
                "encoded packet is {} bytes, limit is {MAX_DATAGRAM_SIZE}",
                out.len()
            )));
        }
        Ok(out)
    }

    pub fn decode(input: &[u8]) -> Result<Self> {
        if input.len() > MAX_DATAGRAM_SIZE {
            return Err(ProtocolError::InvalidCapture(format!(
                "datagram is {} bytes, limit is {MAX_DATAGRAM_SIZE}",
                input.len()
            )));
        }
        if input.get(..2) != Some(MAGIC.as_slice()) {
            return Err(ProtocolError::InvalidCapture("missing SB magic".into()));
        }
        let version = *input
            .get(2)
            .ok_or(ProtocolError::Truncated("packet version"))?;
        if !matches!(version, 1 | 2) {
            return Err(ProtocolError::UnsupportedVersion(version));
        }
        let mut cursor = 3;
        let connection_id = decode_varint(input, &mut cursor)?;
        let packet_number = decode_varint(input, &mut cursor)?;
        let frame_count = decode_varint(input, &mut cursor)? as usize;
        if frame_count > MAX_FRAMES_PER_PACKET {
            return Err(ProtocolError::FrameLimitExceeded);
        }
        let mut frames = Vec::with_capacity(frame_count);
        for _ in 0..frame_count {
            frames.push(if version == 1 {
                Frame::decode_v1(input, &mut cursor)?
            } else {
                Frame::decode_v2(input, &mut cursor)?
            });
        }
        if cursor != input.len() {
            return Err(ProtocolError::InvalidCapture(format!(
                "{} trailing packet bytes",
                input.len() - cursor
            )));
        }
        Ok(Self {
            header: PacketHeader {
                version,
                connection_id,
                packet_number,
            },
            frames,
        })
    }

    pub fn ack_eliciting(&self) -> bool {
        self.frames.iter().any(Frame::is_ack_eliciting)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::StreamFrame;

    #[test]
    fn packet_round_trip() {
        let packet = Packet::new(
            55,
            9,
            vec![
                Frame::OpenStream { stream_id: 4 },
                Frame::Stream(StreamFrame {
                    stream_id: 4,
                    offset: 0,
                    fin: true,
                    data: b"hello".to_vec(),
                }),
            ],
        );
        let encoded = packet.encode().unwrap();
        assert_eq!(Packet::decode(&encoded).unwrap(), packet);
    }
}
