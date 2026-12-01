use crate::codec::varint::{decode_varint, encode_varint};
use crate::error::{ProtocolError, Result};
use std::ops::Range;

const TAG_PING: u8 = 0x01;
const TAG_ACK: u8 = 0x02;
const TAG_OPEN: u8 = 0x10;
const TAG_STREAM: u8 = 0x11;
const TAG_MAX_DATA: u8 = 0x12;
const TAG_MAX_STREAM_DATA: u8 = 0x13;
const TAG_RESET_STREAM: u8 = 0x14;
const TAG_STOP_SENDING: u8 = 0x15;
const TAG_CONNECTION_CLOSE: u8 = 0x1c;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AckFrame {
    pub delay_micros: u64,
    /// Half-open packet number ranges in ascending order.
    pub ranges: Vec<Range<u64>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamFrame {
    pub stream_id: u64,
    pub offset: u64,
    pub fin: bool,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Frame {
    Ping,
    Ack(AckFrame),
    OpenStream { stream_id: u64 },
    Stream(StreamFrame),
    MaxData { maximum: u64 },
    MaxStreamData { stream_id: u64, maximum: u64 },
    ResetStream {
        stream_id: u64,
        code: u64,
        final_size: u64,
    },
    StopSending { stream_id: u64, code: u64 },
    ConnectionClose { code: u64, reason: String },
}

impl Frame {
    pub fn is_ack_eliciting(&self) -> bool {
        !matches!(self, Self::Ack(_))
    }

    pub fn stream_payload(&self) -> Option<(u64, Range<u64>)> {
        match self {
            Self::Stream(frame) => Some((
                frame.stream_id,
                frame.offset..frame.offset + frame.data.len() as u64,
            )),
            _ => None,
        }
    }

    pub fn encode_v2(&self, out: &mut Vec<u8>) {
        let mut body = Vec::new();
        let tag = self.encode_body(&mut body);
        out.push(tag);
        encode_varint(body.len() as u64, out);
        out.extend_from_slice(&body);
    }

    pub fn encode_v1(&self, out: &mut Vec<u8>) {
        let tag = self.encode_body(out);
        let body_start = out.len();
        out.insert(body_start.saturating_sub(self.body_len_hint()), tag);
    }

    fn body_len_hint(&self) -> usize {
        let mut scratch = Vec::new();
        self.encode_body(&mut scratch);
        scratch.len()
    }

    fn encode_body(&self, body: &mut Vec<u8>) -> u8 {
        match self {
            Self::Ping => TAG_PING,
            Self::Ack(ack) => {
                encode_varint(ack.delay_micros, body);
                encode_varint(ack.ranges.len() as u64, body);
                for range in &ack.ranges {
                    encode_varint(range.start, body);
                    encode_varint(range.end - range.start, body);
                }
                TAG_ACK
            }
            Self::OpenStream { stream_id } => {
                encode_varint(*stream_id, body);
                TAG_OPEN
            }
            Self::Stream(frame) => {
                encode_varint(frame.stream_id, body);
                encode_varint(frame.offset, body);
                body.push(u8::from(frame.fin));
                encode_varint(frame.data.len() as u64, body);
                body.extend_from_slice(&frame.data);
                TAG_STREAM
            }
            Self::MaxData { maximum } => {
                encode_varint(*maximum, body);
                TAG_MAX_DATA
            }
            Self::MaxStreamData { stream_id, maximum } => {
                encode_varint(*stream_id, body);
                encode_varint(*maximum, body);
                TAG_MAX_STREAM_DATA
            }
            Self::ResetStream {
                stream_id,
                code,
                final_size,
            } => {
                encode_varint(*stream_id, body);
                encode_varint(*code, body);
                encode_varint(*final_size, body);
                TAG_RESET_STREAM
            }
            Self::StopSending { stream_id, code } => {
                encode_varint(*stream_id, body);
                encode_varint(*code, body);
                TAG_STOP_SENDING
            }
            Self::ConnectionClose { code, reason } => {
                encode_varint(*code, body);
                encode_varint(reason.len() as u64, body);
                body.extend_from_slice(reason.as_bytes());
                TAG_CONNECTION_CLOSE
            }
        }
    }

    pub fn decode_v2(input: &[u8], cursor: &mut usize) -> Result<Self> {
        let tag = *input
            .get(*cursor)
            .ok_or(ProtocolError::Truncated("frame tag"))?;
        *cursor += 1;
        let body_len = decode_varint(input, cursor)? as usize;
        let end = (*cursor)
            .checked_add(body_len)
            .filter(|end| *end <= input.len())
            .ok_or(ProtocolError::Truncated("frame body"))?;
        let mut body_cursor = *cursor;
        let frame = Self::decode_body(tag, &input[..end], &mut body_cursor)?;
        if body_cursor != end {
            return Err(ProtocolError::InvalidCapture(format!(
                "frame 0x{tag:02x} left {} body bytes",
                end - body_cursor
            )));
        }
        *cursor = end;
        Ok(frame)
    }

    pub fn decode_v1(input: &[u8], cursor: &mut usize) -> Result<Self> {
        let tag = *input
            .get(*cursor)
            .ok_or(ProtocolError::Truncated("legacy frame tag"))?;
        *cursor += 1;
        Self::decode_body(tag, input, cursor)
    }

    fn decode_body(tag: u8, input: &[u8], cursor: &mut usize) -> Result<Self> {
        match tag {
            TAG_PING => Ok(Self::Ping),
            TAG_ACK => {
                let delay_micros = decode_varint(input, cursor)?;
                let count = decode_varint(input, cursor)? as usize;
                if count > 256 {
                    return Err(ProtocolError::RangeLimitExceeded);
                }
                let mut ranges = Vec::with_capacity(count);
                let mut previous_end = 0;
                for _ in 0..count {
                    let start = decode_varint(input, cursor)?;
                    let len = decode_varint(input, cursor)?;
                    let end = start
                        .checked_add(len)
                        .ok_or(ProtocolError::InvalidRange { start, end: 0 })?;
                    if len == 0 || start < previous_end {
                        return Err(ProtocolError::InvalidRange { start, end });
                    }
                    previous_end = end;
                    ranges.push(start..end);
                }
                Ok(Self::Ack(AckFrame {
                    delay_micros,
                    ranges,
                }))
            }
            TAG_OPEN => Ok(Self::OpenStream {
                stream_id: decode_varint(input, cursor)?,
            }),
            TAG_STREAM => {
                let stream_id = decode_varint(input, cursor)?;
                let offset = decode_varint(input, cursor)?;
                let flags = *input
                    .get(*cursor)
                    .ok_or(ProtocolError::Truncated("stream flags"))?;
                *cursor += 1;
                if flags & !1 != 0 {
                    return Err(ProtocolError::InvalidCapture(format!(
                        "unknown stream flags 0x{flags:02x}"
                    )));
                }
                let len = decode_varint(input, cursor)? as usize;
                let end = (*cursor)
                    .checked_add(len)
                    .filter(|end| *end <= input.len())
                    .ok_or(ProtocolError::Truncated("stream data"))?;
                let data = input[*cursor..end].to_vec();
                *cursor = end;
                Ok(Self::Stream(StreamFrame {
                    stream_id,
                    offset,
                    fin: flags == 1,
                    data,
                }))
            }
            TAG_MAX_DATA => Ok(Self::MaxData {
                maximum: decode_varint(input, cursor)?,
            }),
            TAG_MAX_STREAM_DATA => Ok(Self::MaxStreamData {
                stream_id: decode_varint(input, cursor)?,
                maximum: decode_varint(input, cursor)?,
            }),
            TAG_RESET_STREAM => Ok(Self::ResetStream {
                stream_id: decode_varint(input, cursor)?,
                code: decode_varint(input, cursor)?,
                final_size: decode_varint(input, cursor)?,
            }),
            TAG_STOP_SENDING => Ok(Self::StopSending {
                stream_id: decode_varint(input, cursor)?,
                code: decode_varint(input, cursor)?,
            }),
            TAG_CONNECTION_CLOSE => {
                let code = decode_varint(input, cursor)?;
                let len = decode_varint(input, cursor)? as usize;
                let end = (*cursor)
                    .checked_add(len)
                    .filter(|end| *end <= input.len())
                    .ok_or(ProtocolError::Truncated("close reason"))?;
                let reason = std::str::from_utf8(&input[*cursor..end])
                    .map_err(|_| ProtocolError::InvalidCapture("close reason is not UTF-8".into()))?
                    .to_string();
                *cursor = end;
                Ok(Self::ConnectionClose { code, reason })
            }
            unknown => Err(ProtocolError::UnknownFrame(unknown)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(frame: Frame) {
        let mut encoded = Vec::new();
        frame.encode_v2(&mut encoded);
        let mut cursor = 0;
        assert_eq!(Frame::decode_v2(&encoded, &mut cursor).unwrap(), frame);
        assert_eq!(cursor, encoded.len());
    }

    #[test]
    fn every_v2_frame_round_trips() {
        for frame in [
            Frame::Ping,
            Frame::Ack(AckFrame {
                delay_micros: 17,
                ranges: vec![1..3, 8..12],
            }),
            Frame::OpenStream { stream_id: 7 },
            Frame::Stream(StreamFrame {
                stream_id: 7,
                offset: 9,
                fin: true,
                data: b"braid".to_vec(),
            }),
            Frame::MaxData { maximum: 4096 },
            Frame::MaxStreamData {
                stream_id: 7,
                maximum: 1024,
            },
            Frame::ResetStream {
                stream_id: 7,
                code: 41,
                final_size: 99,
            },
            Frame::StopSending {
                stream_id: 7,
                code: 42,
            },
            Frame::ConnectionClose {
                code: 3,
                reason: "credit".into(),
            },
        ] {
            round_trip(frame);
        }
    }
}

