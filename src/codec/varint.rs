use crate::error::{ProtocolError, Result};

/// A canonical unsigned LEB128 encoder.  Version one and two both use this
/// primitive; version two additionally length-prefixes every frame body.
pub fn encode_varint(mut value: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            return;
        }
    }
}

pub fn decode_varint(input: &[u8], cursor: &mut usize) -> Result<u64> {
    let start = *cursor;
    let mut value = 0_u64;
    let mut shift = 0_u32;
    for index in 0..10 {
        let byte = *input
            .get(*cursor)
            .ok_or(ProtocolError::Truncated("variable integer"))?;
        *cursor += 1;
        if index == 9 && byte > 1 {
            return Err(ProtocolError::MalformedVarint);
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            if *cursor - start != encoded_len(value) {
                return Err(ProtocolError::NonCanonicalVarint);
            }
            return Ok(value);
        }
        shift += 7;
    }
    Err(ProtocolError::MalformedVarint)
}

pub fn encoded_len(mut value: u64) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_round_trip_boundaries() {
        for value in [
            0,
            1,
            127,
            128,
            16_383,
            16_384,
            u32::MAX as u64,
            u64::MAX,
        ] {
            let mut encoded = Vec::new();
            encode_varint(value, &mut encoded);
            assert_eq!(encoded.len(), encoded_len(value));
            let mut cursor = 0;
            assert_eq!(decode_varint(&encoded, &mut cursor).unwrap(), value);
            assert_eq!(cursor, encoded.len());
        }
    }

    #[test]
    fn rejects_overlong_encoding() {
        let mut cursor = 0;
        assert_eq!(
            decode_varint(&[0x80, 0x00], &mut cursor),
            Err(ProtocolError::NonCanonicalVarint)
        );
    }
}

