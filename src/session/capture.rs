use crate::codec::Packet;
use crate::error::{ProtocolError, Result};
use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;

const MAGIC: &[u8; 8] = b"SBCAP001";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CaptureDirection {
    Sent = 1,
    Received = 2,
    Dropped = 3,
}

impl CaptureDirection {
    fn decode(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::Sent),
            2 => Ok(Self::Received),
            3 => Ok(Self::Dropped),
            _ => Err(ProtocolError::InvalidCapture(format!(
                "unknown direction {value}"
            ))),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CaptureRecord {
    pub timestamp_micros: u64,
    pub direction: CaptureDirection,
    pub datagram: Vec<u8>,
}

impl CaptureRecord {
    pub fn decode_packet(&self) -> Result<Packet> {
        Packet::decode(&self.datagram)
    }
}

pub struct CaptureWriter {
    file: File,
    records: u64,
}

impl CaptureWriter {
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        let mut file = File::create(path)?;
        file.write_all(MAGIC)?;
        Ok(Self { file, records: 0 })
    }

    pub fn append(&mut self, record: &CaptureRecord) -> Result<()> {
        let length = u32::try_from(record.datagram.len())
            .map_err(|_| ProtocolError::InvalidCapture("datagram too large".into()))?;
        self.file.write_all(&record.timestamp_micros.to_le_bytes())?;
        self.file.write_all(&[record.direction as u8])?;
        self.file.write_all(&[0_u8; 3])?;
        self.file.write_all(&length.to_le_bytes())?;
        self.file.write_all(&record.datagram)?;
        self.records += 1;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.file.flush()?;
        Ok(())
    }

    pub fn records(&self) -> u64 {
        self.records
    }
}

pub struct CaptureReader {
    records: Vec<CaptureRecord>,
}

impl CaptureReader {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let mut bytes = Vec::new();
        File::open(path)?.read_to_end(&mut bytes)?;
        if bytes.get(..MAGIC.len()) != Some(MAGIC.as_slice()) {
            return Err(ProtocolError::InvalidCapture("missing capture magic".into()));
        }
        let mut cursor = MAGIC.len();
        let mut records = Vec::new();
        while cursor < bytes.len() {
            if bytes.len() - cursor < 16 {
                return Err(ProtocolError::Truncated("capture record header"));
            }
            let timestamp_micros = u64::from_le_bytes(
                bytes[cursor..cursor + 8]
                    .try_into()
                    .expect("fixed timestamp width"),
            );
            let direction = CaptureDirection::decode(bytes[cursor + 8])?;
            if bytes[cursor + 9..cursor + 12] != [0, 0, 0] {
                return Err(ProtocolError::InvalidCapture(
                    "capture reserved bytes are nonzero".into(),
                ));
            }
            let length = u32::from_le_bytes(
                bytes[cursor + 12..cursor + 16]
                    .try_into()
                    .expect("fixed length width"),
            ) as usize;
            cursor += 16;
            let end = cursor
                .checked_add(length)
                .filter(|end| *end <= bytes.len())
                .ok_or(ProtocolError::Truncated("capture datagram"))?;
            records.push(CaptureRecord {
                timestamp_micros,
                direction,
                datagram: bytes[cursor..end].to_vec(),
            });
            cursor = end;
        }
        Ok(Self { records })
    }

    pub fn records(&self) -> &[CaptureRecord] {
        &self.records
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn capture_round_trip() {
        let path = std::env::temp_dir().join(format!(
            "streambraid-capture-{}-{}.bin",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let record = CaptureRecord {
            timestamp_micros: 77,
            direction: CaptureDirection::Dropped,
            datagram: vec![1, 2, 3],
        };
        let mut writer = CaptureWriter::create(&path).unwrap();
        writer.append(&record).unwrap();
        writer.flush().unwrap();
        drop(writer);
        let reader = CaptureReader::open(&path).unwrap();
        assert_eq!(reader.records(), &[record]);
        fs::remove_file(path).unwrap();
    }
}

