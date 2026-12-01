use crate::error::{ProtocolError, Result};
use crate::ranges::RangeSet;
use crate::stream::state::{DirectionState, StreamLifecycle};
use std::cmp::{max, min};
use std::collections::BTreeMap;
use std::ops::Range;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceiveReport {
    pub unique_bytes: u64,
    pub duplicate_bytes: u64,
    pub contiguous_end: u64,
    pub final_size: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct RecvStream {
    id: u64,
    received: RangeSet,
    fragments: BTreeMap<u64, Vec<u8>>,
    read_offset: u64,
    final_size: Option<u64>,
    reset: Option<(u64, u64)>,
    maximum_hole_bytes: u64,
    lifecycle: StreamLifecycle,
}

impl RecvStream {
    pub fn new(id: u64, maximum_ranges: usize, maximum_hole_bytes: u64) -> Self {
        Self {
            id,
            received: RangeSet::with_limit(maximum_ranges),
            fragments: BTreeMap::new(),
            read_offset: 0,
            final_size: None,
            reset: None,
            maximum_hole_bytes,
            lifecycle: StreamLifecycle::default(),
        }
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn read_offset(&self) -> u64 {
        self.read_offset
    }

    pub fn final_size(&self) -> Option<u64> {
        self.final_size
    }

    pub fn received_ranges(&self) -> &[Range<u64>] {
        self.received.ranges()
    }

    pub fn ingest(&mut self, offset: u64, data: &[u8], fin: bool) -> Result<ReceiveReport> {
        if let Some((code, _)) = self.reset {
            return Err(ProtocolError::StreamReset {
                stream_id: self.id,
                code,
            });
        }
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or(ProtocolError::InvalidRange { start: offset, end: 0 })?;
        if let Some(final_size) = self.final_size {
            if end > final_size || (fin && end != final_size) {
                return Err(ProtocolError::FinalSizeChanged {
                    previous: final_size,
                    received: end,
                });
            }
        }
        if fin {
            if let Some(previous) = self.final_size {
                if previous != end {
                    return Err(ProtocolError::FinalSizeChanged {
                        previous,
                        received: end,
                    });
                }
            }
            self.final_size = Some(end);
        }

        self.validate_overlaps(offset, data)?;
        let clipped_start = offset.max(self.read_offset);
        if clipped_start >= end {
            return Ok(ReceiveReport {
                unique_bytes: 0,
                duplicate_bytes: data.len() as u64,
                contiguous_end: self.contiguous_end(),
                final_size: self.final_size,
            });
        }
        let missing = self.received.difference(clipped_start..end);
        let report = self.received.insert(clipped_start..end)?;
        for range in missing {
            let source_start = (range.start - offset) as usize;
            let source_end = (range.end - offset) as usize;
            self.fragments
                .insert(range.start, data[source_start..source_end].to_vec());
        }
        self.coalesce_fragments();
        let contiguous_end = self.contiguous_end();
        let hole_bytes = self
            .received
            .last_end()
            .unwrap_or(self.read_offset)
            .saturating_sub(contiguous_end);
        if hole_bytes > self.maximum_hole_bytes {
            // Rollback would require restoring overwritten fragment boundaries.
            // Validate before state is exposed by rejecting and resetting this
            // stream; the connection remains usable for other streams.
            self.reset = Some((0x11, end));
            self.lifecycle.reset_receive(0x11, end)?;
            return Err(ProtocolError::FlowControl {
                scope: "stream hole budget",
                attempted: hole_bytes,
                limit: self.maximum_hole_bytes,
            });
        }

        if fin {
            self.lifecycle
                .receive_fin(end, contiguous_end >= end && self.read_offset >= end)?;
        }
        Ok(ReceiveReport {
            unique_bytes: report.unique_bytes,
            duplicate_bytes: report.duplicate_bytes,
            contiguous_end,
            final_size: self.final_size,
        })
    }

    pub fn read(&mut self, maximum: usize) -> Result<Vec<u8>> {
        if maximum == 0 {
            return Ok(Vec::new());
        }
        if let Some((code, _)) = self.reset {
            return Err(ProtocolError::StreamReset {
                stream_id: self.id,
                code,
            });
        }
        let mut out = Vec::with_capacity(maximum);
        while out.len() < maximum {
            let Some(fragment) = self.fragments.remove(&self.read_offset) else {
                break;
            };
            let take = (maximum - out.len()).min(fragment.len());
            out.extend_from_slice(&fragment[..take]);
            self.read_offset += take as u64;
            if take < fragment.len() {
                self.fragments
                    .insert(self.read_offset, fragment[take..].to_vec());
            }
        }
        self.received.trim_before(self.read_offset);
        self.lifecycle.mark_receive_delivered(self.read_offset)?;
        Ok(out)
    }

    pub fn reset(&mut self, code: u64, final_size: u64) -> Result<u64> {
        if let Some(previous) = self.final_size {
            if previous != final_size {
                return Err(ProtocolError::FinalSizeChanged {
                    previous,
                    received: final_size,
                });
            }
        }
        if final_size < self.read_offset {
            return Err(ProtocolError::FinalSizeChanged {
                previous: self.read_offset,
                received: final_size,
            });
        }
        let highest_observed = self.received.last_end().unwrap_or(self.read_offset);
        self.final_size = Some(final_size);
        self.reset = Some((code, final_size));
        self.fragments.clear();
        self.received = RangeSet::with_limit(1);
        self.lifecycle.reset_receive(code, final_size)?;
        Ok(final_size.saturating_sub(highest_observed))
    }

    pub fn finished(&self) -> bool {
        matches!(self.lifecycle.receive, DirectionState::Finished { .. })
    }

    pub fn reset_code(&self) -> Option<u64> {
        self.reset.map(|(code, _)| code)
    }

    fn contiguous_end(&self) -> u64 {
        self.received
            .ranges()
            .iter()
            .find(|range| range.start <= self.read_offset && self.read_offset < range.end)
            .map(|range| range.end)
            .unwrap_or(self.read_offset)
    }

    fn validate_overlaps(&self, offset: u64, data: &[u8]) -> Result<()> {
        let end = offset + data.len() as u64;
        for (fragment_offset, fragment) in &self.fragments {
            let fragment_end = *fragment_offset + fragment.len() as u64;
            let overlap_start = max(offset, *fragment_offset);
            let overlap_end = min(end, fragment_end);
            if overlap_start >= overlap_end {
                continue;
            }
            let incoming = &data[(overlap_start - offset) as usize..(overlap_end - offset) as usize];
            let existing = &fragment[(overlap_start - *fragment_offset) as usize
                ..(overlap_end - *fragment_offset) as usize];
            if incoming != existing {
                return Err(ProtocolError::ConflictingData {
                    stream_id: self.id,
                    offset: overlap_start,
                });
            }
        }
        Ok(())
    }

    fn coalesce_fragments(&mut self) {
        if self.fragments.len() < 2 {
            return;
        }
        let old = std::mem::take(&mut self.fragments);
        let mut merged = BTreeMap::new();
        let mut active: Option<(u64, Vec<u8>)> = None;
        for (offset, data) in old {
            match active.as_mut() {
                Some((active_offset, active_data))
                    if *active_offset + active_data.len() as u64 == offset =>
                {
                    active_data.extend_from_slice(&data);
                }
                Some(_) => {
                    let (done_offset, done_data) = active.take().unwrap();
                    merged.insert(done_offset, done_data);
                    active = Some((offset, data));
                }
                None => active = Some((offset, data)),
            }
        }
        if let Some((offset, data)) = active {
            merged.insert(offset, data);
        }
        self.fragments = merged;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn out_of_order_fragments_deliver_contiguous_bytes_once() {
        let mut stream = RecvStream::new(1, 16, 1024);
        stream.ingest(3, b"def", true).unwrap();
        assert!(stream.read(10).unwrap().is_empty());
        let report = stream.ingest(0, b"abc", false).unwrap();
        assert_eq!(report.contiguous_end, 6);
        assert_eq!(stream.read(10).unwrap(), b"abcdef");
        assert!(stream.finished());
        assert!(stream.read(10).unwrap().is_empty());
    }

    #[test]
    fn overlapping_retransmission_is_deduplicated() {
        let mut stream = RecvStream::new(2, 16, 1024);
        stream.ingest(0, b"abcd", false).unwrap();
        let report = stream.ingest(2, b"cdef", false).unwrap();
        assert_eq!(report.unique_bytes, 2);
        assert_eq!(report.duplicate_bytes, 2);
        assert_eq!(stream.read(10).unwrap(), b"abcdef");
    }

    #[test]
    fn conflicting_overlap_fails_stream() {
        let mut stream = RecvStream::new(3, 16, 1024);
        stream.ingest(0, b"abcd", false).unwrap();
        assert!(matches!(
            stream.ingest(2, b"XX", false),
            Err(ProtocolError::ConflictingData { .. })
        ));
    }
}

