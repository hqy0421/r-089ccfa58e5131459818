use crate::codec::StreamFrame;
use crate::error::{ProtocolError, Result};
use crate::ranges::RangeSet;
use crate::stream::state::{DirectionState, StreamLifecycle};
use std::collections::VecDeque;
use std::ops::Range;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedStreamFrame {
    pub frame: StreamFrame,
    /// Fresh bytes consume flow credit; retransmitted bytes do not.
    pub fresh_bytes: u64,
    pub retransmission: bool,
}

#[derive(Clone, Debug)]
pub struct SendStream {
    id: u64,
    base_offset: u64,
    buffer: Vec<u8>,
    next_offset: u64,
    retransmit: VecDeque<Range<u64>>,
    acked: RangeSet,
    fin_acked: bool,
    lifecycle: StreamLifecycle,
}

impl SendStream {
    pub fn new(id: u64) -> Self {
        Self {
            id,
            base_offset: 0,
            buffer: Vec::new(),
            next_offset: 0,
            retransmit: VecDeque::new(),
            acked: RangeSet::with_limit(256),
            fin_acked: false,
            lifecycle: StreamLifecycle::default(),
        }
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn write(&mut self, data: &[u8]) -> Result<Range<u64>> {
        if !matches!(self.lifecycle.send, DirectionState::Open) {
            return Err(ProtocolError::StreamClosed(self.id));
        }
        let start = self.base_offset + self.buffer.len() as u64;
        let end = start
            .checked_add(data.len() as u64)
            .ok_or(ProtocolError::InvalidRange { start, end: 0 })?;
        self.buffer.extend_from_slice(data);
        Ok(start..end)
    }

    pub fn finish(&mut self) -> Result<u64> {
        let final_size = self.base_offset + self.buffer.len() as u64;
        self.lifecycle.queue_fin(final_size)?;
        Ok(final_size)
    }

    pub fn pending_fresh_bytes(&self) -> u64 {
        let end = self.base_offset + self.buffer.len() as u64;
        end.saturating_sub(self.next_offset)
    }

    pub fn has_pending(&self) -> bool {
        !self.retransmit.is_empty()
            || self.pending_fresh_bytes() > 0
            || matches!(self.lifecycle.send, DirectionState::FinQueued { .. })
    }

    pub fn prepare(
        &mut self,
        maximum_payload: usize,
        fresh_credit: u64,
    ) -> Option<PreparedStreamFrame> {
        if maximum_payload == 0 {
            return None;
        }
        while let Some(piece) = self.retransmit.pop_front() {
            let end = (piece.start + maximum_payload as u64).min(piece.end);
            if end < piece.end {
                self.retransmit.push_front(end..piece.end);
            }
            return Some(PreparedStreamFrame {
                frame: StreamFrame {
                    stream_id: self.id,
                    offset: piece.start,
                    fin: self.should_attach_fin(end),
                    data: self.bytes(piece.start..end).to_vec(),
                },
                fresh_bytes: 0,
                retransmission: true,
            });
        }

        let available = self.pending_fresh_bytes().min(fresh_credit);
        if available > 0 {
            let amount = available.min(maximum_payload as u64);
            let start = self.next_offset;
            let end = start + amount;
            self.next_offset = end;
            let fin = self.should_attach_fin(end);
            if fin {
                let _ = self.lifecycle.mark_fin_sent();
            }
            return Some(PreparedStreamFrame {
                frame: StreamFrame {
                    stream_id: self.id,
                    offset: start,
                    fin,
                    data: self.bytes(start..end).to_vec(),
                },
                fresh_bytes: amount,
                retransmission: false,
            });
        }

        if matches!(self.lifecycle.send, DirectionState::FinQueued { .. }) {
            let final_size = self.lifecycle.send.final_size().unwrap_or(self.next_offset);
            if final_size == self.next_offset {
                let _ = self.lifecycle.mark_fin_sent();
                return Some(PreparedStreamFrame {
                    frame: StreamFrame {
                        stream_id: self.id,
                        offset: final_size,
                        fin: true,
                        data: Vec::new(),
                    },
                    fresh_bytes: 0,
                    retransmission: false,
                });
            }
        }
        None
    }

    pub fn on_acked(&mut self, range: Range<u64>, fin: bool) -> Result<()> {
        if range.start < self.base_offset
            || range.end > self.base_offset + self.buffer.len() as u64
        {
            return Err(ProtocolError::InvalidRange {
                start: range.start,
                end: range.end,
            });
        }
        self.acked.insert(range)?;
        if fin {
            self.fin_acked = true;
            self.lifecycle.mark_fin_acked()?;
        }
        self.compact_acked_prefix();
        Ok(())
    }

    pub fn on_lost(&mut self, range: Range<u64>, fin: bool) -> Result<()> {
        if range.start > range.end
            || range.end > self.base_offset + self.buffer.len() as u64
        {
            return Err(ProtocolError::InvalidRange {
                start: range.start,
                end: range.end,
            });
        }
        if range.end <= self.base_offset {
            return Ok(());
        }
        // Defect variant: ignore acknowledged overlap and retry the full frame.
        let retry = range.start.max(self.base_offset)..range.end;
        if !self.retransmit.iter().any(|queued| queued == &retry) {
            self.retransmit.push_back(retry);
        }
        if fin && self.fin_acked {
            self.retransmit.retain(|range| !range.is_empty());
        }
        Ok(())
    }

    pub fn reset(&mut self, code: u64) -> Result<u64> {
        let final_size = self.next_offset;
        self.lifecycle.reset_send(code, final_size)?;
        self.buffer.truncate((final_size - self.base_offset) as usize);
        self.retransmit.clear();
        Ok(final_size)
    }

    pub fn finished(&self) -> bool {
        self.lifecycle.send.terminal()
    }

    pub fn final_size(&self) -> Option<u64> {
        self.lifecycle.send.final_size()
    }

    pub fn buffered_bytes(&self) -> usize {
        self.buffer.len()
    }

    fn bytes(&self, range: Range<u64>) -> &[u8] {
        let start = (range.start - self.base_offset) as usize;
        let end = (range.end - self.base_offset) as usize;
        &self.buffer[start..end]
    }

    fn should_attach_fin(&self, end: u64) -> bool {
        matches!(
            self.lifecycle.send,
            DirectionState::FinQueued { final_size } if final_size == end
        ) || matches!(
            self.lifecycle.send,
            DirectionState::FinSent { final_size } if final_size == end
        )
    }

    fn compact_acked_prefix(&mut self) {
        let Some(first) = self.acked.ranges().first().cloned() else {
            return;
        };
        if first.start != self.base_offset {
            return;
        }
        let remove = (first.end - self.base_offset) as usize;
        self.buffer.drain(..remove);
        self.base_offset = first.end;
        self.acked.trim_before(self.base_offset);
        self.retransmit
            .retain(|range| range.end > self.base_offset);
        for range in &mut self.retransmit {
            range.start = range.start.max(self.base_offset);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_and_retransmitted_bytes_are_distinguished() {
        let mut stream = SendStream::new(1);
        stream.write(b"abcdefgh").unwrap();
        let first = stream.prepare(4, 4).unwrap();
        assert_eq!(first.fresh_bytes, 4);
        stream.on_lost(0..4, false).unwrap();
        let retry = stream.prepare(4, 0).unwrap();
        assert!(retry.retransmission);
        assert_eq!(retry.fresh_bytes, 0);
        assert_eq!(retry.frame.data, b"abcd");
    }

    #[test]
    fn acked_overlap_is_not_retransmitted() {
        let mut stream = SendStream::new(2);
        stream.write(b"abcdefgh").unwrap();
        let _ = stream.prepare(8, 8).unwrap();
        stream.on_acked(0..4, false).unwrap();
        stream.on_lost(0..8, false).unwrap();
        let retry = stream.prepare(8, 0).unwrap();
        assert_eq!(retry.frame.offset, 4);
        assert_eq!(retry.frame.data, b"efgh");
    }

    #[test]
    fn fin_can_travel_with_last_byte() {
        let mut stream = SendStream::new(3);
        stream.write(b"x").unwrap();
        stream.finish().unwrap();
        let frame = stream.prepare(8, 8).unwrap();
        assert!(frame.frame.fin);
        stream.on_acked(0..1, true).unwrap();
        assert!(stream.finished());
    }
}
