use crate::codec::AckFrame;
use crate::error::Result;
use crate::ranges::RangeSet;
use std::ops::Range;

/// Receiver-side packet acknowledgement state.  A monotonically increasing
/// retired prefix allows old detail to be discarded without manufacturing an
/// acknowledgement for a packet that was never observed.
#[derive(Clone, Debug)]
pub struct AckState {
    received: RangeSet,
    retired_before: u64,
    largest_observed: Option<u64>,
    largest_observed_at_micros: u64,
    ack_pending: bool,
    maximum_encoded_ranges: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AckSummary {
    pub retired_before: u64,
    pub ranges: Vec<Range<u64>>,
    pub largest_observed: Option<u64>,
}

impl AckState {
    pub fn new(maximum_sparse_ranges: usize, maximum_encoded_ranges: usize) -> Self {
        Self {
            received: RangeSet::with_limit(maximum_sparse_ranges),
            retired_before: 0,
            largest_observed: None,
            largest_observed_at_micros: 0,
            ack_pending: false,
            maximum_encoded_ranges,
        }
    }

    pub fn observe(&mut self, packet_number: u64, now_micros: u64) -> Result<bool> {
        if packet_number < self.retired_before {
            return Ok(false);
        }
        let report = self.received.insert(packet_number..packet_number + 1)?;
        let fresh = report.unique_bytes == 1;
        if fresh {
            if self
                .largest_observed
                .map(|largest| packet_number > largest)
                .unwrap_or(true)
            {
                self.largest_observed = Some(packet_number);
                self.largest_observed_at_micros = now_micros;
            }
            self.ack_pending = true;
        }
        Ok(fresh)
    }

    pub fn pending(&self) -> bool {
        self.ack_pending
    }

    pub fn build(&mut self, now_micros: u64) -> Option<AckFrame> {
        if !self.ack_pending {
            return None;
        }
        self.ack_pending = false;
        let delay_micros = self
            .largest_observed
            .map(|_| now_micros.saturating_sub(self.largest_observed_at_micros))
            .unwrap_or(0);
        Some(AckFrame {
            delay_micros,
            ranges: self.received.capped_recent(self.maximum_encoded_ranges),
        })
    }

    pub fn retire_before(&mut self, floor: u64) {
        if floor > self.retired_before {
            self.retired_before = floor;
            self.received.trim_before(floor);
        }
    }

    pub fn summary(&self) -> AckSummary {
        AckSummary {
            retired_before: self.retired_before,
            ranges: self.received.ranges().to_vec(),
            largest_observed: self.largest_observed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_packet_does_not_request_another_ack() {
        let mut state = AckState::new(8, 8);
        assert!(state.observe(3, 10).unwrap());
        assert!(state.build(15).is_some());
        assert!(!state.observe(3, 20).unwrap());
        assert!(state.build(25).is_none());
    }

    #[test]
    fn retires_without_claiming_unseen_packet() {
        let mut state = AckState::new(8, 8);
        state.observe(1, 1).unwrap();
        state.observe(3, 3).unwrap();
        state.retire_before(2);
        assert_eq!(state.summary().ranges, vec![3..4]);
    }
}
