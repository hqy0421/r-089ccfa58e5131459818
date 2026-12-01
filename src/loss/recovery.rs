use crate::codec::AckFrame;
use crate::error::{ProtocolError, Result};
use crate::loss::RttEstimator;
use std::collections::BTreeMap;
use std::ops::Range;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SentFrame {
    Stream {
        stream_id: u64,
        range: Range<u64>,
        fin: bool,
    },
    Control { key: String },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SentPacket {
    pub packet_number: u64,
    pub sent_at_micros: u64,
    pub bytes: usize,
    pub ack_eliciting: bool,
    pub frames: Vec<SentFrame>,
    pub probe: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AckOutcome {
    pub newly_acked: Vec<SentPacket>,
    pub newly_lost: Vec<SentPacket>,
    pub largest_acked: Option<u64>,
    pub bytes_acked: usize,
    pub bytes_lost: usize,
}

#[derive(Clone, Debug)]
pub struct LossRecovery {
    sent: BTreeMap<u64, SentPacket>,
    rtt: RttEstimator,
    largest_acked: Option<u64>,
    largest_sent: Option<u64>,
    packet_threshold: u64,
    consecutive_probe_timeouts: u32,
    probe_not_before: Option<u64>,
}

impl LossRecovery {
    pub fn new(initial_rtt_micros: u64) -> Self {
        Self {
            sent: BTreeMap::new(),
            rtt: RttEstimator::new(initial_rtt_micros, 25_000),
            largest_acked: None,
            largest_sent: None,
            packet_threshold: 3,
            consecutive_probe_timeouts: 0,
            probe_not_before: None,
        }
    }

    pub fn on_packet_sent(&mut self, packet: SentPacket) -> Result<()> {
        if let Some(largest) = self.largest_sent {
            if packet.packet_number <= largest {
                return Err(ProtocolError::PacketNumberRegression {
                    largest,
                    received: packet.packet_number,
                });
            }
        }
        self.largest_sent = Some(packet.packet_number);
        if packet.ack_eliciting {
            self.sent.insert(packet.packet_number, packet);
        }
        Ok(())
    }

    pub fn on_ack(
        &mut self,
        ack: &AckFrame,
        now_micros: u64,
    ) -> Result<AckOutcome> {
        validate_ack_ranges(&ack.ranges)?;
        let largest_in_frame = ack.ranges.last().map(|range| range.end - 1);
        let mut newly_acked = Vec::new();
        let packet_numbers: Vec<u64> = self.sent.keys().copied().collect();
        for packet_number in packet_numbers {
            if ack
                .ranges
                .iter()
                .any(|range| range.contains(&packet_number))
            {
                if let Some(packet) = self.sent.remove(&packet_number) {
                    newly_acked.push(packet);
                }
            }
        }

        if let Some(largest) = largest_in_frame {
            if let Some(sampled) = newly_acked
                .iter()
                .filter(|packet| packet.packet_number == largest)
                .max_by_key(|packet| packet.sent_at_micros)
            {
                self.rtt.update(
                    now_micros.saturating_sub(sampled.sent_at_micros),
                    ack.delay_micros,
                );
            }
            self.largest_acked = Some(self.largest_acked.map_or(largest, |old| old.max(largest)));
        }

        let newly_lost = self.detect_lost(now_micros);
        let bytes_acked = newly_acked.iter().map(|packet| packet.bytes).sum();
        let bytes_lost = newly_lost.iter().map(|packet| packet.bytes).sum();
        if !newly_acked.is_empty() {
            self.consecutive_probe_timeouts = 0;
            self.probe_not_before = None;
        }
        Ok(AckOutcome {
            newly_acked,
            newly_lost,
            largest_acked: self.largest_acked,
            bytes_acked,
            bytes_lost,
        })
    }

    pub fn detect_lost(&mut self, now_micros: u64) -> Vec<SentPacket> {
        let Some(largest_acked) = self.largest_acked else {
            return Vec::new();
        };
        let loss_delay = self.rtt.loss_delay();
        let lost_numbers: Vec<u64> = self
            .sent
            .iter()
            .filter_map(|(number, packet)| {
                let threshold_lost = number.saturating_add(self.packet_threshold) <= largest_acked;
                let time_lost = packet.sent_at_micros.saturating_add(loss_delay) <= now_micros;
                (threshold_lost || time_lost).then_some(*number)
            })
            .collect();
        lost_numbers
            .into_iter()
            .filter_map(|number| self.sent.remove(&number))
            .collect()
    }

    pub fn next_deadline(&self) -> Option<u64> {
        let earliest_loss = self
            .largest_acked
            .and_then(|_| self.sent.values().map(|packet| packet.sent_at_micros).min())
            .map(|sent| sent.saturating_add(self.rtt.loss_delay()));
        let last_ack_eliciting = self
            .sent
            .values()
            .map(|packet| packet.sent_at_micros)
            .max();
        let probe = last_ack_eliciting.map(|sent| {
            sent.saturating_add(
                self.rtt
                    .probe_timeout(self.consecutive_probe_timeouts),
            )
        });
        match (earliest_loss, probe) {
            (Some(loss), Some(probe)) => Some(loss.min(probe)),
            (Some(loss), None) => Some(loss),
            (None, Some(probe)) => Some(probe),
            (None, None) => None,
        }
    }

    /// Returns true once per timeout generation. A polling driver cannot emit
    /// multiple probes for one expired deadline.
    pub fn take_probe(&mut self, now_micros: u64) -> bool {
        let Some(last_ack_eliciting) = self
            .sent
            .values()
            .map(|packet| packet.sent_at_micros)
            .max()
        else {
            return false;
        };
        let timeout = self.rtt.probe_timeout(self.consecutive_probe_timeouts);
        let deadline = last_ack_eliciting
            .saturating_add(timeout)
            .max(self.probe_not_before.unwrap_or(0));
        if deadline > now_micros {
            return false;
        }
        self.consecutive_probe_timeouts = self.consecutive_probe_timeouts.saturating_add(1);
        self.probe_not_before = Some(
            now_micros.saturating_add(
                self.rtt
                    .probe_timeout(self.consecutive_probe_timeouts),
            ),
        );
        true
    }

    pub fn in_flight_packets(&self) -> usize {
        self.sent.len()
    }

    pub fn in_flight_bytes(&self) -> usize {
        self.sent.values().map(|packet| packet.bytes).sum()
    }

    pub fn rtt(&self) -> &RttEstimator {
        &self.rtt
    }

    pub fn sent_packet(&self, packet_number: u64) -> Option<&SentPacket> {
        self.sent.get(&packet_number)
    }
}

fn validate_ack_ranges(ranges: &[Range<u64>]) -> Result<()> {
    let mut previous_end = 0;
    for range in ranges {
        if range.start >= range.end || range.start < previous_end {
            return Err(ProtocolError::InvalidRange {
                start: range.start,
                end: range.end,
            });
        }
        previous_end = range.end;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packet(number: u64, sent_at: u64) -> SentPacket {
        SentPacket {
            packet_number: number,
            sent_at_micros: sent_at,
            bytes: 100,
            ack_eliciting: true,
            frames: vec![SentFrame::Control {
                key: format!("ping-{number}"),
            }],
            probe: false,
        }
    }

    #[test]
    fn packet_threshold_marks_only_in_flight_packets() {
        let mut recovery = LossRecovery::new(100_000);
        for number in 0..6 {
            recovery.on_packet_sent(packet(number, number * 10)).unwrap();
        }
        let outcome = recovery
            .on_ack(
                &AckFrame {
                    delay_micros: 0,
                    ranges: vec![4..6],
                },
                100,
            )
            .unwrap();
        let lost: Vec<u64> = outcome
            .newly_lost
            .iter()
            .map(|packet| packet.packet_number)
            .collect();
        assert_eq!(lost, vec![0, 1, 2]);
        assert_eq!(recovery.in_flight_packets(), 1);
    }

    #[test]
    fn late_ack_settles_packet_before_loss_scan() {
        let mut recovery = LossRecovery::new(100_000);
        for number in 0..5 {
            recovery.on_packet_sent(packet(number, number * 10)).unwrap();
        }
        let outcome = recovery
            .on_ack(
                &AckFrame {
                    delay_micros: 0,
                    ranges: vec![0..1, 4..5],
                },
                100,
            )
            .unwrap();
        assert!(outcome
            .newly_acked
            .iter()
            .any(|packet| packet.packet_number == 0));
        assert!(!outcome
            .newly_lost
            .iter()
            .any(|packet| packet.packet_number == 0));
    }
}
