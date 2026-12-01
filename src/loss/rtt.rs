/// Integer-microsecond RTT estimator based on the familiar smoothed RTT and
/// deviation recurrence. ACK delay is bounded before subtraction so a peer
/// cannot manufacture a zero sample.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RttEstimator {
    latest: u64,
    minimum: u64,
    smoothed: u64,
    variance: u64,
    maximum_ack_delay: u64,
    initialized: bool,
}

impl RttEstimator {
    pub fn new(initial_rtt_micros: u64, maximum_ack_delay: u64) -> Self {
        let initial = initial_rtt_micros.max(1);
        Self {
            latest: initial,
            minimum: u64::MAX,
            smoothed: initial,
            variance: initial / 2,
            maximum_ack_delay,
            initialized: false,
        }
    }

    pub fn update(&mut self, raw_sample: u64, reported_ack_delay: u64) {
        let raw_sample = raw_sample.max(1);
        self.latest = raw_sample;
        self.minimum = self.minimum.min(raw_sample);
        let bounded_delay = reported_ack_delay.min(self.maximum_ack_delay);
        let adjusted = if raw_sample > self.minimum.saturating_add(bounded_delay) {
            raw_sample - bounded_delay
        } else {
            raw_sample
        };

        if !self.initialized {
            self.smoothed = adjusted;
            self.variance = adjusted / 2;
            self.initialized = true;
            return;
        }

        let deviation = self.smoothed.abs_diff(adjusted);
        self.variance = (3 * self.variance + deviation) / 4;
        self.smoothed = (7 * self.smoothed + adjusted) / 8;
    }

    pub fn latest(&self) -> u64 {
        self.latest
    }

    pub fn minimum(&self) -> Option<u64> {
        self.initialized.then_some(self.minimum)
    }

    pub fn smoothed(&self) -> u64 {
        self.smoothed
    }

    pub fn variance(&self) -> u64 {
        self.variance
    }

    pub fn loss_delay(&self) -> u64 {
        let basis = self.latest.max(self.smoothed);
        basis.saturating_add(basis / 8).max(1_000)
    }

    pub fn probe_timeout(&self, consecutive_timeouts: u32) -> u64 {
        let base = self
            .smoothed
            .saturating_add(4 * self.variance)
            .saturating_add(self.maximum_ack_delay)
            .max(1_000);
        base.saturating_mul(1_u64 << consecutive_timeouts.min(16))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ack_delay_cannot_erase_sample() {
        let mut rtt = RttEstimator::new(100_000, 25_000);
        rtt.update(10_000, 500_000);
        assert_eq!(rtt.smoothed(), 10_000);
        assert_eq!(rtt.minimum(), Some(10_000));
    }

    #[test]
    fn probe_backoff_is_bounded_and_monotonic() {
        let rtt = RttEstimator::new(100_000, 25_000);
        assert!(rtt.probe_timeout(1) > rtt.probe_timeout(0));
        assert_eq!(rtt.probe_timeout(30), rtt.probe_timeout(16));
    }
}

