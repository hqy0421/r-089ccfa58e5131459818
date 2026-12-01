use crate::error::{ProtocolError, Result};
use std::cmp::{max, min};
use std::ops::Range;

/// Sorted, disjoint half-open intervals. Adjacent intervals are coalesced.
/// The implementation favors auditable behavior over clever compression; the
/// maximum number of disjoint ranges keeps hostile sparse offsets bounded.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RangeSet {
    ranges: Vec<Range<u64>>,
    max_ranges: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InsertReport {
    pub inserted: Vec<Range<u64>>,
    pub duplicate_bytes: u64,
    pub unique_bytes: u64,
}

impl Default for RangeSet {
    fn default() -> Self {
        Self::with_limit(256)
    }
}

impl RangeSet {
    pub fn with_limit(max_ranges: usize) -> Self {
        Self {
            ranges: Vec::new(),
            max_ranges,
        }
    }

    pub fn from_ranges<I>(ranges: I, max_ranges: usize) -> Result<Self>
    where
        I: IntoIterator<Item = Range<u64>>,
    {
        let mut result = Self::with_limit(max_ranges);
        for range in ranges {
            result.insert(range)?;
        }
        Ok(result)
    }

    pub fn ranges(&self) -> &[Range<u64>] {
        &self.ranges
    }

    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    pub fn range_count(&self) -> usize {
        self.ranges.len()
    }

    pub fn unique_len(&self) -> u64 {
        self.ranges.iter().map(|range| range.end - range.start).sum()
    }

    pub fn first_start(&self) -> Option<u64> {
        self.ranges.first().map(|range| range.start)
    }

    pub fn last_end(&self) -> Option<u64> {
        self.ranges.last().map(|range| range.end)
    }

    pub fn contains(&self, value: u64) -> bool {
        self.find_covering(value).is_some()
    }

    pub fn contains_range(&self, wanted: &Range<u64>) -> bool {
        if wanted.start == wanted.end {
            return true;
        }
        self.ranges
            .iter()
            .any(|known| known.start <= wanted.start && known.end >= wanted.end)
    }

    pub fn find_covering(&self, value: u64) -> Option<&Range<u64>> {
        let index = self
            .ranges
            .partition_point(|range| range.end <= value);
        self.ranges
            .get(index)
            .filter(|range| range.start <= value && value < range.end)
    }

    pub fn insert(&mut self, incoming: Range<u64>) -> Result<InsertReport> {
        validate(&incoming)?;
        let total = incoming.end - incoming.start;
        if total == 0 {
            return Ok(InsertReport {
                inserted: Vec::new(),
                duplicate_bytes: 0,
                unique_bytes: 0,
            });
        }

        let inserted = self.difference(incoming.clone());
        let unique_bytes = inserted.iter().map(|part| part.end - part.start).sum();
        let duplicate_bytes = total - unique_bytes;

        let first = self
            .ranges
            .partition_point(|range| range.end < incoming.start);
        let mut last = first;
        let mut merged_start = incoming.start;
        let mut merged_end = incoming.end;
        while let Some(existing) = self.ranges.get(last) {
            if existing.start > merged_end {
                break;
            }
            merged_start = min(merged_start, existing.start);
            merged_end = max(merged_end, existing.end);
            last += 1;
        }

        let prospective_count = self.ranges.len() - (last - first) + 1;
        if prospective_count > self.max_ranges {
            return Err(ProtocolError::RangeLimitExceeded);
        }
        self.ranges
            .splice(first..last, std::iter::once(merged_start..merged_end));
        debug_assert!(self.invariants_hold());
        Ok(InsertReport {
            inserted,
            duplicate_bytes,
            unique_bytes,
        })
    }

    /// Returns parts of `wanted` that are not already present.
    pub fn difference(&self, wanted: Range<u64>) -> Vec<Range<u64>> {
        if wanted.start >= wanted.end {
            return Vec::new();
        }
        let mut cursor = wanted.start;
        let mut missing = Vec::new();
        for known in self
            .ranges
            .iter()
            .skip_while(|known| known.end <= wanted.start)
            .take_while(|known| known.start < wanted.end)
        {
            if cursor < known.start {
                missing.push(cursor..min(known.start, wanted.end));
            }
            cursor = max(cursor, known.end);
            if cursor >= wanted.end {
                break;
            }
        }
        if cursor < wanted.end {
            missing.push(cursor..wanted.end);
        }
        missing
    }

    /// Removes a range and returns the bytes that really were present.
    pub fn remove(&mut self, removed: Range<u64>) -> Result<Vec<Range<u64>>> {
        validate(&removed)?;
        if removed.start == removed.end {
            return Ok(Vec::new());
        }
        let mut retained = Vec::with_capacity(self.ranges.len() + 1);
        let mut actually_removed = Vec::new();
        for known in self.ranges.drain(..) {
            if known.end <= removed.start || known.start >= removed.end {
                retained.push(known);
                continue;
            }
            let overlap_start = max(known.start, removed.start);
            let overlap_end = min(known.end, removed.end);
            actually_removed.push(overlap_start..overlap_end);
            if known.start < overlap_start {
                retained.push(known.start..overlap_start);
            }
            if overlap_end < known.end {
                retained.push(overlap_end..known.end);
            }
        }
        if retained.len() > self.max_ranges {
            return Err(ProtocolError::RangeLimitExceeded);
        }
        self.ranges = retained;
        debug_assert!(self.invariants_hold());
        Ok(actually_removed)
    }

    pub fn take_prefix(&mut self, start: u64) -> Option<Range<u64>> {
        let index = self
            .ranges
            .iter()
            .position(|range| range.start <= start && start < range.end)?;
        let end = self.ranges[index].end;
        if self.ranges[index].start < start {
            self.ranges[index].end = start;
            Some(start..end)
        } else {
            Some(self.ranges.remove(index))
        }
    }

    pub fn intersection(&self, wanted: Range<u64>) -> Vec<Range<u64>> {
        if wanted.start >= wanted.end {
            return Vec::new();
        }
        self.ranges
            .iter()
            .filter_map(|known| {
                let start = max(known.start, wanted.start);
                let end = min(known.end, wanted.end);
                (start < end).then_some(start..end)
            })
            .collect()
    }

    pub fn trim_before(&mut self, floor: u64) {
        let first_kept = self.ranges.partition_point(|range| range.end <= floor);
        self.ranges.drain(..first_kept);
        if let Some(first) = self.ranges.first_mut() {
            first.start = max(first.start, floor);
        }
        self.ranges.retain(|range| range.start < range.end);
        debug_assert!(self.invariants_hold());
    }

    pub fn capped_recent(&self, maximum: usize) -> Vec<Range<u64>> {
        let start = self.ranges.len().saturating_sub(maximum);
        self.ranges[start..].to_vec()
    }

    fn invariants_hold(&self) -> bool {
        self.ranges.len() <= self.max_ranges
            && self.ranges.iter().all(|range| range.start < range.end)
            && self
                .ranges
                .windows(2)
                .all(|pair| pair[0].end < pair[1].start)
    }
}

fn validate(range: &Range<u64>) -> Result<()> {
    if range.start > range.end {
        Err(ProtocolError::InvalidRange {
            start: range.start,
            end: range.end,
        })
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_reports_only_new_bytes() {
        let mut set = RangeSet::default();
        assert_eq!(set.insert(10..20).unwrap().inserted, vec![10..20]);
        let report = set.insert(15..25).unwrap();
        assert_eq!(report.inserted, vec![20..25]);
        assert_eq!(report.unique_bytes, 5);
        assert_eq!(report.duplicate_bytes, 5);
        assert_eq!(set.ranges(), &[10..25]);
    }

    #[test]
    fn bridges_adjacent_ranges() {
        let mut set = RangeSet::default();
        set.insert(0..4).unwrap();
        set.insert(8..12).unwrap();
        set.insert(4..8).unwrap();
        assert_eq!(set.ranges(), &[0..12]);
    }

    #[test]
    fn remove_can_split() {
        let mut set = RangeSet::default();
        set.insert(0..20).unwrap();
        assert_eq!(set.remove(5..15).unwrap(), vec![5..15]);
        assert_eq!(set.ranges(), &[0..5, 15..20]);
    }

    #[test]
    fn difference_spans_multiple_holes() {
        let mut set = RangeSet::default();
        set.insert(2..4).unwrap();
        set.insert(6..8).unwrap();
        assert_eq!(set.difference(0..10), vec![0..2, 4..6, 8..10]);
    }

    #[test]
    fn enforces_sparse_range_budget_transactionally() {
        let mut set = RangeSet::with_limit(2);
        set.insert(0..1).unwrap();
        set.insert(2..3).unwrap();
        assert_eq!(set.insert(4..5), Err(ProtocolError::RangeLimitExceeded));
        assert_eq!(set.ranges(), &[0..1, 2..3]);
    }
}

