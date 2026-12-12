//! **What capture spent of a venue's request budget**, counted where each
//! request is answered (`capture-request-weight`).
//!
//! The pace is planned from a request's *expected* weight before it is sent
//! ([`Walk::pause_ms`](crate::capture::walk::Walk::pause_ms)). This counts
//! what was spent after the answer, with the same declared rule
//! ([`RequestCost`](crate::venue::RequestCost)) and the rows the answer
//! carried, so the status states a figure rather than a plan.
//!
//! A request the venue refused or that failed is not weighed: what a venue
//! charges for a refusal is not stated. A refusal for pace is counted on its
//! own, with the time of the last.

use std::collections::VecDeque;

const MINUTE: i64 = 60_000_000;

/// Why a request was made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Purpose {
    /// The boot walk, before the live subscription.
    Walk,
    /// A declared width's or depth's history, filled inside the live loop.
    History,
    /// A gap published while running.
    Gap,
    /// The settle of bars closed while running.
    Settle,
    /// Reference data: listings and the like.
    Reference,
}

impl Purpose {
    const ALL: [Purpose; 5] = [
        Purpose::Walk,
        Purpose::History,
        Purpose::Gap,
        Purpose::Settle,
        Purpose::Reference,
    ];

    fn index(self) -> usize {
        self as usize
    }
}

/// The weight since start, by purpose. Their sum is the total.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ByPurpose {
    /// The boot walk.
    pub walk: u64,
    /// Declared history filled inside the live loop.
    pub history: u64,
    /// Gap fills.
    pub gap: u64,
    /// The settle.
    pub settle: u64,
    /// Reference reads.
    pub reference: u64,
}

impl ByPurpose {
    /// The total.
    pub fn total(&self) -> u64 {
        self.walk + self.history + self.gap + self.settle + self.reference
    }
}

/// The counters. One per capture process, which is one per venue.
#[derive(Debug, Default)]
pub struct Spend {
    since_start: [u64; 5],
    /// Each answered request's moment and weight, kept for two minutes.
    recent: VecDeque<(i64, u64)>,
    refusals: u64,
    last_refusal_micros: Option<i64>,
}

impl Spend {
    /// A request was answered, at `weight`.
    pub fn answered(&mut self, purpose: Purpose, weight: u64, now_micros: i64) {
        self.since_start[purpose.index()] += weight;
        self.recent.push_back((now_micros, weight));
        self.forget_before(now_micros);
    }

    /// The venue refused a request for pace.
    pub fn refused(&mut self, now_micros: i64) {
        self.refusals += 1;
        self.last_refusal_micros = Some(now_micros);
    }

    fn forget_before(&mut self, now_micros: i64) {
        let oldest = now_micros.div_euclid(MINUTE) * MINUTE - MINUTE;
        while self.recent.front().is_some_and(|(at, _)| *at < oldest) {
            self.recent.pop_front();
        }
    }

    /// The weight spent in **the last full minute** of the clock: the whole
    /// minute before the one `now_micros` is in. 0 where nothing was asked.
    pub fn last_full_minute(&self, now_micros: i64) -> u64 {
        let end = now_micros.div_euclid(MINUTE) * MINUTE;
        self.recent
            .iter()
            .filter(|(at, _)| *at >= end - MINUTE && *at < end)
            .map(|(_, weight)| *weight)
            .sum()
    }

    /// The weight since start, by purpose.
    pub fn by_purpose(&self) -> ByPurpose {
        let of = |p: Purpose| self.since_start[p.index()];
        debug_assert_eq!(Purpose::ALL.len(), self.since_start.len());
        ByPurpose {
            walk: of(Purpose::Walk),
            history: of(Purpose::History),
            gap: of(Purpose::Gap),
            settle: of(Purpose::Settle),
            reference: of(Purpose::Reference),
        }
    }

    /// Requests the venue refused for pace since start.
    pub fn refusals(&self) -> u64 {
        self.refusals
    }

    /// When the last of them was. `None` where there has been none.
    pub fn last_refusal_micros(&self) -> Option<i64> {
        self.last_refusal_micros
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venue::RequestCost;

    #[test]
    fn a_full_page_of_bars_weighs_what_the_venue_states() {
        // 20, plus one per 60 rows returned: 5,000 bars is 104.
        let cost = RequestCost {
            base: 20,
            per_rows: 60,
        };
        let mut spend = Spend::default();
        spend.answered(Purpose::History, u64::from(cost.weight(5_000)), 10 * MINUTE);
        assert_eq!(spend.by_purpose().history, 104);
        assert_eq!(spend.by_purpose().total(), 104);
    }

    #[test]
    fn a_minute_with_no_request_reads_zero() {
        let mut spend = Spend::default();
        assert_eq!(spend.last_full_minute(10 * MINUTE), 0);
        spend.answered(Purpose::Settle, 21, 10 * MINUTE + 5);
        // Still inside its own minute: the last FULL minute holds nothing.
        assert_eq!(spend.last_full_minute(10 * MINUTE + 30), 0);
        // The next minute: the one before is whole, and holds it.
        assert_eq!(spend.last_full_minute(11 * MINUTE + 1), 21);
        // Two on: nothing was asked in the minute before.
        assert_eq!(spend.last_full_minute(12 * MINUTE + 1), 0);
    }

    #[test]
    fn the_purposes_sum_to_the_total() {
        let mut spend = Spend::default();
        spend.answered(Purpose::Walk, 104, MINUTE);
        spend.answered(Purpose::History, 45, MINUTE);
        spend.answered(Purpose::Gap, 21, MINUTE);
        spend.answered(Purpose::Settle, 21, MINUTE);
        spend.answered(Purpose::Reference, 20, MINUTE);
        let by = spend.by_purpose();
        assert_eq!(
            (by.walk, by.history, by.gap, by.settle, by.reference),
            (104, 45, 21, 21, 20)
        );
        assert_eq!(by.total(), 211);
    }

    #[test]
    fn a_refusal_is_counted_with_its_time_and_weighs_nothing() {
        let mut spend = Spend::default();
        assert_eq!((spend.refusals(), spend.last_refusal_micros()), (0, None));
        spend.refused(7 * MINUTE);
        spend.refused(9 * MINUTE);
        assert_eq!(spend.refusals(), 2);
        assert_eq!(spend.last_refusal_micros(), Some(9 * MINUTE));
        assert_eq!(spend.by_purpose().total(), 0);
    }

    #[test]
    fn what_is_kept_does_not_grow_with_the_run() {
        let mut spend = Spend::default();
        for minute in 0..1_000 {
            spend.answered(Purpose::Settle, 21, minute * MINUTE);
        }
        assert!(spend.recent.len() <= 3, "{}", spend.recent.len());
        assert_eq!(spend.by_purpose().settle, 21_000);
    }
}
