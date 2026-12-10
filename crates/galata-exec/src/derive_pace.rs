//! **Pacing galata-exec's Derive requests** (`add-derive-algo-execution`,
//! task 7.7, design D10): within its declared share of the wallet's
//! budgets, and within the venue's per-instrument budget.
//!
//! ```text
//!   waiting: cancels, then renewals, then new orders, oldest first in each
//!        |
//!        +-- its instrument's bucket ready? the wallet's matching bucket ready?
//!        |        yes -> sent, a token taken from each
//!        +-- a renewal or new order waiting past max_wait_secs
//!                 -> refused as rate-limited, never sent late
//!   a cancel waits as long as it must: sent late, it still only removes
//! ```
//!
//! The budget is the wallet's, shared with the ledger, margin and the
//! owner's own trading (D10), so galata-exec's buckets run at its share of
//! the venue's. The venue's figures are the reference ones Derive publishes,
//! which differ by deployment; a higher tier changes only these constants.
//! The guard's `cancel_all` has a venue budget of its own and is not paced
//! here.
//!
//! Times are passed in, so the tests run on a clock of their own.

use std::collections::BTreeMap;

/// The wallet's matching budget (orders, replacements, cancels): requests a
/// second, and its burst.
pub const MATCHING_PER_SEC: f64 = 1.0;
/// The matching budget's burst.
pub const MATCHING_BURST: f64 = 5.0;
/// The wallet's non-matching budget (every other private request).
pub const NON_MATCHING_PER_SEC: f64 = 5.0;
/// The non-matching budget's burst.
pub const NON_MATCHING_BURST: f64 = 5.0;
/// Each instrument's budget, requests a second.
pub const INSTRUMENT_PER_SEC: f64 = 1.0;
/// Each instrument's burst.
pub const INSTRUMENT_BURST: f64 = 5.0;

/// **A token bucket**: `capacity` tokens, refilled at a rate.
#[derive(Debug, Clone, PartialEq)]
pub struct Bucket {
    per_ms: f64,
    capacity: f64,
    tokens: f64,
    at_ms: u64,
}

impl Bucket {
    /// A full bucket at `now_ms`, refilled at `per_sec` up to `capacity`
    /// (at least one, so one request can always go).
    pub fn new(per_sec: f64, capacity: f64, now_ms: u64) -> Bucket {
        let capacity = capacity.max(1.0);
        Bucket {
            per_ms: per_sec / 1000.0,
            capacity,
            tokens: capacity,
            at_ms: now_ms,
        }
    }

    /// A bucket at `share` of a budget's rate and burst.
    pub fn share(per_sec: f64, burst: f64, share: f64, now_ms: u64) -> Bucket {
        Bucket::new(per_sec * share, burst * share, now_ms)
    }

    fn refill(&mut self, now_ms: u64) {
        if now_ms > self.at_ms {
            let earned = (now_ms - self.at_ms) as f64 * self.per_ms;
            self.tokens = (self.tokens + earned).min(self.capacity);
            self.at_ms = now_ms;
        }
    }

    /// When the next request can go, at or after `now_ms`.
    pub fn ready_at(&mut self, now_ms: u64) -> u64 {
        self.refill(now_ms);
        // A token earned in steps of a millisecond adds up to a hair under
        // one in floating point.
        if self.tokens >= 1.0 - 1e-9 {
            now_ms
        } else if self.per_ms <= 0.0 {
            u64::MAX
        } else {
            now_ms + ((1.0 - self.tokens) / self.per_ms).ceil() as u64
        }
    }

    /// Take a token, where one is there at `now_ms`.
    pub fn try_take(&mut self, now_ms: u64) -> bool {
        if self.ready_at(now_ms) == now_ms {
            self.tokens = (self.tokens - 1.0).max(0.0);
            true
        } else {
            false
        }
    }
}

/// **What a request is**, in the order requests are sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// A cancel: first, and never refused for waiting.
    Cancel,
    /// A renewal of a resting order: ahead of new orders, so they cannot
    /// starve it.
    Renewal,
    /// A new order.
    New,
}

impl std::fmt::Display for Kind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Kind::Cancel => "a cancel",
            Kind::Renewal => "a renewal",
            Kind::New => "a new order",
        })
    }
}

/// A request waiting for budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Waiting<T> {
    /// What it is.
    pub kind: Kind,
    /// Its instrument, by the venue's name.
    pub instrument: String,
    /// When it began to wait, ms.
    pub queued_ms: u64,
    /// The request.
    pub item: T,
    order: u64,
}

/// **A request refused for waiting past the bound.**
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "rate-limited: {kind} for {instrument} waited {waited_ms} ms for the wallet's budget, past \
     max_wait_secs ({bound_ms} ms); refused, not sent late"
)]
pub struct RateLimited {
    /// What it was.
    pub kind: Kind,
    /// Its instrument.
    pub instrument: String,
    /// How long it waited.
    pub waited_ms: u64,
    /// The bound.
    pub bound_ms: u64,
}

/// **galata-exec's Derive requests, paced.**
#[derive(Debug)]
pub struct Pacer<T> {
    matching: Bucket,
    reads: Bucket,
    instruments: BTreeMap<String, Bucket>,
    max_wait_ms: u64,
    waiting: Vec<Waiting<T>>,
    arrivals: u64,
}

impl<T> Pacer<T> {
    /// A pacer at `matching_share` of the wallet's matching budget and
    /// `exec_share` of its non-matching one, refusing a renewal or new order
    /// that waits more than `max_wait_secs`.
    pub fn new(matching_share: f64, exec_share: f64, max_wait_secs: u64, now_ms: u64) -> Pacer<T> {
        Pacer {
            matching: Bucket::share(MATCHING_PER_SEC, MATCHING_BURST, matching_share, now_ms),
            reads: Bucket::share(NON_MATCHING_PER_SEC, NON_MATCHING_BURST, exec_share, now_ms),
            instruments: BTreeMap::new(),
            max_wait_ms: max_wait_secs * 1000,
            waiting: Vec::new(),
            arrivals: 0,
        }
    }

    /// **Queue a request** at `now_ms`.
    pub fn push(&mut self, kind: Kind, instrument: &str, item: T, now_ms: u64) {
        self.arrivals += 1;
        self.waiting.push(Waiting {
            kind,
            instrument: instrument.to_string(),
            queued_ms: now_ms,
            item,
            order: self.arrivals,
        });
    }

    /// How many wait.
    pub fn len(&self) -> usize {
        self.waiting.len()
    }

    /// Whether none waits.
    pub fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    fn instrument(&mut self, name: &str, now_ms: u64) -> &mut Bucket {
        self.instruments
            .entry(name.to_string())
            .or_insert_with(|| Bucket::new(INSTRUMENT_PER_SEC, INSTRUMENT_BURST, now_ms))
    }

    /// **Refuse every renewal and new order that has waited past the
    /// bound** by `now_ms`. Cancels are never refused for waiting.
    pub fn overdue(&mut self, now_ms: u64) -> Vec<(Waiting<T>, RateLimited)> {
        let bound = self.max_wait_ms;
        let (late, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|w| w.kind != Kind::Cancel && now_ms.saturating_sub(w.queued_ms) > bound);
        self.waiting = kept;
        late.into_iter()
            .map(|w| {
                let refusal = RateLimited {
                    kind: w.kind,
                    instrument: w.instrument.clone(),
                    waited_ms: now_ms - w.queued_ms,
                    bound_ms: bound,
                };
                (w, refusal)
            })
            .collect()
    }

    /// **The next request to send at `now_ms`**, its tokens taken: the
    /// first, in the order cancels, renewals, new orders and then arrival,
    /// whose instrument has budget, while the wallet's matching budget has
    /// any. `None` where nothing can go yet.
    pub fn next(&mut self, now_ms: u64) -> Option<Waiting<T>> {
        if self.matching.ready_at(now_ms) > now_ms {
            return None;
        }
        let mut order: Vec<usize> = (0..self.waiting.len()).collect();
        order.sort_by_key(|&i| (self.waiting[i].kind, self.waiting[i].order));
        let chosen = order.into_iter().find(|&i| {
            let name = self.waiting[i].instrument.clone();
            self.instrument(&name, now_ms).ready_at(now_ms) == now_ms
        })?;
        let w = self.waiting.remove(chosen);
        self.matching.try_take(now_ms);
        self.instrument(&w.instrument, now_ms).try_take(now_ms);
        Some(w)
    }

    /// When the next request could go, at or after `now_ms`; `None` where
    /// none waits.
    pub fn ready_at(&mut self, now_ms: u64) -> Option<u64> {
        let wallet = self.matching.ready_at(now_ms);
        let names: Vec<String> = self.waiting.iter().map(|w| w.instrument.clone()).collect();
        names
            .iter()
            .map(|n| self.instrument(n, now_ms).ready_at(now_ms))
            .min()
            .map(|instrument| instrument.max(wallet))
    }

    /// **Take a token for a read** (a non-matching request) at `now_ms`:
    /// `Err` with when one will be there.
    pub fn read(&mut self, now_ms: u64) -> Result<(), u64> {
        if self.reads.try_take(now_ms) {
            Ok(())
        } else {
            Err(self.reads.ready_at(now_ms))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: u64 = 1_796_000_000_000;

    fn drained(p: &mut Pacer<&'static str>, leave: f64) {
        p.matching.tokens = leave;
    }

    /// derive-execution, "A cancel and a new order together".
    #[test]
    fn with_room_for_one_the_cancel_goes_first() {
        let mut p = Pacer::new(0.5, 0.5, 5, T0);
        drained(&mut p, 1.0);
        p.push(Kind::New, "ETH-PERP", "new", T0);
        p.push(Kind::Cancel, "ETH-PERP", "cancel", T0 + 1);
        assert_eq!(p.next(T0 + 1).map(|w| w.item), Some("cancel"));
        assert_eq!(p.next(T0 + 1), None, "no room for the new order yet");
        // At half of 1 a second, refilling since T0: two seconds on.
        assert_eq!(p.ready_at(T0 + 1), Some(T0 + 2000));
        assert_eq!(p.next(T0 + 1999), None);
        assert_eq!(p.next(T0 + 2000).map(|w| w.item), Some("new"));
    }

    #[test]
    fn cancels_then_renewals_then_new_orders_each_oldest_first() {
        let mut p = Pacer::new(1.0, 0.5, 5, T0);
        p.push(Kind::New, "ETH-PERP", "new 1", T0);
        p.push(Kind::Renewal, "BTC-PERP", "renewal", T0 + 1);
        p.push(Kind::New, "SOL-PERP", "new 2", T0 + 2);
        p.push(Kind::Cancel, "HYPE-PERP", "cancel", T0 + 3);
        let sent: Vec<_> = std::iter::from_fn(|| p.next(T0 + 3).map(|w| w.item)).collect();
        assert_eq!(sent, ["cancel", "renewal", "new 1", "new 2"]);
    }

    /// The rate-limited refusal: never sent late; a cancel waits on.
    #[test]
    fn a_renewal_or_new_order_waiting_past_the_bound_is_refused_and_a_cancel_is_not() {
        let mut p = Pacer::new(0.1, 0.5, 5, T0);
        drained(&mut p, 0.0);
        p.push(Kind::New, "ETH-PERP", "new", T0);
        p.push(Kind::Renewal, "ETH-PERP", "renewal", T0);
        p.push(Kind::Cancel, "ETH-PERP", "cancel", T0);
        assert!(p.overdue(T0 + 5000).is_empty(), "at the bound, not past it");
        let late = p.overdue(T0 + 5001);
        let items: Vec<_> = late.iter().map(|(w, _)| w.item).collect();
        assert_eq!(items, ["new", "renewal"]);
        let why = late[0].1.to_string();
        assert!(
            why.starts_with("rate-limited")
                && why.contains("ETH-PERP")
                && why.contains("max_wait_secs"),
            "{why}"
        );
        // The cancel is still there, and goes once a token is.
        assert_eq!(p.len(), 1);
        assert_eq!(p.next(T0 + 10_000).map(|w| w.item), Some("cancel"));
    }

    #[test]
    fn an_instrument_out_of_budget_waits_and_another_goes_past_it() {
        let mut p = Pacer::new(1.0, 0.5, 5, T0);
        p.matching = Bucket::new(100.0, 100.0, T0);
        for _ in 0..6 {
            p.push(Kind::New, "ETH-PERP", "eth", T0);
        }
        p.push(Kind::New, "BTC-PERP", "btc", T0);
        let sent: Vec<_> = std::iter::from_fn(|| p.next(T0).map(|w| w.item)).collect();
        // ETH's burst of five, then BTC; the sixth ETH waits a second.
        assert_eq!(sent, ["eth", "eth", "eth", "eth", "eth", "btc"]);
        assert_eq!(p.ready_at(T0), Some(T0 + 1000));
    }

    #[test]
    fn a_share_of_the_matching_budget_sends_no_more_than_the_share() {
        for (share, most) in [(1.0, 14), (0.5, 7)] {
            let mut p = Pacer::new(share, 0.5, 30, T0);
            for i in 0..40 {
                p.push(
                    Kind::New,
                    if i % 2 == 0 { "ETH-PERP" } else { "BTC-PERP" },
                    "o",
                    T0,
                );
            }
            let mut sent = 0;
            for ms in (T0..T0 + 10_000).step_by(10) {
                while p.next(ms).is_some() {
                    sent += 1;
                }
            }
            // The burst plus ten seconds at the rate.
            assert_eq!(sent, most, "share {share}");
        }
    }

    #[test]
    fn reads_take_the_non_matching_share() {
        let mut p: Pacer<()> = Pacer::new(0.5, 0.2, 5, T0);
        assert_eq!(p.read(T0), Ok(()));
        // 0.2 of 5 a second is one a second, a burst of one.
        assert_eq!(p.read(T0), Err(T0 + 1000));
        assert_eq!(p.read(T0 + 1000), Ok(()));
    }
}
