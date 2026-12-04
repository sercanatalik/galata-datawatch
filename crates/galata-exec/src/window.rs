//! **Each strategy's own view of a shared real account** (`strategy-window`,
//! tasks 7.1 to 7.3).
//!
//! ```text
//!   the venue's fill history (rebuild) --+
//!   the account window: fills ----------+--> by cloid --> algo # --> strategy
//!   (dedup by trade id)                                       |
//!                                                             v
//!   each strategy's positions, at its own average cost   --> published
//!   the account window: positions --> sum of strategies == venue ? --> mismatched
//! ```
//!
//! A fill whose order bears no algo's client id is **no algo's**: it is held
//! apart, and its coin's strategies no longer sum to the venue's position,
//! so the coin is mismatched until they do again.
//!
//! The venue's positions and its fills arrive apart, in either order, so
//! after every fill the two disagree for a moment. A coin is called
//! mismatched only once they have disagreed for [`SETTLE_MS`]: until
//! 2026-12-04 it was called so at once, and an algo's next order after its
//! own fill was refused.
//!
//! The fold is galata-exec's own, kept small: position and average entry per
//! strategy and coin. Realised PnL, fees and funding by strategy are
//! galata-markets' drill-down's, which folds the same fills.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use galata_wire::Side;
use galata_wire::algo_id::AlgoId;
use galata_wire::exec::window::{StrategyFill, StrategyPosition};
use rust_decimal::Decimal;

/// One fill as galata-exec reads it, from the venue or the account window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillIn {
    /// The coin.
    pub coin: String,
    /// Its side.
    pub side: Side,
    /// How much.
    pub size: Decimal,
    /// At what price.
    pub price: Decimal,
    /// The venue's order id.
    pub order_id: String,
    /// The order's client id, where known.
    pub cloid: Option<String>,
    /// The venue's trade id.
    pub trade_id: String,
    /// When, in ms.
    pub time_ms: u64,
    /// Its fee.
    pub fee: Option<Decimal>,
}

/// A position and its average entry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Held {
    /// Signed size.
    pub size: Decimal,
    /// Average entry of what is held.
    pub entry: Decimal,
}

impl Held {
    /// Take a fill of `signed` size at `price`.
    fn take(&mut self, signed: Decimal, price: Decimal) {
        let before = self.size;
        let after = before + signed;
        if before.is_zero() || before.is_sign_positive() == signed.is_sign_positive() {
            // Opening or adding: the average moves.
            let total = before.abs() + signed.abs();
            if !total.is_zero() {
                self.entry = (before.abs() * self.entry + signed.abs() * price) / total;
            }
        } else if after.is_zero() {
            self.entry = Decimal::ZERO;
        } else if after.is_sign_positive() != before.is_sign_positive() {
            // Through zero: what remains was opened at this price.
            self.entry = price;
        }
        self.size = after;
    }
}

/// The strategy no algo placed: what a hand order on the account is held
/// under.
pub const NO_ALGO: &str = "";

/// How long a coin's strategies and the venue's position may disagree before
/// the coin is mismatched: the time a fill and the position it made take to
/// both arrive.
pub const SETTLE_MS: u64 = 5_000;

/// **One account's window.**
#[derive(Debug, Clone, Default)]
pub struct Window {
    /// By strategy (or [`NO_ALGO`]), by coin.
    held: BTreeMap<String, BTreeMap<String, Held>>,
    seen: HashSet<String>,
    /// Each order's client id, by the venue's order id.
    cloid_of: HashMap<String, String>,
    /// Whether the history has been rebuilt since the start.
    pub rebuilt: bool,
    /// Coins whose strategies do not sum to the venue's position.
    pub mismatched: BTreeSet<String>,
    /// The venue's positions as last stated, by coin; none before the first.
    venue: Option<BTreeMap<String, Decimal>>,
    /// Since when each coin's strategies have not summed to the venue's.
    differs: BTreeMap<String, u64>,
    /// The coins of no algo's fills seen, with when.
    pub no_algo: BTreeMap<String, u64>,
    /// When the account window last delivered, in ms.
    pub last_frame_ms: Option<u64>,
}

impl Window {
    /// Learn an order's client id.
    pub fn learn(&mut self, order_id: &str, cloid: &str) {
        self.cloid_of
            .insert(order_id.to_string(), cloid.to_string());
    }

    /// The client id of an order, where known.
    pub fn cloid_of(&self, order_id: &str) -> Option<&str> {
        self.cloid_of.get(order_id).map(String::as_str)
    }

    /// **Take one fill**, once: the strategy it is, by `strategy_of` its
    /// client id. `None` where it was already taken; the published fill and
    /// its strategy otherwise (`None` for no algo's).
    pub fn take(
        &mut self,
        fill: FillIn,
        strategy_of: impl Fn(&str) -> Option<String>,
    ) -> Option<(Option<String>, StrategyFill)> {
        if !self.seen.insert(fill.trade_id.clone()) {
            return None;
        }
        let cloid = fill
            .cloid
            .clone()
            .or_else(|| self.cloid_of(&fill.order_id).map(str::to_string));
        if let Some(c) = &cloid {
            self.learn(&fill.order_id, c);
        }
        let strategy = cloid.as_deref().and_then(&strategy_of);
        let signed = match fill.side {
            Side::Bid => fill.size,
            Side::Ask => -fill.size,
        };
        let key = strategy.clone().unwrap_or_else(|| NO_ALGO.to_string());
        if strategy.is_none() {
            self.no_algo.insert(fill.coin.clone(), fill.time_ms);
        }
        self.held
            .entry(key)
            .or_default()
            .entry(fill.coin.clone())
            .or_default()
            .take(signed, fill.price);
        Some((
            strategy,
            StrategyFill {
                coin: fill.coin,
                side: fill.side,
                size: fill.size,
                price: fill.price,
                cloid: cloid.unwrap_or_default(),
                order_id: fill.order_id,
                trade_id: fill.trade_id,
                time_ms: fill.time_ms,
                fee: fill.fee,
            },
        ))
    }

    /// A strategy's positions, none where flat.
    pub fn positions(&self, strategy: &str) -> Vec<StrategyPosition> {
        self.held
            .get(strategy)
            .into_iter()
            .flatten()
            .filter(|(_, h)| !h.size.is_zero())
            .map(|(coin, h)| StrategyPosition {
                coin: coin.clone(),
                size: h.size.normalize(),
                entry_price: h.entry.round_dp(8).normalize(),
            })
            .collect()
    }

    /// Every strategy holding or having held a position.
    pub fn strategies(&self) -> Vec<String> {
        self.held
            .keys()
            .filter(|s| s.as_str() != NO_ALGO)
            .cloned()
            .collect()
    }

    /// **The venue's positions, stated**: kept, and reconciled with.
    /// Whether the mismatched set changed.
    pub fn venue_holds(&mut self, venue: BTreeMap<String, Decimal>, now_ms: u64) -> bool {
        self.venue = Some(venue);
        self.reconcile(now_ms)
    }

    /// **Reconcile with the venue's positions as last stated** by coin: a
    /// coin is mismatched once its strategies' sizes, no algo's excluded,
    /// have not summed to the venue's for [`SETTLE_MS`], and no longer as
    /// soon as they do. Called at each statement of the venue's positions,
    /// after each fill and on a tick. Whether the set changed.
    pub fn reconcile(&mut self, now_ms: u64) -> bool {
        let Some(venue) = &self.venue else {
            return false;
        };
        let mut sums: BTreeMap<String, Decimal> = BTreeMap::new();
        for (strategy, coins) in &self.held {
            for (coin, h) in coins {
                // No algo's fills move the venue's position and no
                // strategy's: a coin with any is mismatched until a hand
                // order undoes it.
                if strategy.as_str() != NO_ALGO {
                    *sums.entry(coin.clone()).or_default() += h.size;
                }
            }
        }
        let coins: BTreeSet<&String> = sums.keys().chain(venue.keys()).collect();
        let differs: BTreeMap<String, u64> = coins
            .into_iter()
            .filter(|c| {
                sums.get(*c).copied().unwrap_or_default()
                    != venue.get(*c).copied().unwrap_or_default()
            })
            .map(|c| (c.clone(), self.differs.get(c).copied().unwrap_or(now_ms)))
            .collect();
        let mismatched: BTreeSet<String> = differs
            .iter()
            .filter(|(_, since)| now_ms.saturating_sub(**since) >= SETTLE_MS)
            .map(|(c, _)| c.clone())
            .collect();
        self.differs = differs;
        let changed = mismatched != self.mismatched;
        self.mismatched = mismatched;
        changed
    }
}

/// The strategy an algo client id names, by its number.
pub fn strategy_by_number(
    numbers: &BTreeMap<String, u16>,
) -> impl Fn(&str) -> Option<String> + use<> {
    let by: BTreeMap<u16, String> = numbers.iter().map(|(s, n)| (*n, s.clone())).collect();
    move |cloid| {
        let id = AlgoId::decode(cloid)?;
        by.get(&id.number).cloned()
    }
}

/// The fills the venue keeps for an address: its most recent 10,000.
pub const VENUE_FILLS_KEPT: usize = 10_000;

/// A venue fill (`userFillsByTime`) as galata-exec reads it.
pub fn venue_fill(f: &serde_json::Value) -> Option<FillIn> {
    Some(FillIn {
        coin: f["coin"].as_str()?.to_string(),
        side: match f["side"].as_str()? {
            "B" => Side::Bid,
            "A" => Side::Ask,
            _ => return None,
        },
        size: f["sz"].as_str()?.parse().ok()?,
        price: f["px"].as_str()?.parse().ok()?,
        order_id: f["oid"].as_u64()?.to_string(),
        cloid: f["cloid"].as_str().map(str::to_string),
        trade_id: f["tid"].as_u64()?.to_string(),
        time_ms: f["time"].as_u64()?,
        fee: f["fee"].as_str().and_then(|x| x.parse().ok()),
    })
}

/// **Rebuild from the venue's own history of `sub`** since `from_ms` (0, its
/// whole history), oldest first, paged by time. Refused, leaving the window unbuilt, when the history reaches
/// what the venue keeps: older fills are no longer the venue's to give.
pub async fn rebuild<V: crate::venue::Venue>(
    venue: &V,
    sub: crate::sign::Address,
    window: &mut Window,
    strategy_of: impl Fn(&str) -> Option<String>,
    from_ms: u64,
) -> Result<usize, String> {
    let mut from = from_ms;
    let mut taken = 0usize;
    loop {
        let page = venue
            .info(serde_json::json!({
                "type": "userFillsByTime", "user": sub.text(),
                "startTime": from, "aggregateByTime": false,
            }))
            .await
            .map_err(|e| e.to_string())?;
        let mut fills: Vec<FillIn> = page
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(venue_fill)
            .collect();
        fills.sort_by_key(|f| (f.time_ms, f.trade_id.clone()));
        let n = fills.len();
        let last = fills.last().map(|f| f.time_ms);
        for f in fills {
            if window.take(f, &strategy_of).is_some() {
                taken += 1;
            }
        }
        if taken >= VENUE_FILLS_KEPT {
            window.rebuilt = false;
            return Err(format!(
                "the account has {taken} fills or more, all the venue keeps: its history \
                 is no longer the venue's to give, and the window is not rebuilt"
            ));
        }
        match last {
            Some(t) if n >= 2_000 => from = t + 1,
            _ => break,
        }
    }
    window.rebuilt = true;
    Ok(taken)
}

/// **A fill from the account window**, as galata-exec reads it.
pub fn account_fill(f: &galata_wire::Fill) -> FillIn {
    FillIn {
        coin: crate::exec::Assets::coin(&f.market, f.dex.as_deref()),
        side: f.side,
        size: f.size,
        price: f.price,
        order_id: f.order_id.clone(),
        cloid: None,
        trade_id: f.trade_id.clone(),
        time_ms: 0,
        fee: f.fee,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn d(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    fn fill(tid: &str, cloid: Option<&str>, side: Side, size: &str, price: &str) -> FillIn {
        FillIn {
            coin: "BTC".into(),
            side,
            size: d(size),
            price: d(price),
            order_id: format!("o{tid}"),
            cloid: cloid.map(str::to_string),
            trade_id: tid.into(),
            time_ms: 1,
            fee: None,
        }
    }

    fn numbers() -> BTreeMap<String, u16> {
        BTreeMap::from([("s1".to_string(), 7), ("s2".to_string(), 8)])
    }

    fn c(n: u16) -> String {
        AlgoId {
            number: n,
            run: 1,
            seq: 1,
        }
        .to_cloid()
    }

    #[test]
    fn two_algos_on_one_coin_each_hold_their_own_and_the_venue_their_sum() {
        let mut w = Window::default();
        let of = strategy_by_number(&numbers());
        w.take(fill("1", Some(&c(7)), Side::Bid, "2", "90000"), &of)
            .unwrap();
        w.take(fill("2", Some(&c(8)), Side::Ask, "1.5", "91000"), &of)
            .unwrap();
        assert_eq!(w.positions("s1")[0].size, d("2"));
        assert_eq!(w.positions("s2")[0].size, d("-1.5"));
        let venue = BTreeMap::from([("BTC".to_string(), d("0.5"))]);
        w.venue_holds(venue, 0);
        w.reconcile(SETTLE_MS);
        assert!(w.mismatched.is_empty());
    }

    #[test]
    fn a_fill_is_taken_once_and_its_strategy_found_through_its_order() {
        let mut w = Window::default();
        let of = strategy_by_number(&numbers());
        w.learn("o1", &c(7));
        let (strategy, published) = w.take(fill("1", None, Side::Bid, "1", "100"), &of).unwrap();
        assert_eq!(strategy.as_deref(), Some("s1"));
        assert_eq!(published.cloid, c(7));
        assert!(
            w.take(fill("1", None, Side::Bid, "1", "100"), &of)
                .is_none()
        );
        assert_eq!(w.positions("s1")[0].size, d("1"));
    }

    #[test]
    fn the_average_entry_is_the_strategys_own() {
        let mut w = Window::default();
        let of = strategy_by_number(&numbers());
        w.take(fill("1", Some(&c(7)), Side::Bid, "1", "100"), &of);
        w.take(fill("2", Some(&c(7)), Side::Bid, "1", "200"), &of);
        assert_eq!(w.positions("s1")[0].entry_price, d("150"));
        w.take(fill("3", Some(&c(7)), Side::Ask, "1", "300"), &of);
        assert_eq!(
            w.positions("s1")[0].entry_price,
            d("150"),
            "a reduction keeps it"
        );
        w.take(fill("4", Some(&c(7)), Side::Ask, "3", "250"), &of);
        let p = &w.positions("s1")[0];
        assert_eq!((p.size, p.entry_price), (d("-2"), d("250")), "through zero");
        w.take(fill("5", Some(&c(7)), Side::Bid, "2", "1"), &of);
        assert!(w.positions("s1").is_empty(), "flat");
    }

    #[tokio::test]
    async fn a_rebuild_takes_the_venues_history_once_and_refuses_beyond_what_it_keeps() {
        let v = crate::standin::Standin::default();
        let sub = crate::sign::Address([0x22; 20]);
        v.with(|s| {
            s.fills.insert(
                sub.text(),
                vec![
                    serde_json::json!({"coin": "BTC", "side": "B", "sz": "2", "px": "100",
                        "oid": 1, "cloid": c(7), "tid": 11, "time": 5, "fee": "0.1"}),
                    serde_json::json!({"coin": "BTC", "side": "A", "sz": "1", "px": "110",
                        "oid": 2, "cloid": c(8), "tid": 12, "time": 6, "fee": "0.1"}),
                ],
            )
        });
        let mut w = Window::default();
        let n = rebuild(&v, sub, &mut w, strategy_by_number(&numbers()), 0)
            .await
            .unwrap();
        assert_eq!(n, 2);
        assert!(w.rebuilt);
        assert_eq!(w.positions("s1")[0].size, d("2"));
        assert_eq!(w.positions("s2")[0].size, d("-1"));
    }

    #[tokio::test]
    async fn books_started_after_a_hand_close_hold_nothing_and_match_a_flat_venue() {
        // 2026-12-03: s1 short, closed by hand (no client id), the venue flat;
        // the window mismatched until its books were started after it.
        let v = crate::standin::Standin::default();
        let sub = crate::sign::Address([0x22; 20]);
        v.with(|s| {
            s.fills.insert(
                sub.text(),
                vec![
                    serde_json::json!({"coin": "BTC", "side": "A", "sz": "1", "px": "100",
                        "oid": 1, "cloid": c(7), "tid": 11, "time": 5, "fee": "0.1"}),
                    serde_json::json!({"coin": "BTC", "side": "B", "sz": "1", "px": "101",
                        "oid": 2, "cloid": null, "tid": 12, "time": 6, "fee": "0.1"}),
                ],
            )
        });
        let flat = BTreeMap::new();
        let mut whole = Window::default();
        rebuild(&v, sub, &mut whole, strategy_by_number(&numbers()), 0)
            .await
            .unwrap();
        whole.venue_holds(flat.clone(), 0);
        whole.reconcile(SETTLE_MS);
        assert!(
            whole.mismatched.contains("BTC"),
            "its whole history: mismatched"
        );
        let mut fresh = Window::default();
        let n = rebuild(&v, sub, &mut fresh, strategy_by_number(&numbers()), 7)
            .await
            .unwrap();
        assert_eq!(n, 0, "no fill since its books started");
        assert!(fresh.rebuilt);
        assert!(fresh.positions("s1").is_empty());
        fresh.venue_holds(flat, 0);
        fresh.reconcile(SETTLE_MS);
        assert!(fresh.mismatched.is_empty());
    }

    #[test]
    fn a_hand_order_is_no_algos_and_mismatches_its_coin_until_undone() {
        let mut w = Window::default();
        let of = strategy_by_number(&numbers());
        let (strategy, _) = w
            .take(fill("1", None, Side::Bid, "0.1", "3000"), &of)
            .unwrap();
        assert_eq!(strategy, None);
        assert!(w.no_algo.contains_key("BTC"));
        assert!(!w.venue_holds(BTreeMap::from([("BTC".to_string(), d("0.1"))]), 0));
        assert!(w.reconcile(SETTLE_MS), "once it has lasted");
        assert_eq!(w.mismatched, BTreeSet::from(["BTC".to_string()]));
        // Closed by hand: the venue is flat, as its strategies are. Matched
        // again at once, with no wait.
        w.take(fill("2", None, Side::Ask, "0.1", "3000"), &of);
        assert!(w.venue_holds(BTreeMap::new(), SETTLE_MS + 1));
        assert!(w.mismatched.is_empty());
    }

    #[test]
    fn a_fill_and_the_position_it_made_may_arrive_apart_in_either_order() {
        // 2026-12-04: the venue's new position arrived before the fill that
        // made it; the coin was called mismatched at once and stayed so
        // until the next statement, and the algo's next order was refused.
        let of = strategy_by_number(&numbers());
        let held = |size: &str| BTreeMap::from([("BTC".to_string(), d(size))]);
        // The position first, then its fill.
        let mut w = Window::default();
        assert!(!w.venue_holds(held("0.1"), 1_000));
        assert!(
            w.mismatched.is_empty(),
            "not yet: it may be a fill on its way"
        );
        w.take(fill("1", Some(&c(7)), Side::Bid, "0.1", "3000"), &of);
        assert!(!w.reconcile(1_200));
        assert!(
            !w.reconcile(1_000 + SETTLE_MS * 2),
            "they agree: never mismatched"
        );
        // The fill first, then its position.
        let mut w = Window::default();
        w.venue_holds(BTreeMap::new(), 0);
        w.take(fill("1", Some(&c(7)), Side::Bid, "0.1", "3000"), &of);
        assert!(!w.reconcile(1_000));
        assert!(!w.venue_holds(held("0.1"), 1_300));
        assert!(!w.reconcile(1_000 + SETTLE_MS * 2));
        // A difference that lasts is a mismatch, and a later one starts its
        // own wait.
        let mut w = Window::default();
        w.venue_holds(held("0.1"), 1_000);
        assert!(!w.reconcile(1_000 + SETTLE_MS - 1));
        assert!(w.reconcile(1_000 + SETTLE_MS));
        assert!(w.mismatched.contains("BTC"));
    }
}
