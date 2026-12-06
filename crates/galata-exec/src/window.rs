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
//!
//! # A shared account (`add-exec-shared-accounts`)
//!
//! An account the owner also trades by hand has no history galata-exec could
//! attribute: most of its fills are no algo's and no client's. So it is not
//! rebuilt. It is reconciled **against its position at start**:
//!
//! ```text
//!   the venue's positions when galata-exec started  (the baseline)
//!   + every fill the account window states since, whoever placed it
//!   == the venue's position as last stated ?  --> mismatched where not
//! ```
//!
//! A mismatch there means what it means on an algo account: the venue saw a
//! fill that galata's history did not. A position opened or changed by hand
//! is not one. Restarting takes a new baseline.
//!
//! # The hand's position on an algo account (`adopt-hand-positions-on-algo-accounts`)
//!
//! Where adoption is on ([`Window::adopting`]), what the venue holds beyond
//! the strategies' positions is **the hand's**, and no mismatch:
//!
//! ```text
//!   sum of strategies + the hand's  == the venue's ?
//!        |                |                 | no, for SETTLE_MS:  mismatched
//!        |                |                 | no, for the grace:  adopted
//!        |                +-- no algo's stated fills + what was adopted
//!        +-- unchanged by an adoption, always
//! ```
//!
//! A hand fill the account window states moves the hand's position at once.
//! A difference no fill states is mismatched as before, and after the grace
//! is adopted: the hand's position takes it, and the coin is matched. No
//! order is sent. Nothing is stored: after a restart the same remainder is
//! adopted again. A fill the history missed is adopted the same way, and
//! adopted back once it is read and its strategy takes it.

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
    /// **A shared account's position at start**, by coin, and the venue's
    /// time of it. `None` on an algo account, whose history is rebuilt.
    baseline: Option<Baseline>,
    /// How long a coin may differ before the difference is adopted as the
    /// hand's, in ms; zero never adopts, and no algo's fills then mismatch
    /// their coin as they always did.
    adopt_after_ms: u64,
    /// What was adopted as the hand's and no stated fill accounts for, by
    /// coin, signed.
    adopted: BTreeMap<String, Decimal>,
    /// Each adoption since the start, oldest first, the newest
    /// [`ADOPTIONS_KEPT`].
    pub adoptions: Vec<Adoption>,
}

/// One adoption: a coin's difference taken as the hand's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Adoption {
    /// The coin.
    pub coin: String,
    /// When, in ms.
    pub at_ms: u64,
}

/// How many adoptions a window remembers.
pub const ADOPTIONS_KEPT: usize = 32;

/// What a shared account held when galata-exec started.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Baseline {
    /// Signed size, by coin; a coin left out was flat.
    held: BTreeMap<String, Decimal>,
    /// The venue's time of that statement, in ms: a fill at or before it is
    /// already in `held`.
    at_ms: u64,
}

impl Window {
    /// **A shared account's window**, from the venue's positions at start:
    /// rebuilt at once, with no history read (`strategy-window`, "A shared
    /// account needs no rebuilt history").
    pub fn shared(held: BTreeMap<String, Decimal>, at_ms: u64) -> Window {
        Window {
            baseline: Some(Baseline { held, at_ms }),
            rebuilt: true,
            ..Window::default()
        }
    }

    /// A shared account's window whose position at start could not be read:
    /// not rebuilt, so no order is taken, until [`Window::record`] is given
    /// one.
    pub fn shared_unrecorded() -> Window {
        Window {
            baseline: Some(Baseline::default()),
            ..Window::default()
        }
    }

    /// Record a shared account's position, as [`Window::shared`] would: what
    /// a window that could not be recorded at start is given once it can.
    pub fn record(&mut self, held: BTreeMap<String, Decimal>, at_ms: u64) {
        *self = Window {
            cloid_of: std::mem::take(&mut self.cloid_of),
            last_frame_ms: self.last_frame_ms,
            ..Window::shared(held, at_ms)
        };
    }

    /// **An algo account's window that adopts** what the venue holds beyond
    /// its strategies as the hand's, once it has differed for
    /// `adopt_after_ms`; zero is [`Window::default`], which never does.
    pub fn adopting(adopt_after_ms: u64) -> Window {
        Window {
            adopt_after_ms,
            ..Window::default()
        }
    }

    /// Whether this window adopts: an algo account's with a grace set.
    fn adopts(&self) -> bool {
        self.adopt_after_ms > 0 && self.baseline.is_none()
    }

    /// **The hand's position in each coin** on an adopting algo account: no
    /// algo's stated fills and what was adopted. Empty anywhere else.
    pub fn hand(&self) -> BTreeMap<String, Decimal> {
        if !self.adopts() {
            return BTreeMap::new();
        }
        let mut hand = self.adopted.clone();
        for (coin, h) in self.held.get(NO_ALGO).into_iter().flatten() {
            *hand.entry(coin.clone()).or_default() += h.size;
        }
        hand.retain(|_, size| !size.is_zero());
        hand
    }

    /// Whether this is a shared account's window.
    pub fn is_shared(&self) -> bool {
        self.baseline.is_some()
    }

    /// Whether `at_ms` is before a shared account's position was recorded:
    /// a statement from then says nothing about what has happened since.
    pub fn before_baseline(&self, at_ms: u64) -> bool {
        self.baseline.as_ref().is_some_and(|b| at_ms < b.at_ms)
    }

    /// **A shared account's own position in each coin**: what it held at
    /// start and every fill since, whoever placed it. What a client's order
    /// is checked against, and what is reconciled with the venue's.
    pub fn account_positions(&self) -> BTreeMap<String, Decimal> {
        let mut sums = self
            .baseline
            .as_ref()
            .map(|b| b.held.clone())
            .unwrap_or_default();
        for coins in self.held.values() {
            for (coin, h) in coins {
                *sums.entry(coin.clone()).or_default() += h.size;
            }
        }
        sums.retain(|_, size| !size.is_zero());
        sums
    }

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
        // A shared account's fill at or before its position was recorded is
        // already in that position: counting it would count it twice.
        if self
            .baseline
            .as_ref()
            .is_some_and(|b| fill.time_ms <= b.at_ms)
        {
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
        // On a shared account a fill placed by hand is the owner's own
        // trading: nothing to state, and no mismatch.
        if strategy.is_none() && self.baseline.is_none() {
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
    /// coin is mismatched once its strategies' sizes have not summed to the
    /// venue's for [`SETTLE_MS`], and no longer as soon as they do. No
    /// algo's fills are left out of the sum, unless the window adopts: then
    /// the hand's position is in it, and a coin that has differed for the
    /// grace has its difference adopted. Called at each statement of the
    /// venue's positions, after each fill and on a tick. Whether the set
    /// changed.
    pub fn reconcile(&mut self, now_ms: u64) -> bool {
        let Some(venue) = &self.venue else {
            return false;
        };
        let adopts = self.adopts();
        let mut sums: BTreeMap<String, Decimal> =
            if adopts { self.hand() } else { BTreeMap::new() };
        if self.baseline.is_some() {
            // A shared account: its position at start and every fill since,
            // whoever placed it, against the venue's.
            sums = self.account_positions();
        }
        for (strategy, coins) in &self.held {
            if self.baseline.is_some() {
                break;
            }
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
        let mut differs: BTreeMap<String, u64> = coins
            .into_iter()
            .filter(|c| {
                sums.get(*c).copied().unwrap_or_default()
                    != venue.get(*c).copied().unwrap_or_default()
            })
            .map(|c| (c.clone(), self.differs.get(c).copied().unwrap_or(now_ms)))
            .collect();
        if adopts {
            // What has differed for the grace is the hand's from now on.
            let due: Vec<String> = differs
                .iter()
                .filter(|(_, since)| now_ms.saturating_sub(**since) >= self.adopt_after_ms)
                .map(|(c, _)| c.clone())
                .collect();
            for coin in due {
                let difference = venue.get(&coin).copied().unwrap_or_default()
                    - sums.get(&coin).copied().unwrap_or_default();
                let adopted = self.adopted.entry(coin.clone()).or_default();
                *adopted += difference;
                if adopted.is_zero() {
                    self.adopted.remove(&coin);
                }
                differs.remove(&coin);
                self.adoptions.push(Adoption {
                    coin,
                    at_ms: now_ms,
                });
            }
            let over = self.adoptions.len().saturating_sub(ADOPTIONS_KEPT);
            self.adoptions.drain(..over);
        }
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

/// **A shared account's positions as the venue states them now**
/// (`clearinghouseState`), on every dex `assets` lists, and the venue's time
/// of the statement: the baseline of [`Window::shared`]. Where the venue
/// states no time, `now_ms`.
pub async fn baseline<V: crate::venue::Venue>(
    venue: &V,
    account: crate::sign::Address,
    assets: &crate::exec::Assets,
    now_ms: u64,
) -> Result<(BTreeMap<String, Decimal>, u64), String> {
    let mut held = BTreeMap::new();
    let mut at_ms = 0;
    for dex in assets.dexes() {
        let mut ask = serde_json::json!({"type": "clearinghouseState", "user": account.text()});
        if !dex.is_empty() {
            ask["dex"] = serde_json::json!(dex);
        }
        let state = venue.info(ask).await.map_err(|e| e.to_string())?;
        let positions = state["assetPositions"].as_array().ok_or_else(|| {
            "the venue stated no positions: the account's position is not recorded".to_string()
        })?;
        for p in positions {
            let coin = p["position"]["coin"].as_str();
            let size = p["position"]["szi"]
                .as_str()
                .and_then(|s| s.parse::<Decimal>().ok());
            let (Some(coin), Some(size)) = (coin, size) else {
                return Err("the venue stated a position with no coin or size".into());
            };
            if !size.is_zero() {
                held.insert(coin.to_string(), size);
            }
        }
        at_ms = at_ms.max(state["time"].as_u64().unwrap_or(0));
    }
    Ok((held, if at_ms == 0 { now_ms } else { at_ms }))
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
    fn with_adoption_off_a_hand_order_mismatches_its_coin_until_undone() {
        let mut w = Window::adopting(0);
        assert!(w.hand().is_empty(), "nothing is the hand's when it is off");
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

    // --- An adopting algo account: what no algo holds is the hand's.

    /// The adoption grace the tests use.
    const GRACE: u64 = 60_000;

    #[test]
    fn a_stated_hand_fill_moves_the_hands_position_and_is_no_mismatch() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        let (strategy, _) = w
            .take(fill("1", None, Side::Bid, "0.1", "3000"), &of)
            .unwrap();
        assert_eq!(strategy, None);
        assert!(w.no_algo.contains_key("BTC"), "still stated as no algo's");
        assert_eq!(w.hand(), holds("0.1"));
        assert!(!w.venue_holds(holds("0.1"), 0));
        assert!(!w.reconcile(GRACE * 2));
        assert!(w.mismatched.is_empty() && w.adoptions.is_empty());
        assert!(w.positions("s1").is_empty(), "no strategy's");
        assert!(w.strategies().is_empty());
    }

    #[test]
    fn an_algo_trading_beside_the_hand_leaves_the_coin_matched() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        w.take(fill("1", None, Side::Bid, "300", "100"), &of);
        w.take(fill("2", Some(&c(7)), Side::Bid, "10", "100"), &of);
        assert!(!w.venue_holds(holds("310"), 0));
        assert!(!w.reconcile(GRACE * 2));
        assert!(w.mismatched.is_empty());
        assert_eq!(w.positions("s1")[0].size, d("10"));
        assert_eq!(w.hand(), holds("300"));
    }

    #[test]
    fn a_move_no_fill_explains_is_mismatched_then_adopted_at_the_grace() {
        // A long held from before the books' start: no fill states it.
        let mut w = Window::adopting(GRACE);
        assert!(!w.venue_holds(holds("300"), 1_000), "not yet: on its way");
        assert!(
            w.reconcile(1_000 + SETTLE_MS),
            "mismatched once it has lasted"
        );
        assert_eq!(w.mismatched, BTreeSet::from(["BTC".to_string()]));
        assert!(
            !w.reconcile(1_000 + GRACE - 1),
            "and not adopted before the grace"
        );
        assert!(w.hand().is_empty() && w.adoptions.is_empty());
        assert!(w.reconcile(1_000 + GRACE), "adopted: matched");
        assert!(w.mismatched.is_empty());
        assert_eq!(w.hand(), holds("300"));
        assert_eq!(
            w.adoptions,
            [Adoption {
                coin: "BTC".into(),
                at_ms: 1_000 + GRACE
            }]
        );
        // It stands: nothing more is adopted, and no strategy holds it.
        assert!(!w.reconcile(1_000 + GRACE * 10));
        assert_eq!(w.adoptions.len(), 1);
        assert!(w.strategies().is_empty());
        // An algo's order beside it changes its own position only.
        let of = strategy_by_number(&numbers());
        w.take(fill("9", Some(&c(7)), Side::Bid, "10", "100"), &of);
        assert!(!w.venue_holds(holds("310"), 1_000 + GRACE * 11));
        assert_eq!(w.positions("s1")[0].size, d("10"));
        assert_eq!(w.hand(), holds("300"));
    }

    #[test]
    fn the_hands_position_closed_is_adopted_back_to_nothing() {
        let mut w = Window::adopting(GRACE);
        w.venue_holds(holds("300"), 0);
        w.reconcile(GRACE);
        assert_eq!(w.hand(), holds("300"));
        // Closed by hand, and the fill is stated.
        let of = strategy_by_number(&numbers());
        w.take(fill("1", None, Side::Ask, "300", "100"), &of);
        assert!(!w.venue_holds(BTreeMap::new(), GRACE + 1_000));
        assert!(w.hand().is_empty());
        assert!(w.mismatched.is_empty());
    }

    #[test]
    fn a_missed_algo_fill_adopted_returns_to_its_algo_when_it_is_read() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        w.venue_holds(holds("300"), 0);
        w.reconcile(GRACE);
        // s1 buys 10; the venue states it and the history misses the fill.
        let t = GRACE * 2;
        w.venue_holds(holds("310"), t);
        w.reconcile(t + GRACE);
        assert_eq!(w.hand(), holds("310"), "adopted as the hand's");
        assert!(w.positions("s1").is_empty());
        // The fill is read: s1 takes it, and after the grace the hand's
        // position is what it was.
        let read = t + GRACE * 2;
        w.take(fill("7", Some(&c(7)), Side::Bid, "10", "100"), &of);
        assert!(!w.reconcile(read), "inside the settling time");
        assert!(w.reconcile(read + SETTLE_MS), "mismatched for the grace");
        assert!(w.reconcile(read + GRACE));
        assert!(w.mismatched.is_empty());
        assert_eq!(w.positions("s1")[0].size, d("10"));
        assert_eq!(w.hand(), holds("300"));
        assert_eq!(w.adoptions.len(), 3);
    }

    #[test]
    fn a_shared_account_adopts_nothing() {
        let mut w = Window {
            adopt_after_ms: GRACE,
            ..Window::shared(holds("3"), 1_000)
        };
        w.venue_holds(holds("3.1"), 2_000);
        assert!(w.reconcile(2_000 + SETTLE_MS));
        assert!(!w.reconcile(2_000 + GRACE * 2));
        assert_eq!(w.mismatched, BTreeSet::from(["BTC".to_string()]));
        assert!(w.hand().is_empty() && w.adoptions.is_empty());
    }

    #[tokio::test]
    async fn a_rebuilt_window_adopts_the_same_position_again_after_the_grace() {
        // Books started at 7: a hand fill since is in the history, the long
        // from before is not.
        let v = crate::standin::Standin::default();
        let sub = crate::sign::Address([0x22; 20]);
        v.with(|s| {
            s.fills.insert(
                sub.text(),
                vec![
                    serde_json::json!({"coin": "BTC", "side": "B", "sz": "2", "px": "100",
                        "oid": 1, "cloid": null, "tid": 11, "time": 5, "fee": "0.1"}),
                    serde_json::json!({"coin": "BTC", "side": "B", "sz": "1", "px": "101",
                        "oid": 2, "cloid": null, "tid": 12, "time": 8, "fee": "0.1"}),
                    serde_json::json!({"coin": "BTC", "side": "B", "sz": "0.5", "px": "101",
                        "oid": 3, "cloid": c(7), "tid": 13, "time": 9, "fee": "0.1"}),
                ],
            )
        });
        let mut hands = Vec::new();
        for _ in 0..2 {
            // Each start: a new window, the same history, the same venue.
            let mut w = Window::adopting(GRACE);
            rebuild(&v, sub, &mut w, strategy_by_number(&numbers()), 7)
                .await
                .unwrap();
            w.venue_holds(holds("3.5"), 100);
            assert!(w.reconcile(100 + SETTLE_MS), "mismatched until the grace");
            assert!(w.reconcile(100 + GRACE));
            assert!(w.mismatched.is_empty());
            assert_eq!(w.positions("s1")[0].size, d("0.5"));
            hands.push(w.hand());
        }
        assert_eq!(hands, [holds("3"), holds("3")]);
        assert!(v.with(|s| s.sent.is_empty()), "no order sent");
    }

    // --- A shared account: reconciled against its position at start.

    /// A fill at `time_ms`, of a hand order unless `cloid` says otherwise.
    fn at(tid: &str, time_ms: u64, cloid: Option<&str>, side: Side, size: &str) -> FillIn {
        FillIn {
            time_ms,
            ..fill(tid, cloid, side, size, "100")
        }
    }

    fn holds(size: &str) -> BTreeMap<String, Decimal> {
        BTreeMap::from([("BTC".to_string(), d(size))])
    }

    /// No algo and no client: every fill here is as a hand order's is.
    fn nobody(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn a_hand_position_at_start_is_no_mismatch() {
        // +3 BTC opened by hand before galata-exec started.
        let mut w = Window::shared(holds("3"), 1_000);
        assert!(w.rebuilt, "rebuilt with no history read");
        assert!(w.is_shared());
        assert!(!w.venue_holds(holds("3"), 2_000));
        assert!(!w.reconcile(2_000 + SETTLE_MS * 2));
        assert!(w.mismatched.is_empty());
        assert_eq!(w.account_positions(), holds("3"));
    }

    #[test]
    fn a_stated_hand_fill_is_no_mismatch_and_states_no_algo_fill() {
        let mut w = Window::shared(holds("3"), 1_000);
        w.venue_holds(holds("3"), 1_500);
        // An order placed from the desk fills 0.1, and the history states it.
        let (strategy, _) = w
            .take(at("1", 2_000, None, Side::Bid, "0.1"), nobody)
            .unwrap();
        assert_eq!(strategy, None);
        assert!(w.no_algo.is_empty(), "a hand fill here is the owner's own");
        assert_eq!(w.account_positions(), holds("3.1"));
        assert!(!w.venue_holds(holds("3.1"), 2_300));
        assert!(!w.reconcile(2_300 + SETTLE_MS * 2));
        assert!(w.mismatched.is_empty());
    }

    #[test]
    fn an_unstated_move_mismatches_its_coin_and_clears_when_the_fill_arrives() {
        let mut w = Window::shared(holds("3"), 1_000);
        // The venue's position moves by 0.1 and no fill is stated for it.
        assert!(!w.venue_holds(holds("3.1"), 2_000), "not yet: on its way");
        assert!(w.reconcile(2_000 + SETTLE_MS), "once it has lasted");
        assert_eq!(w.mismatched, BTreeSet::from(["BTC".to_string()]));
        // Another coin is untouched by it.
        assert!(!w.mismatched.contains("ETH"));
        // The history catches up: matched again at once, with no wait.
        w.take(at("1", 2_100, None, Side::Bid, "0.1"), nobody);
        assert!(w.reconcile(2_000 + SETTLE_MS + 1));
        assert!(w.mismatched.is_empty());
    }

    #[test]
    fn a_fill_before_the_position_was_recorded_is_not_counted_twice() {
        // The account window is replayed from before the start: a fill from
        // then is already in the position recorded.
        let mut w = Window::shared(holds("3"), 10_000);
        assert!(
            w.take(at("1", 9_000, None, Side::Bid, "1"), nobody)
                .is_none()
        );
        assert!(
            w.take(at("2", 10_000, None, Side::Bid, "1"), nobody)
                .is_none(),
            "at the very time of the statement: in it"
        );
        assert_eq!(w.account_positions(), holds("3"));
        // And a statement from before it says nothing about now.
        assert!(w.before_baseline(9_999));
        assert!(!w.before_baseline(10_000));
        // Handed again later, it is still not taken.
        assert!(
            w.take(at("1", 9_000, None, Side::Bid, "1"), nobody)
                .is_none()
        );
    }

    #[test]
    fn a_clients_fill_and_a_hand_fill_both_move_the_accounts_position() {
        let client = galata_wire::client_id::ClientId::derive(1, "o-1")
            .unwrap()
            .to_cloid();
        let of = |cloid: &str| (cloid == client).then(|| "client-mcp".to_string());
        let mut w = Window::shared(holds("3"), 1_000);
        let (who, published) = w
            .take(at("1", 2_000, Some(&client), Side::Ask, "2"), of)
            .unwrap();
        assert_eq!(who.as_deref(), Some("client-mcp"));
        assert_eq!(published.cloid, client);
        w.take(at("2", 2_001, None, Side::Ask, "1"), of);
        assert!(
            w.account_positions().is_empty(),
            "flat: a coin held is left out"
        );
        assert!(!w.venue_holds(BTreeMap::new(), 2_500));
        assert!(!w.reconcile(2_500 + SETTLE_MS * 2));
    }

    #[test]
    fn a_window_that_could_not_be_recorded_takes_no_order_until_it_is() {
        let mut w = Window::shared_unrecorded();
        assert!(w.is_shared() && !w.rebuilt);
        w.learn("o9", "0xabc");
        w.record(holds("3"), 5_000);
        assert!(w.rebuilt);
        assert_eq!(w.account_positions(), holds("3"));
        assert_eq!(w.cloid_of("o9"), Some("0xabc"), "what it learnt is kept");
    }

    #[tokio::test]
    async fn the_baseline_is_the_venues_positions_on_every_dex_at_the_venues_time() {
        let v = crate::standin::Standin::default();
        let master = crate::sign::Address([0x11; 20]);
        v.with(|s| {
            s.positions.insert(
                master.text(),
                vec![
                    ("BTC".into(), "3".into()),
                    ("ETH".into(), "0.0".into()),
                    ("xyz:XYZ100".into(), "-12.5".into()),
                ],
            );
            s.time_ms = 7_000;
        });
        let assets = crate::exec::Assets::load(&v, &["xyz".to_string()])
            .await
            .unwrap();
        let (held, at_ms) = baseline(&v, master, &assets, 9_999).await.unwrap();
        assert_eq!(at_ms, 7_000, "the venue's time, not ours");
        assert_eq!(
            held,
            BTreeMap::from([
                ("BTC".to_string(), d("3")),
                ("xyz:XYZ100".to_string(), d("-12.5")),
            ]),
            "a flat coin is left out, and the named dex is read"
        );
        // The venue states no time: ours.
        v.with(|s| s.time_ms = 0);
        assert_eq!(baseline(&v, master, &assets, 9_999).await.unwrap().1, 9_999);
        // The venue down: not recorded.
        v.with(|s| s.down = true);
        assert!(baseline(&v, master, &assets, 9_999).await.is_err());
    }

    #[tokio::test]
    async fn an_account_with_more_fills_than_the_venue_returns_still_takes_orders() {
        // Its history is past what the venue keeps: an algo account's window
        // could not be rebuilt from it.
        let v = crate::standin::Standin::default();
        let master = crate::sign::Address([0x11; 20]);
        let many: Vec<serde_json::Value> = (0..VENUE_FILLS_KEPT as u64)
            .map(|i| {
                serde_json::json!({"coin": "BTC", "side": "B", "sz": "1", "px": "100",
                    "oid": i, "cloid": null, "tid": i, "time": i + 1, "fee": "0"})
            })
            .collect();
        v.with(|s| {
            s.fills.insert(master.text(), many);
            s.positions
                .insert(master.text(), vec![("BTC".into(), "3".into())]);
        });
        let mut algo = Window::default();
        assert!(
            rebuild(&v, master, &mut algo, nobody, 0).await.is_err(),
            "an algo account: not rebuilt"
        );
        assert!(!algo.rebuilt);
        // A shared account reads no history at all.
        let assets = crate::exec::Assets::load(&v, &[]).await.unwrap();
        let (held, at_ms) = baseline(&v, master, &assets, 50_000).await.unwrap();
        let shared = Window::shared(held, at_ms);
        assert!(shared.rebuilt, "rebuilt: orders are taken");
        assert_eq!(shared.account_positions(), holds("3"));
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
