//! **An algo on a real account** (`add-hyperliquid-algo-execution`): its
//! strategy's window, handed to it as the events a paper account gives, so an
//! algo written for paper runs unchanged.
//!
//! ```text
//!   strategies.<venue>.<alias>.<strategy>.fills        --> Event::Fill
//!   strategies.<venue>.<alias>.<strategy>.positions    --> its positions' complete set
//!   strategies.<venue>.<alias>.<strategy>.open_orders  --> its orders' complete set
//!   strategies.<venue>.<alias>.<strategy>.order_updates --> on_uncertain (unknown placements)
//!   strategies.<venue>.<alias>.<strategy>.refusals     --> on_refused
//!   accounts.<venue>.<alias>.{balances,margin}         --> as they are: the account's, shared
//! ```
//!
//! Each order is named to the algo by the runner's own id, decoded from the
//! venue's client id, never by the client id itself.

use galata_wire::algo_id::AlgoId;
use galata_wire::exec::window::{OpenOrders, Positions, Refusal, StrategyFill};
use galata_wire::{Account, Envelope, Event, Kind, StateSet, Venue};
use serde_json::json;

/// The window kinds a runner reads.
pub const WINDOW_KINDS: [&str; 5] = [
    "fills",
    "positions",
    "open_orders",
    "refusals",
    "order_updates",
];

/// The account window kinds it reads as they are: the account's own, shared.
pub const SHARED_KINDS: [Kind; 2] = [Kind::Balances, Kind::Margin];

/// galata's ticker and dex of a venue coin name.
fn split(coin: &str) -> (Option<&str>, &str) {
    match coin.split_once(':') {
        Some((dex, bare)) => (Some(dex), bare),
        None => (None, coin),
    }
}

/// The runner's own id of an order, from its client id.
pub fn runner_id(name: &str, cloid: &str) -> Option<String> {
    AlgoId::decode(cloid).map(|id| id.runner_id(name))
}

fn envelope(venue: &str, alias: &str, at_ms: u64, event: Event) -> Option<Envelope> {
    let at = i64::try_from(at_ms).ok()?.checked_mul(1_000)?;
    Some(Envelope::for_account(
        Venue::new(venue).ok()?,
        Account::new(alias).ok()?,
        Some(at),
        at,
        event,
    ))
}

/// One of its fills, as a paper fill is handed.
pub fn fill(venue: &str, alias: &str, f: &StrategyFill) -> Option<Envelope> {
    let (dex, market) = split(&f.coin);
    let fill = serde_json::from_value(json!({
        "dex": dex, "market": market, "side": f.side, "price": f.price, "size": f.size,
        "fee": f.fee, "fee_token": "USDC", "order_id": f.order_id, "trade_id": f.trade_id,
    }))
    .ok()?;
    envelope(venue, alias, f.time_ms, Event::Fill(fill))
}

/// Its positions' complete set.
pub fn positions(venue: &str, alias: &str, p: &Positions) -> Option<Envelope> {
    let rows = p
        .positions
        .iter()
        .filter_map(|p| {
            let (dex, ticker) = split(&p.coin);
            serde_json::from_value(json!({
                "dex": dex, "ticker": ticker, "size": p.size, "entry_price": p.entry_price,
            }))
            .ok()
            .map(Event::Position)
        })
        .collect();
    envelope(
        venue,
        alias,
        p.as_of_ms,
        Event::StateSet(StateSet::of(Kind::Positions, rows)?),
    )
}

/// **Each instrument its positions name as resynced**, with when it last
/// was, in ms (`resync-algo-to-venue`): a coin is named as its positions'
/// rows name it, by galata's ticker.
pub fn resynced(venue: &str, p: &Positions) -> Vec<(crate::algo::Instrument, u64)> {
    p.resynced
        .iter()
        .map(|(coin, at_ms)| (crate::algo::Instrument::new(venue, split(coin).1), *at_ms))
        .collect()
}

/// Its open orders' complete set, each named by the runner's own id.
pub fn open_orders(venue: &str, alias: &str, name: &str, o: &OpenOrders) -> Option<Envelope> {
    let rows = o
        .orders
        .iter()
        .filter_map(|o| {
            let (dex, market) = split(&o.coin);
            serde_json::from_value(json!({
                "dex": dex, "market": market, "side": o.side, "order_id": o.order_id,
                "client_id": runner_id(name, &o.cloid), "order_type": "Limit",
                // The window states what it has left, not what it was placed
                // with: its size is that, so an algo started while it rests
                // finds it (one with no size is passed over) and counts no
                // fill that is not there.
                "size": o.remaining, "remaining": o.remaining, "limit_price": o.price,
            }))
            .ok()
            .map(Event::Order)
        })
        .collect();
    envelope(
        venue,
        alias,
        o.as_of_ms,
        Event::StateSet(StateSet::of(Kind::Orders, rows)?),
    )
}

/// Now, in milliseconds since the epoch.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// How long an order gone from its open-order set waits for the fill that
/// took it before it is said cancelled: the ledger states fills and order sets
/// apart, in either order.
pub const GRACE_MS: u64 = 10_000;

/// **Each order's life, as a paper account tells it.** A real account's window
/// states complete open-order sets; an algo written for paper learns of its
/// orders from `OrderUpdate`s (`open` once resting, `filled`, `cancelled`). So
/// the runner tells them from the sets: an order that appears is `open`; one
/// that goes is `filled` once its fills cover what it had left, and
/// `cancelled` where none have [`GRACE_MS`] after it went — a cancel by the
/// algo, by the guard, or from the venue's own interface alike.
///
/// **An order no set ever shows** (one that filled at once: immediate or
/// cancelled, or priced through the touch) is told from its fills: `open`
/// before its first fill, which names the venue's order id to the algo as
/// an update does on paper, so the algo knows the fill for its own; and
/// `filled` once [`GRACE_MS`] has passed since its last fill with no set
/// showing it. Until 2026-12-04 it was told by its fills alone, which an
/// algo could not match to its order: a stop-loss closed and was never
/// heard to.
#[derive(Debug, Default)]
pub struct Lifecycle {
    /// Each resting order, by the venue's order id: as last stated, and what
    /// it had left when it first appeared, which its fills must cover.
    open: std::collections::BTreeMap<String, (galata_wire::Order, galata_wire::Num)>,
    /// Each order gone from the set and not yet told: as last stated, what it
    /// first had left, and when it went.
    gone: std::collections::BTreeMap<String, (galata_wire::Order, galata_wire::Num, u64)>,
    /// What has filled of each order, by the venue's order id.
    filled: std::collections::BTreeMap<String, galata_wire::Num>,
    /// Each order known by its fills alone, and when its last fill came.
    unrested: std::collections::BTreeMap<String, (galata_wire::Order, u64)>,
    /// Where they are told.
    account: Option<(String, String)>,
}

impl Lifecycle {
    /// The updates a new open-order set makes: `open` for each order new to
    /// it. Each order it no longer holds waits for its fills.
    pub fn orders(&mut self, set: &Envelope, now_ms: u64) -> Vec<Envelope> {
        let Event::StateSet(rows) = &set.event else {
            return Vec::new();
        };
        if let (Some(venue), Some(alias)) = (set.venue(), set.account()) {
            self.account = Some((venue.as_str().to_string(), alias.as_str().to_string()));
        }
        let now: std::collections::BTreeMap<String, galata_wire::Order> = rows
            .rows
            .iter()
            .filter_map(|row| match row {
                Event::Order(o) => Some((o.order_id.clone(), o.clone())),
                _ => None,
            })
            .collect();
        let mut out = Vec::new();
        let mut before = std::mem::take(&mut self.open);
        for (id, order) in now {
            let first = match before.remove(&id) {
                Some((_, first)) => first,
                None => {
                    // What it shows left already counts any fill before now.
                    self.gone.remove(&id);
                    self.filled.remove(&id);
                    self.unrested.remove(&id);
                    out.extend(self.told(&order, "open", now_ms));
                    order.remaining.or(order.size).unwrap_or_default()
                }
            };
            self.open.insert(id, (order, first));
        }
        for (id, (order, first)) in before {
            self.gone.insert(id, (order, first, now_ms));
        }
        out.extend(self.due(now_ms));
        out
    }

    /// **Before a fill is handed**: `open` for its order where no set has
    /// shown it and no fill has named it yet, so the algo learns the venue's
    /// order id before the fill that bears it. `None` for an order already
    /// known, and for one whose client id is no algo's.
    pub fn before_fill(
        &mut self,
        venue: &str,
        alias: &str,
        name: &str,
        f: &StrategyFill,
        now_ms: u64,
    ) -> Option<Envelope> {
        if self.open.contains_key(&f.order_id) || self.gone.contains_key(&f.order_id) {
            return None;
        }
        if let Some((_, last)) = self.unrested.get_mut(&f.order_id) {
            *last = now_ms;
            return None;
        }
        let (dex, market) = split(&f.coin);
        let order: galata_wire::Order = serde_json::from_value(json!({
            "dex": dex, "market": market, "side": f.side, "order_id": f.order_id,
            "client_id": runner_id(name, &f.cloid)?, "order_type": "Limit",
        }))
        .ok()?;
        self.account = Some((venue.to_string(), alias.to_string()));
        self.unrested
            .insert(f.order_id.clone(), (order.clone(), now_ms));
        self.told(&order, "open", now_ms)
    }

    /// A fill of one of its orders: `filled` where the order has gone and its
    /// fills now cover what it had left.
    pub fn fill(&mut self, fill: &Envelope, now_ms: u64) -> Vec<Envelope> {
        let Event::Fill(f) = &fill.event else {
            return Vec::new();
        };
        *self.filled.entry(f.order_id.clone()).or_default() += f.size;
        self.due(now_ms)
    }

    /// The orders gone that can be told now: filled ones at once, the rest
    /// once [`GRACE_MS`] has passed with no fill covering them.
    pub fn due(&mut self, now_ms: u64) -> Vec<Envelope> {
        let mut out = Vec::new();
        let ids: Vec<String> = self.gone.keys().cloned().collect();
        for id in ids {
            let (_, first, went) = &self.gone[&id];
            let filled = self.filled.get(&id).copied().unwrap_or_default();
            let status = if filled > galata_wire::Num::ZERO && filled >= *first {
                "filled"
            } else if now_ms.saturating_sub(*went) >= GRACE_MS {
                "cancelled"
            } else {
                continue;
            };
            let (order, _, _) = self.gone.remove(&id).expect("listed");
            self.filled.remove(&id);
            out.extend(self.told(&order, status, now_ms));
        }
        // An order no set has shown since its last fill has ended: what it
        // did is in its fills.
        let ended: Vec<String> = self
            .unrested
            .iter()
            .filter(|(_, (_, last))| now_ms.saturating_sub(*last) >= GRACE_MS)
            .map(|(id, _)| id.clone())
            .collect();
        for id in ended {
            let (order, _) = self.unrested.remove(&id).expect("listed");
            self.filled.remove(&id);
            out.extend(self.told(&order, "filled", now_ms));
        }
        out
    }

    fn told(&self, order: &galata_wire::Order, status: &str, now_ms: u64) -> Option<Envelope> {
        let (venue, alias) = self.account.as_ref()?;
        let mut update = order.clone();
        update.status = Some(status.to_string());
        envelope(venue, alias, now_ms, Event::OrderUpdate(update))
    }
}

/// A refusal, as the algo hears it: the runner's own id, or `cancel_all`.
pub fn refused(name: &str, r: &Refusal) -> (String, String) {
    let id = r
        .cloid
        .as_deref()
        .and_then(|c| runner_id(name, c))
        .unwrap_or_else(|| "cancel_all".into());
    (id, format!("{}: {}", r.by, r.reason))
}

#[cfg(test)]
mod tests {
    use super::*;
    use galata_wire::Side;
    use galata_wire::exec::window::{OpenOrder, StrategyPosition};
    use std::str::FromStr;

    fn n(s: &str) -> galata_wire::Num {
        galata_wire::Num::from_str(s).unwrap()
    }

    fn cloid() -> String {
        AlgoId::from_runner_id(7, "a1-abc-41").unwrap().to_cloid()
    }

    #[test]
    fn a_fill_names_its_order_by_the_runners_own_id() {
        let f = StrategyFill {
            coin: "xyz:XYZ100".into(),
            side: Side::Bid,
            size: n("2"),
            price: n("100"),
            cloid: cloid(),
            order_id: "9".into(),
            trade_id: "t9".into(),
            time_ms: 5,
            fee: Some(n("0.1")),
        };
        let e = fill("hyperliquid", "acct_s1", &f).unwrap();
        let Event::Fill(fill) = e.event else {
            panic!("a fill")
        };
        assert_eq!(fill.market, "XYZ100");
        assert_eq!(fill.dex.as_deref(), Some("xyz"));
        assert_eq!(fill.order_id, "9");
    }

    #[test]
    fn positions_and_orders_are_complete_sets_of_the_strategys_own() {
        let p = Positions {
            as_of_ms: 1,
            positions: vec![StrategyPosition {
                coin: "BTC".into(),
                size: n("-1.5"),
                entry_price: n("91000"),
            }],
            resynced: Default::default(),
        };
        let Event::StateSet(set) = positions("hyperliquid", "acct_s1", &p).unwrap().event else {
            panic!("a set")
        };
        assert_eq!(set.kind, Kind::Positions);
        assert_eq!(set.rows.len(), 1);
        let o = OpenOrders {
            as_of_ms: 1,
            orders: vec![OpenOrder {
                coin: "BTC".into(),
                side: Side::Ask,
                cloid: cloid(),
                order_id: "8".into(),
                remaining: Some(n("1")),
                price: Some(n("95000")),
                trigger: None,
                twap: false,
            }],
        };
        let Event::StateSet(set) = open_orders("hyperliquid", "acct_s1", "a1", &o)
            .unwrap()
            .event
        else {
            panic!("a set")
        };
        let Event::Order(order) = &set.rows[0] else {
            panic!("an order")
        };
        assert_eq!(order.client_id.as_deref(), Some("a1-abc-41"));
        // Its size is what it has left: an algo started while it rests finds
        // it, and counts no fill.
        assert_eq!(order.size, order.remaining);
        assert!(order.size.is_some());
        let empty = OpenOrders {
            as_of_ms: 2,
            orders: Vec::new(),
        };
        assert!(
            open_orders("hyperliquid", "acct_s1", "a1", &empty).is_some(),
            "an empty set is a set"
        );
    }

    #[test]
    fn a_refusal_is_heard_by_the_runners_id() {
        let r = Refusal {
            cloid: Some(cloid()),
            by: "exec".into(),
            reason: "halted".into(),
            at_ms: 1,
        };
        assert_eq!(
            refused("a1", &r),
            ("a1-abc-41".into(), "exec: halted".into())
        );
        let all = Refusal {
            cloid: None,
            by: "exec".into(),
            reason: "x".into(),
            at_ms: 1,
        };
        assert_eq!(refused("a1", &all).0, "cancel_all");
    }
    /// The set of `a1`'s orders resting now, each `(order id, what it has left)`.
    fn set(orders: &[(&str, &str)]) -> Envelope {
        let o = OpenOrders {
            as_of_ms: 1,
            orders: orders
                .iter()
                .map(|(id, left)| OpenOrder {
                    coin: "ETH".into(),
                    side: Side::Bid,
                    cloid: cloid(),
                    order_id: (*id).into(),
                    remaining: Some(n(left)),
                    price: Some(n("1000")),
                    trigger: None,
                    twap: false,
                })
                .collect(),
        };
        open_orders("hyperliquid", "acct_s1", "a1", &o).unwrap()
    }

    fn filled(id: &str, size: &str) -> Envelope {
        let f = StrategyFill {
            coin: "ETH".into(),
            side: Side::Bid,
            size: n(size),
            price: n("1000"),
            cloid: cloid(),
            order_id: id.into(),
            trade_id: format!("t-{id}-{size}"),
            time_ms: 5,
            fee: None,
        };
        fill("hyperliquid", "acct_s1", &f).unwrap()
    }

    /// Each update told: the order's runner id, its venue id and its status.
    fn told(updates: Vec<Envelope>) -> Vec<(String, String, String)> {
        updates
            .into_iter()
            .map(|e| match e.event {
                Event::OrderUpdate(o) => (
                    o.client_id.unwrap_or_default(),
                    o.order_id,
                    o.status.unwrap_or_default(),
                ),
                other => panic!("not an order update: {other:?}"),
            })
            .collect()
    }

    #[test]
    fn an_order_that_appears_is_open_once_named_by_the_runners_id() {
        let mut life = Lifecycle::default();
        let open = told(life.orders(&set(&[("9", "2")]), 0));
        assert_eq!(open, vec![("a1-abc-41".into(), "9".into(), "open".into())]);
        assert!(life.orders(&set(&[("9", "2")]), 1).is_empty(), "told once");
    }

    #[test]
    fn an_order_its_fills_cover_is_filled_whichever_comes_first() {
        // The fill, then the set without it.
        let mut life = Lifecycle::default();
        life.orders(&set(&[("9", "2")]), 0);
        assert!(life.fill(&filled("9", "2"), 1).is_empty(), "still resting");
        assert_eq!(told(life.orders(&set(&[]), 2))[0].2, "filled");
        // The set without it, then the fill, within the grace.
        let mut life = Lifecycle::default();
        life.orders(&set(&[("9", "2")]), 0);
        assert!(life.orders(&set(&[]), 1).is_empty(), "waits for its fills");
        assert_eq!(told(life.fill(&filled("9", "2"), 2))[0].2, "filled");
        assert!(life.due(GRACE_MS * 2).is_empty(), "told once");
    }

    /// The strategy fill `filled` hands, as the window states it.
    fn stated(id: &str, size: &str) -> StrategyFill {
        StrategyFill {
            coin: "ETH".into(),
            side: Side::Bid,
            size: n(size),
            price: n("1000"),
            cloid: cloid(),
            order_id: id.into(),
            trade_id: format!("t-{id}-{size}"),
            time_ms: 5,
            fee: None,
        }
    }

    #[test]
    fn an_order_no_set_ever_shows_is_open_before_its_fill_and_filled_after_its_grace() {
        // 2026-12-04: a stop-loss, immediate or cancelled, filled at once.
        // Its fill bore the venue's order id alone, which no update had
        // named to the algo, and the stop was never heard to have closed.
        let mut life = Lifecycle::default();
        let before = life.before_fill("hyperliquid", "acct_s1", "a1", &stated("9", "1"), 1_000);
        assert_eq!(
            told(before.into_iter().collect()),
            vec![("a1-abc-41".into(), "9".into(), "open".into())],
            "named to the algo before the fill that bears it"
        );
        assert!(life.fill(&filled("9", "1"), 1_000).is_empty());
        // A second fill of it names nothing again, and restarts its wait.
        assert!(
            life.before_fill("hyperliquid", "acct_s1", "a1", &stated("9", "1"), 5_000)
                .is_none()
        );
        assert!(
            life.due(5_000 + GRACE_MS - 1).is_empty(),
            "within its grace"
        );
        assert_eq!(
            told(life.due(5_000 + GRACE_MS)),
            vec![("a1-abc-41".into(), "9".into(), "filled".into())]
        );
        assert!(life.due(5_000 + GRACE_MS * 2).is_empty(), "told once");
    }

    #[test]
    fn an_order_a_set_shows_is_never_told_from_its_fills() {
        // Resting: its fill names nothing new.
        let mut life = Lifecycle::default();
        life.orders(&set(&[("9", "2")]), 0);
        assert!(
            life.before_fill("hyperliquid", "acct_s1", "a1", &stated("9", "1"), 1)
                .is_none()
        );
        // Filled in part before any set shows what is left resting: open at
        // its fill, then the set's, and no `filled` while it rests.
        let mut life = Lifecycle::default();
        assert!(
            life.before_fill("hyperliquid", "acct_s1", "a1", &stated("8", "1"), 1)
                .is_some()
        );
        life.fill(&filled("8", "1"), 1);
        assert_eq!(told(life.orders(&set(&[("8", "1")]), 2))[0].2, "open");
        assert!(life.due(GRACE_MS * 3).is_empty(), "it rests");
    }

    #[test]
    fn a_fill_of_no_algos_order_names_nothing() {
        let mut life = Lifecycle::default();
        let mut f = stated("9", "1");
        f.cloid = String::new();
        assert!(
            life.before_fill("hyperliquid", "acct_s1", "a1", &f, 1)
                .is_none()
        );
    }

    #[test]
    fn an_order_gone_with_no_fill_is_cancelled_once_its_grace_has_passed() {
        // 2026-12-03: an order cancelled from the venue's own interface.
        let mut life = Lifecycle::default();
        life.orders(&set(&[("9", "2"), ("10", "1")]), 0);
        assert!(life.orders(&set(&[("10", "1")]), 1_000).is_empty());
        assert!(
            life.due(1_000 + GRACE_MS - 1).is_empty(),
            "within its grace"
        );
        assert_eq!(
            told(life.due(1_000 + GRACE_MS)),
            vec![("a1-abc-41".into(), "9".into(), "cancelled".into())]
        );
        assert!(life.due(1_000 + GRACE_MS * 3).is_empty(), "told once");
    }

    #[test]
    fn a_partly_filled_order_then_cancelled_is_cancelled() {
        let mut life = Lifecycle::default();
        life.orders(&set(&[("9", "2")]), 0);
        life.fill(&filled("9", "1"), 1);
        assert!(
            life.orders(&set(&[("9", "1")]), 2).is_empty(),
            "still resting, half left"
        );
        assert!(life.orders(&set(&[]), 3).is_empty());
        assert_eq!(told(life.due(3 + GRACE_MS))[0].2, "cancelled");
    }
}
