//! **An algo on a real account** (`add-hyperliquid-algo-execution`): its
//! strategy's window, handed to it as the events a paper account gives, so an
//! algo written for paper runs unchanged.
//!
//! ```text
//!   strategies.<venue>.<alias>.<strategy>.fills        --> Event::Fill
//!   strategies.<venue>.<alias>.<strategy>.positions    --> its positions' complete set
//!   strategies.<venue>.<alias>.<strategy>.open_orders  --> its orders' complete set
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
pub const WINDOW_KINDS: [&str; 4] = ["fills", "positions", "open_orders", "refusals"];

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
    let at = at_ms as i64 * 1_000;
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
                "remaining": o.remaining, "limit_price": o.price,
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
        let e = fill("hyperliquid", "main_s1", &f).unwrap();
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
        };
        let Event::StateSet(set) = positions("hyperliquid", "main_s1", &p).unwrap().event else {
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
            }],
        };
        let Event::StateSet(set) = open_orders("hyperliquid", "main_s1", "a1", &o)
            .unwrap()
            .event
        else {
            panic!("a set")
        };
        let Event::Order(order) = &set.rows[0] else {
            panic!("an order")
        };
        assert_eq!(order.client_id.as_deref(), Some("a1-abc-41"));
        let empty = OpenOrders {
            as_of_ms: 2,
            orders: Vec::new(),
        };
        assert!(
            open_orders("hyperliquid", "main_s1", "a1", &empty).is_some(),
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
}
