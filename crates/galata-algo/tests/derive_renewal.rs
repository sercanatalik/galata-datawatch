//! **A Derive order renewed is the same order to its algo**
//! (`add-derive-algo-execution`, task 8.1). galata-exec renews a Derive
//! order, and amends one, by `private/replace`: the venue gives it a new
//! order id under the same label. The runner follows each order by the id
//! the strategy window names and takes one gone from the set as cancelled.
//! So galata-exec names a Derive order by its label. On 2026-12-10, named by
//! the venue's id, a renewal was told to the options probe as its order
//! cancelled, and it placed a second beside the first.
//!
//! These run the venue's open orders through galata-exec's own publisher
//! and into the runner's own lifecycle.

use std::collections::BTreeMap;

use galata_algo::real::{GRACE_MS, Lifecycle, fill, open_orders};
use galata_exec::derive_serve::{named_by_label, open_by_strategy};
use galata_wire::algo_id::AlgoId;
use galata_wire::exec::window::{OpenOrders, StrategyFill};
use galata_wire::{Envelope, Event, Side};
use rust_decimal::Decimal;
use serde_json::json;

const PUT: &str = "ETH-20261214-1400-P";

fn label() -> String {
    AlgoId::from_runner_id(5, "probe-abc-41")
        .unwrap()
        .to_cloid()
}

/// The probe's open orders as galata-exec publishes them, from the venue's
/// rows: the order under `venue_id`, with `left` of 0.4 remaining.
fn published(venue_id: &str, left: &str, at_ms: u64) -> Envelope {
    let rows = [json!({
        "order_id": venue_id, "label": label(), "instrument_name": PUT,
        "direction": "buy", "amount": "0.4",
        "filled_amount": (Decimal::new(4, 1) - left.parse::<Decimal>().unwrap()).to_string(),
        "limit_price": "16.9",
    })];
    let rows: Vec<_> = rows.into_iter().filter(|_| left != "0").collect();
    let numbers = BTreeMap::from([("probe".to_string(), 5u16)]);
    let by = open_by_strategy(&rows, &numbers);
    let set = OpenOrders {
        as_of_ms: at_ms,
        orders: by["probe"].clone(),
    };
    open_orders("derive-xyz", "purse_s4", "probe", &set).unwrap()
}

fn statuses(updates: Vec<Envelope>) -> Vec<String> {
    updates
        .into_iter()
        .filter_map(|e| match e.event {
            Event::OrderUpdate(o) => o.status,
            _ => None,
        })
        .collect()
}

#[test]
fn a_renewal_under_a_new_venue_id_is_not_told_as_a_cancel() {
    let mut life = Lifecycle::default();
    assert_eq!(
        statuses(life.orders(&published("venue-1", "0.4", 0), 0)),
        ["open"]
    );
    // Renewed at two-thirds of its 120 s: the venue's id changes, its label
    // does not.
    let renewed = published("venue-2", "0.4", 80_000);
    assert!(statuses(life.orders(&renewed, 80_000)).is_empty());
    assert!(
        life.due(80_000 + GRACE_MS * 3).is_empty(),
        "no cancel is told for an order that still rests"
    );
}

#[test]
fn a_fill_of_the_renewed_order_fills_the_order_the_algo_knows() {
    let mut life = Lifecycle::default();
    life.orders(&published("venue-1", "0.4", 0), 0);
    life.orders(&published("venue-2", "0.4", 80_000), 80_000);
    let f = named_by_label(StrategyFill {
        coin: PUT.into(),
        side: Side::Bid,
        size: Decimal::new(4, 1),
        price: Decimal::new(169, 1),
        cloid: label(),
        // The venue's id of the renewed order, as the trade states it.
        order_id: "venue-2".into(),
        trade_id: "t-1".into(),
        time_ms: 90_000,
        fee: None,
    });
    assert_eq!(f.order_id, label());
    life.fill(&fill("derive-xyz", "purse_s4", &f).unwrap(), 90_000);
    life.orders(&published("venue-2", "0", 91_000), 91_000);
    let told = statuses(life.due(91_000 + GRACE_MS));
    assert!(!told.contains(&"cancelled".to_string()), "{told:?}");
}
