use std::collections::BTreeMap;

use galata_wire::booking::*;
use galata_wire::snapshot::{Difference, Held, Lacking, Missing, Price, Snapshot};
use galata_wire::{Envelope, Event, Num};
use serde_json::json;

use super::pnl_tests::{
    EXPIRY, HOUR, account, id, moving_price, n, no_rate, on, owners, paid, record, reference,
    trade, venue,
};
use super::*;
use crate::assets::Assets;

type PriceOf<'a> = &'a dyn Fn(&InstrumentId, i64) -> Option<Num>;

/// A snapshot of a record, and what else it is given.
struct Given<'a> {
    converted: Converted,
    reference: Reference,
    stated: Vec<Holding>,
    unmeasured: Vec<Unmeasured>,
    price: PriceOf<'a>,
}

impl<'a> Given<'a> {
    fn new(bookings: Vec<Booking>, venues: &[&str], price: PriceOf<'a>) -> Given<'a> {
        Given {
            converted: Converted {
                bookings,
                ..Default::default()
            },
            reference: reference(venues),
            stated: Vec::new(),
            unmeasured: Vec::new(),
            price,
        }
    }

    fn at(&self, from_micros: i64, to_micros: i64) -> Result<Snapshot, MixedEpochs> {
        let assets = Assets::default();
        let dollars = Dollars {
            assets: &assets,
            rate: &no_rate,
        };
        let (v, a) = (venue("v"), account("s"));
        let stated: &[_] = &[((&v, &a), self.stated.as_slice())];
        let compared = !self.stated.is_empty();
        let window = Window {
            from_micros,
            to_micros,
            converted: &self.converted,
            openings: &[],
            owners: &owners(&self.converted.bookings),
            reference: &self.reference,
            dollars,
            stated: if compared { stated } else { &[] },
            unmeasured: &self.unmeasured,
        };
        snapshot(window, |books| {
            let mut prices = Prices::new(PriceSource::VenueMark, books.at_micros);
            for id in books.lines.values().flat_map(|l| &l.instruments) {
                if let Some(p) = (self.price)(id, books.at_micros) {
                    prices.state(id, p, books.at_micros, &self.reference, dollars);
                }
            }
            prices
        })
    }
}

type Whose = (String, String, Option<u32>, Option<String>, Held);

/// What a reader that knows only the snapshot makes of it: each closing
/// quantity from the opening ones and the effects, and the P&L.
fn read_alone(s: &Snapshot) -> (BTreeMap<Whose, Num>, Num) {
    let mut quantity: BTreeMap<Whose, Num> = BTreeMap::new();
    let mut pnl = Num::ZERO;
    let usd = |prices: &[Price], held: &Held| {
        let price = prices.iter().find(|p| p.held == *held).unwrap();
        price.usd.unwrap()
    };
    for (positions, prices, sign) in [
        (&s.opening, &s.opening_prices, -Num::ONE),
        (&s.closing, &s.closing_prices, Num::ONE),
    ] {
        for p in positions {
            pnl += sign * p.quantity * usd(prices, &p.held);
        }
    }
    for p in &s.opening {
        let whose = (
            p.venue.to_string(),
            p.account.to_string(),
            p.epoch,
            p.strategy.clone(),
            p.held.clone(),
        );
        quantity.insert(whose, p.quantity);
    }
    for b in &s.bookings {
        for e in &b.effects {
            pnl += e.cash.unwrap() - e.fees.unwrap() + e.funding.unwrap();
            if let Some(held) = &e.held {
                let whose = (
                    b.booking.venue.to_string(),
                    b.booking.account.to_string(),
                    b.booking.epoch,
                    e.strategy.clone(),
                    held.clone(),
                );
                *quantity.entry(whose).or_default() += e.quantity;
            }
        }
    }
    quantity.retain(|_, q| !q.is_zero());
    (quantity, pnl)
}

fn closing(s: &Snapshot) -> BTreeMap<Whose, Num> {
    let whose = |p: &galata_wire::snapshot::Position| {
        (
            p.venue.to_string(),
            p.account.to_string(),
            p.epoch,
            p.strategy.clone(),
            p.held.clone(),
        )
    };
    s.closing.iter().map(|p| (whose(p), p.quantity)).collect()
}

#[test]
fn opening_positions_and_bookings_are_the_closing_positions_and_the_pnl() {
    for seed in 0..40 {
        let bookings = record("v", seed);
        let given = Given::new(bookings.clone(), &["v"], &moving_price);
        let s = given.at(20 * HOUR, 70 * HOUR).unwrap();
        assert_eq!(s.missing, [], "seed {seed}");
        let (quantity, read) = read_alone(&s);
        assert_eq!(quantity, closing(&s), "seed {seed}");

        // The same P&L as the rule states.
        let assets = Assets::default();
        let dollars = Dollars {
            assets: &assets,
            rate: &no_rate,
        };
        let times = [20 * HOUR, 70 * HOUR];
        let r = &given.reference;
        let b = books(&bookings, &owners(&bookings), r, dollars, &times);
        let prices = |b: &Books| {
            let mut prices = Prices::new(PriceSource::VenueMark, b.at_micros);
            for id in b.lines.values().flat_map(|l| &l.instruments) {
                let p = moving_price(id, b.at_micros).unwrap();
                prices.state(id, p, b.at_micros, r, dollars);
            }
            prices
        };
        let p = pnl((&b[0], &prices(&b[0])), (&b[1], &prices(&b[1])), &[], &[]).unwrap();
        assert_eq!(p.total().total, Some(read), "seed {seed}");
    }
}

#[test]
fn an_event_on_the_edge_is_in_the_later_window_and_windows_hold_each_once() {
    let bookings = record("v", 3);
    let mut edges = vec![0, 13 * HOUR, 13 * HOUR + 1, 60 * HOUR, 200 * HOUR];
    // Edges on bookings themselves.
    edges.extend(bookings.iter().step_by(17).map(|b| b.at_micros));
    edges.sort_unstable();
    edges.dedup();
    let given = Given::new(bookings.clone(), &["v"], &moving_price);
    let mut held = Vec::new();
    let mut before: Option<Snapshot> = None;
    for edge in edges.windows(2) {
        let s = given.at(edge[0], edge[1]).unwrap();
        for b in &s.bookings {
            assert!((edge[0]..edge[1]).contains(&b.booking.at_micros));
            held.push(b.booking.id());
        }
        if let Some(before) = before {
            assert_eq!(before.closing, s.opening);
        }
        before = Some(s);
    }
    held.sort();
    let mut all: Vec<BookingId> = bookings.iter().map(Booking::id).collect();
    all.sort();
    assert_eq!(held, all, "each once, and none twice");
}

#[test]
fn an_option_bought_and_sold_inside_the_window_is_in_it() {
    let call = || id("v", "ETH-CALL");
    let Detail::Fill(mut bought) = trade(call(), "a1", "1", "1", "50", "0") else {
        panic!()
    };
    let reference = ReferencePrice {
        price: n("49"),
        source: PriceSource::VenueMark,
        at_micros: 1,
    };
    bought.context.reference = Some(reference.clone());
    let sold = trade(call(), "a2", "2", "-1", "60", "0");
    let record = vec![on("v", "s", 2, Detail::Fill(bought)), on("v", "s", 3, sold)];
    let s = Given::new(record, &["v"], &|_, _| None).at(1, 9).unwrap();
    assert_eq!((s.opening.len(), s.closing.len()), (0, 0));
    assert_eq!(s.bookings.len(), 2);
    let Detail::Fill(f) = &s.bookings[0].booking.detail else {
        panic!()
    };
    assert_eq!(f.context.reference, Some(reference));
    assert_eq!(s.terms.len(), 1);
    assert_eq!(s.missing, [], "neither end needs its price");
}

#[test]
fn a_correction_is_stated_as_it_stands_and_once() {
    let first = on(
        "v",
        "s",
        5,
        trade(id("v", "ETH-PERP"), "a", "1", "1", "100", "5"),
    );
    let revised = trade(id("v", "ETH-PERP"), "a", "1", "1", "100", "3");
    let correction = first.corrected(1, Some(revised.clone()), 5, 90).unwrap();
    let given = Given::new(vec![first.clone(), correction], &["v"], &moving_price);
    let s = given.at(0, 9).unwrap();
    assert_eq!(s.bookings.len(), 1);
    assert_eq!(s.bookings[0].booking.id(), first.id());
    assert_eq!(s.bookings[0].booking.detail, revised);
}

#[test]
fn everything_not_known_is_named() {
    let bookings = vec![
        on(
            "v",
            "s",
            1,
            trade(id("v", "ETH-CALL"), "a1", "1", "1", "50", "0"),
        ),
        on(
            "v",
            "s",
            2,
            trade(id("v", "ETH-PERP"), "a2", "2", "1", "100", "0"),
        ),
        on(
            "v",
            "s",
            3,
            trade(id("v", "NEW"), "a3", "3", "1", "100", "0"),
        ),
    ];
    let mut given = Given::new(bookings, &["v"], &|_, _| None);
    let row = |at, market: &str| Unconverted {
        venue: Some(venue("v")),
        account: Some(account("s")),
        kind: galata_wire::Kind::Fills,
        at_micros: Some(at),
        market: Some(market.into()),
        why: "no reference data".into(),
    };
    given.converted.unconverted = vec![row(4, "IN"), row(EXPIRY + 9, "AFTER")];

    let lend = |at: i64, event| {
        let event: Event = serde_json::from_value(event).unwrap();
        Envelope::for_account(venue("v"), account("s"), None, at, event)
    };
    let borrow = |value: &str| {
        json!({"BorrowLend": {"token_index": 150, "token": "HYPE", "borrow_basis": value,
               "borrow_value": value, "supply_basis": "0", "supply_value": "0"}})
    };
    let health = || json!({"LendHealth": {"health": "healthy", "health_factor": null}});
    let read = [
        lend(1, borrow("2")),
        lend(1, health()),
        lend(7, health()), // repaid
    ];
    assert_eq!(borrows(&read, 0), []);
    assert_eq!(borrows(&read, 9), []);
    given.unmeasured = borrows(&read, 6);
    assert_eq!(given.unmeasured.len(), 1);
    assert_eq!(borrows(&[lend(1, borrow("0"))], 6), []);

    let s = given.at(0, EXPIRY + 1).unwrap();
    let what: Vec<Missing> = s.missing.iter().map(|l| l.what.clone()).collect();
    assert_eq!(
        what,
        [
            Missing::Price(Held::Position(id("v", "ETH-PERP"))),
            Missing::Settlement(id("v", "ETH-CALL")),
            Missing::Terms(id("v", "NEW")),
            Missing::Unconverted("fills on IN: no reference data".into()),
            Missing::Unmeasured("HYPE borrowed".into()),
        ]
    );
    let whose = |l: &Lacking| l.account == Some(account("s"));
    assert!(s.missing.iter().all(whose));
}

#[test]
fn a_venue_that_disagrees_is_reported_and_changes_nothing() {
    let perp = || id("v", "ETH-PERP");
    let bookings = vec![
        on("v", "s", 1, trade(perp(), "a1", "1", "3", "100", "0")),
        on("v", "s", 2, trade(perp(), "b1", "2", "-1", "100", "0")),
        on(
            "v",
            "s",
            3,
            trade(id("v", "HYPE/USDC"), "a2", "3", "5", "20", "0"),
        ),
    ];
    let mut given = Given::new(bookings, &["v"], &moving_price);
    let holding = |instrument, quantity: &str| Holding {
        instrument,
        quantity: n(quantity),
        entry: None,
    };
    given.stated = vec![holding(perp(), "2"), holding(id("v", "HYPE/USDT0"), "5")];
    assert_eq!(given.at(0, 9).unwrap().differences, []);

    given.stated = vec![holding(perp(), "2.5")];
    let s = given.at(0, 9).unwrap();
    let differs = |held, calculated: &str, stated: &str, difference: &str| Difference {
        venue: venue("v"),
        account: account("s"),
        held,
        calculated: n(calculated),
        stated: n(stated),
        difference: n(difference),
    };
    let token = Held::Token {
        venue: venue("v"),
        asset: "HYPE".into(),
    };
    assert_eq!(
        s.differences,
        [
            differs(token, "5", "0", "-5"),
            differs(Held::Position(perp()), "2", "2.5", "0.5"),
        ]
    );
    let sizes: Vec<Num> = s.closing.iter().map(|p| p.quantity).collect();
    assert_eq!(sizes, [n("5"), n("3"), n("-1")]);
}

#[test]
fn two_epochs_of_a_paper_account_are_refused() {
    let mut a = on(
        "v",
        "s",
        1,
        trade(id("v", "ETH-PERP"), "a", "1", "1", "100", "0"),
    );
    a.epoch = Some(1);
    let mut b = on(
        "v",
        "s",
        2,
        trade(id("v", "ETH-PERP"), "a", "2", "1", "100", "0"),
    );
    b.epoch = Some(2);
    let refused = Given::new(vec![a, b], &["v"], &moving_price).at(0, 9);
    assert_eq!(refused, Err(MixedEpochs(venue("v"), account("s"))));
}

/// A run of hexadecimal long enough to be an address, a hash or a key.
fn long_hex(text: &str) -> Option<&str> {
    text.split(|c: char| !c.is_ascii_hexdigit() && c != 'x')
        .find(|run| run.trim_start_matches("0x").len() >= 32)
}

/// Made from events as the ledgers record them, of every converted kind and
/// of ones that are not.
#[test]
fn an_exported_snapshot_holds_no_address_hash_or_key() {
    let hash = "c0ffee".repeat(11);
    assert!(long_hex(&format!("\"0x{}\"", &hash[..40])).is_some());
    let event = |at: i64, body: serde_json::Value| {
        let event: Event = serde_json::from_value(body).unwrap();
        Envelope::for_account(venue("hyperliquid"), account("alpha"), Some(at), at, event)
    };
    let events = [
        event(
            1,
            json!({"Fill": {"market": "PURR/USDC", "side": "bid", "price": "2", "size": "9",
              "order_id": "7", "trade_id": "8", "fee": "0.1", "fee_token": "USDC"}}),
        ),
        event(
            2,
            json!({"LedgerUpdate": {"kind": "send", "token": "USDC", "amount": "5",
              "direction": "out", "fee": "1", "fee_token": "USDC", "effect": {"known": []},
              "counterparty": {"fingerprint": "a1b2c3d4e5f60718"}}}),
        ),
        event(
            3,
            json!({"LedgerUpdate": {"kind": "other", "effect": {"known": []},
              "counterparty": {"fingerprint": "a1b2c3d4e5f60718"}}}),
        ),
        event(
            4,
            json!({"Fill": {"market": "NOPE", "side": "bid", "price": "2", "size": "9",
              "order_id": "7", "trade_id": "9", "fee": "0.1"}}),
        ),
    ];
    let mut given = Given::new(Vec::new(), &["hyperliquid"], &moving_price);
    let marks = Marks::default();
    given.converted = convert(&events, &given.reference, &marks, &Converters::default());
    let s = given.at(0, 9).unwrap();
    assert!(!s.bookings.is_empty() && !s.missing.is_empty());
    let text = serde_json::to_string(&s).unwrap();
    assert_eq!(long_hex(&text), None);
    for word in ["0x", "hash", "wallet", "address", "secret"] {
        assert!(!text.contains(word), "{word} in {text}");
    }
}

// ---- the documented example -------------------------------------------------

/// An option bought before the window and partly sold in it, a perpetual
/// hedge with funding, and spot bought with its fee in the token.
fn example() -> Snapshot {
    let (derive, hl) = ("derive-xyz", "hyperliquid");
    let Detail::Fill(mut spot) = trade(id(hl, "HYPE/USDC"), "x1", "5", "10", "40", "0") else {
        panic!()
    };
    spot.fee = Some(Money::new(n("0.01"), "HYPE"));
    let bookings = vec![
        on(
            derive,
            "options",
            HOUR,
            trade(id(derive, "ETH-CALL"), "a1", "1", "20", "150", "2"),
        ),
        on(
            derive,
            "options",
            25 * HOUR,
            trade(id(derive, "ETH-CALL"), "a2", "2", "-5", "170", "1"),
        ),
        on(
            hl,
            "hedge",
            26 * HOUR,
            trade(id(hl, "ETH-PERP"), "a3", "3", "-0.8", "4100", "1.5"),
        ),
        on(hl, "hedge", 27 * HOUR, paid(id(hl, "ETH-PERP"), "0.35")),
        on(hl, "hedge", 28 * HOUR, Detail::Fill(spot)),
    ];
    let price = |id: &InstrumentId, at: i64| {
        Some(n(match (id.market.as_str(), at == 48 * HOUR) {
            ("ETH-CALL", false) => "155",
            ("ETH-CALL", true) => "140",
            ("ETH-PERP", _) => "4050",
            _ => "41",
        }))
    };
    Given::new(bookings, &[derive, hl], &price)
        .at(24 * HOUR, 48 * HOUR)
        .unwrap()
}

#[test]
fn the_documented_example_is_what_is_written_and_what_it_says() {
    let doc = include_str!("../../../../docs/position-snapshot.md");
    let made = serde_json::to_string_pretty(&example()).unwrap();
    let written = doc.split("```json\n").nth(1).unwrap_or_default();
    let written = written.split("```").next().unwrap_or_default();
    assert_eq!(
        written.trim(),
        made,
        "docs/position-snapshot.md is out of date"
    );
    let s = Snapshot::read(written).unwrap();
    assert_eq!(s, example());
    assert_eq!(s.missing, []);
    let (quantity, pnl) = read_alone(&s);
    assert_eq!(quantity, closing(&s));
    assert!(doc.contains(&format!("**{}**", pnl.normalize())), "{pnl}");
}
