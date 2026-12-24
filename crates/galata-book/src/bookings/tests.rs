//! Every fixture is synthetic: no account, identifier or amount is a real one.

use std::str::FromStr;

use galata_wire::booking::{Correction, Fill as Booked, InstrumentId, Money, Moved, PriceSource};
use galata_wire::watchlist::{SpotListing, SpotPair};
use galata_wire::{Num, Ticker};
use serde_json::{Value, json};

use super::*;
use crate::assets::Assets;

const CALL: &str = "ETH-20261225-4000-C";
/// 08:00 UTC on the date in the name, as the venue states it.
const EXPIRY: i64 = 1_798_185_600_000_000;

fn n(s: &str) -> Num {
    Num::from_str(s).unwrap()
}
fn venue(v: &str) -> Venue {
    Venue::new(v).unwrap()
}
fn id(v: &str, dex: Option<&str>, market: &str) -> InstrumentId {
    InstrumentId::new(venue(v), dex.map(str::to_string), market)
}

fn event(kind: &str, body: Value) -> Event {
    serde_json::from_value(json!({ kind: body })).unwrap()
}

/// An event of the account `alpha`, heard when it happened.
fn on(v: &str, at: i64, kind: &str, body: Value) -> Envelope {
    let account = Account::new("alpha").unwrap();
    Envelope::for_account(venue(v), account, Some(at), at, event(kind, body))
}

/// `base` with `over`'s fields in place of its own.
fn with(mut base: Value, over: Value) -> Value {
    let fields = base.as_object_mut().unwrap();
    fields.extend(over.as_object().unwrap().clone());
    base
}

fn fill(over: Value) -> Value {
    with(
        json!({"market": "BTC", "side": "bid", "price": "100", "size": "2",
               "order_id": "o1", "trade_id": "t1", "fee": "0.5"}),
        over,
    )
}

fn update(over: Value) -> Value {
    with(json!({"kind": "deposit", "effect": {"known": []}}), over)
}

fn instrument(v: &str, name: &str, over: Value) -> Envelope {
    let ticker = Ticker::new(name.rsplit(':').next().unwrap()).unwrap();
    let body = with(
        json!({"tick_size": "0.1", "lot_size": "0.1", "min_size": "0.1",
               "contract_type": "perp", "base": "BTC", "quote": "USDC",
               "hours": "continuous", "active": true, "observed_at": 1,
               "venue_symbol": name}),
        over,
    );
    Envelope::new(venue(v), ticker, None, 1, event("Instrument", body))
}

fn assets() -> Assets {
    let table: toml::Table = toml::from_str("aliases = { UBTC = \"BTC\" }").unwrap();
    Assets::parse(Some(&table)).unwrap()
}

fn reference() -> Reference {
    let mut r = Reference::default();
    for i in [
        instrument("hyperliquid", "BTC", json!({})),
        instrument(
            "hyperliquid",
            "xyz:GOLD",
            json!({"base": "GOLD", "dex": "xyz"}),
        ),
        instrument("derive-xyz", "BTC-PERP", json!({"quote": "USD"})),
        instrument(
            "derive-xyz",
            CALL,
            json!({"contract_type": "option", "base": "ETH", "quote": "USD",
                   "strike": "4000", "right": "call", "expiry_micros": EXPIRY}),
        ),
    ] {
        r.instrument(&i);
    }
    let pair = |name: &str, base: &str| SpotPair {
        name: name.into(),
        base: base.into(),
        quote: "USDC".into(),
        active: true,
        mark: None,
    };
    let listing = SpotListing {
        venue: "hyperliquid".into(),
        read_at_micros: 1,
        refresh_secs: 60,
        pairs: vec![pair("@142", "UBTC"), pair("PURR/USDC", "PURR")],
    };
    r.spot_pairs(&listing, &assets());
    r
}

fn converted(events: &[Envelope]) -> Converted {
    convert(
        events,
        &reference(),
        &Marks::default(),
        &Converters::default(),
    )
}

/// The bookings of a record that converts whole.
fn details(events: &[Envelope]) -> Vec<Detail> {
    let c = converted(events);
    assert_eq!(c.unconverted, [], "converts whole");
    c.bookings.into_iter().map(|b| b.detail).collect()
}

/// Why the one event was not booked.
fn why(e: Envelope) -> String {
    let c = converted(&[e]);
    assert_eq!(c.bookings, []);
    assert_eq!(c.unconverted.len(), 1);
    c.unconverted[0].why.clone()
}

fn booked(d: &Detail) -> &Booked {
    match d {
        Detail::Fill(f) => f,
        other => panic!("{other:?}"),
    }
}

// ---- Hyperliquid -----------------------------------------------------------

#[test]
fn hyperliquid_fills_name_their_instrument_and_sign_their_quantity() {
    let got = details(&[
        on("hyperliquid", 1, "Fill", fill(json!({"fee_token": "USDC"}))),
        on(
            "hyperliquid",
            2,
            "Fill",
            fill(
                json!({"market": "GOLD", "dex": "xyz", "side": "ask", "trade_id": "t2",
                        "fee": "-0.1", "fee_token": "USDC"}),
            ),
        ),
    ]);
    let (btc, gold) = (booked(&got[0]), booked(&got[1]));
    assert_eq!(btc.instrument, id("hyperliquid", None, "BTC"));
    assert_eq!(btc.quantity, n("2"));
    assert_eq!(btc.fee, Some(Money::new(n("0.5"), "USDC")));
    assert_eq!(gold.instrument, id("hyperliquid", Some("xyz"), "GOLD"));
    assert_eq!(gold.quantity, n("-2"), "sold");
    assert_eq!(gold.fee, Some(Money::new(n("-0.1"), "USDC")), "a rebate");
}

#[test]
fn a_spot_pair_known_by_its_index_resolves_with_no_buy_and_keeps_a_fee_in_the_token() {
    let spot = |over| fill(with(json!({"market": "@142"}), over));
    let sold = spot(json!({"side": "ask", "fee_token": "USDC"}));
    let bought = spot(json!({"trade_id": "t2", "fee": "0.01", "fee_token": "UBTC"}));
    assert_eq!(
        booked(&details(&[on("hyperliquid", 1, "Fill", sold)])[0]).instrument,
        id("hyperliquid", None, "@142")
    );
    let terms = reference().of(&id("hyperliquid", None, "@142")).unwrap();
    assert_eq!(terms.contract, Contract::Spot);
    assert_eq!(
        (terms.underlying.as_str(), terms.quote.as_str()),
        ("BTC", "USDC")
    );
    let got = details(&[on("hyperliquid", 1, "Fill", bought)]);
    assert_eq!(
        booked(&got[0]).quantity,
        n("2"),
        "as traded, before the fee"
    );
    assert_eq!(booked(&got[0]).fee, Some(Money::new(n("0.01"), "UBTC")));
}

#[test]
fn hyperliquid_funding_and_cash_are_booked_as_the_account_sees_them() {
    let got = details(&[
        on(
            "hyperliquid",
            1,
            "FundingPayment",
            json!({"ticker": "BTC", "usdc": "-1.5"}),
        ),
        on(
            "hyperliquid",
            2,
            "LedgerUpdate",
            update(json!({"amount": "50", "direction": "in"})),
        ),
        on(
            "hyperliquid",
            3,
            "LedgerUpdate",
            update(json!({"kind": "withdraw", "amount": "20", "direction": "out", "fee": "1"})),
        ),
        // Between the account's own dexes, twice over: nothing left it.
        on(
            "hyperliquid",
            4,
            "LedgerUpdate",
            update(json!({"kind": "accountClassTransfer"})),
        ),
        on(
            "hyperliquid",
            5,
            "LedgerUpdate",
            update(json!({"kind": "send", "amount": "9"})),
        ),
    ]);
    assert_eq!(got.len(), 4);
    let Detail::Funding(paid) = &got[0] else {
        panic!()
    };
    assert_eq!(paid.amount, Money::new(n("-1.5"), "USDC"));
    let cash: Vec<_> = got[1..]
        .iter()
        .map(|d| match d {
            Detail::Transfer(t) => ("moved", t.moved.clone()),
            Detail::Fee(f) => ("fee", Moved::Money(f.cost.clone())),
            other => panic!("{other:?}"),
        })
        .collect();
    let usdc = |amount| Moved::Money(Money::new(n(amount), "USDC"));
    assert!(cash.contains(&("moved", usdc("50"))));
    assert!(cash.contains(&("moved", usdc("-20"))));
    assert!(cash.contains(&("fee", usdc("1"))));
}

#[test]
fn a_liquidation_carried_out_by_fills_is_booked_once_as_its_fills() {
    let taken = json!({"phase": "taken", "id": "BTC:5", "trade_ids": ["t1"],
                       "positions": [{"market": "BTC", "amount": "-2"}]});
    let filled = fill(json!({"side": "ask", "fee_token": "USDC", "liquidated": true}));
    let got = details(&[
        on("hyperliquid", 5, "Fill", filled),
        on("hyperliquid", 5, "Liquidation", taken.clone()),
    ]);
    assert_eq!(got.len(), 1);
    assert_eq!(booked(&got[0]).quantity, n("-2"));
    assert!(why(on("hyperliquid", 5, "Liquidation", taken)).contains("does not hold"));
}

// ---- Derive ----------------------------------------------------------------

#[test]
fn derive_fills_resolve_an_option_and_group_an_rfqs_legs() {
    let leg = |market: &str, trade: &str| {
        let over = json!({"market": market, "trade_id": trade, "package": "rfq-1",
                          "is_transfer": false});
        on("derive-xyz", 1, "Fill", fill(over))
    };
    let got = details(&[leg(CALL, "t1"), leg("BTC-PERP", "t2")]);
    assert_eq!(got.len(), 2);
    for d in &got {
        assert_eq!(booked(d).context.package.as_deref(), Some("rfq-1"));
        assert_eq!(booked(d).fee, Some(Money::new(n("0.5"), "USDC")));
    }
    let terms = reference().of(&booked(&got[0]).instrument).unwrap();
    let Contract::Option(option) = terms.contract else {
        panic!()
    };
    assert_eq!((option.strike, option.expiry_micros), (n("4000"), EXPIRY));
    assert_eq!(
        (terms.quote.as_str(), terms.settlement.as_str()),
        ("USD", "USDC")
    );
}

#[test]
fn a_position_moved_between_subaccounts_is_a_transfer_in_each_and_no_trade() {
    let side = |account: &str, side: &str| {
        let over = json!({"market": CALL, "side": side, "fee": "0", "is_transfer": true,
                          "order_id": account});
        let account = Account::new(account).unwrap();
        Envelope::for_account(
            venue("derive-xyz"),
            account,
            Some(1),
            1,
            event("Fill", fill(over)),
        )
    };
    let c = converted(&[side("one", "ask"), side("two", "bid")]);
    assert_eq!(c.unconverted, []);
    let mut value = Num::ZERO;
    let mut quantity = Num::ZERO;
    for b in &c.bookings {
        let Detail::Transfer(t) = &b.detail else {
            panic!("{b:?}")
        };
        let Moved::Position {
            quantity: q, price, ..
        } = &t.moved
        else {
            panic!("{t:?}")
        };
        quantity += q;
        value += q * price.unwrap();
    }
    assert_eq!(c.bookings.len(), 2);
    assert_eq!((quantity, value), (Num::ZERO, Num::ZERO), "the two cancel");
}

#[test]
fn a_fee_not_stated_is_unknown_and_an_old_row_without_the_mark_is_counted() {
    let c = converted(&[on(
        "derive-xyz",
        1,
        "Fill",
        fill(json!({"market": "BTC-PERP", "fee": null})),
    )]);
    assert_eq!(booked(&c.bookings[0].detail).fee, None);
    assert_eq!(c.transfer_not_stated, 1);
}

#[test]
fn derive_pays_funding_twice_at_one_moment_and_both_are_booked() {
    let paid = |usdc: &str| {
        let body = json!({"ticker": "BTC-PERP", "usdc": usdc});
        on("derive-xyz", 1, "FundingPayment", body)
    };
    assert_eq!(details(&[paid("1"), paid("2"), paid("1")]).len(), 2);
}

#[test]
fn derive_cash_moves_are_booked_and_only_the_sender_pays_the_fee() {
    let moves = |over| on("derive-xyz", 1, "LedgerUpdate", update(over));
    let got = details(&[
        moves(json!({"amount": "40", "direction": "in", "fee": "1"})),
        moves(json!({"kind": "withdrawal", "amount": "30", "direction": "out", "fee": "1"})),
        moves(json!({"kind": "transfer", "amount": "5", "direction": "in", "token": "ETH"})),
    ]);
    let mut moved: Vec<_> = got
        .iter()
        .filter_map(|d| match d {
            Detail::Transfer(t) => match &t.moved {
                Moved::Money(m) => Some((m.amount, m.currency.as_str())),
                other => panic!("{other:?}"),
            },
            _ => None,
        })
        .collect();
    moved.sort();
    assert_eq!(
        moved,
        [(n("-30"), "USDC"), (n("5"), "ETH"), (n("40"), "USDC")]
    );
    let fees: Vec<_> = got.iter().filter(|d| matches!(d, Detail::Fee(_))).collect();
    assert_eq!(fees.len(), 1);
    let sent = json!({"kind": "transfer", "amount": "5", "direction": "out", "token": "ETH",
                      "fee": "0.1"});
    assert!(why(moves(sent)).contains("currency"));
}

#[test]
fn a_derive_auctions_opening_books_its_fee() {
    let opened = json!({"phase": "opened", "id": "1", "fee": "3"});
    let got = details(&[on("derive-xyz", 1, "Liquidation", opened)]);
    let Detail::Fee(fee) = &got[0] else { panic!() };
    assert_eq!(fee.cost, Money::new(n("3"), "USDC"));
}

#[test]
fn what_a_derive_liquidation_takes_leaves_at_its_mark_and_the_total_is_the_cash() {
    let r = reference();
    let mark = |name: &str, price: &str| {
        let body = event("Mark", json!({"mark": price}));
        Envelope::new(
            venue("derive-xyz"),
            Ticker::new(name).unwrap(),
            Some(1),
            1,
            body,
        )
    };
    let both = [mark(CALL, "300"), mark("BTC-PERP", "90000")];
    let of = |marks: &[Envelope], over: Value| {
        let taken = json!({"phase": "taken", "id": "op", "cash": "620",
            "positions": [{"market": CALL, "amount": "-2"},
                          {"market": "BTC-PERP", "amount": "0.1"}],
            "collateral": [{"market": "USDC", "amount": "-40"}]});
        let events = [on("derive-xyz", 2, "Liquidation", with(taken, over))];
        convert(&events, &r, &Marks::of(marks, &r), &Converters::default())
    };
    let c = of(&both, json!({}));
    assert_eq!(c.unconverted, []);
    let (mut options, mut cost, mut perpetuals) = (Num::ZERO, Num::ZERO, 0);
    for b in &c.bookings {
        match &b.detail {
            Detail::Fill(f) if f.instrument.market == CALL => {
                options -= f.quantity * f.price.unwrap();
            }
            Detail::Fill(f) => {
                assert_eq!((f.quantity, f.price), (n("0.1"), Some(n("90000"))));
                perpetuals += 1;
            }
            Detail::Fee(f) => cost += f.cost.amount,
            other => panic!("{other:?}"),
        }
    }
    assert_eq!((options, cost, perpetuals), (n("600"), n("20"), 1));
    assert_eq!(
        options - cost,
        n("580"),
        "the 620 received less the 40 slice"
    );

    for (marks, over, reason) in [
        (&both[..1], json!({}), "no fresh mark"),
        (&both[..], json!({"cash": null}), "states no cash"),
        (
            &both[..],
            json!({"collateral": [{"market": "ETH", "amount": "-1"}]}),
            "not USDC",
        ),
    ] {
        let c = of(marks, over);
        assert_eq!(c.bookings, [], "all of it or none");
        assert!(c.unconverted[0].why.contains(reason), "{c:?}");
    }
}

// ---- paper -----------------------------------------------------------------

fn epoch(at: i64) -> Envelope {
    let body = update(json!({"kind": "paper_epoch", "amount": "1000"}));
    on("paper", at, "LedgerUpdate", body)
}

fn paper(over: Value) -> Value {
    let stated = json!({"instrument_venue": "hyperliquid", "fill_model": "touch",
                        "fee_token": "USDC"});
    fill(with(stated, over))
}

#[test]
fn a_paper_option_settles_by_what_its_row_states_and_not_by_its_order_id() {
    let option = json!({"instrument_venue": "derive-xyz", "market": CALL, "price": "250",
                        "side": "ask", "fee": "0"});
    let settled = paper(with(option.clone(), json!({"fill_model": "settlement"})));
    let traded = paper(with(
        option,
        json!({"order_id": "settlement-x", "trade_id": "t2"}),
    ));
    let got = details(&[
        epoch(0),
        on("paper", 1, "Fill", settled),
        on("paper", 2, "Fill", traded),
    ]);
    let Detail::Settlement(s) = &got[1] else {
        panic!("{:?}", got[1])
    };
    assert_eq!((s.quantity, s.expiry_micros), (n("-2"), EXPIRY));
    assert_eq!(s.cash, Money::new(n("500"), "USDC"), "a long receives");
    assert_eq!(
        s.settlement_price, None,
        "the row states the option's value"
    );
    assert!(matches!(got[2], Detail::Fill(_)), "a name decides nothing");
}

#[test]
fn robinhood_crypto_is_spot_and_a_reset_starts_another_history() {
    let coin = || paper(json!({"instrument_venue": "rh-crypto"}));
    let c = converted(&[
        epoch(0),
        on("paper", 1, "Fill", coin()),
        epoch(5),
        on("paper", 5, "Fill", coin()),
    ]);
    assert_eq!(c.unconverted, []);
    let fills: Vec<_> = c
        .bookings
        .iter()
        .filter(|b| matches!(b.detail, Detail::Fill(_)))
        .map(|b| (b.epoch, booked(&b.detail).instrument.clone()))
        .collect();
    let coin = id("rh-crypto", None, "BTC");
    assert_eq!(reference().of(&coin).unwrap().contract, Contract::Spot);
    assert_eq!(fills, [(Some(1), coin.clone()), (Some(2), coin)]);
}

#[test]
fn paper_funding_takes_its_venue_from_the_accounts_own_fills() {
    let funding = || {
        on(
            "paper",
            3,
            "FundingPayment",
            json!({"ticker": "BTC", "usdc": "2"}),
        )
    };
    let on_venue = |v: &str, trade: &str| {
        let over = json!({"instrument_venue": v, "trade_id": trade});
        on("paper", 1, "Fill", paper(over))
    };
    // A spot holding of the same name pays no funding, and is not confused.
    let got = details(&[
        epoch(0),
        on_venue("hyperliquid", "t1"),
        on_venue("rh-crypto", "t2"),
        funding(),
    ]);
    let Some(Detail::Funding(f)) = got.last() else {
        panic!()
    };
    assert_eq!(f.instrument, id("hyperliquid", None, "BTC"));

    let reasons = |events: &[Envelope]| {
        let rows = converted(events).unconverted;
        assert_eq!(rows.len(), 1, "{rows:?}");
        rows[0].why.clone()
    };
    assert!(reasons(&[epoch(0), funding()]).contains("no fill"));
    let mut two = reference();
    two.instrument(&instrument("derive-xyz", "BTC", json!({})));
    let events = [
        epoch(0),
        on_venue("hyperliquid", "t1"),
        on_venue("derive-xyz", "t2"),
        funding(),
    ];
    let c = convert(&events, &two, &Marks::default(), &Converters::default());
    assert!(c.unconverted[0].why.contains("more than one"));
}

#[test]
fn an_older_paper_row_is_reported_for_what_it_does_not_state() {
    for (over, reason) in [
        (json!({"instrument_venue": null}), "names no venue"),
        (json!({"fill_model": null}), "does not state how"),
    ] {
        let c = converted(&[epoch(0), on("paper", 1, "Fill", paper(over))]);
        assert_eq!(c.unconverted.len(), 1);
        assert!(c.unconverted[0].why.contains(reason), "{c:?}");
    }
    assert!(why(on("paper", 1, "Fill", paper(json!({})))).contains("first epoch"));
}

// ---- what is not booked ----------------------------------------------------

#[test]
fn an_event_not_known_and_an_instrument_not_listed_are_each_named() {
    let c = converted(&[
        on(
            "hyperliquid",
            1,
            "Fill",
            fill(json!({"market": "NEW", "fee_token": "USDC"})),
        ),
        on(
            "hyperliquid",
            2,
            "LedgerUpdate",
            update(json!({"kind": "borrowLend"})),
        ),
        on("elsewhere", 3, "Fill", fill(json!({}))),
    ]);
    assert_eq!(c.bookings, []);
    let said: Vec<_> = c
        .unconverted
        .iter()
        .map(|u| (u.kind, u.market.as_deref()))
        .collect();
    assert!(said.contains(&(Kind::Fills, Some("NEW"))));
    let whys: Vec<_> = c.unconverted.iter().map(|u| u.why.as_str()).collect();
    for part in ["no reference data", "borrowLend", "no converter"] {
        assert!(whys.iter().any(|w| w.contains(part)), "{part}: {whys:?}");
    }
}

#[test]
fn a_fee_in_no_currency_and_a_multiplier_not_verified_are_refused() {
    assert!(why(on("hyperliquid", 1, "Fill", fill(json!({})))).contains("currency"));
    let mut r = Reference::default();
    r.instrument(&instrument(
        "hyperliquid",
        "BTC",
        json!({"ui_multiplier": "10"}),
    ));
    let said = r.of(&id("hyperliquid", None, "BTC")).unwrap_err();
    assert!(said.contains("multiplier"));
}

#[test]
fn a_perpetual_named_like_an_option_is_what_its_reference_data_says() {
    let mut r = reference();
    r.instrument(&instrument("derive-xyz", CALL, json!({"observed_at": 2})));
    assert_eq!(
        r.of(&id("derive-xyz", None, CALL)).unwrap().contract,
        Contract::Perpetual
    );
}

#[test]
fn another_venue_needs_only_its_converter() {
    fn theirs(record: &Record<'_>, e: &Envelope, _: i64) -> Conversion {
        let Event::Fill(f) = &e.event else {
            return Err("not a fill".into());
        };
        let terms = record.reference.get(record.venue, None, &f.market)?;
        Ok(vec![Detail::Fill(Booked {
            instrument: terms.instrument,
            quantity: f.size,
            price: Some(f.price),
            fee: None,
            order_id: f.order_id.clone(),
            trade_id: f.trade_id.clone(),
            forced: false,
            context: Default::default(),
        })])
    }
    let mut r = Reference::default();
    r.instrument(&instrument("elsewhere", "BTC", json!({})));
    let converters = Converters::default().with("elsewhere", theirs);
    let c = convert(
        &[on("elsewhere", 1, "Fill", fill(json!({})))],
        &r,
        &Marks::default(),
        &converters,
    );
    assert_eq!((c.bookings.len(), c.unconverted.len()), (1, 0));
}

/// A venue that states its trades in lots of a hundredth, sells as negative,
/// and pays a rebate as a positive number: nothing of it reaches the P&L.
#[test]
fn a_venue_added_only_as_a_converter_has_its_pnl() {
    fn theirs(record: &Record<'_>, e: &Envelope, _: i64) -> Conversion {
        let terms = |market: &str| record.reference.get(record.venue, None, market);
        Ok(vec![match &e.event {
            Event::Fill(f) => Detail::Fill(Booked {
                instrument: terms(&f.market)?.instrument,
                quantity: f.size / n("100"),
                price: Some(f.price),
                fee: f.fee.map(|rebate| Money::new(-rebate, "USDC")),
                order_id: f.order_id.clone(),
                trade_id: f.trade_id.clone(),
                forced: false,
                context: Default::default(),
            }),
            _ => return Err("not a fill".into()),
        }])
    }
    let mut r = Reference::default();
    r.instrument(&instrument("elsewhere", "BTC", json!({})));
    let id = id("elsewhere", None, "BTC");
    let trade = |at, trade: &str, size: &str, price: &str, rebate: &str| {
        let over = json!({"trade_id": trade, "size": size, "price": price, "fee": rebate});
        on("elsewhere", at, "Fill", fill(over))
    };
    let c = convert(
        &[
            trade(1, "t1", "300", "100", "0.5"),
            trade(2, "t2", "-100", "130", "-2"),
        ],
        &r,
        &Marks::default(),
        &Converters::default().with("elsewhere", theirs),
    );
    assert_eq!(c.unconverted, []);

    let assets = assets();
    let dollars = Dollars {
        assets: &assets,
        rate: &|_, _| None,
    };
    let b = books(&c.bookings, &Owners::default(), &r, dollars, &[0, 10]);
    let open = Prices::new(PriceSource::VenueMark, 0);
    let mut close = Prices::new(PriceSource::VenueMark, 10);
    close.state(&id, n("110"), 9, &r, dollars);
    let p = pnl((&b[0], &open), (&b[1], &close), &c.unconverted, &[]).unwrap();
    let f = p.total();
    // Three bought at 100, one sold at 130, two left at 110.
    assert_eq!(f.realised, Some(n("30")));
    assert_eq!(f.unrealised, Some(n("20")));
    assert_eq!(f.fees, Some(n("1.5")));
    assert_eq!(f.total, Some(n("48.5")));
}

// ---- once, corrected, rebuilt ----------------------------------------------

#[test]
fn a_record_read_twice_in_any_order_gives_the_same_bookings() {
    let mut events = vec![
        on("hyperliquid", 1, "Fill", fill(json!({"fee_token": "USDC"}))),
        on(
            "hyperliquid",
            1,
            "Fill",
            fill(json!({"fee_token": "USDC", "order_id": "o2"})),
        ),
        on(
            "hyperliquid",
            2,
            "FundingPayment",
            json!({"ticker": "BTC", "usdc": "1"}),
        ),
    ];
    let once = converted(&events);
    assert_eq!(once.bookings.len(), 3, "both sides of one trade");
    events.extend(events.clone());
    events.reverse();
    assert_eq!(converted(&events), once);
}

#[test]
fn a_sends_fee_is_booked_in_its_token_and_refused_where_none_is_stated() {
    let sent = |over: Value| {
        on(
            "hyperliquid",
            1,
            "LedgerUpdate",
            update(with(
                json!({"kind": "send", "amount": "9", "direction": "out", "token": "HYPE"}),
                over,
            )),
        )
    };
    let got = details(&[sent(json!({"fee": "0.1", "fee_token": "USDC"}))]);
    assert!(
        got.iter()
            .any(|d| matches!(d, Detail::Fee(f) if f.cost == Money::new(n("0.1"), "USDC")))
    );
    assert_eq!(details(&[sent(json!({"fee": "0"}))]).len(), 1);
    assert!(why(sent(json!({"fee": "0.1"}))).contains("not its currency"));
    assert!(why(sent(json!({}))).contains("fee is not stated"));
}

#[test]
fn a_derive_settlement_closes_what_was_held_for_the_cash_stated() {
    let settled = |instrument: &str| {
        on(
            "derive-xyz",
            EXPIRY,
            "OptionSettlement",
            json!({"instrument": instrument, "expiry_micros": EXPIRY, "amount": "-2",
                   "settlement_price": "4100.5", "value": "-201"}),
        )
    };
    // The whole history is read again each time.
    let got = details(&[settled(CALL), settled(CALL)]);
    let [Detail::Settlement(s)] = &got[..] else {
        panic!("{got:?}")
    };
    assert_eq!(s.quantity, n("2"), "a short is bought back");
    assert_eq!(s.settlement_price, Some(n("4100.5")));
    assert_eq!(s.cash, Money::new(n("-201"), "USDC"), "and paid for");
    assert_eq!(s.expiry_micros, EXPIRY);
    assert!(why(settled("BTC-PERP")).contains("not an option"));
}

#[test]
fn a_fill_revision_corrects_the_fill_it_restates() {
    let stated = |recv: i64, kind: &str, fee: &str| {
        let mut e = on(
            "hyperliquid",
            1,
            kind,
            fill(json!({"fee": fee, "fee_token": "USDC"})),
        );
        e.recv_micros = recv;
        e
    };
    let c = converted(&[stated(10, "Fill", "0.5"), stated(20, "FillRevision", "0.6")]);
    assert_eq!(c.unconverted, []);
    assert_eq!(c.bookings.len(), 2);
    assert!(matches!(
        &c.bookings[1].detail,
        Detail::Correction(Correction { revised: Some(d), .. })
            if booked(d).fee == Some(Money::new(n("0.6"), "USDC"))
    ));
}

#[test]
fn a_restated_fee_is_a_correction_and_the_original_can_be_read() {
    let stated = |recv: i64, fee: &str| {
        let mut e = on(
            "hyperliquid",
            1,
            "Fill",
            fill(json!({"fee": fee, "fee_token": "USDC"})),
        );
        e.recv_micros = recv;
        e
    };
    let c = converted(&[stated(30, "0.7"), stated(10, "0.5"), stated(20, "0.6")]);
    let fee = |d: &Detail| booked(d).fee.as_ref().unwrap().amount;
    assert_eq!(c.bookings.len(), 3);
    assert_eq!(fee(&c.bookings[0].detail), n("0.5"), "the original");
    let revised: Vec<_> = c.bookings[1..]
        .iter()
        .map(|b| match &b.detail {
            Detail::Correction(Correction {
                replaces,
                revision,
                revised,
            }) => {
                assert_eq!(*replaces, c.bookings[0].id().key);
                (*revision, fee(revised.as_deref().unwrap()))
            }
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(revised, [(1, n("0.6")), (2, n("0.7"))]);
}

// ---- openings --------------------------------------------------------------

fn opened(holdings: &[Holding], events: &[Envelope]) -> Openings {
    let (v, a) = (venue("hyperliquid"), Account::new("alpha").unwrap());
    openings(
        (&v, &a),
        holdings,
        &converted(events),
        &reference(),
        &assets(),
        1,
    )
}

fn holds(market: &str, quantity: &str, entry: Option<&str>) -> Holding {
    Holding {
        instrument: id("hyperliquid", None, market),
        quantity: n(quantity),
        entry: entry.map(n),
    }
}

fn balances(o: &Openings) -> Vec<(String, Num, Option<Num>)> {
    o.bookings
        .iter()
        .map(|b| match &b.detail {
            Detail::OpeningBalance(o) => (o.instrument.market.clone(), o.quantity, o.entry),
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn an_opening_is_what_is_held_less_what_changed_and_an_unknown_entry_stays_unknown() {
    let bought = || on("hyperliquid", 5, "Fill", fill(json!({"fee_token": "USDC"})));
    let o = opened(&[holds("BTC", "5", None)], &[bought()]);
    assert_eq!(balances(&o), [("BTC".into(), n("3"), None)]);
    assert_eq!(o.bookings[0].at_micros, 0, "before the record");
    let o = opened(&[holds("BTC", "5", Some("90"))], &[bought()]);
    assert_eq!(balances(&o), [("BTC".into(), n("3"), Some(n("90")))]);
    // Closed since: nothing is held now, and something was.
    assert_eq!(
        balances(&opened(&[], &[bought()])),
        [("BTC".into(), n("-2"), None)]
    );
    assert_eq!(
        balances(&opened(&[holds("BTC", "2", None)], &[bought()])),
        []
    );
}

#[test]
fn a_tokens_opening_counts_its_fees_and_transfers() {
    let bought = fill(json!({"market": "@142", "fee": "0.01", "fee_token": "UBTC"}));
    let sent =
        json!({"kind": "spotTransfer", "token": "UBTC", "amount": "0.5", "direction": "out"});
    let o = opened(
        &[holds("@142", "1.49", None)],
        &[
            on("hyperliquid", 5, "Fill", bought),
            on("hyperliquid", 6, "LedgerUpdate", update(sent)),
        ],
    );
    assert_eq!(balances(&o), [], "2 bought, 0.01 charged, 0.5 sent");
}

#[test]
fn an_opening_is_unknown_where_an_event_that_may_have_moved_it_is_not_converted() {
    let lost = || {
        on(
            "hyperliquid",
            5,
            "Fill",
            fill(json!({"market": "@999", "fee_token": "USDC"})),
        )
    };
    let held = [holds("BTC", "5", None), holds("@142", "1", None)];
    let o = opened(&held, &[lost()]);
    assert_eq!(balances(&o), [("BTC".into(), n("5"), None)]);
    assert!(
        o.unknown.contains(&id("hyperliquid", None, "@142")),
        "it may be that token's"
    );
    let o = opened(&[holds("NEW", "1", None)], &[]);
    assert!(
        o.unknown.contains(&id("hyperliquid", None, "NEW")),
        "not listed"
    );
}

// ---- context ---------------------------------------------------------------

#[test]
fn a_fill_is_measured_against_the_newest_fresh_mark_it_could_have_seen() {
    const SECOND: i64 = 1_000_000;
    let fill_at = 100 * SECOND;
    let mark = |at: i64, recv: i64, price: &str| {
        let body = event("Mark", json!({"mark": price}));
        let ticker = Ticker::new("GOLD").unwrap();
        Envelope::new(
            venue("hyperliquid"),
            ticker,
            Some(at * SECOND),
            recv * SECOND,
            body,
        )
    };
    let reference_of = |marks: &[Envelope]| {
        let body = fill(json!({"market": "GOLD", "dex": "xyz", "fee_token": "USDC"}));
        let events = [on("hyperliquid", fill_at, "Fill", body)];
        let r = reference();
        let c = convert(&events, &r, &Marks::of(marks, &r), &Converters::default());
        booked(&c.bookings[0].detail).context.reference.clone()
    };
    let fresh = reference_of(&[mark(95, 95, "11"), mark(80, 80, "10")]).unwrap();
    assert_eq!((fresh.price, fresh.at_micros), (n("11"), 95 * SECOND));
    assert_eq!(fresh.source, PriceSource::VenueMark);
    assert_eq!(reference_of(&[mark(39, 39, "9")]), None, "61 seconds old");
    assert_eq!(reference_of(&[mark(101, 101, "12")]), None, "later");
    assert_eq!(reference_of(&[mark(99, 101, "12")]), None, "heard later");
    assert_eq!(reference_of(&[]), None);
}

#[test]
fn a_listed_perpetual_no_capture_states_is_known_by_its_dexs_currency() {
    use galata_wire::watchlist::{Contract as Listable, Listed, Listing};
    let listing = |dex: Option<&str>, quote: Option<&str>, ticker: &str| Listing {
        venue: "hyperliquid".into(),
        part: dex.unwrap_or("main").into(),
        dex: dex.map(Into::into),
        quote: quote.map(Into::into),
        read_at_micros: 1,
        refresh_secs: 300,
        instruments: vec![Listed {
            name: ticker.into(),
            ticker: ticker.into(),
            contract: Listable::Perpetual,
            active: false,
        }],
    };
    let mut r = Reference::default();
    r.listing(&listing(None, Some("USDC"), "GONE"));
    r.listing(&listing(Some("abc"), None, "OTHER"));
    let hl = Venue::new("hyperliquid").unwrap();
    r.listing(&listing(None, None, "BTC"));
    r.instrument(&instrument("hyperliquid", "BTC", json!({"observed_at":0})));
    assert_eq!(r.get(&hl, None, "BTC").unwrap().quote, "USDC");
    r.instrument(&instrument(
        "hyperliquid",
        "BAD",
        json!({"ui_multiplier":"10"}),
    ));
    r.listing(&listing(None, Some("USDC"), "BAD"));
    assert!(r.get(&hl, None, "BAD").unwrap_err().contains("multiplier"));
    let gone = r.get(&hl, None, "GONE").unwrap();
    assert_eq!(gone.contract, Contract::Perpetual);
    assert_eq!((gone.quote.as_str(), gone.multiplier), ("USDC", Num::ONE));
    let why = r.get(&hl, Some("abc"), "OTHER").unwrap_err();
    assert!(why.contains("no currency"), "{why}");
}
