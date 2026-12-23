use std::collections::BTreeMap;

use galata_wire::booking::*;
use galata_wire::snapshot::{Held, Missing};
use galata_wire::{Account, Kind, Num, Venue};

use super::*;
use crate::assets::Assets;

pub(super) const HOUR: i64 = 3_600_000_000;
pub(super) const EXPIRY: i64 = 100 * HOUR;

pub(super) fn n(s: &str) -> Num {
    s.parse().unwrap()
}

pub(super) fn venue(v: &str) -> Venue {
    Venue::new(v).unwrap()
}

pub(super) fn account(a: &str) -> Account {
    Account::new(a).unwrap()
}

pub(super) fn id(v: &str, market: &str) -> InstrumentId {
    InstrumentId::new(venue(v), None, market)
}

/// The same three products and a token's two pairs, on any venue.
pub(super) fn reference(venues: &[&str]) -> Reference {
    let mut r = Reference::default();
    for v in venues {
        let option = Contract::Option(OptionTerms {
            strike: n("4000"),
            right: Right::Call,
            expiry_micros: EXPIRY,
        });
        for (market, contract, underlying, quote, multiplier) in [
            ("ETH-PERP", Contract::Perpetual, "ETH", "USDC", "1"),
            ("ETH-CALL", option, "ETH", "USD", "0.1"),
            ("HYPE/USDC", Contract::Spot, "HYPE", "USDC", "1"),
            ("PURR/HYPE", Contract::Spot, "PURR", "HYPE", "1"),
            ("HYPE/USDT0", Contract::Spot, "HYPE", "USDT0", "1"),
        ] {
            r.terms(Terms {
                instrument: id(v, market),
                contract,
                underlying: underlying.into(),
                quote: quote.into(),
                settlement: "USDC".into(),
                multiplier: n(multiplier),
            });
        }
    }
    r
}

pub(super) fn on(v: &str, a: &str, at: i64, detail: Detail) -> Booking {
    Booking {
        venue: venue(v),
        account: account(a),
        epoch: None,
        at_micros: at,
        recv_micros: at,
        detail,
    }
}

pub(super) fn trade(
    market: InstrumentId,
    order: &str,
    trade: &str,
    q: &str,
    p: &str,
    fee: &str,
) -> Detail {
    Detail::Fill(Fill {
        instrument: market,
        quantity: n(q),
        price: Some(n(p)),
        fee: Some(Money::new(n(fee), "USDC")),
        order_id: order.into(),
        trade_id: trade.into(),
        forced: false,
        context: FillContext::default(),
    })
}

pub(super) fn paid(market: InstrumentId, amount: &str) -> Detail {
    Detail::Funding(Funding {
        instrument: market,
        amount: Money::new(n(amount), "USDC"),
    })
}

fn settled(market: InstrumentId, quantity: &str, cash: &str) -> Detail {
    Detail::Settlement(Settlement {
        instrument: market,
        expiry_micros: EXPIRY,
        quantity: n(quantity),
        settlement_price: None,
        cash: Money::new(n(cash), "USDC"),
    })
}

/// Orders `a…` are one strategy's and `b…` another's; the rest are no one's.
pub(super) fn owners(bookings: &[Booking]) -> Owners {
    let history: Vec<Attribution> = bookings
        .iter()
        .filter_map(|b| match &b.detail {
            Detail::Fill(f) => {
                let strategy = match f.order_id.chars().next() {
                    Some('a') => "alpha",
                    Some('b') => "beta",
                    _ => return None,
                };
                Some(Attribution {
                    venue: b.venue.clone(),
                    account: b.account.clone(),
                    epoch: b.epoch,
                    subject: Subject::Order {
                        order_id: f.order_id.clone(),
                    },
                    strategy: strategy.into(),
                    decided_at_micros: 1,
                })
            }
            _ => None,
        })
        .collect();
    Owners::of(&history)
}

pub(super) fn no_rate(_: &str, _: i64) -> Option<Num> {
    None
}

/// Values a record over consecutive windows, at the prices `at` gives.
struct Run<'a> {
    reference: Reference,
    assets: Assets,
    rate: &'a dyn Fn(&str, i64) -> Option<Num>,
}

impl<'a> Run<'a> {
    fn new(venues: &[&str]) -> Run<'a> {
        Run {
            reference: reference(venues),
            assets: Assets::default(),
            rate: &no_rate,
        }
    }

    fn dollars(&self) -> Dollars<'_> {
        Dollars {
            assets: &self.assets,
            rate: self.rate,
        }
    }

    fn books(&self, bookings: &[Booking], times: &[i64]) -> Vec<Books> {
        books(
            bookings,
            &owners(bookings),
            &self.reference,
            self.dollars(),
            times,
        )
    }

    fn prices(&self, books: &Books, price: &dyn Fn(&InstrumentId, i64) -> Option<Num>) -> Prices {
        let mut prices = Prices::new(PriceSource::VenueMark, books.at_micros);
        for id in books.lines.values().flat_map(|l| &l.instruments) {
            if let Some(p) = price(id, books.at_micros) {
                prices.state(id, p, books.at_micros, &self.reference, self.dollars());
            }
        }
        prices
    }

    fn windows(
        &self,
        bookings: &[Booking],
        times: &[i64],
        price: &dyn Fn(&InstrumentId, i64) -> Option<Num>,
    ) -> Vec<Pnl> {
        let books = self.books(bookings, times);
        let prices: Vec<Prices> = books.iter().map(|b| self.prices(b, price)).collect();
        (1..books.len())
            .map(|i| {
                pnl(
                    (&books[i - 1], &prices[i - 1]),
                    (&books[i], &prices[i]),
                    &[],
                    &[],
                )
                .unwrap()
            })
            .collect()
    }

    fn one(&self, bookings: &[Booking], price: &str) -> Pnl {
        self.windows(bookings, &[0, 1_000 * HOUR], &|_, _| Some(n(price)))
            .remove(0)
    }
}

fn close(a: Num, b: Num) {
    assert!((a - b).abs() < n("0.000001"), "{a} against {b}");
}

/// Every known part adds to the total, in every group and in the whole.
fn adds_up(p: &Pnl) {
    let total = p.total();
    for by in [
        GroupBy::Account,
        GroupBy::Venue,
        GroupBy::Strategy,
        GroupBy::Underlying,
        GroupBy::Instrument,
    ] {
        let groups = p.by(by);
        let sum = |f: fn(&Figures) -> Option<Num>| {
            groups
                .values()
                .map(f)
                .try_fold(Num::ZERO, |sum, x| Some(sum + x?))
        };
        assert_eq!(sum(|f| f.total), total.total, "{by:?}");
        assert_eq!(sum(|f| f.realised), total.realised, "{by:?}");
        assert_eq!(sum(|f| f.unrealised), total.unrealised, "{by:?}");
        assert_eq!(sum(|f| f.fees), total.fees, "{by:?}");
        assert_eq!(sum(|f| f.funding), total.funding, "{by:?}");
    }
    let f = &total;
    if let (Some(r), Some(u), Some(fee), Some(fund)) = (f.realised, f.unrealised, f.fees, f.funding)
    {
        assert_eq!(f.total, Some(r + u - fee + fund));
    }
}

// ---- random records --------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn next(&mut self, below: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (self.0 >> 33) % below
    }

    fn amount(&mut self, below: u64) -> Num {
        Num::new(self.next(below) as i64 + 1, 3)
    }

    fn signed(&mut self, below: u64) -> Num {
        let x = self.amount(below);
        if self.next(2) == 0 { x } else { -x }
    }
}

/// Fills by two strategies and by no one, funding, forced fills, fees and
/// position transfers over 90 hours on `v`, then the option's settlement.
pub(super) fn record(v: &str, seed: u64) -> Vec<Booking> {
    let mut rng = Rng(seed);
    let mut out = Vec::new();
    let mut option = Num::ZERO;
    for i in 0..120 {
        let at = rng.next(90 * 60) as i64 * 60_000_000 + 1;
        let market = ["ETH-PERP", "ETH-CALL", "HYPE/USDC", "HYPE/USDT0"][rng.next(4) as usize];
        let who = ["purse_s1", "purse_s2"][rng.next(2) as usize];
        let owner = ["a", "b", "x"][rng.next(3) as usize];
        let quantity = rng.signed(5_000);
        let detail = match rng.next(10) {
            0 => paid(id(v, "ETH-PERP"), &rng.signed(9_000).to_string()),
            1 => Detail::Fee(Fee {
                instrument: (rng.next(2) == 0).then(|| id(v, "ETH-PERP")),
                cost: Money::new(rng.amount(500), "USDC"),
                source_id: format!("fee-{i}"),
            }),
            2 => Detail::Transfer(Transfer {
                moved: Moved::Position {
                    instrument: id(v, "ETH-PERP"),
                    quantity,
                    price: Some(rng.amount(9_000_000)),
                },
                source_id: format!("move-{i}"),
            }),
            kind => {
                if market == "ETH-CALL" && who == "purse_s1" {
                    option += quantity;
                }
                Detail::Fill(Fill {
                    instrument: id(v, market),
                    quantity,
                    price: Some(rng.amount(9_000_000)),
                    fee: Some(Money::new(rng.amount(100), "USDC")),
                    order_id: format!("{owner}{i}"),
                    trade_id: format!("t{i}"),
                    forced: kind == 3 && market != "HYPE/USDC",
                    context: FillContext::default(),
                })
            }
        };
        out.push(on(v, who, at, detail));
    }
    out.push(on(
        v,
        "purse_s1",
        EXPIRY,
        settled(id(v, "ETH-CALL"), &(-option).to_string(), "12.5"),
    ));
    out
}

/// A token has one price whichever of its pairs states it.
pub(super) fn moving_price(id: &InstrumentId, at: i64) -> Option<Num> {
    let name = id.market.split('/').next().unwrap_or_default();
    Some(Num::new(3_000 + name.len() as i64 * 7 + at / HOUR, 1))
}

#[test]
fn strategies_sum_to_the_account_at_every_moment() {
    let run = Run::new(&["v"]);
    for seed in 0..40 {
        let record = record("v", seed);
        let times: Vec<i64> = (0..110).step_by(10).map(|h| h * HOUR).collect();
        let owned = run.books(&record, &times);
        // The same record with no strategy named is the account's own.
        let whole = books(
            &record,
            &Owners::default(),
            &run.reference,
            run.dollars(),
            &times,
        );
        for (owned, whole) in owned.iter().zip(&whole) {
            let mut sums: BTreeMap<_, (Num, Num, Num, Num)> = BTreeMap::new();
            for (k, l) in &owned.lines {
                let s = sums.entry((k.account.clone(), k.held.clone())).or_default();
                s.0 += l.ledger.size;
                s.1 += l.cash;
                s.2 += l.ledger.fees;
                s.3 += l.ledger.funding;
            }
            for (k, l) in &whole.lines {
                assert_eq!(k.strategy, None);
                let s = sums.remove(&(k.account.clone(), k.held.clone())).unwrap();
                assert_eq!(s.0, l.ledger.size, "seed {seed}: {k:?}");
                close(s.1, l.cash);
                assert_eq!((s.2, s.3), (l.ledger.fees, l.ledger.funding));
            }
            assert!(sums.is_empty());
        }
    }
}

#[test]
fn windows_and_groups_sum_to_the_whole() {
    let run = Run::new(&["v"]);
    for seed in 0..40 {
        let record = record("v", seed);
        // The option of the account not settled is left awaiting, so the
        // whole stops short of the expiry.
        let times = [0, 7 * HOUR, 31 * HOUR, 32 * HOUR, 90 * HOUR];
        let parts = run.windows(&record, &times, &moving_price);
        let whole = run
            .windows(&record, &[0, 90 * HOUR], &moving_price)
            .remove(0);
        adds_up(&whole);
        let mut sum = Num::ZERO;
        for p in &parts {
            adds_up(p);
            sum += p.total().total.unwrap();
        }
        assert_eq!(Some(sum), whole.total().total, "seed {seed}");
    }
}

#[test]
fn the_cash_form_and_the_average_cost_form_agree() {
    let run = Run::new(&["v"]);
    for seed in 0..40 {
        let record = record("v", seed);
        let end = 90 * HOUR;
        let books = run.books(&record, &[0, end]);
        let p = run.windows(&record, &[0, end], &moving_price).remove(0);
        for row in &p.rows {
            let line = &books[1].lines[&row.key];
            let Some(instrument) = line.instruments.first() else {
                continue;
            };
            let terms = run.reference.of(instrument).unwrap();
            let unit = moving_price(instrument, end).unwrap() * terms.multiplier;
            close(
                row.figures.unrealised.unwrap(),
                (unit - line.ledger.entry) * line.ledger.size,
            );
        }
    }
}

#[test]
fn the_venues_label_changes_no_figure() {
    let run = Run::new(&["one", "two"]);
    let figures = |v: &str| {
        let p = run
            .windows(&record(v, 7), &[0, 50 * HOUR, 90 * HOUR], &moving_price)
            .remove(1);
        let strategies = p.by(GroupBy::Strategy);
        (p.total(), strategies, p.by(GroupBy::Underlying))
    };
    assert_eq!(figures("one"), figures("two"));
}

// ---- the rule --------------------------------------------------------------

#[test]
fn a_partial_close_states_each_part() {
    let run = Run::new(&["v"]);
    let perp = || id("v", "ETH-PERP");
    let p = run.one(
        &[
            on("v", "a", 1, trade(perp(), "a1", "1", "2", "100", "1")),
            on("v", "a", 2, trade(perp(), "a2", "2", "-1", "130", "1")),
            on("v", "a", 3, paid(perp(), "-4")),
        ],
        "150",
    );
    let f = p.total();
    assert_eq!(f.realised, Some(n("30")));
    assert_eq!(f.unrealised, Some(n("50")));
    assert_eq!(f.fees, Some(n("2")));
    assert_eq!(f.funding, Some(n("-4")));
    assert_eq!(f.total, Some(n("74")));
    assert!(f.missing.is_empty());
}

#[test]
fn a_settlement_closes_each_strategys_own_position_and_its_cash_is_the_venues() {
    let run = Run::new(&["v"]);
    let call = || id("v", "ETH-CALL");
    // Ten units of a tenth each: bought at 50, sold at 60.
    let held = vec![
        on("v", "s", 1, trade(call(), "a1", "1", "10", "50", "0")),
        on("v", "s", 2, trade(call(), "b1", "2", "-4", "60", "0")),
    ];
    let mut done = held.clone();
    done.push(on("v", "s", EXPIRY, settled(call(), "-6", "42")));
    let p = run.one(&done, "0");
    let by = p.by(GroupBy::Strategy);
    let of = |s: &str| by[&Group::Strategy(Some(s.into()))].total;
    assert_eq!(of("alpha"), Some(n("20")), "70 received for 50");
    assert_eq!(of("beta"), Some(n("-4")), "28 paid for 24");
    assert_eq!(p.total().total, Some(n("16")));
    adds_up(&p);

    // Until it is recorded, what the option made is not known.
    let p = run.one(&held, "55");
    let f = p.total();
    assert_eq!(f.total, None);
    assert_eq!(f.missing, [Missing::Settlement(call())].into());
    // At its expiry it is still held, and priced.
    let p = run
        .windows(&done, &[0, EXPIRY, EXPIRY + 1], &|_, _| Some(n("70")))
        .into_iter()
        .map(|p| p.total().total)
        .collect::<Vec<_>>();
    assert_eq!(p, [Some(n("16")), Some(n("0"))]);
}

#[test]
fn what_a_liquidation_takes_falls_on_each_holder_and_funding_with_no_net_on_none() {
    let run = Run::new(&["v"]);
    let perp = || id("v", "ETH-PERP");
    let mut record = vec![
        on("v", "s", 1, trade(perp(), "a1", "1", "6", "100", "0")),
        on("v", "s", 2, trade(perp(), "b1", "2", "2", "100", "0")),
    ];
    let Detail::Fill(taken) = trade(perp(), "taken", "3", "-4", "90", "0") else {
        panic!()
    };
    record.push(on(
        "v",
        "s",
        3,
        Detail::Fill(Fill {
            forced: true,
            ..taken
        }),
    ));
    let sizes = |b: &Books| -> Vec<Num> { b.lines.values().map(|l| l.ledger.size).collect() };
    let books = run.books(&record, &[10]);
    assert_eq!(sizes(&books[0]), [n("3"), n("1")], "half of each");

    let flat = [
        on("v", "s", 1, trade(perp(), "a1", "1", "6", "100", "0")),
        on("v", "s", 2, trade(perp(), "b1", "2", "-6", "100", "0")),
        on("v", "s", 3, paid(perp(), "5")),
    ];
    let p = run.one(&flat, "100");
    let by = p.by(GroupBy::Strategy);
    assert_eq!(by[&Group::Strategy(None)].funding, Some(n("5")));
    assert_eq!(p.total().total, Some(n("5")));
}

#[test]
fn one_strategy_on_two_venues_and_one_underlying_on_both() {
    let run = Run::new(&["one", "two"]);
    let p = run.one(
        &[
            on(
                "one",
                "x",
                1,
                trade(id("one", "ETH-PERP"), "a1", "1", "1", "100", "0"),
            ),
            on(
                "two",
                "y",
                2,
                trade(id("two", "ETH-PERP"), "a2", "2", "-1", "120", "0"),
            ),
        ],
        "110",
    );
    adds_up(&p);
    assert_eq!(p.by(GroupBy::Venue).len(), 2);
    assert_eq!(p.by(GroupBy::Instrument).len(), 2, "each its own entry");
    let by = p.by(GroupBy::Strategy);
    assert_eq!(
        by[&Group::Strategy(Some("alpha".into()))].total,
        Some(n("20"))
    );
    assert_eq!(p.by(GroupBy::Underlying).len(), 1);
}

#[test]
fn a_position_moved_between_accounts_changes_no_combined_pnl() {
    let run = Run::new(&["v"]);
    let perp = || id("v", "ETH-PERP");
    let moved = |quantity: &str, source: &str| {
        Detail::Transfer(Transfer {
            moved: Moved::Position {
                instrument: perp(),
                quantity: n(quantity),
                price: Some(n("300")),
            },
            source_id: source.into(),
        })
    };
    let bought = on("v", "s1", 1, trade(perp(), "x", "1", "2", "100", "0"));
    let stayed = run.one(std::slice::from_ref(&bought), "150").total().total;
    let record = [
        bought,
        on("v", "s1", 2, moved("-2", "out")),
        on("v", "s2", 2, moved("2", "in")),
    ];
    assert_eq!(run.one(&record, "150").total().total, stayed);
}

// ---- currencies ------------------------------------------------------------

#[test]
fn a_fee_in_the_token_bought_leaves_less_of_it_and_costs_what_it_was_worth() {
    let run = Run::new(&["v"]);
    let Detail::Fill(mut f) = trade(id("v", "HYPE/USDC"), "a1", "1", "10", "20", "0") else {
        panic!()
    };
    f.fee = Some(Money::new(n("0.1"), "HYPE"));
    let record = [on("v", "s", 1, Detail::Fill(f))];
    let books = run.books(&record, &[10]);
    let line = books[0].lines.values().next().unwrap();
    assert_eq!(line.ledger.size, n("9.9"));
    assert_eq!(line.ledger.fees, n("2"));
    let total = run.one(&record, "30").total().total;
    assert_eq!(total, Some(n("97")), "9.9 at 30, for 200 paid");
}

#[test]
fn a_token_is_one_holding_on_any_of_its_pairs() {
    let run = Run::new(&["v"]);
    let p = run.one(
        &[
            on(
                "v",
                "s",
                1,
                trade(id("v", "HYPE/USDC"), "a1", "1", "10", "20", "0"),
            ),
            on(
                "v",
                "s",
                2,
                trade(id("v", "HYPE/USDT0"), "a2", "2", "-10", "25", "0"),
            ),
        ],
        "99",
    );
    assert_eq!(p.rows.len(), 1);
    assert_eq!(p.total().realised, Some(n("50")));
}

#[test]
fn a_pair_quoted_in_a_token_spends_it_and_needs_its_price() {
    let record = [
        on(
            "v",
            "s",
            1,
            trade(id("v", "HYPE/USDC"), "a1", "1", "10", "20", "0"),
        ),
        on(
            "v",
            "s",
            2,
            trade(id("v", "PURR/HYPE"), "a2", "2", "100", "0.05", "0"),
        ),
    ];
    let rate = |asset: &str, _: i64| (asset == "HYPE").then(|| n("30"));
    let mut run = Run::new(&["v"]);
    run.rate = &rate;
    // 5 HYPE bought at 20 went at 30, for 100 PURR, each now 0.06 HYPE.
    let p = run
        .windows(&record, &[0, 10], &|id, _| {
            Some(n(if id.market == "PURR/HYPE" {
                "0.06"
            } else {
                "30"
            }))
        })
        .remove(0);
    assert_eq!(p.total().realised, Some(n("50")));
    assert_eq!(
        p.total().unrealised,
        Some(n("80")),
        "50 on HYPE, 30 on PURR"
    );

    run.rate = &no_rate;
    let f = run.one(&record, "30").total();
    assert_eq!(f.total, None);
    assert!(f.missing.contains(&Missing::Rate("HYPE".into())), "{f:?}");
}

#[test]
fn a_fee_in_a_currency_with_no_price_is_named_and_dollars_moved_are_no_profit() {
    let run = Run::new(&["v"]);
    let fee = Detail::Fee(Fee {
        instrument: None,
        cost: Money::new(n("1"), "PURR"),
        source_id: "f".into(),
    });
    let f = run.one(&[on("v", "s", 1, fee)], "1").total();
    assert_eq!((f.total, f.fees), (None, None));
    assert!(f.missing.contains(&Missing::Rate("PURR".into())));

    let deposit = Detail::Transfer(Transfer {
        moved: Moved::Money(Money::new(n("1000"), "USDC")),
        source_id: "d".into(),
    });
    let f = run.one(&[on("v", "s", 1, deposit)], "1").total();
    assert_eq!(f.total, Some(Num::ZERO));
}

// ---- refusals --------------------------------------------------------------

#[test]
fn a_missing_a_stale_and_a_later_price_are_each_refused_by_name() {
    let run = Run::new(&["v"]);
    let perp = || id("v", "ETH-PERP");
    let record = [on("v", "s", 1, trade(perp(), "a1", "1", "1", "100", "1"))];
    let books = run.books(&record, &[0, 10 * HOUR]);
    let open = Prices::new(PriceSource::VenueMark, 0);
    let total = |stated: Option<i64>| {
        let mut prices = Prices::new(PriceSource::VenueMark, 10 * HOUR);
        if let Some(at) = stated {
            prices.state(&perp(), n("110"), at, &run.reference, run.dollars());
        }
        let p = pnl((&books[0], &open), (&books[1], &prices), &[], &[]).unwrap();
        p.total()
    };
    let at = 10 * HOUR;
    assert_eq!(total(Some(at - FRESH_MICROS)).total, Some(n("9")));
    let held = Held::Position(perp());
    for (stated, why) in [
        (None, Missing::Price(held.clone())),
        (
            Some(at - FRESH_MICROS - 1),
            Missing::StalePrice(held.clone()),
        ),
        (Some(at + 1), Missing::StalePrice(held)),
    ] {
        let f = total(stated);
        assert_eq!((f.total, f.unrealised), (None, None));
        assert_eq!(f.realised, Some(Num::ZERO), "what is known is stated");
        assert_eq!(f.fees, Some(n("1")));
        assert_eq!(f.missing, [why].into());
    }
}

#[test]
fn an_unknown_fee_or_entry_leaves_out_only_what_needs_it() {
    let run = Run::new(&["v"]);
    let perp = || id("v", "ETH-PERP");
    let Detail::Fill(mut f) = trade(perp(), "a1", "1", "1", "100", "0") else {
        panic!()
    };
    f.fee = None;
    let f = run.one(&[on("v", "s", 1, Detail::Fill(f))], "110").total();
    assert_eq!((f.total, f.fees), (None, None));
    assert_eq!(f.unrealised, Some(n("10")));
    assert_eq!(f.missing, [Missing::Fee(Held::Position(perp()))].into());

    // Held since before the record at an entry not known, and part closed.
    let opening = Detail::OpeningBalance(OpeningBalance {
        instrument: perp(),
        quantity: n("2"),
        entry: None,
    });
    let record = [
        on("v", "s", 1, opening),
        on(
            "v",
            "s",
            5 * HOUR,
            trade(perp(), "x", "1", "-1", "120", "0"),
        ),
    ];
    let windows = run.windows(&record, &[0, HOUR, 2 * HOUR, 9 * HOUR], &|_, at| {
        Some(n(if at < 9 * HOUR { "100" } else { "150" }))
    });
    let f: Vec<Figures> = windows.iter().map(Pnl::total).collect();
    assert_eq!(f[0].total, None, "from an entry not known");
    assert_eq!(f[1].total, Some(Num::ZERO), "it is not needed after");
    assert_eq!(f[2].total, Some(n("70")));
    assert_eq!((f[2].realised, f[2].unrealised), (None, None));
    assert_eq!(
        f[2].missing,
        [Missing::Entry(Held::Position(perp()))].into()
    );
}

#[test]
fn what_was_not_converted_leaves_its_account_and_window_without_a_total() {
    let run = Run::new(&["v"]);
    let mut record: Vec<Booking> = ["s", "t"]
        .iter()
        .map(|a| {
            on(
                "v",
                a,
                1,
                trade(id("v", "ETH-PERP"), "x", "1", "1", "100", "0"),
            )
        })
        .collect();
    record[0].epoch = Some(3);
    let books = run.books(&record, &[0, 10]);
    let prices: Vec<Prices> = books
        .iter()
        .map(|b| run.prices(b, &|_, _| Some(n("100"))))
        .collect();
    let of = |at: i64| {
        let u = Unconverted {
            venue: Some(venue("v")),
            account: Some(account("s")),
            kind: Kind::Fills,
            at_micros: Some(at),
            market: Some("NEW".into()),
            why: "no reference data".into(),
        };
        pnl((&books[0], &prices[0]), (&books[1], &prices[1]), &[u], &[]).unwrap()
    };
    let p = of(5);
    let by = p.by(GroupBy::Account);
    let total = |a: &str, epoch| by[&Group::Account(venue("v"), account(a), epoch)].total;
    assert_eq!(total("s", Some(3)), None);
    assert_eq!(
        total("t", None),
        Some(Num::ZERO),
        "another account's stands"
    );
    assert_eq!(p.total().total, None);
    let why = Missing::Unconverted("fills on NEW: no reference data".into());
    assert_eq!(p.total().missing, [why].into());
    assert_eq!(of(10).total().total, Some(Num::ZERO), "after the window");

    let mut openings = Openings::default();
    openings.unknown.insert(id("v", "HYPE/USDC"));
    let (v, a) = (venue("v"), account("t"));
    let p = pnl(
        (&books[0], &prices[0]),
        (&books[1], &prices[1]),
        &[],
        &[((&v, &a), &openings)],
    )
    .unwrap();
    assert_eq!(
        p.total().missing,
        [Missing::Opening(id("v", "HYPE/USDC"))].into()
    );
}

#[test]
fn model_prices_are_stated_apart_and_the_two_never_mix() {
    let run = Run::new(&["v"]);
    let record = [on(
        "v",
        "s",
        1,
        trade(id("v", "ETH-PERP"), "a", "1", "1", "100", "0"),
    )];
    let books = run.books(&record, &[0, 10]);
    let model = PriceSource::Model("helixio".into());
    let prices = |source: &PriceSource, at| Prices::new(source.clone(), at);
    let p = pnl(
        (&books[0], &prices(&model, 0)),
        (&books[1], &prices(&model, 10)),
        &[],
        &[],
    )
    .unwrap();
    assert_eq!(p.source, model);
    assert_eq!(p.total().total, None, "no fair value for it");
    let mixed = pnl(
        (&books[0], &prices(&PriceSource::VenueMark, 0)),
        (&books[1], &prices(&model, 10)),
        &[],
        &[],
    );
    assert_eq!(mixed, Err(MixedSources));
}

#[test]
fn a_correction_replaces_what_it_corrects_and_a_withdrawal_removes_it() {
    let run = Run::new(&["v"]);
    let filled = |fee| trade(id("v", "ETH-PERP"), "a", "1", "1", "100", fee);
    let first = on("v", "s", 1, filled("5"));
    let revised = first.corrected(1, Some(filled("3")), 1, 9).unwrap();
    let withdrawn = first.corrected(2, None, 1, 12).unwrap();
    let total = |record: &[Booking]| run.one(record, "100").total().total;
    assert_eq!(total(&[revised.clone(), first.clone()]), Some(n("-3")));
    assert_eq!(total(&[withdrawn, first, revised]), Some(Num::ZERO));
}

#[test]
fn an_order_moved_to_another_strategy_moves_its_pnl_and_no_total() {
    let run = Run::new(&["v"]);
    let record = [on(
        "v",
        "s",
        1,
        trade(id("v", "ETH-PERP"), "o", "1", "1", "100", "0"),
    )];
    let owned = |strategy: &str, at: i64| Attribution {
        venue: venue("v"),
        account: account("s"),
        epoch: None,
        subject: Subject::Order {
            order_id: "o".into(),
        },
        strategy: strategy.into(),
        decided_at_micros: at,
    };
    let history = [owned("new", 9), owned("old", 2)];
    let of = |history: &[Attribution]| {
        let b = books(
            &record,
            &Owners::of(history),
            &run.reference,
            run.dollars(),
            &[0, 10],
        );
        let prices = |b: &Books| run.prices(b, &|_, _| Some(n("130")));
        let p = pnl((&b[0], &prices(&b[0])), (&b[1], &prices(&b[1])), &[], &[]).unwrap();
        (p.by(GroupBy::Strategy).into_keys().next(), p.total().total)
    };
    let named = |s: &str| Some(Group::Strategy(Some(s.into())));
    assert_eq!(of(&history[1..]), (named("old"), Some(n("30"))));
    assert_eq!(of(&history), (named("new"), Some(n("30"))));
}

#[test]
fn a_strategy_counts_from_its_start_and_an_earlier_moment_begins_at_it() {
    let run = Run::new(&["v"]);
    let perp = || id("v", "ETH-PERP");
    let record = [
        on("v", "s", 1, trade(perp(), "a1", "1", "2", "100", "3")),
        on("v", "s", 2, trade(perp(), "b1", "2", "1", "100", "1")),
        // At the start's own moment, so after it.
        on("v", "s", 5, trade(perp(), "a2", "3", "-1", "130", "1")),
    ];
    let start = |units| Start {
        strategy: "alpha".into(),
        at_micros: 5,
        units,
    };
    let at = |start: Start| {
        books_from(
            &record,
            &owners(&record),
            &run.reference,
            run.dollars(),
            &[start],
            &[3, 9],
        )
    };
    let known = at(start([(Held::Position(perp()), n("120"))].into()));
    let line = |b: &Books, whose: &str| {
        let mut of = b
            .lines
            .iter()
            .filter(|(k, _)| k.strategy.as_deref() == Some(whose));
        of.next().unwrap().1.ledger.clone()
    };
    let (then, now) = (line(&known[0], "alpha"), line(&known[1], "alpha"));
    assert_eq!(
        (then.size, then.entry, then.fees),
        (n("2"), n("120"), n("0"))
    );
    assert_eq!((now.realised, now.fees), (n("10"), n("1")));
    assert_eq!(
        line(&known[0], "beta").fees,
        n("1"),
        "another's is untouched"
    );
    assert!(line(&at(start(BTreeMap::new()))[1], "alpha").entry_unknown);
}
