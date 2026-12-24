//! `paper-execution`, scenario by scenario. Prices and sizes are synthetic.

use std::str::FromStr;

use galata_wire::{
    Account as Alias, Clipped, Envelope, Event, Funding, Gap, GapCause, Instrument, Mark, Num,
    Quote, Series, Side, Ticker, Trade, Venue,
};

use super::command::{Command, Message, OrderType, Place, SCHEMA, TimeInForce};
use super::{Config, Engine, Fees, Input, Step};

const SEC: i64 = 1_000_000;
const HOUR: i64 = 3_600 * SEC;

fn n(v: &str) -> Num {
    Num::from_str(v).unwrap()
}

fn alpha() -> Alias {
    Alias::new("alpha").unwrap()
}

fn instrument(contract: &str, max_leverage: Option<u32>) -> Instrument {
    Instrument {
        tick_size: n("0.1"),
        lot_size: n("0.001"),
        min_size: n("0.001"),
        contract_type: contract.into(),
        base: "BTC".into(),
        quote: "USDC".into(),
        hours: "24/7".into(),
        active: true,
        venue_index: None,
        ui_multiplier: None,
        observed_at: 0,
        strike: None,
        expiry_micros: None,
        right: None,
        venue_symbol: None,
        dex: None,
        price_figures: None,
        min_notional: None,
        max_leverage,
        isolated_only: None,
        asset_class: None,
        asset_class_source: None,
    }
}

fn put(strike: &str, expiry: i64) -> Instrument {
    Instrument {
        strike: Some(n(strike)),
        expiry_micros: Some(expiry),
        right: Some("put".into()),
        ..instrument("option", None)
    }
}

/// Feeds an engine the way the shell does, keeping every envelope.
struct Rig {
    engine: Engine,
    seq: u64,
    clock: i64,
    published: Vec<Envelope>,
    refusals: Vec<String>,
}

impl Rig {
    fn new() -> Rig {
        Rig::with(Config::default())
    }

    fn with(config: Config) -> Rig {
        let mut rig = Rig {
            engine: Engine::new(config),
            seq: 0,
            clock: 1_000 * SEC,
            published: Vec::new(),
            refusals: Vec::new(),
        };
        rig.command(Command::Create { cash: n("100000") });
        rig
    }

    fn tick(&mut self) -> i64 {
        self.clock += 1_000;
        self.clock
    }

    fn keep(&mut self, step: Step) -> Step {
        self.published.extend(step.envelopes.clone());
        self.refusals.extend(step.refusals.clone());
        step
    }

    fn market(&mut self, venue: &str, ticker: &str, event: Event) -> Step {
        let at = self.tick();
        self.market_at(venue, ticker, event, at)
    }

    fn market_at(&mut self, venue: &str, ticker: &str, event: Event, at: i64) -> Step {
        self.clock = self.clock.max(at);
        let envelope = Envelope::new(
            Venue::new(venue).unwrap(),
            Ticker::new(ticker).unwrap(),
            Some(at),
            at,
            event,
        );
        let step = self.engine.fold(Input::Market(Box::new(envelope)));
        self.keep(step)
    }

    fn quote(&mut self, venue: &str, ticker: &str, bid: &str, ask: &str, size: &str) -> Step {
        self.market(
            venue,
            ticker,
            Event::Quote(Quote {
                bid_px: Some(n(bid)),
                ask_px: Some(n(ask)),
                bid_sz: Some(n(size)),
                ask_sz: Some(n(size)),
                bid_spread: None,
                ask_spread: None,
            }),
        )
    }

    fn mark(&mut self, venue: &str, ticker: &str, mark: &str, index: Option<&str>) -> Step {
        self.market(
            venue,
            ticker,
            Event::Mark(Mark {
                mark: Some(n(mark)),
                index: index.map(n),
                oracle: None,
                open_interest: None,
                mid: None,
                premium: None,
            }),
        )
    }

    fn command(&mut self, command: Command) -> Step {
        self.seq += 1;
        let at = self.tick();
        let step = self.engine.fold(Input::Command {
            seq: self.seq,
            message: Box::new(Message {
                schema: SCHEMA,
                alias: alpha(),
                client: "operator".into(),
                received_micros: at,
                command,
            }),
        });
        self.keep(step)
    }

    fn place(
        &mut self,
        id: &str,
        venue: &str,
        ticker: &str,
        side: Side,
        size: &str,
        limit: Option<&str>,
    ) -> Step {
        self.command(Command::Place(Place {
            order_id: id.into(),
            client_order_id: format!("c-{id}"),
            venue: Venue::new(venue).unwrap(),
            ticker: Ticker::new(ticker).unwrap(),
            side,
            size: n(size),
            order_type: if limit.is_some() {
                OrderType::Limit
            } else {
                OrderType::Market
            },
            limit_price: limit.map(n),
            time_in_force: TimeInForce::Gtc,
            reduce_only: false,
            strategy: venue.into(),
        }))
    }

    /// A Hyperliquid BTC perpetual at 40x, quoted 90,000 / 90,010.
    fn btc(&mut self) {
        self.market(
            "hyperliquid",
            "BTC",
            Event::Instrument(instrument("perp", Some(40))),
        );
        self.quote("hyperliquid", "BTC", "90000", "90010", "3");
        self.mark("hyperliquid", "BTC", "90005", None);
    }
}

fn fills(step: &Step) -> Vec<galata_wire::Fill> {
    step.envelopes
        .iter()
        .filter_map(|e| match &e.event {
            Event::Fill(f) => Some(f.clone()),
            _ => None,
        })
        .collect()
}

fn updates(step: &Step) -> Vec<galata_wire::Order> {
    step.envelopes
        .iter()
        .filter_map(|e| match &e.event {
            Event::OrderUpdate(o) => Some(o.clone()),
            _ => None,
        })
        .collect()
}

fn state(rig: &Rig) -> &super::account::Account {
    &rig.engine.accounts()[&alpha()]
}

fn margin(step: &Step) -> galata_wire::Margin {
    step.envelopes
        .iter()
        .rev()
        .find_map(|e| match &e.event {
            Event::StateSet(set) => set.rows.iter().find_map(|r| match r {
                Event::Margin(m) => Some(m.clone()),
                _ => None,
            }),
            _ => None,
        })
        .expect("a margin set")
}

// ---- the account ------------------------------------------------------

#[test]
fn creating_an_account_starts_epoch_one_with_its_cash() {
    let rig = Rig::new();
    let account = state(&rig);
    assert_eq!(account.epoch, 1);
    assert_eq!(account.cash, n("100000"));
    let epoch = rig
        .published
        .iter()
        .find_map(|e| match &e.event {
            Event::LedgerUpdate(u) => Some(u.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(epoch.kind, "paper_epoch");
    assert_eq!(epoch.amount, Some(n("100000")));
    assert!(
        rig.published
            .iter()
            .all(|e| galata_broker_subject(e).starts_with("accounts.paper.alpha.")),
        "everything is the paper account's"
    );
}

/// The subject an envelope would be published on, without linking the broker.
fn galata_broker_subject(e: &Envelope) -> String {
    match &e.address {
        galata_wire::Address::Account { venue, account } => {
            format!("accounts.{venue}.{account}.{}", e.kind())
        }
        other => panic!("not an account's: {other:?}"),
    }
}

#[test]
fn a_reset_cancels_resting_orders_and_starts_the_next_epoch() {
    let mut rig = Rig::new();
    rig.btc();
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "0.1", None);
    rig.place("b", "hyperliquid", "BTC", Side::Bid, "0.1", Some("80000"));
    let step = rig.command(Command::Reset { cash: n("50000") });
    let cancelled = updates(&step);
    assert_eq!(cancelled.len(), 1);
    assert_eq!(cancelled[0].status.as_deref(), Some("cancelled"));
    assert_eq!(cancelled[0].reason.as_deref(), Some("reset"));
    let account = state(&rig);
    assert_eq!(account.epoch, 2);
    assert_eq!(account.cash, n("50000"));
    assert!(account.positions.is_empty() && account.open.is_empty());
    let epochs = step
        .envelopes
        .iter()
        .filter(|e| matches!(&e.event, Event::LedgerUpdate(u) if u.kind == "paper_epoch"))
        .count();
    assert_eq!(epochs, 1, "a reset emits one paper_epoch update");
}

// ---- market orders ----------------------------------------------------

#[test]
fn a_buy_within_the_band_fills_at_the_touch() {
    let mut rig = Rig::new();
    rig.btc();
    let step = rig.place("a", "hyperliquid", "BTC", Side::Bid, "2", None);
    let f = fills(&step);
    assert_eq!(f.len(), 1);
    assert_eq!((f[0].price, f[0].size), (n("90010"), n("2")));
    assert_eq!(f[0].fill_model.as_deref(), Some("touch"));
    assert_eq!(f[0].crossed, Some(true));
    let statuses: Vec<_> = updates(&step)
        .iter()
        .map(|o| o.status.clone().unwrap())
        .collect();
    assert_eq!(statuses, vec!["open", "filled"]);
    let kinds: Vec<String> = step
        .envelopes
        .iter()
        .map(|e| e.kind().to_string())
        .collect();
    assert_eq!(kinds.iter().filter(|k| *k == "fills").count(), 1);
    for kind in ["positions", "margin"] {
        assert!(
            kinds.iter().any(|k| k == kind),
            "a new {kind} set: {kinds:?}"
        );
    }
    // Filled at once, it was never open, and a perpetual's fill leaves the
    // cash rows as they were: the orders and balances sets are the ones
    // already published, and are not sent again (`cap-bus-streams`).
    for kind in ["orders", "balances"] {
        assert!(!kinds.iter().any(|k| k == kind), "{kind}: {kinds:?}");
    }
}

#[test]
fn more_than_the_touch_shows_fills_the_touch_and_cancels_the_rest() {
    let mut rig = Rig::new();
    rig.market(
        "hyperliquid",
        "BTC",
        Event::Instrument(instrument("perp", Some(40))),
    );
    rig.quote("hyperliquid", "BTC", "90000", "90010", "1");
    let step = rig.place("a", "hyperliquid", "BTC", Side::Bid, "2", None);
    assert_eq!(fills(&step)[0].size, n("1"));
    let last = updates(&step).pop().unwrap();
    assert_eq!(last.status.as_deref(), Some("cancelled"));
    assert_eq!(last.remaining, Some(n("1")));
    assert!(last.reason.is_some(), "it says why");
}

#[test]
fn two_orders_share_one_ask_in_acceptance_order() {
    let mut rig = Rig::new();
    rig.market(
        "hyperliquid",
        "BTC",
        Event::Instrument(instrument("perp", Some(40))),
    );
    rig.quote("hyperliquid", "BTC", "90000", "90010", "3");
    let first = rig.place("a", "hyperliquid", "BTC", Side::Bid, "2", None);
    let second = rig.place("b", "hyperliquid", "BTC", Side::Bid, "2", None);
    assert_eq!(fills(&first)[0].size, n("2"));
    assert_eq!(fills(&second)[0].size, n("1"), "only what the ask had left");
}

#[test]
fn a_stale_quote_cancels_a_market_order_as_no_market_data() {
    let mut rig = Rig::new();
    rig.btc();
    rig.clock += 11 * SEC;
    let step = rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", None);
    assert!(fills(&step).is_empty());
    let last = updates(&step).pop().unwrap();
    assert_eq!(last.status.as_deref(), Some("cancelled"));
    assert_eq!(last.reason.as_deref(), Some("no_market_data"));
}

#[test]
fn a_hyperliquid_spot_pair_is_unsupported() {
    let mut rig = Rig::new();
    let step = rig.place("a", "hyperliquid", "PURR", Side::Bid, "1", Some("1"));
    let rejected = updates(&step).pop().unwrap();
    assert_eq!(rejected.status.as_deref(), Some("rejected"));
    let mut rig = Rig::new();
    let step = rig.place("a", "rh-chain", "NVDA", Side::Bid, "1", Some("1"));
    let reason = updates(&step).pop().unwrap().reason.unwrap();
    assert!(reason.starts_with("unsupported"), "{reason}");
}

// ---- resting limits ---------------------------------------------------

fn hl_trade(rig: &mut Rig, price: &str, size: &str) -> Step {
    rig.market(
        "hyperliquid",
        "BTC",
        Event::Trade(Trade {
            price: n(price),
            size: n(size),
            aggressor: Side::Ask,
            trade_id: None,
        }),
    )
}

#[test]
fn a_trade_at_the_limit_price_fills_nothing() {
    let mut rig = Rig::new();
    rig.btc();
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", Some("90005"));
    let step = hl_trade(&mut rig, "90005", "5");
    assert!(fills(&step).is_empty());
}

#[test]
fn a_trade_through_the_limit_fills_at_the_limit_up_to_its_size() {
    let mut rig = Rig::new();
    rig.btc();
    // Not marketable: the ask is above it.
    let placed = rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", Some("90005"));
    assert!(fills(&placed).is_empty());
    let step = hl_trade(&mut rig, "90000", "0.4");
    let f = fills(&step);
    assert_eq!((f[0].price, f[0].size), (n("90005"), n("0.4")));
    assert_eq!(f[0].fill_model.as_deref(), Some("trade_through"));
    assert_eq!(f[0].crossed, Some(false), "it rested: maker");
    assert_eq!(state(&rig).open["a"].remaining(), n("0.6"));
}

#[test]
fn a_marketable_limit_fills_at_once_at_no_worse_than_its_limit() {
    let mut rig = Rig::new();
    rig.btc();
    let step = rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", Some("90020"));
    let f = fills(&step);
    assert_eq!(f[0].price, n("90010"));
    assert_eq!(f[0].fill_model.as_deref(), Some("touch"));
}

#[test]
fn a_derive_limit_fills_when_the_ask_comes_down_to_it() {
    let mut rig = Rig::new();
    let expiry = rig.clock + 30 * 24 * HOUR;
    rig.market(
        "derive-xyz",
        "BTC-20261225-60000-P",
        Event::Instrument(put("60000", expiry)),
    );
    rig.quote("derive-xyz", "BTC-20261225-60000-P", "110", "130", "10");
    rig.mark("derive-xyz", "BTC-20261225-60000-P", "120", Some("90000"));
    rig.place(
        "a",
        "derive-xyz",
        "BTC-20261225-60000-P",
        Side::Bid,
        "5",
        Some("120"),
    );
    let step = rig.quote("derive-xyz", "BTC-20261225-60000-P", "110", "120", "3");
    let f = fills(&step);
    assert_eq!((f[0].price, f[0].size), (n("120"), n("3")));
    assert_eq!(f[0].fill_model.as_deref(), Some("touch"));
    assert_eq!(state(&rig).open["a"].remaining(), n("2"));
}

#[test]
fn nothing_fills_across_a_hole_until_a_quote_after_it() {
    let mut rig = Rig::new();
    rig.btc();
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", Some("90005"));
    let to = rig.clock + 40 * SEC;
    rig.market(
        "hyperliquid",
        "BTC",
        Event::Gap(Gap {
            series: Series::Trades,
            from_micros: rig.clock,
            to_micros: to,
            cause: GapCause::Unpublished,
            clipped: Clipped::Continuous,
            dex: None,
        }),
    );
    let during = hl_trade(&mut rig, "90000", "1");
    assert!(fills(&during).is_empty(), "no fill from data in the hole");
    rig.clock = to + SEC;
    rig.quote("hyperliquid", "BTC", "90000", "90010", "3");
    let after = hl_trade(&mut rig, "90000", "1");
    assert_eq!(fills(&after)[0].size, n("1"));
}

// ---- margin, cash, spot ----------------------------------------------

#[test]
fn an_order_beyond_the_account_is_rejected_for_margin() {
    let mut rig = Rig::new();
    rig.command(Command::Reset { cash: n("10000") });
    rig.market(
        "hyperliquid",
        "BTC",
        Event::Instrument(instrument("perp", Some(40))),
    );
    rig.quote("hyperliquid", "BTC", "89990", "90000", "10");
    rig.mark("hyperliquid", "BTC", "90000", None);
    let step = rig.place("a", "hyperliquid", "BTC", Side::Bid, "5", None);
    let rejected = updates(&step).pop().unwrap();
    assert_eq!(rejected.status.as_deref(), Some("rejected"));
    let reason = rejected.reason.unwrap();
    assert!(reason.starts_with("insufficient_margin"), "{reason}");
    assert!(reason.contains("11250"), "{reason}");
    assert!(fills(&step).is_empty());
}

#[test]
fn a_bid_and_an_ask_resting_in_one_instrument_hold_one_side_of_margin() {
    let mut rig = Rig::new();
    rig.command(Command::Reset { cash: n("10000") });
    rig.btc();
    // Each side alone takes 4 × 90,005 / 40 = 9,000.5: both fit, as one.
    let bid = rig.place("bid", "hyperliquid", "BTC", Side::Bid, "4", Some("89000"));
    assert_eq!(updates(&bid).pop().unwrap().status.as_deref(), Some("open"));
    let ask = rig.place("ask", "hyperliquid", "BTC", Side::Ask, "4", Some("91000"));
    let ask = updates(&ask).pop().unwrap();
    assert_eq!(ask.status.as_deref(), Some("open"), "{:?}", ask.reason);
    assert_eq!(state(&rig).open.len(), 2);
}

#[test]
fn orders_on_one_side_of_an_instrument_add_up() {
    let mut rig = Rig::new();
    rig.command(Command::Reset { cash: n("10000") });
    rig.btc();
    rig.place("one", "hyperliquid", "BTC", Side::Bid, "4", Some("89000"));
    rig.place("ask", "hyperliquid", "BTC", Side::Ask, "4", Some("91000"));
    // Five bid: 11,250.6 of margin, over the 10,000 of equity.
    let step = rig.place("two", "hyperliquid", "BTC", Side::Bid, "1", Some("88000"));
    let rejected = updates(&step).pop().unwrap();
    assert_eq!(rejected.status.as_deref(), Some("rejected"));
    let reason = rejected.reason.unwrap();
    assert!(reason.starts_with("insufficient_margin"), "{reason}");
    assert!(reason.contains("11250.6"), "{reason}");
}

#[test]
fn margin_held_for_resting_orders_is_the_larger_side() {
    let mut rig = Rig::new();
    rig.command(Command::Reset { cash: n("10000") });
    rig.btc();
    rig.place("bid", "hyperliquid", "BTC", Side::Bid, "2", Some("89000"));
    let step = rig.place("ask", "hyperliquid", "BTC", Side::Ask, "3", Some("91000"));
    // Three ask: 6,750.375 held, so 3,249.625 can be withdrawn.
    assert_eq!(margin(&step).withdrawable, Some(n("3249.625")));
}

#[test]
fn a_loss_below_maintenance_is_flagged_and_nothing_is_closed() {
    let mut rig = Rig::new();
    rig.command(Command::Reset { cash: n("3000") });
    rig.market(
        "hyperliquid",
        "BTC",
        Event::Instrument(instrument("perp", Some(40))),
    );
    rig.quote("hyperliquid", "BTC", "89990", "90000", "10");
    rig.mark("hyperliquid", "BTC", "90000", None);
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", None);
    // Initial 2,250, maintenance 1,125. A 2,000 fall leaves ~1,000 of equity.
    rig.clock += 2 * SEC;
    let step = rig.mark("hyperliquid", "BTC", "88000", None);
    let m = margin(&step);
    assert_eq!(m.below_maintenance, Some(true));
    assert_eq!(m.margin_model.as_deref(), Some("paper-simple-v1"));
    assert_eq!(state(&rig).positions.len(), 1, "left open");
}

#[test]
fn selling_a_put_takes_the_greater_of_ten_percent_of_the_index_and_its_mark() {
    let mut rig = Rig::new();
    let expiry = rig.clock + 30 * 24 * HOUR;
    let put_name = "BTC-20261225-60000-P";
    rig.market(
        "derive-xyz",
        put_name,
        Event::Instrument(put("60000", expiry)),
    );
    rig.quote("derive-xyz", put_name, "1200", "1210", "10");
    rig.mark("derive-xyz", put_name, "1200", Some("90000"));
    let step = rig.place("a", "derive-xyz", put_name, Side::Ask, "1", None);
    assert_eq!(fills(&step)[0].price, n("1200"));
    assert_eq!(margin(&step).margin_used, Some(n("9000")));
}

#[test]
fn selling_more_spot_than_held_is_rejected_naming_the_holding() {
    let mut rig = Rig::new();
    rig.quote("rh-crypto", "ETH", "2999", "3001", "100");
    rig.place("a", "rh-crypto", "ETH", Side::Bid, "2", None);
    assert_eq!(state(&rig).holdings["ETH"].quantity, n("2"));
    let step = rig.place("b", "rh-crypto", "ETH", Side::Ask, "3", None);
    let reason = updates(&step).pop().unwrap().reason.unwrap();
    assert!(
        reason.starts_with("insufficient_balance: 2 ETH"),
        "{reason}"
    );
}

#[test]
fn reduce_only_on_a_flat_instrument_is_rejected() {
    let mut rig = Rig::new();
    rig.btc();
    let step = rig.command(Command::Place(Place {
        order_id: "a".into(),
        client_order_id: "c-a".into(),
        venue: Venue::new("hyperliquid").unwrap(),
        ticker: Ticker::new("BTC").unwrap(),
        side: Side::Ask,
        size: n("1"),
        order_type: OrderType::Market,
        limit_price: None,
        time_in_force: TimeInForce::Ioc,
        reduce_only: true,
        strategy: "hyperliquid".into(),
    }));
    let rejected = updates(&step).pop().unwrap();
    assert_eq!(rejected.status.as_deref(), Some("rejected"));
    assert_eq!(rejected.reason.as_deref(), Some("reduce_only"));
}

#[test]
fn fees_are_the_venues_base_rates() {
    let mut config = Config::default();
    config.fees.insert(
        "hyperliquid".into(),
        Fees::rates(n("0.00045"), n("0.00015")),
    );
    let mut rig = Rig::with(config);
    rig.market(
        "hyperliquid",
        "BTC",
        Event::Instrument(instrument("perp", Some(40))),
    );
    rig.quote("hyperliquid", "BTC", "9999", "10000", "10");
    let taker = rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", None);
    assert_eq!(fills(&taker)[0].fee, Some(n("4.5")), "0.045% of 10,000");
    rig.place("b", "hyperliquid", "BTC", Side::Bid, "1", Some("9000"));
    let maker = hl_trade(&mut rig, "8999", "1");
    assert_eq!(fills(&maker)[0].fee, Some(n("1.35")), "0.015% of 9,000");
}

#[test]
fn a_stale_mark_publishes_the_position_with_no_mark_and_no_unrealised() {
    let mut rig = Rig::new();
    rig.btc();
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", None);
    // Eleven seconds of nothing on BTC, then an unrelated quote moves time.
    rig.clock += 11 * SEC;
    rig.place("b", "hyperliquid", "BTC", Side::Bid, "0.1", Some("1000"));
    let row = rig
        .published
        .iter()
        .rev()
        .find_map(|e| match &e.event {
            Event::StateSet(set) => set.rows.iter().find_map(|r| match r {
                Event::Position(p) => Some(p.clone()),
                _ => None,
            }),
            _ => None,
        })
        .unwrap();
    assert_eq!(row.mark, None, "stale is stated by absence");
    assert_eq!(row.unrealised_pnl, None);
    assert_eq!(row.size, n("1"));
}

#[test]
fn a_pnl_point_is_published_every_five_minutes_and_at_each_fill() {
    let mut rig = Rig::new();
    rig.btc();
    let fill = rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", None);
    let points = |step: &Step| {
        step.envelopes
            .iter()
            .filter(|e| matches!(e.event, Event::PnlPoint(_)))
            .count()
    };
    assert_eq!(points(&fill), 1, "one at the fill");
    let next_slot = (rig.clock / (300 * SEC) + 1) * 300 * SEC;
    let quiet = rig.market_at(
        "hyperliquid",
        "BTC",
        Event::Mark(Mark {
            mark: Some(n("90005")),
            index: None,
            oracle: None,
            open_interest: None,
            mid: None,
            premium: None,
        }),
        next_slot,
    );
    assert_eq!(points(&quiet), 1, "one as the five minutes pass");
}

#[test]
fn an_options_fee_is_on_the_underlying_and_capped_at_a_share_of_its_premium() {
    let fees = Fees {
        taker: n("0.0003"),
        maker: n("0.0001"),
        taker_base: n("0.5"),
        option_on_index: true,
        option_cap: Some(n("0.125")),
    };
    // 2 contracts, index 90,000: 0.03% of 180,000 is 54, plus 0.5.
    assert_eq!(
        fees.charge(n("2"), n("1200"), false, Some(n("90000"))),
        n("54.5")
    );
    // A far out-of-the-money option worth 10: capped at 12.5% of 20.
    assert_eq!(
        fees.charge(n("2"), n("10"), false, Some(n("90000"))),
        n("2.5")
    );
    // A perpetual's is on its own notional, and a maker pays no base.
    assert_eq!(fees.charge(n("1"), n("90000"), true, None), n("9"));
}

// ---- funding and expiry -----------------------------------------------

#[test]
fn a_long_pays_positive_funding_at_the_hour() {
    let mut rig = Rig::new();
    rig.btc();
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", None);
    rig.market(
        "hyperliquid",
        "BTC",
        Event::Funding(Funding {
            rate: n("0.0001"),
            next_micros: None,
            premium: None,
        }),
    );
    rig.mark("hyperliquid", "BTC", "90000", None);
    let cash = state(&rig).cash;
    let next_hour = (rig.clock / HOUR + 1) * HOUR;
    let step = rig.market_at(
        "hyperliquid",
        "BTC",
        Event::Mark(Mark {
            mark: Some(n("90000")),
            index: None,
            oracle: None,
            open_interest: None,
            mid: None,
            premium: None,
        }),
        next_hour + 1,
    );
    let paid: Vec<_> = step
        .envelopes
        .iter()
        .filter_map(|e| match &e.event {
            Event::FundingPayment(p) => Some((p.usdc, e.at_micros)),
            _ => None,
        })
        .collect();
    assert_eq!(paid, vec![(n("-9"), Some(next_hour))]);
    assert_eq!(state(&rig).cash, cash - n("9"));
}

#[test]
fn a_put_expiring_in_the_money_settles_at_intrinsic() {
    let mut rig = Rig::new();
    let expiry = rig.clock + HOUR;
    let name = "BTC-20261225-60000-P";
    rig.market("derive-xyz", name, Event::Instrument(put("60000", expiry)));
    rig.quote("derive-xyz", name, "1000", "1010", "10");
    rig.mark("derive-xyz", name, "1000", Some("62000"));
    rig.place("a", "derive-xyz", name, Side::Ask, "2", None);
    let cash = state(&rig).cash;
    // The index at expiry: 58,000. The put is worth 2,000 a contract.
    let step = rig.market_at(
        "derive-xyz",
        "BTC-USD",
        Event::Mark(Mark {
            mark: None,
            index: Some(n("58000")),
            oracle: None,
            open_interest: None,
            mid: None,
            premium: None,
        }),
        expiry,
    );
    // Time passes the expiry on the next input.
    let after = rig.mark("derive-xyz", "BTC-USD", "58000", Some("58000"));
    let f: Vec<_> = fills(&step).into_iter().chain(fills(&after)).collect();
    assert_eq!(f.len(), 1);
    assert_eq!((f[0].price, f[0].size), (n("2000"), n("2")));
    assert_eq!(f[0].fee, Some(Num::ZERO));
    assert_eq!(f[0].direction.as_deref(), Some("Settlement"));
    assert_eq!(state(&rig).cash, cash - n("4000"));
    assert!(state(&rig).positions.is_empty());
}

#[test]
fn with_no_index_at_expiry_the_position_awaits_settlement() {
    let mut rig = Rig::new();
    let expiry = rig.clock + HOUR;
    let name = "BTC-20261225-60000-P";
    rig.market("derive-xyz", name, Event::Instrument(put("60000", expiry)));
    rig.quote("derive-xyz", name, "1000", "1010", "10");
    rig.mark("derive-xyz", name, "1000", None);
    rig.place("a", "derive-xyz", name, Side::Ask, "2", None);
    rig.clock = expiry + 10 * HOUR;
    rig.quote("hyperliquid", "ETH", "1", "2", "1");
    let position = state(&rig).positions.values().next().unwrap().clone();
    assert!(position.awaiting_settlement);
    // An index arrives: it settles.
    let with_index = rig.mark("derive-xyz", "BTC-USD", "58000", Some("58000"));
    let next = rig.quote("hyperliquid", "ETH", "1", "2", "1");
    let settled: Vec<_> = fills(&with_index).into_iter().chain(fills(&next)).collect();
    assert_eq!(settled.len(), 1, "settled once an index is received");
    assert_eq!(settled[0].price, n("2000"));
    assert!(state(&rig).positions.is_empty());
}

#[test]
fn an_order_on_an_expired_option_is_expired_at_its_hour() {
    let mut rig = Rig::new();
    let expiry = rig.clock + HOUR;
    let name = "BTC-20261225-60000-P";
    rig.market("derive-xyz", name, Event::Instrument(put("60000", expiry)));
    rig.quote("derive-xyz", name, "1000", "1010", "10");
    rig.place("a", "derive-xyz", name, Side::Bid, "1", Some("500"));
    rig.clock = expiry;
    let step = rig.quote("hyperliquid", "ETH", "1", "2", "1");
    let last = updates(&step).pop().unwrap();
    assert_eq!(last.status.as_deref(), Some("expired"));
}

// ---- commands ---------------------------------------------------------

#[test]
fn cancelling_a_filled_order_is_refused_naming_its_status() {
    let mut rig = Rig::new();
    rig.btc();
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", None);
    let step = rig.command(Command::Cancel {
        order_id: "a".into(),
    });
    assert!(step.envelopes.is_empty());
    assert!(
        step.refusals[0].contains("order a is filled"),
        "{:?}",
        step.refusals
    );
}

#[test]
fn an_amendment_keeps_the_order_and_can_make_it_marketable() {
    let mut rig = Rig::new();
    rig.btc();
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", Some("80000"));
    let step = rig.command(Command::Amend {
        order_id: "a".into(),
        price: Some(n("90010")),
        size: None,
    });
    let f = fills(&step);
    assert_eq!(f[0].order_id, "a");
    assert_eq!(f[0].price, n("90010"));
}

#[test]
fn the_same_order_id_twice_is_placed_once() {
    let mut rig = Rig::new();
    rig.btc();
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", Some("80000"));
    let again = rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", Some("80000"));
    assert!(again.envelopes.is_empty());
    assert_eq!(state(&rig).open.len(), 1);
}

// ---- determinism ------------------------------------------------------

#[test]
fn the_same_inputs_give_the_same_outputs_byte_for_byte() {
    fn run() -> Vec<String> {
        let mut rig = Rig::new();
        rig.btc();
        rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", None);
        rig.place("b", "hyperliquid", "BTC", Side::Ask, "0.5", Some("90100"));
        rig.quote("rh-crypto", "ETH", "2999", "3001", "100");
        rig.place("c", "rh-crypto", "ETH", Side::Bid, "2", Some("3000"));
        rig.quote("rh-crypto", "ETH", "2990", "3000", "1");
        rig.market(
            "hyperliquid",
            "BTC",
            Event::Trade(Trade {
                price: n("90200"),
                size: n("1"),
                aggressor: Side::Bid,
                trade_id: None,
            }),
        );
        rig.command(Command::Reset { cash: n("1000") });
        rig.published
            .iter()
            .map(|e| serde_json::to_string(e).unwrap())
            .collect()
    }
    let (first, second) = (run(), run());
    assert!(first.len() > 10);
    assert_eq!(first, second);
}

// ---- the core's discipline ---------------------------------------------

#[test]
fn the_core_reads_no_clock_and_does_no_io() {
    // Design D3: the core is a fold, so a replay is exact and a backtest can
    // reuse it. One `SystemTime::now()` or file read here would make its
    // output depend on when and where it ran, and every test would still pass.
    let sources = [
        ("mod.rs", include_str!("mod.rs")),
        ("account.rs", include_str!("account.rs")),
        ("command.rs", include_str!("command.rs")),
        ("market.rs", include_str!("market.rs")),
    ];
    let forbidden = [
        "SystemTime",
        "Instant",
        "std::fs",
        "std::net",
        "std::env",
        "std::io",
        "std::thread",
        "std::process",
        "tokio",
        "async_nats",
        "reqwest",
        "rand::",
        "HashMap",
        "HashSet",
    ];
    for (file, source) in sources {
        for word in forbidden {
            assert!(
                !source.contains(word),
                "core/{file} reaches for `{word}`: the core reads no clock, does no I/O, \
                 and iterates nothing in an unspecified order"
            );
        }
    }
}

#[test]
fn a_snapshot_read_back_gives_the_same_outputs() {
    // The checkpoint's promise (design D4): restore, feed the same inputs, and
    // nothing differs from the engine that never stopped.
    let mut rig = Rig::new();
    rig.btc();
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", Some("90005"));
    let json = serde_json::to_string(&rig.engine.snapshot()).unwrap();
    let snapshot: super::Snapshot = serde_json::from_str(&json).unwrap();
    assert_eq!(snapshot, rig.engine.snapshot());
    let mut restored = Engine::restore(Config::default(), snapshot);
    let at = rig.clock + 1_000;
    let trade = || {
        Input::Market(Box::new(Envelope::new(
            Venue::new("hyperliquid").unwrap(),
            Ticker::new("BTC").unwrap(),
            Some(at),
            at,
            Event::Trade(Trade {
                price: n("90000"),
                size: n("1"),
                aggressor: Side::Ask,
                trade_id: None,
            }),
        )))
    };
    assert_eq!(rig.engine.fold(trade()), restored.fold(trade()));
}

fn kinds_of(step: &Step) -> Vec<String> {
    step.envelopes
        .iter()
        .map(|e| e.kind().to_string())
        .collect()
}

#[test]
fn a_revaluation_sends_only_the_sets_that_changed() {
    // `cap-bus-streams`: a paper account in positions was 55% of the account
    // stream, its unchanged open orders and balances sent with every mark.
    let mut rig = Rig::new();
    rig.btc();
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", None);
    rig.place("b", "hyperliquid", "BTC", Side::Bid, "1", Some("80000"));
    let at = rig.clock + 2 * SEC;
    let step = rig.market_at(
        "hyperliquid",
        "BTC",
        Event::Mark(Mark {
            mark: Some(n("91000")),
            index: None,
            oracle: None,
            open_interest: None,
            mid: None,
            premium: None,
        }),
        at,
    );
    let kinds = kinds_of(&step);
    for kind in ["positions", "margin"] {
        assert!(kinds.iter().any(|k| k == kind), "{kind} moved: {kinds:?}");
    }
    for kind in ["orders", "balances"] {
        assert!(
            !kinds.iter().any(|k| k == kind),
            "{kind} did not: {kinds:?}"
        );
    }
}

#[test]
fn a_checkpoint_from_before_the_skip_replays_as_it_was_numbered() {
    // Written before `cap-bus-streams`, a checkpoint has no published sets: the
    // engine restored from it sends every set, as the engine that wrote it
    // did, until the next checkpoint turns the skip on.
    let mut rig = Rig::new();
    rig.btc();
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", None);
    let mut old = serde_json::to_value(rig.engine.snapshot()).unwrap();
    old.as_object_mut()
        .unwrap()
        .remove("published")
        .expect("written");
    let snapshot: super::Snapshot = serde_json::from_value(old).unwrap();
    let mut restored = Engine::restore(Config::default(), snapshot);
    assert!(
        !serde_json::to_value(restored.snapshot())
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("published"),
        "the skip stays off"
    );
    let at = rig.clock + 2 * SEC;
    let mark = |price: &str| {
        Input::Market(Box::new(Envelope::new(
            Venue::new("hyperliquid").unwrap(),
            Ticker::new("BTC").unwrap(),
            Some(at),
            at,
            Event::Mark(Mark {
                mark: Some(n(price)),
                index: None,
                oracle: None,
                open_interest: None,
                mid: None,
                premium: None,
            }),
        )))
    };
    let kinds = kinds_of(&restored.fold(mark("91000")));
    for kind in ["positions", "margin", "orders", "balances"] {
        assert!(kinds.iter().any(|k| k == kind), "{kind}: {kinds:?}");
    }

    // The checkpoint that turns it on: the engine and one restored from it
    // number the same outputs from there.
    restored.skip_unchanged_sets();
    let mut again = Engine::restore(Config::default(), restored.snapshot());
    let later = |price: &str, after: i64| {
        let at = at + after * SEC;
        Input::Market(Box::new(Envelope::new(
            Venue::new("hyperliquid").unwrap(),
            Ticker::new("BTC").unwrap(),
            Some(at),
            at,
            Event::Mark(Mark {
                mark: Some(n(price)),
                index: None,
                oracle: None,
                open_interest: None,
                mid: None,
                premium: None,
            }),
        )))
    };
    // Its first publication sends every set, which it then remembers.
    let (a, b) = (
        restored.fold(later("92000", 2)),
        again.fold(later("92000", 2)),
    );
    assert_eq!(a, b);
    assert!(kinds_of(&a).iter().any(|k| k == "orders"));
    let (a, b) = (
        restored.fold(later("93000", 4)),
        again.fold(later("93000", 4)),
    );
    assert_eq!(a, b);
    let kinds = kinds_of(&a);
    assert!(kinds.iter().any(|k| k == "positions"), "{kinds:?}");
    assert!(!kinds.iter().any(|k| k == "orders"), "{kinds:?}");
}

#[test]
fn every_published_figure_fits_the_records_eighteen_places() {
    // The tape states prices to eighteen places; their products and an
    // averaged entry would not fit the account's projection unless tidied.
    let eighteen = |s: &str| Num::from_str(&format!("{s}.000000000000000000")).unwrap();
    let mut config = Config::default();
    config.fees.insert(
        "hyperliquid".into(),
        Fees::rates(n("0.00045"), n("0.00015")),
    );
    let mut rig = Rig::with(config);
    rig.market(
        "hyperliquid",
        "BTC",
        Event::Instrument(instrument("perp", Some(40))),
    );
    rig.market(
        "hyperliquid",
        "BTC",
        Event::Quote(Quote {
            bid_px: Some(eighteen("62833")),
            ask_px: Some(eighteen("62834")),
            bid_sz: Some(eighteen("3")),
            ask_sz: Some(eighteen("3")),
            bid_spread: None,
            ask_spread: None,
        }),
    );
    rig.market(
        "hyperliquid",
        "BTC",
        Event::Funding(Funding {
            rate: n("0.0000125"),
            next_micros: None,
            premium: None,
        }),
    );
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "0.01", None);
    rig.place("b", "hyperliquid", "BTC", Side::Bid, "0.03", None);
    let next_hour = (rig.clock / HOUR + 1) * HOUR;
    rig.market_at(
        "hyperliquid",
        "BTC",
        Event::Mark(Mark {
            mark: Some(eighteen("62900")),
            index: None,
            oracle: None,
            open_interest: None,
            mid: None,
            premium: None,
        }),
        next_hour,
    );
    let json = serde_json::to_string(&rig.published).unwrap();
    for number in json
        .split('"')
        .filter(|s| s.parse::<Num>().is_ok() && s.contains('.'))
    {
        let places = number.split('.').nth(1).unwrap().len();
        assert!(places <= 18, "{number} has {places} places");
    }
}

#[test]
fn with_no_trades_on_the_bus_a_hyperliquid_limit_fills_at_the_touch() {
    // This deployment captures no Hyperliquid trades: a resting limit must
    // not wait for one for ever.
    let mut rig = Rig::new();
    rig.btc();
    let placed = rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", Some("90005"));
    assert!(fills(&placed).is_empty(), "not marketable when placed");
    let step = rig.quote("hyperliquid", "BTC", "89990", "90004", "3");
    let f = fills(&step);
    assert_eq!((f[0].price, f[0].size), (n("90005"), n("1")));
    assert_eq!(f[0].fill_model.as_deref(), Some("touch"));
    assert_eq!(f[0].crossed, Some(false), "it rested: maker");
}

#[test]
fn while_trades_flow_a_hyperliquid_limit_waits_for_one_through_its_price() {
    let mut rig = Rig::new();
    rig.btc();
    hl_trade(&mut rig, "90100", "1");
    rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", Some("90005"));
    // The touch reaches it within the minute: trades flow, so nothing fills.
    let touched = rig.quote("hyperliquid", "BTC", "89990", "90004", "3");
    assert!(fills(&touched).is_empty());
    let through = hl_trade(&mut rig, "90000", "1");
    assert_eq!(
        fills(&through)[0].fill_model.as_deref(),
        Some("trade_through")
    );
    // Trades stop for over a minute: the touch fills what is left.
    let mut quiet = Rig::new();
    quiet.btc();
    hl_trade(&mut quiet, "90100", "1");
    quiet.place("a", "hyperliquid", "BTC", Side::Bid, "1", Some("90005"));
    quiet.clock += 61 * SEC;
    let late = quiet.quote("hyperliquid", "BTC", "89990", "90004", "3");
    assert_eq!(fills(&late)[0].fill_model.as_deref(), Some("touch"));
}

/// Every row of every complete set a step published.
fn set_rows(step: &Step) -> Vec<Event> {
    step.envelopes
        .iter()
        .filter_map(|e| match &e.event {
            Event::StateSet(set) => Some(set.rows.clone()),
            _ => None,
        })
        .flatten()
        .collect()
}

#[test]
fn one_ticker_on_two_venues_is_published_under_each_venue() {
    let mut rig = Rig::new();
    rig.btc();
    rig.quote("rh-crypto", "BTC", "89990", "90020", "5");
    let perp = rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", None);
    assert_eq!(
        fills(&perp)[0].instrument_venue.as_deref(),
        Some("hyperliquid")
    );
    let positions: Vec<galata_wire::Position> = set_rows(&perp)
        .into_iter()
        .filter_map(|e| match e {
            Event::Position(p) => Some(p),
            _ => None,
        })
        .collect();
    assert_eq!(positions.len(), 1);
    assert_eq!(
        positions[0].instrument_venue.as_deref(),
        Some("hyperliquid")
    );

    // A spot limit far under the touch on Robinhood Crypto, same ticker.
    let spot = rig.place("b", "rh-crypto", "BTC", Side::Bid, "0.1", Some("80000"));
    let update = updates(&spot).pop().unwrap();
    assert_eq!(update.market, "BTC");
    assert_eq!(update.instrument_venue.as_deref(), Some("rh-crypto"));
    let resting: Vec<galata_wire::Order> = set_rows(&spot)
        .into_iter()
        .filter_map(|e| match e {
            Event::Order(o) => Some(o),
            _ => None,
        })
        .collect();
    assert_eq!(resting.len(), 1);
    assert_eq!(resting[0].instrument_venue.as_deref(), Some("rh-crypto"));
}

/// The fee an algo computes beforehand from the rule it reads, for the same
/// price, size and making or taking, is the fee the fill is charged
/// (`add-algo-market-helpers`): both are the shared table's own charge.
#[test]
fn a_fill_is_charged_what_the_shared_rule_computes() {
    let rule = galata_wire::costs::schedule();
    let config = Config {
        fees: crate::fees::schedule(),
        ..Config::default()
    };
    let mut rig = Rig::with(config);

    // Hyperliquid: a taking order worth 10,000, then a resting one.
    rig.market(
        "hyperliquid",
        "BTC",
        Event::Instrument(instrument("perp", Some(40))),
    );
    rig.quote("hyperliquid", "BTC", "9999", "10000", "10");
    let taker = rig.place("a", "hyperliquid", "BTC", Side::Bid, "1", None);
    let f = &fills(&taker)[0];
    assert_eq!(
        f.fee,
        Some(rule["hyperliquid"].charge(f.size, f.price, false, None))
    );
    assert_eq!(f.fee, Some(n("4.5")));
    rig.place("b", "hyperliquid", "BTC", Side::Bid, "1", Some("9000"));
    let maker = hl_trade(&mut rig, "8999", "1");
    let f = &fills(&maker)[0];
    assert_eq!(
        f.fee,
        Some(rule["hyperliquid"].charge(f.size, f.price, true, None))
    );

    // Derive: an option that rests and fills, charged on its underlying's
    // notional and capped by its premium.
    let expiry = rig.clock + 30 * 24 * HOUR;
    let option = "BTC-20261225-60000-P";
    rig.market(
        "derive-xyz",
        option,
        Event::Instrument(put("60000", expiry)),
    );
    rig.quote("derive-xyz", option, "110", "130", "10");
    rig.mark("derive-xyz", option, "120", Some("90000"));
    rig.place("c", "derive-xyz", option, Side::Bid, "5", Some("120"));
    let step = rig.quote("derive-xyz", option, "110", "120", "3");
    let f = &fills(&step)[0];
    assert_eq!(
        f.fee,
        Some(rule["derive-xyz"].charge(f.size, f.price, true, Some(n("90000"))))
    );
    // A Derive perpetual that takes: the fixed charge is in it.
    rig.market(
        "derive-xyz",
        "BTC-PERP",
        Event::Instrument(instrument("perp", Some(20))),
    );
    rig.quote("derive-xyz", "BTC-PERP", "9999", "10000", "10");
    let taken = rig.place("d", "derive-xyz", "BTC-PERP", Side::Bid, "1", None);
    let f = &fills(&taken)[0];
    assert_eq!(
        f.fee,
        Some(rule["derive-xyz"].charge(f.size, f.price, false, None))
    );
    assert_eq!(f.fee, Some(n("3.5")), "0.03% of 10,000 plus 0.50");
}

#[test]
fn managed_stop_survives_a_halted_crossing_and_fires_once() {
    use galata_exec_core::conditional::{Protection, Reference};
    use galata_wire::{
        exec::TriggerKind,
        execution::{Instruction, Permission},
    };
    let mut r = Rig::new();
    r.btc();
    r.place("entry", "hyperliquid", "BTC", Side::Bid, "2", None);
    let child = Place {
        order_id: "exit".into(),
        client_order_id: "cx".into(),
        venue: Venue::new("hyperliquid").unwrap(),
        ticker: Ticker::new("BTC").unwrap(),
        side: Side::Ask,
        size: n("1"),
        order_type: OrderType::Market,
        limit_price: None,
        time_in_force: TimeInForce::Ioc,
        reduce_only: true,
        strategy: "s".into(),
    };
    let rule = Protection {
        side: Side::Ask,
        kind: TriggerKind::StopLoss,
        exit: Instruction::Market,
        threshold: Some(n("89000")),
        trail: None,
        reference: Reference::Touch,
        expires: None,
    };
    assert!(
        r.engine
            .protect(alpha(), child.clone(), rule.clone(), Permission::NativeOnly)
            .is_err()
    );
    r.engine
        .protect(
            alpha(),
            child.clone(),
            rule.clone(),
            Permission::AllowManaged,
        )
        .unwrap();
    let mut copy = r.engine.clone();
    let cancel = Message {
        schema: SCHEMA,
        alias: alpha(),
        client: "operator".into(),
        received_micros: r.clock,
        command: Command::Cancel {
            order_id: "exit".into(),
        },
    };
    let step = copy.fold(Input::Command {
        seq: 10,
        message: Box::new(cancel),
    });
    assert!(step.refusals.is_empty());
    assert!(!copy.reserved(&alpha(), "exit"));
    let mut unsafe_child = child.clone();
    unsafe_child.reduce_only = false;
    assert!(
        copy.protect(
            alpha(),
            unsafe_child,
            rule.clone(),
            Permission::AllowManaged
        )
        .is_err()
    );
    assert!(
        copy.protect(
            Alias::new("foreign").unwrap(),
            child.clone(),
            rule.clone(),
            Permission::AllowManaged
        )
        .is_err()
    );
    r.engine.pause_exits(&alpha(), true).unwrap();
    assert!(fills(&r.quote("hyperliquid", "BTC", "88999", "89001", "5")).is_empty());
    let bytes = serde_json::to_vec(&r.engine.snapshot()).unwrap();
    r.engine = Engine::restore(Config::default(), serde_json::from_slice(&bytes).unwrap());
    r.engine.pause_exits(&alpha(), false).unwrap();
    let recovered = r.quote("hyperliquid", "BTC", "90000", "90010", "5");
    assert_eq!(fills(&recovered).len(), 1);
    assert!(fills(&r.quote("hyperliquid", "BTC", "88999", "89001", "5")).is_empty());
    assert!(
        r.engine
            .protect(alpha(), child, rule, Permission::AllowManaged)
            .is_err()
    );
}

fn linked_leg(id: &str, side: Side, price: &str) -> Place {
    Place {
        order_id: id.into(),
        client_order_id: format!("c-{id}"),
        venue: Venue::new("hyperliquid").unwrap(),
        ticker: Ticker::new("BTC").unwrap(),
        side,
        size: n("1"),
        order_type: OrderType::Limit,
        limit_price: Some(n(price)),
        time_in_force: TimeInForce::Gtc,
        reduce_only: side == Side::Ask,
        strategy: "s1".into(),
    }
}

#[test]
fn linked_children_follow_partial_parent_across_restart() {
    use galata_exec_core::composite::Link;
    use galata_wire::execution::Permission;
    let mut r = Rig::new();
    r.btc();
    let legs = vec![
        linked_leg("entry", Side::Bid, "90005"),
        linked_leg("a", Side::Ask, "90100"),
        linked_leg("b", Side::Ask, "90200"),
    ];
    assert!(matches!(
        r.engine.link(
            alpha(),
            Link::Bracket("entry".into(), "a".into(), "b".into()),
            legs.clone(),
            None,
            Permission::AllowManaged
        ),
        Err(galata_wire::execution::Error::Unsupported)
    ));
    assert!(state(&r).open.is_empty());
    let link = Link::Otoco("entry".into(), "a".into(), "b".into());
    assert!(
        r.engine
            .link(
                alpha(),
                link.clone(),
                legs.clone(),
                None,
                Permission::NativeOnly
            )
            .is_err()
    );
    let step = r
        .engine
        .link(alpha(), link, legs, None, Permission::AllowManaged)
        .unwrap();
    assert!(step.refusals.is_empty());
    assert_eq!(state(&r).open.len(), 1);
    hl_trade(&mut r, "90000", "0.4");
    assert_eq!(state(&r).open["a"].remaining(), n("0.4"));
    let bytes = serde_json::to_vec(&r.engine.snapshot()).unwrap();
    r.engine = Engine::restore(Config::default(), serde_json::from_slice(&bytes).unwrap());
    hl_trade(&mut r, "90000", "0.2");
    assert_eq!(state(&r).open["b"].remaining(), n("0.6"));
    hl_trade(&mut r, "90150", "0.1");
    assert_eq!(state(&r).open.len(), 1);
    assert_eq!(state(&r).open["a"].remaining(), n("0.5"));
    assert_eq!(state(&r).closed["b"].status, "cancelled");
    assert_eq!(state(&r).closed["entry"].status, "cancelled");
}

#[test]
fn linked_exit_race_reconciles_and_withdrawal_or_expiry_precedes_matching() {
    use galata_exec_core::composite::Link;
    use galata_wire::execution::Permission;
    for mode in ["cancel", "expire", "race"] {
        let mut r = Rig::new();
        r.btc();
        r.place("held", "hyperliquid", "BTC", Side::Bid, "2", None);
        let legs = vec![
            linked_leg("a", Side::Ask, "90100"),
            linked_leg("b", Side::Ask, "90200"),
        ];
        let end = (mode == "expire").then_some(r.clock + 1000);
        r.engine
            .link(
                alpha(),
                Link::Oco("a".into(), "b".into()),
                legs,
                end,
                Permission::AllowManaged,
            )
            .unwrap();
        assert_eq!(state(&r).open.len(), 2);
        if mode == "cancel" {
            r.command(Command::Cancel {
                order_id: "a".into(),
            });
        }
        let step = hl_trade(&mut r, "90300", "2");
        assert!(state(&r).open.is_empty());
        if mode == "race" {
            assert_eq!(fills(&step).len(), 2);
            assert!(step.refusals.iter().any(|s| s.contains("reconciliation")));
        } else {
            assert!(fills(&step).is_empty());
        }
    }
}

#[test]
fn a_linked_member_is_not_amended_alone() {
    use galata_exec_core::composite::Link;
    use galata_wire::execution::Permission;
    let mut r = Rig::new();
    r.btc();
    r.place("held", "hyperliquid", "BTC", Side::Bid, "2", None);
    let legs = vec![
        linked_leg("a", Side::Ask, "90100"),
        linked_leg("b", Side::Ask, "90200"),
    ];
    r.engine
        .link(
            alpha(),
            Link::Oco("a".into(), "b".into()),
            legs,
            None,
            Permission::AllowManaged,
        )
        .unwrap();
    let step = r.command(Command::Amend {
        order_id: "a".into(),
        price: Some(n("90150")),
        size: None,
    });
    assert!(
        step.refusals
            .iter()
            .any(|s| s == "withdraw the linked group before amending")
    );
    assert_eq!(state(&r).open.len(), 2);
    assert_eq!(state(&r).open["a"].place.limit_price, Some(n("90100")));
}

#[test]
fn advertised_paper_policies_match_across_products() {
    for (venue, ticker, bid, ask) in [
        ("rh-crypto", "ETH", "2999", "3001"),
        ("hyperliquid", "BTC", "90000", "90010"),
        ("derive-xyz", "BTC-20261225-60000-P", "1200", "1210"),
    ] {
        let mut r = Rig::new();
        match venue {
            "derive-xyz" => {
                let end = r.clock + 30 * 24 * HOUR;
                r.market(venue, ticker, Event::Instrument(put("60000", end)));
                r.mark(venue, ticker, bid, Some("90000"));
            }
            "hyperliquid" => r.btc(),
            _ => {}
        }
        r.quote(venue, ticker, bid, ask, "10");
        for (id, policy) in [("gtc", TimeInForce::Gtc), ("ioc", TimeInForce::Ioc)] {
            let mut p = linked_leg(id, Side::Bid, bid);
            p.venue = Venue::new(venue).unwrap();
            p.ticker = Ticker::new(ticker).unwrap();
            p.time_in_force = policy;
            let result = r.command(Command::Place(p));
            assert!(fills(&result).is_empty());
        }
        assert!(state(&r).open.contains_key("gtc"), "{venue}");
        assert_eq!(state(&r).closed["ioc"].status, "cancelled");
        assert_eq!(
            fills(&r.place("market", venue, ticker, Side::Bid, "1", None))[0].price,
            n(ask)
        );
    }
}
