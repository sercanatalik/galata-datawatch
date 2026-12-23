//! **The execution-gateway and algo-pretrade-checks scenarios, on both
//! venues** (`add-derive-algo-execution`, task 7.8): each runs against
//! Hyperliquid's executor and stand-in and against Derive's, through one
//! bench, so the two executors are held to the same behaviour.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;

use galata_wire::algo_id::AlgoId;
use galata_wire::exec::checks::{self, AlgoLimits};
use galata_wire::exec::{Command, Message, Place, SCHEMA, TimeInForce};
use galata_wire::{Account, Side, Ticker, Venue as VenueName};
use rust_decimal::Decimal;
use serde_json::json;

use crate::derive::{KeyGate, KeyStanding, Subaccounts, check_universes};
use crate::derive_exec::DeriveExec;
use crate::derive_mmp::{MmpGate, check_mmp};
use crate::derive_order::Signer as DeriveSigner;
use crate::derive_sign::{Chain, OrderKey};
use crate::derive_standin::DeriveStandin;
use crate::exec::{Exec, Gate, Outcome};

fn cloid(number: u16, seq: u64) -> String {
    AlgoId {
        number,
        run: 1,
        seq,
    }
    .to_cloid()
}

fn roomy() -> AlgoLimits {
    AlgoLimits::flat(checks::Limits {
        order_usd: Decimal::from(1_000_000),
        instrument_usd: Decimal::from(1_000_000),
        gross_usd: Decimal::from(1_000_000),
    })
}

fn tight() -> AlgoLimits {
    AlgoLimits::flat(checks::Limits {
        order_usd: Decimal::from(1),
        instrument_usd: Decimal::from(1_000_000),
        gross_usd: Decimal::from(1_000_000),
    })
}

/// One venue's executor and its stand-in, as the scenarios drive them.
trait Bench: Sized {
    /// The venue's name on the bus.
    const VENUE: &'static str;
    /// The account traded.
    const ALIAS: &'static str;
    /// The instrument an order is for.
    const TICKER: &'static str;
    /// Its size and price.
    const ORDER: (&'static str, &'static str);

    async fn new() -> Self;
    async fn handle(&mut self, m: &Message, redelivered: bool) -> Outcome;
    /// What was signed: orders and amendments, and on Hyperliquid, whose
    /// every request is signed, cancels too.
    fn signed(&self) -> usize;
    /// Every request that acts on orders: placements, amendments, cancels.
    fn acted(&self) -> usize;
    /// The orders open on the account.
    fn open(&self) -> usize;
    /// An order left resting by an earlier run, with `label`.
    fn leave_open(&self, label: &str);
    /// Make the venue answer every new order after `secs`.
    fn slow_placement(&self, secs: u64);
    async fn start_cancel(&mut self) -> Result<(), String>;
    fn started_clean(&self) -> bool;
    async fn halt(&mut self, halted: bool);
    fn set_gate(&mut self, gate: Gate);
    fn set_limits(&mut self, limits: BTreeMap<String, AlgoLimits>);
    /// The venue order ids learnt since last asked, with their client ids.
    fn learned(&mut self) -> Vec<(String, String)>;

    fn message(alias: &str, strategy: &str, command: Command) -> Message {
        Message {
            schema: SCHEMA,
            venue: VenueName::new(Self::VENUE).unwrap(),
            alias: Account::new(alias).unwrap(),
            algo: "a1".into(),
            client: None,
            strategy: strategy.into(),
            received_micros: 1,
            command,
        }
    }

    fn place(c: &str) -> Command {
        Command::Place(Place {
            cloid: c.into(),
            ticker: Ticker::new(Self::TICKER).unwrap(),
            dex: None,
            side: Side::Bid,
            size: Decimal::from_str(Self::ORDER.0).unwrap(),
            price: Decimal::from_str(Self::ORDER.1).unwrap(),
            time_in_force: TimeInForce::Alo,
            reduce_only: false,
            venue_reduce_only: false,
            trigger: None,
            attached: None,
        })
    }

    fn cancel(c: &str) -> Command {
        Command::Cancel {
            cloid: c.into(),
            ticker: Ticker::new(Self::TICKER).unwrap(),
            dex: None,
        }
    }
}

// --- Hyperliquid ---------------------------------------------------------

mod hyperliquid {
    use super::*;
    use crate::accounts::Resolved;
    use crate::exec::Assets;
    use crate::sign::{Address, ApiKey, Network};
    use crate::standin::Standin;
    use crate::venue::Signer;

    pub const SUB: &str = "0x2222222222222222222222222222222222222222";

    pub struct Hl {
        pub v: Standin,
        pub e: Exec<Standin>,
    }

    impl Bench for Hl {
        const VENUE: &'static str = "hyperliquid";
        const ALIAS: &'static str = "acct_s1";
        const TICKER: &'static str = "BTC";
        const ORDER: (&'static str, &'static str) = ("0.001", "41000");

        async fn new() -> Hl {
            let v = Standin::default();
            let accounts = Resolved(BTreeMap::from([(
                "acct_s1".to_string(),
                Address::parse(SUB).unwrap(),
            )]));
            let assets = Assets::load(&v, &["xyz".to_string()]).await.unwrap();
            let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
            let mut e = Exec::new("hyperliquid", v.clone(), signer, accounts, assets, 0.9);
            e.set_numbers(BTreeMap::from([("s1".into(), 7), ("s2".into(), 8)]));
            e.set_limits(BTreeMap::from([
                ("s1".into(), roomy()),
                ("s2".into(), roomy()),
            ]));
            e.report.accounts.get_mut("acct_s1").unwrap().window_rebuilt = true;
            Hl { v, e }
        }
        async fn handle(&mut self, m: &Message, redelivered: bool) -> Outcome {
            crate::worker::dispatch(
                &mut self.e,
                crate::adapter::Delivery {
                    message: m.clone(),
                    redelivered,
                },
                m.received_micros,
            )
            .await
        }
        fn signed(&self) -> usize {
            self.v.with(|s| s.sent.len())
        }
        fn acted(&self) -> usize {
            self.signed()
        }
        fn open(&self) -> usize {
            self.v.open_on(SUB).len()
        }
        fn leave_open(&self, label: &str) {
            self.v.rest(SUB, Some(label));
        }
        fn slow_placement(&self, secs: u64) {
            self.v.with(|s| {
                s.delays
                    .insert("order".into(), std::time::Duration::from_secs(secs));
            });
        }
        async fn start_cancel(&mut self) -> Result<(), String> {
            self.e.start_cancel().await
        }
        fn started_clean(&self) -> bool {
            self.e.report.accounts["acct_s1"].started_clean
        }
        async fn halt(&mut self, halted: bool) {
            self.e.set_halt("acct_s1", halted).await;
        }
        fn set_gate(&mut self, gate: Gate) {
            self.e.set_gate(gate);
        }
        fn set_limits(&mut self, limits: BTreeMap<String, AlgoLimits>) {
            self.e.set_limits(limits);
        }
        fn learned(&mut self) -> Vec<(String, String)> {
            self.e.take_learned()
        }
    }
}

// --- Derive --------------------------------------------------------------

mod derive {
    use super::*;

    pub const S4: u64 = 125_903;
    pub const T0: u64 = 1_796_000_000_000;
    pub const CALL: &str = "ETH-20261225-4000-C";

    pub struct Dx {
        pub v: DeriveStandin,
        pub e: DeriveExec<DeriveStandin>,
        pub key: Arc<KeyGate>,
        pub mmp: Arc<MmpGate>,
    }

    #[test]
    fn checkpointed_derive_orders_support_resting_and_ioc() {
        use crate::live_checkpoint::Session;
        let mut m = Dx::message(Dx::ALIAS, "s1", Dx::place(&cloid(7, 1)));
        assert!(Session::supported(&m));
        let Command::Place(p) = &mut m.command else {
            unreachable!()
        };
        p.time_in_force = TimeInForce::Ioc;
        assert!(Session::supported(&m));
    }

    impl Bench for Dx {
        const VENUE: &'static str = "derive-xyz";
        const ALIAS: &'static str = "purse_s4";
        const TICKER: &'static str = "ETH-PERP";
        const ORDER: (&'static str, &'static str) = ("0.1", "2000");

        async fn new() -> Dx {
            let v = DeriveStandin::default();
            v.with(|s| {
                s.now_s = T0 / 1000;
                // Registered, so the venue checks every order, replacement
                // and cancel against the key, as Derive does.
                s.set_key(
                    &["trade:orderbook:all"],
                    &[],
                    Some(&[S4]),
                    (T0 + 90 * 86_400_000) / 1000,
                );
                s.universes = [(S4, 1)].into();
                s.instruments = [
                    ("ETH-PERP".to_string(), 1),
                    (CALL.to_string(), 1),
                    ("NVDA-PERP".to_string(), 4),
                ]
                .into();
                s.set_mmp(S4, "ETH", false);
                s.tickers.insert(
                    "ETH-PERP".into(),
                    json!({"t": T0, "I": "3000", "M": "3000", "option_pricing": null}),
                );
            });
            let subs = Subaccounts(BTreeMap::from([("purse_s4".to_string(), S4)]));
            let declared = BTreeMap::from([("purse_s4".to_string(), "PRIME".to_string())]);
            let universes = check_universes(&v, &subs, &declared).await.unwrap();
            let traded = BTreeMap::from([("purse_s4".to_string(), ["ETH".to_string()].into())]);
            let mmp = Arc::new(MmpGate::passed(
                check_mmp(&v, &subs, &traded).await.unwrap(),
            ));
            let key = Arc::new(KeyGate::passed(KeyStanding {
                expiry_ms: Some(T0 + 90 * 86_400_000),
                days_left: Some(90),
                warn: false,
            }));
            let signer = DeriveSigner::new(
                OrderKey::from_hex(&format!("0x{}", "11".repeat(32))).unwrap(),
                Chain::Mainnet,
                [0x22; 20],
            );
            let mut e = DeriveExec::new(
                v.clone(),
                signer,
                subs,
                universes,
                key.clone(),
                mmp.clone(),
                120,
            )
            .with_clock(Box::new(|| T0));
            e.set_numbers(BTreeMap::from([("s1".into(), 7), ("s2".into(), 8)]));
            e.set_limits(BTreeMap::from([
                ("s1".into(), roomy()),
                ("s2".into(), roomy()),
            ]));
            e.report
                .accounts
                .get_mut("purse_s4")
                .unwrap()
                .window_rebuilt = true;
            v.with(|s| s.asked.clear());
            Dx { v, e, key, mmp }
        }
        async fn handle(&mut self, m: &Message, redelivered: bool) -> Outcome {
            crate::worker::dispatch(
                &mut self.e,
                crate::adapter::Delivery {
                    message: m.clone(),
                    redelivered,
                },
                m.received_micros,
            )
            .await
        }
        fn signed(&self) -> usize {
            self.v.with(|s| s.signed())
        }
        fn acted(&self) -> usize {
            self.v.with(|s| {
                s.asked
                    .iter()
                    .filter(|m| {
                        matches!(
                            **m,
                            "private/order"
                                | "private/replace"
                                | "private/cancel"
                                | "private/cancel_all"
                        )
                    })
                    .count()
            })
        }
        fn open(&self) -> usize {
            self.v.with(|s| s.open_on(S4).len())
        }
        fn leave_open(&self, label: &str) {
            self.v.with(|s| s.rest(S4, "ETH-PERP", label));
        }
        fn slow_placement(&self, secs: u64) {
            self.v.with(|s| {
                s.delays
                    .insert("private/order", std::time::Duration::from_secs(secs));
            });
        }
        async fn start_cancel(&mut self) -> Result<(), String> {
            self.e.start_cancel().await
        }
        fn started_clean(&self) -> bool {
            self.e.report.accounts["purse_s4"].started_clean
        }
        async fn halt(&mut self, halted: bool) {
            self.e.set_halt("purse_s4", halted).await;
        }
        fn set_gate(&mut self, gate: Gate) {
            self.e.set_gate(gate);
        }
        fn set_limits(&mut self, limits: BTreeMap<String, AlgoLimits>) {
            self.e.set_limits(limits);
        }
        fn learned(&mut self) -> Vec<(String, String)> {
            self.e.take_learned()
        }
    }
}

// --- The scenarios, once for each venue ----------------------------------

async fn the_start_cancel_clears_what_an_earlier_run_left<B: Bench>() {
    let mut b = B::new().await;
    b.leave_open(&cloid(7, 9));
    b.leave_open("by hand");
    b.start_cancel().await.unwrap();
    assert_eq!(b.open(), 0);
    assert!(b.started_clean());
}

async fn a_halt_cancels_all_refuses_new_orders_and_still_sends_cancels<B: Bench>() {
    let mut b = B::new().await;
    let a = B::ALIAS;
    let placed = b
        .handle(&B::message(a, "s1", B::place(&cloid(7, 1))), false)
        .await;
    assert_eq!(placed, Outcome::Sent("resting".into()));
    b.handle(&B::message(a, "s2", B::place(&cloid(8, 1))), false)
        .await;
    assert_eq!(b.open(), 2);
    b.halt(true).await;
    assert_eq!(b.open(), 0, "every order cancelled");
    let refused = b
        .handle(&B::message(a, "s1", B::place(&cloid(7, 2))), false)
        .await;
    assert!(
        matches!(refused, Outcome::Refused(ref w) if w.contains("halted")),
        "{refused:?}"
    );
    // A cancel is still sent while halted.
    b.leave_open(&cloid(7, 3));
    let before = b.acted();
    let cancelled = b
        .handle(&B::message(a, "s1", B::cancel(&cloid(7, 3))), false)
        .await;
    assert!(matches!(cancelled, Outcome::Sent(_)), "{cancelled:?}");
    assert_eq!(b.acted(), before + 1, "a cancel is sent");
    b.halt(false).await;
    let resumed = b
        .handle(&B::message(a, "s1", B::place(&cloid(7, 4))), false)
        .await;
    assert_eq!(resumed, Outcome::Sent("resting".into()));
}

async fn a_placement_is_sent_once_and_a_redelivered_one_the_venue_knows_is_a_repeat<B: Bench>() {
    let mut b = B::new().await;
    let known = cloid(7, 2);
    b.leave_open(&known);
    let m = B::message(B::ALIAS, "s1", B::place(&known));
    assert_eq!(b.handle(&m, true).await, Outcome::Repeat);
    assert_eq!(b.signed(), 0);
    let m = B::message(B::ALIAS, "s1", B::place(&cloid(7, 5)));
    assert_eq!(b.handle(&m, false).await, Outcome::Sent("resting".into()));
    assert_eq!(b.handle(&m, false).await, Outcome::Repeat);
    assert_eq!(b.signed(), 1);
}

async fn an_undeclared_account_is_refused_unsigned<B: Bench>() {
    let mut b = B::new().await;
    let m = B::message("purse", "s1", B::place(&cloid(7, 3)));
    let Outcome::Refused(why) = b.handle(&m, false).await else {
        panic!("not refused")
    };
    assert!(why.contains("`purse` is not an execution account"), "{why}");
    assert_eq!(b.acted(), 0);
}

async fn a_gate_refuses_before_anything_is_signed<B: Bench>() {
    let mut b = B::new().await;
    b.set_gate(Box::new(|_| Err("over a1's instrument_usd limit".into())));
    let m = B::message(B::ALIAS, "s1", B::place(&cloid(7, 1)));
    assert_eq!(
        b.handle(&m, false).await,
        Outcome::Refused("over a1's instrument_usd limit".into())
    );
    assert_eq!(b.signed(), 0);
}

async fn an_algos_limit_is_checked_again_before_signing<B: Bench>() {
    let mut b = B::new().await;
    b.set_limits(BTreeMap::from([("s1".into(), tight())]));
    let m = B::message(B::ALIAS, "s1", B::place(&cloid(7, 1)));
    let outcome = b.handle(&m, false).await;
    assert!(
        matches!(outcome, Outcome::Refused(ref w) if w.contains("order_usd")),
        "{outcome:?}"
    );
    // A strategy with no limits is refused, not sent unchecked.
    let m = B::message(B::ALIAS, "unrecorded", B::place(&cloid(9, 1)));
    assert!(matches!(b.handle(&m, false).await, Outcome::Refused(_)));
    assert_eq!(b.signed(), 0);
}

async fn cancelling_a_strategy_leaves_the_others_orders<B: Bench>() {
    let mut b = B::new().await;
    let a = B::ALIAS;
    b.handle(&B::message(a, "s1", B::place(&cloid(7, 1))), false)
        .await;
    b.handle(&B::message(a, "s1", B::place(&cloid(7, 2))), false)
        .await;
    b.handle(&B::message(a, "s2", B::place(&cloid(8, 1))), false)
        .await;
    let cancelled = b
        .handle(&B::message(a, "s1", Command::CancelStrategy), false)
        .await;
    assert!(matches!(cancelled, Outcome::Sent(_)), "{cancelled:?}");
    assert_eq!(b.open(), 1, "s2's order rests");
    // A strategy no record holds has nothing to cancel.
    let none = b
        .handle(&B::message(a, "unrecorded", Command::CancelStrategy), false)
        .await;
    assert!(matches!(none, Outcome::Refused(_)), "{none:?}");
}

async fn a_placement_teaches_its_venue_order_id_and_a_refused_one_nothing<B: Bench>() {
    let mut b = B::new().await;
    let c = cloid(7, 1);
    b.handle(&B::message(B::ALIAS, "s1", B::place(&c)), false)
        .await;
    let learned = b.learned();
    assert_eq!(learned.len(), 1);
    assert_eq!(learned[0].1, c);
    b.set_gate(Box::new(|_| Err("no".into())));
    b.handle(&B::message(B::ALIAS, "s1", B::place(&cloid(7, 2))), false)
        .await;
    assert!(b.learned().is_empty());
}

/// *A placement while the venue is slow* (`execution-gateway`, "A slow
/// venue does not make the heartbeat stale"): a command's own request keeps
/// its time limit, so an answer after 6 s, past a routine read's 4 s, still
/// places the order.
async fn a_placement_answered_after_six_seconds_is_placed<B: Bench>() {
    let mut b = B::new().await;
    b.slow_placement(6);
    let began = tokio::time::Instant::now();
    let out = b
        .handle(&B::message(B::ALIAS, "s1", B::place(&cloid(7, 1))), false)
        .await;
    assert!(began.elapsed() >= std::time::Duration::from_secs(6));
    assert!(matches!(out, Outcome::Sent(_)), "{out:?}");
    assert_eq!(b.open(), 1);
}

mod a_slow_venue {
    #[tokio::test(start_paused = true)]
    async fn on_hyperliquid_a_placement_answered_after_six_seconds_is_placed() {
        super::a_placement_answered_after_six_seconds_is_placed::<super::hyperliquid::Hl>().await
    }

    #[tokio::test(start_paused = true)]
    async fn on_derive_a_placement_answered_after_six_seconds_is_placed() {
        super::a_placement_answered_after_six_seconds_is_placed::<super::derive::Dx>().await
    }
}

macro_rules! on_both_venues {
    ($($scenario:ident),* $(,)?) => {
        mod on_hyperliquid {
            $(#[tokio::test]
            async fn $scenario() {
                super::$scenario::<super::hyperliquid::Hl>().await
            })*
        }
        mod on_derive {
            $(#[tokio::test]
            async fn $scenario() {
                super::$scenario::<super::derive::Dx>().await
            })*
        }
    };
}

on_both_venues!(
    the_start_cancel_clears_what_an_earlier_run_left,
    a_halt_cancels_all_refuses_new_orders_and_still_sends_cancels,
    a_placement_is_sent_once_and_a_redelivered_one_the_venue_knows_is_a_repeat,
    an_undeclared_account_is_refused_unsigned,
    a_gate_refuses_before_anything_is_signed,
    an_algos_limit_is_checked_again_before_signing,
    cancelling_a_strategy_leaves_the_others_orders,
    a_placement_teaches_its_venue_order_id_and_a_refused_one_nothing,
);

// --- Derive's own, before signing ----------------------------------------

mod derive_alone {
    use super::derive::{CALL, Dx, S4, T0};
    use super::*;
    use crate::derive::KeyRefusal;

    #[tokio::test]
    async fn advertised_limit_policies_reach_each_signed_product() {
        use super::hyperliquid::Hl;
        for (policy, hl, dx) in [
            (TimeInForce::Gtc, "Gtc", "gtc"),
            (TimeInForce::Ioc, "Ioc", "ioc"),
            (TimeInForce::Alo, "Alo", "post_only"),
        ] {
            let mut h = Hl::new().await;
            let mut m = Hl::message(Hl::ALIAS, "s1", Hl::place(&cloid(7, 1)));
            let Command::Place(p) = &mut m.command else {
                unreachable!()
            };
            p.time_in_force = policy;
            let result = h.handle(&m, false).await;
            assert!(matches!(result, Outcome::Sent(_)), "{result:?}");
            assert_eq!(
                h.v.with(
                    |s| s.sent.last().unwrap()["action"]["orders"][0]["t"]["limit"]["tif"].clone()
                ),
                hl
            );
            for mut command in [Dx::place(&cloid(7, 1)), option_order(&cloid(7, 2))] {
                let mut d = Dx::new().await;
                let Command::Place(p) = &mut command else {
                    unreachable!()
                };
                if p.ticker.as_str() == CALL {
                    d.set_limits(BTreeMap::from([("s1".into(), with_greeks())]));
                    priced(&d, T0 - 1000);
                }
                p.time_in_force = policy;
                let ticker = p.ticker.clone();
                let m = Dx::message(Dx::ALIAS, "s1", command);
                let result = d.handle(&m, false).await;
                assert!(matches!(result, Outcome::Sent(_)), "{result:?}");
                let placed = d.v.with(|s| s.orders.last().unwrap().clone());
                assert_eq!(placed["time_in_force"], dx);
                assert_eq!(placed["instrument_name"], ticker.as_str());
            }
        }
    }

    fn option_order(c: &str) -> Command {
        Command::Place(Place {
            cloid: c.into(),
            ticker: Ticker::new(CALL).unwrap(),
            dex: None,
            side: Side::Bid,
            size: Decimal::from(1),
            price: Decimal::from(50),
            time_in_force: TimeInForce::Alo,
            reduce_only: false,
            venue_reduce_only: false,
            trigger: None,
            attached: None,
        })
    }

    fn with_greeks() -> AlgoLimits {
        checks::algo_limits_of(&json!({
            "limits": {
                "order_usd": "1000000", "instrument_usd": "1000000", "gross_usd": "1000000",
                "greeks": {"ETH": {"delta_usd": "1000000", "gamma_usd": "1000000",
                                   "vega_usd": "1000000"}}
            },
            "scope": [{"venue": "derive-xyz", "chain": "ETH", "max_days": 30}]
        }))
        .unwrap()
    }

    fn priced(b: &Dx, at_ms: u64) {
        b.v.with(|s| {
            s.tickers.insert(
                CALL.into(),
                json!({"t": at_ms, "I": "3000", "M": "60",
                       "option_pricing": {"d": "0.5", "g": "0.001", "v": "5"}}),
            )
        });
    }

    /// An option is checked on the venue's own greeks and against the
    /// strategy's greek limits; with no pricing, or pricing two minutes
    /// stale, it is refused before signing.
    #[tokio::test]
    async fn an_option_order_is_checked_on_fresh_venue_pricing_and_greek_limits() {
        let mut b = Dx::new().await;
        b.set_limits(BTreeMap::from([("s1".into(), with_greeks())]));
        let m = Dx::message("purse_s4", "s1", option_order(&cloid(7, 1)));
        let unpriced = b.handle(&m, false).await;
        assert!(matches!(unpriced, Outcome::Refused(_)), "{unpriced:?}");

        priced(&b, T0 - 3 * 60_000);
        let stale = b.handle(&m, false).await;
        assert!(
            matches!(stale, Outcome::Refused(ref w) if w.contains("stale") || w.contains("old")),
            "{stale:?}"
        );
        assert_eq!(b.signed(), 0);

        priced(&b, T0 - 1000);
        assert_eq!(b.handle(&m, false).await, Outcome::Sent("resting".into()));
        // Without greek limits for the underlying, the option is refused.
        b.set_limits(BTreeMap::from([("s1".into(), roomy())]));
        let m = Dx::message("purse_s4", "s1", option_order(&cloid(7, 2)));
        assert!(matches!(b.handle(&m, false).await, Outcome::Refused(_)));
    }

    #[tokio::test]
    async fn the_key_mmp_and_universe_refuse_before_signing_and_cancels_still_go() {
        let mut b = Dx::new().await;
        let m = |c: u64| Dx::message("purse_s4", "s1", Dx::place(&cloid(7, c)));
        b.handle(&m(1), false).await;

        // A failed key check.
        b.key
            .record(Err(KeyRefusal::Scopes(vec!["transfer".into()])));
        let refused = b.handle(&m(2), false).await;
        assert!(
            matches!(refused, Outcome::Refused(ref w) if w.contains("`transfer`")),
            "{refused:?}"
        );
        let cancelled = b
            .handle(
                &Dx::message("purse_s4", "s1", Dx::cancel(&cloid(7, 1))),
                false,
            )
            .await;
        assert_eq!(cancelled, Outcome::Sent("1 cancelled".into()));
        b.key.record(Ok(KeyStanding {
            expiry_ms: Some(T0 + 86_400_000),
            days_left: Some(1),
            warn: true,
        }));

        // ETH frozen by MMP.
        b.v.with(|s| s.set_mmp(S4, "ETH", true));
        b.mmp.record(
            crate::derive_mmp::read_mmp(
                &b.v,
                &Subaccounts(BTreeMap::from([("purse_s4".to_string(), S4)])),
                &BTreeMap::from([("purse_s4".to_string(), ["ETH".to_string()].into())]),
            )
            .await,
        );
        let frozen = b.handle(&m(3), false).await;
        assert!(
            matches!(frozen, Outcome::Refused(ref w) if w.contains("frozen")),
            "{frozen:?}"
        );

        // NVDA on the PRIME subaccount.
        let mut nvda = Dx::place(&cloid(7, 4));
        if let Command::Place(p) = &mut nvda {
            p.ticker = Ticker::new("NVDA-PERP").unwrap();
        }
        let b2 = &mut Dx::new().await;
        let refused = b2.handle(&Dx::message("purse_s4", "s1", nvda), false).await;
        assert!(
            matches!(refused, Outcome::Refused(ref w) if w.contains("`RWA`") && w.contains("`PRIME`")),
            "{refused:?}"
        );
        assert_eq!((b.signed(), b2.signed()), (1, 0));
    }

    #[tokio::test]
    async fn an_amendment_replaces_the_order_and_keeps_its_label() {
        let mut b = Dx::new().await;
        let c = cloid(7, 1);
        b.handle(&Dx::message("purse_s4", "s1", Dx::place(&c)), false)
            .await;
        let amend = Command::Amend {
            cloid: c.clone(),
            ticker: Ticker::new("ETH-PERP").unwrap(),
            dex: None,
            side: Side::Bid,
            price: Decimal::from(2010),
            size: Decimal::from_str("0.2").unwrap(),
            venue_reduce_only: false,
            trigger: None,
        };
        assert_eq!(
            b.handle(&Dx::message("purse_s4", "s1", amend), false).await,
            Outcome::Sent("amended".into())
        );
        let open = b.v.with(|s| s.open_on(S4));
        assert_eq!(open.len(), 1);
        assert_eq!(
            (open[0]["label"].as_str(), open[0]["limit_price"].as_str()),
            (Some(c.as_str()), Some("2010"))
        );
        assert_eq!(open[0]["mmp"], true);
        // Each venue order is learnt as the same label.
        let learned = b.e.take_learned();
        assert_eq!(learned.len(), 2);
        assert!(learned.iter().all(|(_, l)| l == &c));
    }

    #[tokio::test]
    async fn a_redelivered_placement_that_filled_is_found_in_the_history() {
        let mut b = Dx::new().await;
        let c = cloid(7, 6);
        b.v.with(|s| {
            s.rest(S4, "ETH-PERP", &c);
            s.orders[0]["order_status"] = json!("filled");
        });
        let m = Dx::message("purse_s4", "s1", Dx::place(&c));
        assert_eq!(b.handle(&m, true).await, Outcome::Repeat);
        assert_eq!(b.signed(), 0);
    }

    /// derive-execution, "Reading the report": the subaccount, its universe
    /// and halt, the lifetime, the currency's MMP and the key's expiry; no
    /// size, price, id, address or signature.
    #[tokio::test]
    async fn the_report_states_derives_standing_and_holds_no_size_price_or_id() {
        let mut b = Dx::new().await;
        let m = Dx::message("purse_s4", "s1", Dx::place(&cloid(7, 1)));
        assert_eq!(b.handle(&m, false).await, Outcome::Sent("resting".into()));
        let label = cloid(7, 1);
        let id = b.e.lifetimes.resting()[&label].order_id.clone();
        b.e.lifetimes
            .settle("purse_s4", &Default::default(), T0 + 121_000, T0 + 121_000);
        b.e.refresh_report();
        b.e.beat();
        let report = serde_json::to_value(&b.e.report).unwrap();
        let a = &report["accounts"]["purse_s4"];
        assert_eq!(a["universe"], "PRIME");
        assert_eq!(a["halted"], false);
        assert_eq!(a["mmp"]["ETH"], "set");
        assert_eq!(a["last_lapse"]["label"], label.as_str());
        assert_eq!(report["order_lifetime_secs"], 120);
        assert_eq!(report["key_expiry_ms"], T0 + 90 * 86_400_000);
        assert!(report["last_command"].is_array());
        let text = report.to_string();
        for private in [
            S4.to_string().as_str(),
            "2000",
            "\"0.1\"",
            id.as_str(),
            "0x2222",
            "0x3333",
            "signature",
        ] {
            assert!(!text.contains(private), "{private} in {text}");
        }
    }

    #[tokio::test]
    async fn a_venue_refusal_is_the_venues_and_nothing_is_kept() {
        let mut b = Dx::new().await;
        b.v.with(|s| s.refuse_order = Some("code 11000: Insufficient funds".into()));
        let m = Dx::message("purse_s4", "s1", Dx::place(&cloid(7, 1)));
        let refused = b.handle(&m, false).await;
        assert!(
            matches!(refused, Outcome::VenueRefused(ref w) if w.contains("11000")),
            "{refused:?}"
        );
        assert!(b.e.lifetimes.resting().is_empty());
    }

    /// The key lapses at the venue before galata-exec's next check of it:
    /// the venue refuses the order, its reason is the outcome, and nothing
    /// rests or is kept.
    #[tokio::test]
    async fn a_key_lapsed_at_the_venue_is_the_venues_refusal() {
        let mut b = Dx::new().await;
        b.v.with(|s| s.set_key(&["trade:orderbook:all"], &[], Some(&[S4]), T0 / 1000));
        let m = Dx::message("purse_s4", "s1", Dx::place(&cloid(7, 2)));
        let refused = b.handle(&m, false).await;
        assert!(
            matches!(refused, Outcome::VenueRefused(ref w) if w.contains("14026")),
            "{refused:?}"
        );
        assert!(b.e.lifetimes.resting().is_empty());
        assert!(b.v.with(|s| s.open_on(S4)).is_empty());
    }
}

#[test]
fn capability_contract_is_specific_to_product_and_principal() {
    use galata_wire::execution::{Instruction::*, Mode::*, Policy::*, Product::*, Route::*};
    let limit = Limit(10.into());
    for r in [HyperliquidAlgo, HyperliquidClient, DeriveAlgo, Paper] {
        for p in [Perpetual, Option, Spot] {
            assert_eq!(r.support(&p, &limit, Some(&Fok)), Unsupported);
            assert_eq!(
                r.support(&p, &Market, None),
                if r == Paper { Native } else { Unsupported }
            );
            let listed = r == Paper || p == Perpetual || (r == DeriveAlgo && p == Option);
            for t in [Gtc, Ioc, PostOnly] {
                assert_eq!(
                    r.support(&p, &limit, Some(&t)),
                    if listed && !(r == Paper && t == PostOnly) {
                        Native
                    } else {
                        Unsupported
                    }
                );
            }
            assert_eq!(
                r.support(&p, &Twap(30), None),
                if r == HyperliquidClient && p == Perpetual {
                    Native
                } else {
                    Unsupported
                }
            );
        }
    }
}

#[tokio::test]
async fn another_adapter_needs_no_strategy_or_signer() {
    use crate::{adapter::Delivery, worker::dispatch};
    struct Recorder(Vec<String>);
    impl galata_exec_core::Adapter for Recorder {
        type Input = Delivery;
        type Output = Outcome;
        async fn dispatch(&mut self, d: Delivery) -> Outcome {
            self.0.push(d.message.message_id());
            Outcome::Sent("recorded".into())
        }
    }
    let mut adapter = Recorder(Vec::new());
    let message = hyperliquid::Hl::message("acct", "s1", hyperliquid::Hl::place(&cloid(7, 1)));
    let id = message.message_id();
    let d = Delivery {
        message,
        redelivered: false,
    };
    assert!(matches!(
        dispatch(&mut adapter, d, 1).await,
        Outcome::Sent(_)
    ));
    assert_eq!(adapter.0, [id]);
}
