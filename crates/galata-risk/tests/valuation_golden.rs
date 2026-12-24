//! **galata-risk publishes what it published before `consolidate-valuation`**
//! (task 4.2): the whole measurement (`message::figures`, the book, its VaR,
//! the options' figures and option risk) of two synthetic books, one measured
//! and one with a holding it cannot value, held to `fixtures/
//! valuation_golden.json`, written by this test from the code before
//! galata-risk moved onto galata-book and galata-quant's `valuation`.
//!
//! Numbers are compared within a relative 1e-12, everything else exactly.
//! `write_the_golden_fixture`, ignored, writes the fixture when run by hand.
//! Every figure is synthetic.

use std::collections::BTreeMap;
use std::path::PathBuf;

use galata_quant::option::{self as q, Right};
use galata_risk::assets::Assets;
use galata_risk::book::{self, Holding, Leg};
use galata_risk::markets::{OptionQuote, Reference};
use galata_risk::measure::{self, Daily};
use galata_risk::message;
use galata_risk::nonlinear::{self, Inputs};
use serde_json::{Value, json};

const NOW: i64 = 1_795_900_000_000_000;
const DAY: i64 = 86_400_000_000;
const YEAR_MICROS: f64 = 365.0 * 86_400.0 * 1e6;

fn holding(venue: &str, instrument: &str, leg: Leg, amount: f64) -> Holding {
    Holding {
        venue: venue.into(),
        account: "synthetic".into(),
        underlying: Some(
            match instrument {
                "ETH-20270129-2500-P" | "ETH-20270129-3500-C" => "ETH",
                "BTC-20261225-100000-C" | "BTC-20261225-60000-P" | "BTC-PERP" => "BTC",
                "xyz:NVDA" => "NVDA",
                other => other,
            }
            .into(),
        ),
        instrument: instrument.into(),
        leg,
        amount,
        ..Default::default()
    }
}

fn option(instrument: &str, amount: f64, greeks: Option<[f64; 4]>) -> Holding {
    Holding {
        delta: greeks.map(|g| g[0]),
        gamma: greeks.map(|g| g[1]),
        vega: greeks.map(|g| g[2]),
        theta: greeks.map(|g| g[3]),
        ..holding("derive-xyz", instrument, Leg::Option, amount)
    }
}

fn measured_book() -> Vec<Holding> {
    vec![
        holding("hyperliquid", "BTC", Leg::Perp, 2.0),
        holding("hyperliquid", "xyz:NVDA", Leg::Perp, 4.0),
        holding("hyperliquid", "ETH", Leg::Perp, -1.5),
        Holding {
            delta: Some(1.0),
            ..holding("derive-xyz", "BTC-PERP", Leg::Perp, -0.5)
        },
        option(
            "BTC-20261225-60000-P",
            -10.0,
            Some([-0.3, 0.000_02, 120.0, -45.0]),
        ),
        option(
            "BTC-20261225-100000-C",
            3.0,
            Some([0.25, 0.000_015, 95.0, -30.0]),
        ),
        option("ETH-20270129-3500-C", 5.0, Some([0.45, 0.000_4, 6.5, -2.2])),
        holding("hyperliquid", "UBTC", Leg::Spot, 0.5),
        holding("hyperliquid", "HYPE", Leg::Spot, 100.0),
        holding("hyperliquid", "USDC", Leg::Spot, 1_000.0),
    ]
}

fn unmeasured_book() -> Vec<Holding> {
    let mut b = measured_book();
    b.push(option("ETH-20270129-2500-P", 2.0, None));
    b.push(holding("hyperliquid", "PURR", Leg::Spot, 10.0));
    b
}

fn prices() -> BTreeMap<String, f64> {
    [
        ("BTC", 90_000.0),
        ("ETH", 3_000.0),
        ("NVDA", 180.0),
        ("HYPE", 40.0),
    ]
    .into_iter()
    .map(|(f, p)| (f.to_string(), p))
    .collect()
}

fn assets() -> Assets {
    let table: toml::Table =
        toml::from_str("stablecoins = [\"USDC\", \"USDT0\"]\naliases = { UBTC = \"BTC\" }")
            .unwrap();
    Assets::parse(Some(&table)).unwrap()
}

/// 120 daily closes per factor: a deterministic walk, so the covariance is
/// the same on every run.
fn history() -> BTreeMap<String, Vec<Daily>> {
    let walk = |seed: u64, start: f64| {
        let mut state = seed;
        let mut price = start;
        (0..120)
            .map(|i| {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let r = ((state >> 33) % 2001) as f64 / 1000.0 - 1.0;
                price *= 1.0 + 0.02 * r;
                Daily {
                    start: NOW - (120 - i) * DAY,
                    close: price,
                }
            })
            .collect::<Vec<_>>()
    };
    [
        ("BTC", walk(1, 90_000.0)),
        ("ETH", walk(2, 3_000.0)),
        ("NVDA", walk(3, 180.0)),
        ("HYPE", walk(4, 40.0)),
    ]
    .into_iter()
    .map(|(f, w)| (f.to_string(), w))
    .collect()
}

fn references() -> BTreeMap<String, Reference> {
    let r = |strike: f64, call: bool, days: i64| Reference {
        strike,
        call,
        expiry_micros: NOW + days * DAY,
    };
    [
        ("BTC-20261225-60000-P", r(60_000.0, false, 26)),
        ("BTC-20261225-100000-C", r(100_000.0, true, 26)),
        ("ETH-20270129-3500-C", r(3_500.0, true, 61)),
        ("ETH-20270129-2500-P", r(2_500.0, false, 61)),
    ]
    .into_iter()
    .map(|(n, r)| (n.to_string(), r))
    .collect()
}

fn quotes(references: &BTreeMap<String, Reference>) -> BTreeMap<String, OptionQuote> {
    [
        ("BTC-20261225-60000-P", 0.55, 90_500.0, 0.996),
        ("BTC-20261225-100000-C", 0.5, 90_500.0, 0.997),
        ("ETH-20270129-3500-C", 0.65, 3_010.0, 0.991),
        ("ETH-20270129-2500-P", 0.7, 3_010.0, 0.992),
    ]
    .into_iter()
    .map(|(name, iv, forward, d)| {
        let r = &references[name];
        let right = if r.call { Right::Call } else { Right::Put };
        let t = (r.expiry_micros - NOW) as f64 / YEAR_MICROS;
        let mark = q::black76(right, forward, r.strike, t, iv, d)
            .map(|p| p.value)
            .ok();
        (
            name.to_string(),
            OptionQuote {
                iv,
                forward,
                at_micros: NOW - 1_000_000,
                mark,
                delta: None,
            },
        )
    })
    .collect()
}

/// The measurement galata-risk publishes for these holdings.
fn published(holdings: &[Holding]) -> Value {
    let (prices, assets) = (prices(), assets());
    let b = book::book(holdings, &prices, &assets);
    let risk = measure::risk(&b, &history());
    let options = measure::options(holdings, &prices, &assets, risk.as_ref().ok(), 5.0);
    let references = references();
    let quotes = quotes(&references);
    let option_risk = nonlinear::measure(&Inputs {
        holdings,
        prices: &prices,
        assets: &assets,
        quotes: &quotes,
        references: &references,
        shocks: &[-0.2, -0.1, 0.0, 0.1, 0.2],
        expiries_shown: 3,
        now_micros: NOW,
    });
    let mut m = message::figures(NOW, "golden", &b, &risk, &options, &option_risk, &[]);
    // The strategies' section (`add-strategy-risk`): with no drill-down's
    // units, every exposure is unattributed.
    let strategies = galata_risk::strategies::measure(
        &b,
        &risk,
        &prices,
        &galata_risk::strategies::Units::new(),
    );
    message::add_strategies(&mut m, &strategies);
    m
}

/// Equal, numbers within a relative 1e-12; names the path that differs.
fn same(got: &Value, want: &Value, path: &str) {
    match (got, want) {
        (Value::Number(g), Value::Number(w)) => {
            let (g, w) = (g.as_f64().unwrap(), w.as_f64().unwrap());
            assert!(
                (g - w).abs() <= 1e-12 * w.abs().max(1e-300),
                "{path}: {g} != {w}"
            );
        }
        (Value::Object(g), Value::Object(w)) => {
            let (gk, wk): (Vec<_>, Vec<_>) = (g.keys().collect(), w.keys().collect());
            assert_eq!(gk, wk, "{path}: keys");
            for (k, v) in w {
                same(&g[k], v, &format!("{path}.{k}"));
            }
        }
        (Value::Array(g), Value::Array(w)) => {
            assert_eq!(g.len(), w.len(), "{path}: length");
            for (i, (a, b)) in g.iter().zip(w).enumerate() {
                same(a, b, &format!("{path}[{i}]"));
            }
        }
        _ => assert_eq!(got, want, "{path}"),
    }
}

fn both() -> Value {
    json!({
        "measured": published(&measured_book()),
        "unmeasured": published(&unmeasured_book()),
    })
}

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/valuation_golden.json")
}

#[test]
fn galata_risk_publishes_what_it_published_before() {
    let want: Value = serde_json::from_str(&std::fs::read_to_string(fixture()).unwrap()).unwrap();
    same(&both(), &want, "$");
}

#[test]
#[ignore = "writes the golden fixture, run by hand"]
fn write_the_golden_fixture() {
    std::fs::write(
        fixture(),
        serde_json::to_string_pretty(&both()).unwrap() + "\n",
    )
    .unwrap();
}
