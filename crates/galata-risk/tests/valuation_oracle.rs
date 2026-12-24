//! **The valuation oracle** (`consolidate-valuation`, task 1.1): galata-risk's
//! fold, USD greeks, options' stress losses and implied discounts on a
//! synthetic book, written as JSON for galata-quant's `testdata/valuation/`,
//! so the functions that move there are held to what galata-risk computed
//! before they moved.
//!
//! `records_the_valuation_oracle` checks the book is valued as recorded below
//! and writes nothing; `write_the_valuation_oracle`, ignored, writes the files
//! to `target/tmp/valuation-oracle/` when run by hand
//! (`cargo test -p galata-risk --test valuation_oracle -- --ignored`), for
//! copying into galata-quant. Every figure is synthetic.

use std::collections::BTreeMap;

use galata_quant::option::{self as q, Right};
use galata_risk::assets::Assets;
use galata_risk::book::{self, Holding, Leg};
use galata_risk::markets::{OptionQuote, Reference};
use galata_risk::measure::{self, Risk};
use galata_risk::nonlinear::{self, Inputs};
use serde_json::{Value, json};

const NOW: i64 = 1_795_900_000_000_000;
const DAY: i64 = 86_400_000_000;
const YEAR_MICROS: f64 = 365.0 * 86_400.0 * 1e6;
const DISCOUNT_FLOOR: f64 = 0.001;
const VEGA_SHOCK_POINTS: f64 = 5.0;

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

fn holdings() -> Vec<Holding> {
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
        // No greeks stated: named, never guessed.
        option("ETH-20270129-2500-P", 2.0, None),
        holding("hyperliquid", "UBTC", Leg::Spot, 0.5),
        holding("hyperliquid", "HYPE", Leg::Spot, 100.0),
        holding("hyperliquid", "USDC", Leg::Spot, 1_000.0),
        holding("derive-xyz", "USDC", Leg::Spot, 250.0),
        // No price for its factor.
        holding("hyperliquid", "PURR", Leg::Spot, 10.0),
    ]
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

fn years(r: &Reference) -> f64 {
    (r.expiry_micros - NOW) as f64 / YEAR_MICROS
}

fn right(r: &Reference) -> Right {
    if r.call { Right::Call } else { Right::Put }
}

/// Marks at a discount per expiry, the deep out-of-the-money one below the
/// floor so that it is left out of the implied discount.
fn quotes(references: &BTreeMap<String, Reference>) -> BTreeMap<String, OptionQuote> {
    let terms: [(&str, f64, f64, f64); 4] = [
        ("BTC-20261225-60000-P", 0.55, 90_500.0, 0.996),
        ("BTC-20261225-100000-C", 0.5, 90_500.0, 0.997),
        ("ETH-20270129-3500-C", 0.65, 3_010.0, 0.991),
        ("ETH-20270129-2500-P", 0.7, 3_010.0, 0.992),
    ];
    terms
        .into_iter()
        .map(|(name, iv, forward, d)| {
            let r = &references[name];
            let mark = q::black76(right(r), forward, r.strike, years(r), iv, d)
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

fn holding_json(h: &Holding) -> Value {
    json!({
        "venue": h.venue, "instrument": h.instrument, "leg": h.leg.word(),
        "amount": h.amount, "delta": h.delta, "gamma": h.gamma,
        "vega": h.vega, "theta": h.theta,
    })
}

fn oracle() -> BTreeMap<&'static str, Value> {
    let (holdings, prices, assets) = (holdings(), prices(), assets());
    let mut files = BTreeMap::new();

    // The fold: each valued holding's factor, leg and units, as galata-book
    // will name them, and the book they fold to.
    let b = book::book(&holdings, &prices, &assets);
    let held: Vec<Value> = holdings
        .iter()
        .filter_map(|h| {
            let factor = book::factor(h, &assets).ok().flatten()?;
            let units = book::units(h).ok()?;
            Some(json!({"what": h.name(), "factor": factor, "leg": h.leg.word(), "units": units}))
        })
        .collect();
    let breakdown: BTreeMap<&String, Value> = b
        .breakdown
        .iter()
        .map(|(f, x)| {
            (
                f,
                json!({"spot": x.spot_usd, "perp": x.perp_usd, "options": x.options_usd, "net": x.net_usd()}),
            )
        })
        .collect();
    files.insert(
        "exposure",
        json!({
            "holdings": holdings.iter().map(holding_json).collect::<Vec<_>>(),
            "held": held,
            "prices": prices,
            "exposures": b.exposures,
            "gross": b.gross_usd,
            "breakdown": breakdown,
            "stablecoins": b.stablecoins.iter().map(|s| json!({"asset": s.asset, "amount": s.amount})).collect::<Vec<_>>(),
            "unmeasured": b.unmeasured.iter().map(|u| json!({"what": u.what, "why": u.why})).collect::<Vec<_>>(),
        }),
    );

    // The options' stress losses, at a daily volatility per factor.
    let risk = Risk {
        var_99_usd: 0.0,
        shares: Vec::new(),
        returns: 0,
        vols: [("BTC".to_string(), 0.031), ("ETH".to_string(), 0.042)].into(),
        ..Risk::default()
    };
    let o = measure::options(&holdings, &prices, &assets, Some(&risk), VEGA_SHOCK_POINTS);
    files.insert(
        "stress",
        json!({
            "z99": galata_quant::var::z(0.99).unwrap(),
            "vega_shock_points": VEGA_SHOCK_POINTS,
            "underlyings": o.underlyings.iter().map(|u| json!({
                "factor": u.factor,
                "gamma": u.gamma,
                "vega": u.vega,
                "sigma": risk.vols.get(&u.factor),
                "price": prices.get(&u.factor),
                "gamma_loss_99": u.gamma_loss_99_usd,
                "vega_loss": u.vega_loss_usd,
            })).collect::<Vec<_>>(),
        }),
    );

    // USD greeks per underlying, and each expiry's implied discount, from
    // the options' measurement.
    let references = references();
    let quotes = quotes(&references);
    let r = nonlinear::measure(&Inputs {
        holdings: &holdings,
        prices: &prices,
        assets: &assets,
        quotes: &quotes,
        references: &references,
        shocks: &[-0.1, 0.0, 0.1],
        expiries_shown: 3,
        now_micros: NOW,
    });
    let greeks: Vec<Value> = r
        .underlyings
        .iter()
        .map(|u| {
            let options: Vec<Value> = holdings
                .iter()
                .filter(|h| {
                    h.leg == Leg::Option
                        && book::factor(h, &assets).ok().flatten().as_ref() == Some(&u.factor)
                })
                .map(holding_json)
                .collect();
            json!({
                "factor": u.factor,
                "mark": u.mark,
                "options": options,
                "delta": u.greeks.delta,
                "gamma_1pct": u.greeks.gamma_1pct,
                "vega_point": u.greeks.vega_point,
                "theta_day": u.greeks.theta_day,
            })
        })
        .collect();
    files.insert("greeks", json!({"underlyings": greeks}));
    let mut expiries: BTreeMap<i64, Vec<Value>> = BTreeMap::new();
    for (name, reference) in &references {
        let quote = &quotes[name];
        let value = q::black76(
            right(reference),
            quote.forward,
            reference.strike,
            years(reference),
            quote.iv,
            1.0,
        )
        .unwrap()
        .value;
        expiries
            .entry(reference.expiry_micros)
            .or_default()
            .push(json!({
                "option": name, "mark": quote.mark, "value": value, "forward": quote.forward,
            }));
    }
    files.insert(
        "discount",
        json!({
            "floor": DISCOUNT_FLOOR,
            "expiries": expiries.iter().map(|(expiry, options)| json!({
                "expiry_micros": expiry,
                "options": options,
                "discount": r.discounts.get(expiry),
            })).collect::<Vec<_>>(),
        }),
    );
    files
}

#[test]
fn records_the_valuation_oracle() {
    let files = oracle();
    // The book is what it is recorded as: every kind of holding is in it.
    let exposure = &files["exposure"];
    assert!(exposure["gross"].is_null(), "PURR has no price: no gross");
    assert_eq!(exposure["stablecoins"].as_array().unwrap().len(), 2);
    assert!(
        exposure["exposures"]["BTC"].is_number(),
        "UBTC counted as BTC"
    );
    assert!(exposure["exposures"].get("UBTC").is_none());
    assert!(exposure["exposures"].get("BTC-PERP").is_none());
    let discounts = files["discount"]["expiries"].as_array().unwrap();
    assert_eq!(discounts.len(), 2);
    for e in discounts {
        let d = e["discount"].as_f64().unwrap();
        assert!(d > 0.98 && d <= 1.0, "{e}");
    }
}

#[test]
#[ignore = "writes the oracle's files, run by hand"]
fn write_the_valuation_oracle() {
    let folder = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("valuation-oracle");
    std::fs::create_dir_all(&folder).unwrap();
    for (name, value) in oracle() {
        let path = folder.join(format!("{name}.json"));
        std::fs::write(&path, serde_json::to_string_pretty(&value).unwrap() + "\n").unwrap();
    }
}
