//! `macro`: each asset class's state, every three hours (`add-macro-signal`).
//!
//! Per declared class (`[macro.3h]`: crypto, equities, commodities, bonds,
//! usd), at each three-hour close in UTC:
//!
//! - `r3` and `r24`, the class's change over the last 3 and 24 hours: the
//!   weighted sum of its markets' **log changes in the oracle price**, a
//!   market declared `invert` negated. A quote in dollars per unit is inverted
//!   so `usd` reads as the dollar's strength. A log change makes that exact,
//!   and weights add;
//! - a market declared `change = "difference"` counts by how far its oracle
//!   moved, not by what share, and any market's change is multiplied by its
//!   `scale`. `bonds` is so declared **in basis points of yield**, yields up
//!   being +1: a yield in percent differenced and scaled by 100, a bond
//!   price's log change inverted and scaled by what its duration makes of it;
//! - `score = w24 × r24 / θ24 + w3 × r3 / θ3`. Each change is divided by its
//!   own threshold first: a 3-hour move is about √(3/24) the size of a 24-hour
//!   one, so blended raw it would not register;
//! - `state`: −1 at a score of −1 or below, +1 at +1 or above, else 0.
//!
//! **The oracle, always.** Never a trade bar, a mid or a mark: a thin market
//! trades a few times a day while its oracle prints about once a second. The
//! price at a time is the last print received in the `stale_minutes` before
//! it.
//!
//! **Absent, never stale.** A class is not computed from the markets it
//! happens to have: one without a price at the asof or at a window's start
//! makes every measure that needs it absent, naming the market and the time.
//! A market newly captured so gives its class no `r24` for its first day.
//!
//! **Nothing fitted.** Every figure can be recomputed from its own row:
//! `params` carries each market's weight, inversion and own changes, and the
//! thresholds.
//!
//! Only the declared markets' oracle prints are read, a quarter hour at each
//! of three instants.

use std::collections::BTreeMap;
use std::path::Path;

use galata_wire::Kind;

use crate::calc::{self, Fail, J, Outcome, Run, Sheet};
use crate::declared::{Change, Class, Macro};
use crate::read::{self, Ask};
use crate::rows::Row;

/// The signal's name.
pub const SIGNAL: &str = "macro";
const HORIZON: &str = "3h";
const HOUR: i64 = 3_600_000_000;
const PERIOD: i64 = 3 * HOUR;
/// Each change's window, by its measure, in the order the rows are written.
const WINDOWS: [(&str, i64); 2] = [("r3", 3 * HOUR), ("r24", 24 * HOUR)];
/// A mark's partition is its venue time's date, a moment before its receipt.
const PARTITION_SLACK: i64 = 60_000_000;

/// Each ticker's last positive oracle print received in `[at − stale, at]`;
/// a ticker with none is not in it.
pub fn oracles(
    tape: &Path,
    tickers: &[String],
    at: i64,
    stale: i64,
) -> Result<BTreeMap<String, f64>, String> {
    let lo = at - stale;
    let ask = Ask {
        kind: Kind::Marks,
        floats: &["oracle"],
        optional: &[],
        texts: &[],
    };
    // The newest print per ticker: by receipt, then message, then place.
    let mut newest: BTreeMap<String, ((i64, u64, usize), f64)> = BTreeMap::new();
    let mut place = 0usize;
    let found = read::by_day(
        tape,
        &ask,
        lo - PARTITION_SLACK,
        at + 1,
        Some(tickers),
        |day| {
            for row in 0..day.len() {
                place += 1;
                let (recv, Some(oracle)) = (day.recv[row], day.floats[0][row]) else {
                    continue;
                };
                if recv < lo || recv > at || oracle <= 0.0 {
                    continue;
                }
                let order = (recv, day.seq[row], place);
                let held = newest
                    .entry(day.ticker(row).to_string())
                    .or_insert((order, oracle));
                if order >= held.0 {
                    *held = (order, oracle);
                }
            }
            Ok(())
        },
    );
    match found {
        Ok(()) => {}
        // A tape with no marks has no price for anything, which each class says.
        Err(why) if why.starts_with("the tape holds no marks") => {}
        Err(why) => return Err(why),
    }
    Ok(newest
        .into_iter()
        .map(|(ticker, (_, oracle))| (ticker, oracle))
        .collect())
}

/// The latest three-hour close the tape holds whole, if no state for it is
/// stored yet.
pub fn compute(declared: &Macro, tape: &Path, run: &Run) -> Result<Outcome, Fail> {
    let (asof, stored) = calc::cursor(tape, run, HORIZON, PERIOD, &["marks"])?;
    let Some(asof) = asof else {
        return Ok(Outcome::nothing(format!(
            "macro: nothing new since {}",
            calc::minute(stored.unwrap_or_default())
        )));
    };
    let tickers = declared.tickers();
    let now = oracles(tape, &tickers, asof, declared.stale_us)?;
    let then = [
        oracles(tape, &tickers, asof - WINDOWS[0].1, declared.stale_us)?,
        oracles(tape, &tickers, asof - WINDOWS[1].1, declared.stale_us)?,
    ];
    let mut out = Outcome::default();
    let mut states = Vec::new();
    for class in &declared.classes {
        let rows = rows(declared, class, asof, &now, &then, run);
        let state = rows
            .iter()
            .find(|r| r.measure == "state")
            .and_then(|r| r.value);
        states.push(match state {
            Some(value) => format!("{} {value:+.0}", class.name),
            None => format!("{} absent", class.name),
        });
        out.rows.extend(rows);
    }
    out.said.push(format!(
        "macro: {} at {}",
        states.join(", "),
        calc::minute(asof)
    ));
    Ok(out)
}

/// One class's four measures at `asof`, from each market's price now and at
/// each window's start (`then`: three hours before, then 24).
pub fn rows(
    declared: &Macro,
    class: &Class,
    asof: i64,
    now: &BTreeMap<String, f64>,
    then: &[BTreeMap<String, f64>; 2],
    run: &Run,
) -> Vec<Row> {
    // Each market's own change per window, where it has a price at both ends.
    let own = |window: usize, ticker: &str| -> Option<f64> {
        let market = class.markets.iter().find(|m| m.ticker == ticker)?;
        let (now, then) = (*now.get(ticker)?, *then[window].get(ticker)?);
        let change = match market.change {
            Change::Log => (now / then).ln(),
            Change::Difference => now - then,
        };
        let sign = if market.invert { -1.0 } else { 1.0 };
        Some(sign * market.scale * change)
    };
    let thresholds = [class.threshold * declared.ratio, class.threshold];
    let blend = [declared.blend_r3, declared.blend_r24];
    let params = J::Map(vec![
        ("price", J::text("oracle")),
        (
            "blend",
            J::Map(vec![
                ("r24", J::Float(declared.blend_r24)),
                ("r3", J::Float(declared.blend_r3)),
            ]),
        ),
        ("threshold_24h", J::Float(thresholds[1])),
        ("threshold_3h", J::Float(thresholds[0])),
        (
            "stale_minutes",
            J::Float(declared.stale_us as f64 / 60_000_000.0),
        ),
        (
            "markets",
            J::List(
                class
                    .markets
                    .iter()
                    .map(|m| {
                        J::Map(vec![
                            ("ticker", J::text(&m.ticker)),
                            ("dex", J::text(&m.dex)),
                            ("weight", J::Float(m.weight)),
                            ("invert", J::Bool(m.invert)),
                            ("change", J::text(m.change.name())),
                            ("scale", J::Float(m.scale)),
                            ("r3", J::float(own(0, &m.ticker))),
                            ("r24", J::float(own(1, &m.ticker))),
                        ])
                    })
                    .collect(),
            ),
        ),
    ]);
    let mut sheet = Sheet::new(run, HORIZON, &class.name, asof, "oracle-blend", &params);
    let n = Some(class.markets.len() as f64);
    // What each market lacks, per window: the times it has no price for.
    let lacking: Vec<Vec<(&str, Vec<i64>)>> = (0..WINDOWS.len())
        .map(|w| {
            class
                .markets
                .iter()
                .map(|m| {
                    let mut times = Vec::new();
                    if !now.contains_key(&m.ticker) {
                        times.push(asof);
                    }
                    if !then[w].contains_key(&m.ticker) {
                        times.push(asof - WINDOWS[w].1);
                    }
                    (m.ticker.as_str(), times)
                })
                .collect()
        })
        .collect();
    let mut changes: [Option<f64>; 2] = [None, None];
    for (w, (measure, _)) in WINDOWS.iter().enumerate() {
        if lacking[w].iter().any(|(_, times)| !times.is_empty()) {
            sheet.put(measure, None, Some(&reason(declared, &[&lacking[w]])), n);
        } else {
            let change = class.markets.iter().fold(0.0, |sum, m| {
                sum + m.weight * own(w, &m.ticker).unwrap_or(f64::NAN)
            });
            changes[w] = Some(change);
            sheet.put(measure, Some(change), None, n);
        }
    }
    let (Some(r3), Some(r24)) = (changes[0], changes[1]) else {
        let why = reason(declared, &[&lacking[0], &lacking[1]]);
        sheet.put("score", None, Some(&why), n);
        sheet.put("state", None, Some(&why), n);
        return sheet.rows;
    };
    let score = 0.0 + blend[0] * r3 / thresholds[0] + blend[1] * r24 / thresholds[1];
    sheet.put("score", Some(score), None, n);
    let state = if score <= -1.0 {
        -1.0
    } else if score >= 1.0 {
        1.0
    } else {
        0.0
    };
    sheet.put("state", Some(state), None, n);
    sheet.rows
}

/// Each market without a price and the times it has none for, in the class's
/// order.
fn reason(declared: &Macro, lacking: &[&Vec<(&str, Vec<i64>)>]) -> String {
    let mut times: Vec<(&str, Vec<i64>)> = Vec::new();
    for per_market in lacking {
        for (ticker, missing) in per_market.iter() {
            if missing.is_empty() {
                continue;
            }
            let held = match times.iter().position(|(t, _)| t == ticker) {
                Some(k) => k,
                None => {
                    times.push((ticker, Vec::new()));
                    times.len() - 1
                }
            };
            for t in missing {
                if !times[held].1.contains(t) {
                    times[held].1.push(*t);
                }
            }
        }
    }
    let named: Vec<String> = times
        .into_iter()
        .map(|(ticker, mut ts)| {
            ts.sort_by(|a, b| b.cmp(a));
            let at: Vec<String> = ts.into_iter().map(calc::minute).collect();
            format!("{ticker} at {}", at.join(", "))
        })
        .collect();
    format!(
        "no oracle price in the {} minutes before: {}",
        declared.stale_us / 60_000_000,
        named.join("; ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-12-05 10:00 UTC.
    const ASOF: i64 = 1_796_464_800_000_000;

    fn declared() -> Macro {
        let text = std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../py/signals/signals.toml"),
        )
        .unwrap();
        crate::declared::macro_3h(&text).unwrap()
    }

    fn run() -> Run {
        Run {
            signal: SIGNAL,
            computed_micros: ASOF + 45 * 60_000_000,
            code: "test".to_string(),
            asof: None,
            redo: false,
        }
    }

    fn prices(pairs: &[(&str, f64)]) -> BTreeMap<String, f64> {
        pairs.iter().map(|(t, p)| (t.to_string(), *p)).collect()
    }

    fn value(rows: &[Row], measure: &str) -> Option<f64> {
        rows.iter().find(|r| r.measure == measure).unwrap().value
    }

    fn class<'a>(declared: &'a Macro, name: &str) -> &'a Class {
        declared.classes.iter().find(|c| c.name == name).unwrap()
    }

    /// Crypto's rows for a 24-hour and a 3-hour log change of both markets.
    fn crypto(r24: f64, r3: f64) -> Vec<Row> {
        let d = declared();
        let now = prices(&[("BTC", 100.0), ("ETH", 100.0)]);
        let at = |r: f64| prices(&[("BTC", 100.0 / r.exp()), ("ETH", 100.0 / r.exp())]);
        rows(
            &d,
            class(&d, "crypto"),
            ASOF,
            &now,
            &[at(r3), at(r24)],
            &run(),
        )
    }

    #[test]
    fn two_equal_markets() {
        let d = declared();
        let now = prices(&[("BTC", 100.0), ("ETH", 100.0)]);
        let day = prices(&[
            ("BTC", 100.0 / (-0.02f64).exp()),
            ("ETH", 100.0 / (-0.01f64).exp()),
        ]);
        let found = rows(
            &d,
            class(&d, "crypto"),
            ASOF,
            &now,
            &[now.clone(), day],
            &run(),
        );
        assert!((value(&found, "r24").unwrap() + 0.015).abs() < 1e-12);
        assert_eq!(found.len(), 4);
        assert!(
            found
                .iter()
                .all(|r| r.n_eff == Some(2.0) && r.ticker_i == "crypto")
        );
    }

    #[test]
    fn the_state_weighs_the_day_more() {
        // A slow fall through the day.
        let found = crypto(-0.016, 0.0);
        assert!((value(&found, "score").unwrap() + 1.12).abs() < 1e-9);
        assert_eq!(value(&found, "state"), Some(-1.0));
        // A fresh sharp drop.
        let found = crypto(-0.006, -0.005);
        assert!((value(&found, "score").unwrap() + 0.8486).abs() < 1e-3);
        assert_eq!(value(&found, "state"), Some(0.0));
        // A fresh drop large enough.
        let found = crypto(-0.006, -0.015);
        assert!((value(&found, "score").unwrap() + 1.7057).abs() < 1e-3);
        assert_eq!(value(&found, "state"), Some(-1.0));
        // A down day that is bouncing.
        let found = crypto(-0.012, 0.004);
        assert!((value(&found, "score").unwrap() + 0.4971).abs() < 1e-3);
        assert_eq!(value(&found, "state"), Some(0.0));
    }

    #[test]
    fn bonds_read_in_basis_points_of_yield() {
        let d = declared();
        let bonds = class(&d, "bonds");
        // A yield that rose 5 basis points in three hours; a bond price that rose.
        let now = prices(&[("10Y", 5.05), ("30Y", 5.0), ("TLT", 90.9)]);
        let before = prices(&[("10Y", 5.0), ("30Y", 5.0), ("TLT", 90.0)]);
        let found = rows(&d, bonds, ASOF, &now, &[before.clone(), before], &run());
        let params: serde_json::Value = serde_json::from_str(&found[0].params).unwrap();
        let own = |k: usize| params["markets"][k]["r3"].as_f64().unwrap();
        assert!((own(0) - 5.0).abs() < 1e-9);
        assert!((own(2) + 606.0 * (90.9f64 / 90.0).ln()).abs() < 1e-9);
        // Yields up 6 over the day across the curve, TLT down by what its scale makes 6.
        let day = |bp: f64| {
            let now = prices(&[("10Y", 5.0), ("30Y", 5.0), ("TLT", 90.0)]);
            let then = prices(&[
                ("10Y", 5.0 - bp / 100.0),
                ("30Y", 5.0 - bp / 100.0),
                ("TLT", 90.0 / (-bp / 606.0).exp()),
            ]);
            rows(&d, bonds, ASOF, &now, &[now.clone(), then], &run())
        };
        let found = day(6.0);
        assert!((value(&found, "r24").unwrap() - 6.0).abs() < 1e-9);
        assert!((value(&found, "score").unwrap() - 1.5).abs() < 1e-9);
        assert_eq!(value(&found, "state"), Some(1.0));
        let found = day(-5.0);
        assert!((value(&found, "score").unwrap() + 1.25).abs() < 1e-9);
        assert_eq!(value(&found, "state"), Some(-1.0));
        let found = day(-3.0);
        assert!((value(&found, "score").unwrap() + 0.75).abs() < 1e-9);
        assert_eq!(value(&found, "state"), Some(0.0));
    }

    #[test]
    fn the_euro_falls_and_the_dollar_is_strong() {
        let d = declared();
        let now = prices(&[("EUR", 1.0), ("JPY", 1.0), ("GBP", 1.0)]);
        let day = prices(&[("EUR", 1.0 / (-0.015f64).exp()), ("JPY", 1.0), ("GBP", 1.0)]);
        let found = rows(
            &d,
            class(&d, "usd"),
            ASOF,
            &now,
            &[now.clone(), day],
            &run(),
        );
        assert!((value(&found, "r24").unwrap() - 0.0104).abs() < 1e-4);
        assert!((value(&found, "score").unwrap() - 1.4556).abs() < 1e-3);
        assert_eq!(value(&found, "state"), Some(1.0));
        // The row states what it was computed from.
        let params: serde_json::Value = serde_json::from_str(&found[3].params).unwrap();
        assert_eq!(params["markets"][0]["ticker"], "EUR");
        assert_eq!(params["markets"][0]["invert"], true);
        assert_eq!(params["threshold_24h"], 0.005);
        assert_eq!(params["blend"]["r24"], 0.7);
        assert_eq!(params["stale_minutes"], 15.0);
        assert_eq!(params["price"], "oracle");
    }

    #[test]
    fn a_market_first_captured_two_hours_ago_makes_its_class_absent() {
        let d = declared();
        let now = prices(&[("10Y", 5.0), ("30Y", 5.0), ("TLT", 90.0)]);
        let before = prices(&[("10Y", 5.0), ("TLT", 90.0)]);
        let found = rows(
            &d,
            class(&d, "bonds"),
            ASOF,
            &now,
            &[before.clone(), before],
            &run(),
        );
        assert!(found.iter().all(|r| r.value.is_none()));
        assert_eq!(
            found[0].absent.as_deref(),
            Some("no oracle price in the 15 minutes before: 30Y at 2026-12-05 07:00")
        );
        assert_eq!(
            found[2].absent.as_deref(),
            Some(
                "no oracle price in the 15 minutes before: 30Y at 2026-12-05 07:00, 2026-12-04 10:00"
            )
        );
    }

    #[test]
    fn a_capture_outage_a_day_ago_leaves_the_three_hour_change() {
        let d = declared();
        let now = prices(&[("BTC", 100.0), ("ETH", 100.0)]);
        let found = rows(
            &d,
            class(&d, "crypto"),
            ASOF,
            &now,
            &[now.clone(), prices(&[])],
            &run(),
        );
        assert_eq!(value(&found, "r3"), Some(0.0));
        assert_eq!(value(&found, "r24"), None);
        assert_eq!(value(&found, "state"), None);
        assert_eq!(
            found[3].absent.as_deref(),
            Some(
                "no oracle price in the 15 minutes before: BTC at 2026-12-04 10:00; ETH at 2026-12-04 10:00"
            )
        );
    }
}
