//! `liquidity`: what it costs to trade each instrument, hour by hour
//! (Tier 16).
//!
//! From the tape's top of book and trades for the hour that closed:
//!
//! - the **time-weighted** quoted spread and touch depth: each quote state
//!   weighs as long as it stood (Holden and Jacobsen 2014); on an
//!   event-driven feed an average over updates weights churn, and a long,
//!   wide stretch counts once. Crossed and locked states are dropped, and an
//!   hour with under 48 valid minutes has no figure (Brauneis, Mestel,
//!   Riordan and Theissen 2021);
//! - the effective spread, dollar-volume-weighted (the cost paid) and
//!   equal-weighted (the typical small taker's), and the price impact 5 s
//!   after each trade (`galata_quant::liquidity::effective`), over trades
//!   whose 5 s had passed by the asof, so nothing after it is read;
//! - Amihud's illiquidity on 1m flow over 24 hours
//!   (`galata_quant::liquidity::amihud`), which Brauneis et al. find ranks
//!   levels best;
//! - a robust z of the log spread against this signal's own stored hours,
//!   whichever writer stored them: the tape is the history, and re-reading a
//!   week of raw quotes each hour is not.
//!
//! The quotes read are the hour's and the minute before it, never more.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use galata_quant::{liquidity, robust};

use crate::calc::{self, Fail, J, Outcome, Run, Sheet};
use crate::quotes::{self, Quotes};
use crate::rows::Row;
use crate::store;
use crate::trades::{self, Trades};

/// The signal's name.
pub const SIGNAL: &str = "liquidity";
const HORIZON: &str = "1h";
const HOUR: i64 = 3_600_000_000;
const MINUTE: i64 = 60_000_000;
const MIN_VALID: i64 = 48 * MINUTE;
const Z_DAYS: i64 = 7;
const Z_MIN: usize = 72;
/// A trade's mid is of a quote no older than this.
const TOLERANCE: i64 = 2_000_000;
/// The price impact is read this long after each trade.
const IMPACT: i64 = 5_000_000;

/// One instrument's top of book, in the order it was read.
#[derive(Debug, Clone, Default)]
pub struct Book {
    pub venue: Vec<Arc<str>>,
    pub ts: Vec<i64>,
    pub bid_px: Vec<Option<f64>>,
    pub ask_px: Vec<Option<f64>>,
    pub bid_sz: Vec<Option<f64>>,
    pub ask_sz: Vec<Option<f64>>,
}

/// One instrument's trades, in the order they were read.
#[derive(Debug, Clone, Default)]
pub struct Prints {
    pub venue: Vec<Arc<str>>,
    pub ts: Vec<i64>,
    pub price: Vec<f64>,
    pub size: Vec<f64>,
    /// Whether the buyer crossed.
    pub buy: Vec<bool>,
}

/// The quotes by instrument.
pub fn books(read: Quotes) -> BTreeMap<String, Book> {
    let mut out: BTreeMap<String, Book> = BTreeMap::new();
    for k in 0..read.ts.len() {
        let book = match out.get_mut(&*read.ticker[k]) {
            Some(book) => book,
            None => out.entry(read.ticker[k].to_string()).or_default(),
        };
        book.venue.push(read.venue[k].clone());
        book.ts.push(read.ts[k]);
        book.bid_px.push(read.bid_px[k]);
        book.ask_px.push(read.ask_px[k]);
        book.bid_sz.push(read.bid_sz[k]);
        book.ask_sz.push(read.ask_sz[k]);
    }
    out
}

/// The trades by instrument. An aggressor that is neither `bid` nor `ask`
/// is refused, as the arithmetic that signs a trade refuses it.
pub fn prints(read: Trades) -> Result<BTreeMap<String, Prints>, String> {
    let mut out: BTreeMap<String, Prints> = BTreeMap::new();
    for k in 0..read.len() {
        let buy = match read.aggressor[k].as_str() {
            "bid" => true,
            "ask" => false,
            other => {
                return Err(format!(
                    "aggressor '{other}' is neither bid nor ask, the tape's words"
                ));
            }
        };
        let of = match out.get_mut(&*read.ticker[k]) {
            Some(of) => of,
            None => out.entry(read.ticker[k].to_string()).or_default(),
        };
        of.venue.push(read.venue[k].clone());
        of.ts.push(read.ts[k]);
        of.price.push(read.price[k]);
        of.size.push(read.size[k]);
        of.buy.push(buy);
    }
    Ok(out)
}

/// Each venue's rows, venues in the order they first appear.
pub fn by_venue(venue: &[Arc<str>]) -> Vec<(Arc<str>, Vec<usize>)> {
    let mut out: Vec<(Arc<str>, Vec<usize>)> = Vec::new();
    for (row, name) in venue.iter().enumerate() {
        match out.iter_mut().find(|(v, _)| v == name) {
            Some((_, rows)) => rows.push(row),
            None => out.push((name.clone(), vec![row])),
        }
    }
    out
}

/// One valid quote state and how long it stood within the hour.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct State {
    pub bid_px: f64,
    pub ask_px: f64,
    pub bid_sz: Option<f64>,
    pub ask_sz: Option<f64>,
    /// Microseconds stood, above zero.
    pub stood: i64,
}

/// Each valid quote state within `[lo, hi)`. A state runs from its quote to
/// the next (or to `hi`); one that began before `lo` counts from `lo`.
/// Crossed and locked states (ask ≤ bid) are dropped.
pub fn states(book: &Book, lo: i64, hi: i64) -> Vec<State> {
    let mut order: Vec<usize> = (0..book.ts.len()).collect();
    order.sort_by_key(|i| book.ts[*i]);
    let mut out = Vec::new();
    for (k, &i) in order.iter().enumerate() {
        let next = order.get(k + 1).map_or(hi, |j| book.ts[*j]);
        let stood = next.clamp(lo, hi) - book.ts[i].clamp(lo, hi);
        let (Some(bid_px), Some(ask_px)) = (book.bid_px[i], book.ask_px[i]) else {
            continue;
        };
        if stood > 0 && ask_px > bid_px {
            out.push(State {
                bid_px,
                ask_px,
                bid_sz: book.bid_sz[i],
                ask_sz: book.ask_sz[i],
                stood,
            });
        }
    }
    out
}

/// The hour that closed, if no liquidity for it is stored yet.
pub fn compute(tape: &Path, run: &Run) -> Result<Outcome, Fail> {
    // The last whole period on the tape as well as by the clock.
    let (asof, stored) = calc::cursor(tape, run, HORIZON, HOUR, &["quotes", "trades"])?;
    let Some(asof) = asof else {
        return Ok(Outcome::nothing(format!(
            "liquidity: nothing new since {}",
            calc::minute(stored.unwrap_or_default())
        )));
    };
    let lo = asof - HOUR;
    // The state standing when the hour opened began before it: read a minute back.
    let books = books(quotes::quotes(tape, None, lo - MINUTE, asof)?);
    let day = prints(trades::trades(tape, None, asof - 24 * HOUR, asof)?)?;
    let mut past: BTreeMap<String, Vec<Option<f64>>> = BTreeMap::new();
    for row in store::history(
        tape,
        SIGNAL,
        &["quoted_spread_bps"],
        asof - Z_DAYS * 24 * HOUR,
        asof,
    )? {
        past.entry(row.ticker).or_default().push(row.value);
    }
    let tickers: std::collections::BTreeSet<&String> = books.keys().chain(day.keys()).collect();
    let (no_book, no_prints) = (Book::default(), Prints::default());
    let mut out = Outcome::default();
    for ticker in &tickers {
        out.rows.extend(rows(
            ticker,
            asof,
            books.get(*ticker).unwrap_or(&no_book),
            day.get(*ticker).unwrap_or(&no_prints),
            past.get(*ticker).map_or(&[][..], Vec::as_slice),
            run,
        )?);
    }
    out.said.push(format!(
        "liquidity: {} instruments for the hour to {}",
        tickers.len(),
        calc::minute(asof)
    ));
    Ok(out)
}

/// What the hour's trades cost: each one's effective spread, notional, when
/// its impact is known and the impact, a venue's trades against that venue's
/// quotes. A trade with no quote before it has none.
fn costs(hour: &[usize], day: &Prints, book: &Book) -> Vec<(f64, f64, i64, Option<f64>)> {
    let mut out = Vec::new();
    let quotes_of = by_venue(&book.venue);
    let hour_venues: Vec<Arc<str>> = hour.iter().map(|i| day.venue[*i].clone()).collect();
    for (venue, at) in by_venue(&hour_venues) {
        let trades: Vec<usize> = at.iter().map(|k| hour[*k]).collect();
        let quotes = quotes_of
            .iter()
            .find(|(v, _)| *v == venue)
            .map_or(&[][..], |(_, rows)| rows.as_slice());
        let ts: Vec<i64> = trades.iter().map(|i| day.ts[*i]).collect();
        let price: Vec<f64> = trades.iter().map(|i| day.price[*i]).collect();
        let buy: Vec<bool> = trades.iter().map(|i| day.buy[*i]).collect();
        let quote_ts: Vec<i64> = quotes.iter().map(|i| book.ts[*i]).collect();
        // A quote with a side missing has no mid, and a trade after it no spread.
        let mid: Vec<f64> = quotes
            .iter()
            .map(|i| match (book.bid_px[*i], book.ask_px[*i]) {
                (Some(bid), Some(ask)) => (bid + ask) / 2.0,
                _ => f64::NAN,
            })
            .collect();
        let found = liquidity::effective(&ts, &price, &buy, &quote_ts, &mid, TOLERANCE, IMPACT);
        for (cost, i) in found.iter().zip(&trades) {
            if let Some(effective) = cost.effective_bps.filter(|e| !e.is_nan()) {
                out.push((
                    effective,
                    day.price[*i] * day.size[*i],
                    cost.known_ts,
                    cost.impact_bps.filter(|v| !v.is_nan()),
                ));
            }
        }
    }
    out
}

/// One instrument's eight measures for the hour to `asof`: `book` from a
/// minute before the hour, `day` its trades of the 24 hours to `asof`, `past`
/// its stored spreads of the week before.
pub fn rows(
    ticker: &str,
    asof: i64,
    book: &Book,
    day: &Prints,
    past: &[Option<f64>],
    run: &Run,
) -> Result<Vec<Row>, String> {
    let lo = asof - HOUR;
    let params = J::Map(vec![
        ("min_valid_minutes", J::Int(48)),
        ("impact_horizon", J::text("5s")),
        ("z_days", J::Int(Z_DAYS)),
        ("z_min", J::Int(Z_MIN as i64)),
    ]);
    let mut sheet = Sheet::new(
        run,
        HORIZON,
        ticker,
        asof,
        "time-weighted-book/effective-spread",
        &params,
    );

    let s = states(book, lo, asof);
    let covered: i64 = s.iter().map(|x| x.stood).sum();
    let mut spread = None;
    if covered < MIN_VALID {
        let why = format!(
            "valid quote states cover {} of 60 minutes, under 48",
            covered / MINUTE
        );
        sheet.absent(
            &["quoted_spread_bps", "depth_usd_median", "depth_usd_p10"],
            &why,
            None,
        );
    } else {
        let n = Some(s.len() as f64);
        let w: Vec<i64> = s.iter().map(|x| x.stood).collect();
        let weighted: f64 = s
            .iter()
            .map(|x| (x.ask_px - x.bid_px) / ((x.bid_px + x.ask_px) / 2.0) * 1e4 * x.stood as f64)
            .sum();
        spread = Some(weighted / covered as f64);
        sheet.put("quoted_spread_bps", spread, None, n);
        // The thinner side of the touch, in dollars; a side with no size is not it.
        let mut depth = Vec::with_capacity(s.len());
        for x in &s {
            let sides = (
                x.bid_sz.map(|q| x.bid_px * q),
                x.ask_sz.map(|q| x.ask_px * q),
            );
            depth.push(match sides {
                (Some(bid), Some(ask)) => bid.min(ask),
                (Some(one), None) | (None, Some(one)) => one,
                (None, None) => return Err(format!("{ticker}: a quote state states no size")),
            });
        }
        sheet.put(
            "depth_usd_median",
            robust::running_quantile(&depth, &w, 0.5),
            None,
            n,
        );
        sheet.put(
            "depth_usd_p10",
            robust::running_quantile(&depth, &w, 0.1),
            None,
            n,
        );
    }

    let hour: Vec<usize> = (0..day.ts.len()).filter(|i| day.ts[*i] >= lo).collect();
    let costly = [
        "effective_spread_bps_vw",
        "effective_spread_bps_ew",
        "impact_bps_5s_vw",
    ];
    if hour.is_empty() || book.ts.is_empty() {
        let why = if hour.is_empty() {
            "no trades in the hour"
        } else {
            "no quotes in the hour"
        };
        sheet.absent(&costly, why, None);
    } else {
        let eff = costs(&hour, day, book);
        if eff.is_empty() {
            sheet.absent(&costly[..2], "no trade had a quote before it", None);
        } else {
            let n = Some(eff.len() as f64);
            let usd: f64 = eff.iter().map(|e| e.1).sum();
            let paid: f64 = eff.iter().map(|e| e.0 * e.1).sum();
            let each: Vec<f64> = eff.iter().map(|e| e.0).collect();
            sheet.put(costly[0], Some(paid / usd), None, n);
            sheet.put(costly[1], Some(calc::mean(&each)), None, n);
        }
        let known: Vec<(f64, f64)> = eff
            .iter()
            .filter(|e| e.2 <= asof)
            .filter_map(|e| e.3.map(|impact| (impact, e.1)))
            .collect();
        let usd: f64 = known.iter().map(|k| k.1).sum();
        let kept: f64 = known.iter().map(|k| k.0 * k.1).sum();
        sheet.put(
            costly[2],
            (!known.is_empty()).then(|| kept / usd),
            Some("no trade's 5 s had passed by the asof"),
            Some(known.len() as f64),
        );
    }

    if day.ts.is_empty() {
        sheet.put("amihud_24h", None, Some("no trades in the 24 hours"), None);
    } else {
        let mut buckets = Vec::new();
        for (_, at) in by_venue(&day.venue) {
            let pick = |column: &[f64]| -> Vec<f64> { at.iter().map(|i| column[*i]).collect() };
            let ts: Vec<i64> = at.iter().map(|i| day.ts[*i]).collect();
            let buy: Vec<bool> = at.iter().map(|i| day.buy[*i]).collect();
            buckets.extend(liquidity::flow(
                &ts,
                &pick(&day.price),
                &pick(&day.size),
                &buy,
                MINUTE,
            ));
        }
        let found = liquidity::amihud(&buckets);
        sheet.put(
            "amihud_24h",
            found.map(|(value, _)| value),
            Some("no 1m bucket with a return and notional"),
            found.map(|(_, n)| n as f64),
        );
    }

    let logs: Vec<f64> = past
        .iter()
        .filter_map(|v| v.filter(|v| *v > 0.0))
        .map(f64::ln)
        .collect();
    match spread {
        None => sheet.put(
            "spread_z_7d",
            None,
            Some("no quoted spread this hour"),
            None,
        ),
        Some(_) if logs.len() < Z_MIN => sheet.put(
            "spread_z_7d",
            None,
            Some(&format!(
                "{} stored hours in the {Z_DAYS} days before, under {Z_MIN}",
                logs.len()
            )),
            None,
        ),
        Some(spread) => sheet.put(
            "spread_z_7d",
            robust::robust_z(spread.ln(), &logs),
            Some("the stored spreads do not vary"),
            Some(logs.len() as f64),
        ),
    }
    Ok(sheet.rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-12-02 15:00 UTC.
    const ASOF: i64 = 1_796_223_600_000_000;
    const LO: i64 = ASOF - HOUR;

    fn run() -> Run {
        Run {
            signal: SIGNAL,
            computed_micros: ASOF + MINUTE,
            code: "test".to_string(),
            asof: None,
            redo: false,
        }
    }

    /// A book of `(ts, bid, ask, bid size, ask size)` on one venue.
    fn book(quotes: &[(i64, f64, f64, f64, f64)]) -> Book {
        let mut out = Book::default();
        for (ts, bid, ask, bid_sz, ask_sz) in quotes {
            out.venue.push(Arc::from("hyperliquid"));
            out.ts.push(*ts);
            out.bid_px.push(Some(*bid));
            out.ask_px.push(Some(*ask));
            out.bid_sz.push(Some(*bid_sz));
            out.ask_sz.push(Some(*ask_sz));
        }
        out
    }

    /// Trades of `(ts, price, size, buy)` on the same venue.
    fn prints(trades: &[(i64, f64, f64, bool)]) -> Prints {
        let mut out = Prints::default();
        for (ts, price, size, buy) in trades {
            out.venue.push(Arc::from("hyperliquid"));
            out.ts.push(*ts);
            out.price.push(*price);
            out.size.push(*size);
            out.buy.push(*buy);
        }
        out
    }

    fn found<'a>(rows: &'a [Row], measure: &str) -> &'a Row {
        rows.iter().find(|r| r.measure == measure).unwrap()
    }

    /// 10 bps for 45 minutes, from a quote before the hour, then 20 bps.
    fn two_states() -> Book {
        book(&[
            (LO - 30_000_000, 99.95, 100.05, 1.0, 2.0),
            (LO + 45 * MINUTE, 99.9, 100.1, 3.0, 3.0),
        ])
    }

    #[test]
    fn a_spread_weighs_as_long_as_it_stood() {
        let rows = rows("BTC", ASOF, &two_states(), &Prints::default(), &[], &run()).unwrap();
        assert_eq!(rows.len(), 8);
        let spread = found(&rows, "quoted_spread_bps");
        assert!((spread.value.unwrap() - 12.5).abs() < 1e-9);
        assert_eq!(spread.n_eff, Some(2.0));
        // The thinner side in dollars; the first state stood most of the hour.
        assert_eq!(found(&rows, "depth_usd_median").value, Some(99.95));
        assert_eq!(found(&rows, "depth_usd_p10").value, Some(99.95));
        assert_eq!(
            found(&rows, "effective_spread_bps_vw").absent.as_deref(),
            Some("no trades in the hour")
        );
        assert_eq!(
            found(&rows, "amihud_24h").absent.as_deref(),
            Some("no trades in the 24 hours")
        );
        assert_eq!(
            found(&rows, "spread_z_7d").absent.as_deref(),
            Some("0 stored hours in the 7 days before, under 72")
        );
    }

    #[test]
    fn an_hour_under_48_valid_minutes_has_no_spread() {
        // Valid for 40 minutes, then locked to the hour's end.
        let locked = book(&[
            (LO, 99.95, 100.05, 1.0, 1.0),
            (LO + 40 * MINUTE, 100.0, 100.0, 1.0, 1.0),
        ]);
        let rows = rows("BTC", ASOF, &locked, &Prints::default(), &[], &run()).unwrap();
        for measure in ["quoted_spread_bps", "depth_usd_median", "depth_usd_p10"] {
            assert_eq!(
                found(&rows, measure).absent.as_deref(),
                Some("valid quote states cover 40 of 60 minutes, under 48")
            );
        }
        assert_eq!(
            found(&rows, "spread_z_7d").absent.as_deref(),
            Some("no quoted spread this hour")
        );
    }

    #[test]
    fn a_trade_is_costed_against_the_quote_before_it() {
        // A buy at the ask and a larger one through it; the mid is 100.
        let day = prints(&[
            (LO + 10 * MINUTE, 100.05, 1.0, true),
            (LO + 20 * MINUTE, 100.15, 3.0, true),
            // Its 5 s end after the asof: its impact is not yet known.
            (ASOF - 2_000_000, 100.1, 1.0, true),
        ]);
        let quotes = book(&[
            (LO - 30_000_000, 99.95, 100.05, 1.0, 2.0),
            (LO + 10 * MINUTE - 1_000_000, 99.95, 100.05, 1.0, 2.0),
            (LO + 10 * MINUTE + 4_000_000, 99.95, 100.05, 1.0, 2.0),
            (LO + 20 * MINUTE - 1_000_000, 99.95, 100.05, 1.0, 2.0),
            (LO + 20 * MINUTE + 4_000_000, 100.05, 100.15, 1.0, 2.0),
            (ASOF - 3_000_000, 99.95, 100.05, 1.0, 2.0),
        ]);
        let rows = rows("BTC", ASOF, &quotes, &day, &[], &run()).unwrap();
        let ew = found(&rows, "effective_spread_bps_ew");
        assert_eq!(ew.n_eff, Some(3.0));
        // 10, 30 and 20 bps.
        assert!((ew.value.unwrap() - 20.0).abs() < 1e-6);
        let vw = found(&rows, "effective_spread_bps_vw").value.unwrap();
        let usd = [100.05, 300.45, 100.1];
        let paid = (10.0 * usd[0] + 30.0 * usd[1] + 20.0 * usd[2]) / usd.iter().sum::<f64>();
        assert!((vw - paid).abs() < 1e-6);
        // The first trade's mid stood: no impact. The second's moved 10 cents: 20 bps kept.
        let impact = found(&rows, "impact_bps_5s_vw");
        assert_eq!(impact.n_eff, Some(2.0));
        let kept = 20.0 * usd[1] / (usd[0] + usd[1]);
        assert!((impact.value.unwrap() - kept).abs() < 1e-6);
    }

    #[test]
    fn the_spread_is_judged_against_its_stored_hours() {
        // Stored hours of 10 and 20 bps in turn; one absent, one not positive.
        let mut past: Vec<Option<f64>> = (0..80)
            .map(|k| Some(if k % 2 == 0 { 10.0 } else { 20.0 }))
            .collect();
        past.push(None);
        past.push(Some(0.0));
        let rows = rows(
            "BTC",
            ASOF,
            &two_states(),
            &Prints::default(),
            &past,
            &run(),
        )
        .unwrap();
        let z = found(&rows, "spread_z_7d");
        assert_eq!(z.n_eff, Some(80.0));
        let (lo, hi) = (10f64.ln(), 20f64.ln());
        let expected = (12.5f64.ln() - (lo + hi) / 2.0) / (1.4826 * (hi - lo) / 2.0);
        assert!((z.value.unwrap() - expected).abs() < 1e-9);
    }

    #[test]
    fn an_aggressor_that_is_neither_side_is_refused() {
        let read = Trades {
            venue: vec![Arc::from("hyperliquid")],
            ticker: vec![Arc::from("BTC")],
            ts: vec![LO],
            price: vec![100.0],
            size: vec![1.0],
            aggressor: vec!["buy".to_string()],
            trade_id: vec![None],
            recv: vec![LO],
        };
        assert_eq!(
            super::prints(read).unwrap_err(),
            "aggressor 'buy' is neither bid nor ask, the tape's words"
        );
    }
}
