//! `flow`: who pushed the price, hour by hour (Tier 16).
//!
//! From the tape's top of book and trades for the hour that closed, per
//! instrument:
//!
//! - **order-flow imbalance** (Cont, Kukanov and Stoikov 2014,
//!   `galata_quant::liquidity::ofi`) over 10 s buckets: the hour's sum over
//!   its mean depth, and the linear fit of each bucket's mid return on its
//!   depth-normalised imbalance, β in bps and its R². β·depth is about
//!   constant in their data, so β moving says the book thinned or filled;
//! - **trade imbalance**: buy minus sell notional over their sum, by
//!   aggressor (`galata_quant::liquidity::flow`), and the R² of the same 10 s
//!   returns on it. In crypto trade flow has explained prices as well as the
//!   book's (Silantyev 2019) where in equities the book dominated, so both
//!   are kept and the R²s say which;
//! - **queue imbalance**, (bid size − ask size)/(their sum) time-weighted,
//!   and the share of the hour it spent beyond ±0.5.
//!
//! The R²s are **contemporaneous**: how much of the hour's 10 s moves the
//! flow accounts for, not a forecast (Cont, Cucuringu and Zhang 2023 find the
//! next-minute out-of-sample R² of the same regressor is below zero). A fit
//! needs 100 of the hour's 360 buckets.

use std::path::Path;

use galata_quant::liquidity::{self as arithmetic, FlowBucket, OfiBucket};

use crate::calc::{self, Fail, J, Outcome, Run, Sheet};
use crate::liquidity::{self, Book, Prints};
use crate::quotes;
use crate::rows::Row;
use crate::trades;

/// The signal's name.
pub const SIGNAL: &str = "flow";
const HORIZON: &str = "1h";
const HOUR: i64 = 3_600_000_000;
const MINUTE: i64 = 60_000_000;
const BUCKET: i64 = 10_000_000;
/// No imbalance term is taken across a gap in the quotes longer than this.
const MAX_GAP: i64 = 5_000_000;
const MIN_BUCKETS: usize = 100;
const WINSOR: f64 = 0.999;
const EXTREME: f64 = 0.5;

/// The hour that closed, if no flow for it is stored yet.
pub fn compute(tape: &Path, run: &Run) -> Result<Outcome, Fail> {
    // The last whole period on the tape as well as by the clock.
    let (asof, stored) = calc::cursor(tape, run, HORIZON, HOUR, &["quotes", "trades"])?;
    let Some(asof) = asof else {
        return Ok(Outcome::nothing(format!(
            "flow: nothing new since {}",
            calc::minute(stored.unwrap_or_default())
        )));
    };
    let lo = asof - HOUR;
    let books = liquidity::books(quotes::quotes(tape, None, lo - MINUTE, asof)?);
    let prints = liquidity::prints(trades::trades(tape, None, lo, asof)?)?;
    let tickers: std::collections::BTreeSet<&String> = books.keys().chain(prints.keys()).collect();
    let (no_book, no_prints) = (Book::default(), Prints::default());
    let mut out = Outcome::default();
    for ticker in &tickers {
        out.rows.extend(rows(
            ticker,
            asof,
            books.get(*ticker).unwrap_or(&no_book),
            prints.get(*ticker).unwrap_or(&no_prints),
            run,
        ));
    }
    out.said.push(format!(
        "flow: {} instruments for the hour to {}",
        tickers.len(),
        calc::minute(asof)
    ));
    Ok(out)
}

/// The book's order-flow imbalance per 10 s bucket of the hour, each venue's
/// quotes on their own.
fn imbalance(book: &Book, lo: i64, hi: i64) -> Vec<OfiBucket> {
    let mut out = Vec::new();
    for (_, mut at) in liquidity::by_venue(&book.venue) {
        at.sort_by_key(|i| book.ts[*i]);
        // A side with no price is no valid state: NaN compares as neither.
        let pick = |column: &[Option<f64>]| -> Vec<f64> {
            at.iter().map(|i| column[*i].unwrap_or(f64::NAN)).collect()
        };
        let ts: Vec<i64> = at.iter().map(|i| book.ts[*i]).collect();
        out.extend(
            arithmetic::ofi(
                &ts,
                &pick(&book.bid_px),
                &pick(&book.ask_px),
                &pick(&book.bid_sz),
                &pick(&book.ask_sz),
                BUCKET,
                MAX_GAP,
            )
            .into_iter()
            .filter(|b| b.ts >= lo && b.ts < hi),
        );
    }
    out
}

/// The trades' signed flow per 10 s bucket of the hour, each venue's on its own.
fn signed(prints: &Prints, lo: i64, hi: i64) -> Vec<FlowBucket> {
    let mut out = Vec::new();
    for (_, at) in liquidity::by_venue(&prints.venue) {
        let pick = |column: &[f64]| -> Vec<f64> { at.iter().map(|i| column[*i]).collect() };
        let ts: Vec<i64> = at.iter().map(|i| prints.ts[*i]).collect();
        let buy: Vec<bool> = at.iter().map(|i| prints.buy[*i]).collect();
        out.extend(
            arithmetic::flow(&ts, &pick(&prints.price), &pick(&prints.size), &buy, BUCKET)
                .into_iter()
                .filter(|b| b.ts >= lo && b.ts < hi),
        );
    }
    out
}

/// A fit's β (when asked) and R², or its refusal as each one's reason.
fn fit(
    sheet: &mut Sheet<'_>,
    name: &str,
    x: &[Option<f64>],
    y: &[Option<f64>],
    x_name: &str,
    beta: bool,
) {
    match arithmetic::impact(x, y, x_name, "return_bps", WINSOR, MIN_BUCKETS) {
        Ok(found) => {
            let n = Some(found.n as f64);
            if beta {
                sheet.put(&format!("{name}_beta_bps"), Some(found.beta), None, n);
            }
            sheet.put(&format!("{name}_r2"), Some(found.r2), None, n);
        }
        Err(why) => {
            if beta {
                sheet.put(&format!("{name}_beta_bps"), None, Some(&why.reason), None);
            }
            sheet.put(&format!("{name}_r2"), None, Some(&why.reason), None);
        }
    }
}

/// One instrument's seven measures for the hour to `asof`: `book` from a
/// minute before the hour, `prints` the hour's trades.
pub fn rows(ticker: &str, asof: i64, book: &Book, prints: &Prints, run: &Run) -> Vec<Row> {
    let lo = asof - HOUR;
    let params = J::Map(vec![
        ("bucket", J::text("10s")),
        ("min_buckets", J::Int(MIN_BUCKETS as i64)),
        ("extreme", J::Float(EXTREME)),
    ]);
    let mut sheet = Sheet::new(
        run,
        HORIZON,
        ticker,
        asof,
        "cont-kukanov-stoikov/10s",
        &params,
    );

    let buckets = imbalance(book, lo, asof);
    if buckets.is_empty() {
        sheet.absent(
            &["ofi_norm_1h", "ofi_beta_bps", "ofi_r2"],
            "no quotes in the hour",
            None,
        );
    } else {
        let depths: Vec<f64> = buckets.iter().map(|b| b.depth).collect();
        let depth = calc::mean(&depths);
        let total: f64 = buckets.iter().map(|b| b.ofi).sum();
        sheet.put(
            "ofi_norm_1h",
            (depth != 0.0).then(|| total / depth),
            Some("no depth in the hour"),
            Some(buckets.len() as f64),
        );
        let x: Vec<Option<f64>> = buckets.iter().map(|b| Some(b.ofi / b.depth)).collect();
        let y: Vec<Option<f64>> = buckets.iter().map(|b| b.return_bps).collect();
        fit(&mut sheet, "ofi", &x, &y, "ofi_norm", true);
    }

    if prints.ts.is_empty() {
        sheet.absent(
            &["trade_imbalance_1h", "trade_r2"],
            "no trades in the hour",
            None,
        );
    } else {
        let traded = signed(prints, lo, asof);
        let buy: f64 = traded.iter().map(|b| b.buy_notional).sum();
        let sell: f64 = traded.iter().map(|b| b.sell_notional).sum();
        sheet.put(
            "trade_imbalance_1h",
            (buy + sell > 0.0).then(|| (buy - sell) / (buy + sell)),
            Some("no notional traded"),
            Some(traded.len() as f64),
        );
        if buckets.is_empty() {
            sheet.put(
                "trade_r2",
                None,
                Some("no quotes to take the mid's return from"),
                None,
            );
        } else {
            // The mid's return of each bucket that also held a trade.
            let (mut x, mut y) = (Vec::new(), Vec::new());
            for bucket in &buckets {
                for trade in traded.iter().filter(|t| t.ts == bucket.ts) {
                    x.push(Some(trade.imbalance));
                    y.push(bucket.return_bps);
                }
            }
            fit(&mut sheet, "trade", &x, &y, "imbalance", false);
        }
    }

    // Each valid state's queue imbalance, weighed as `liquidity` weighs its spread.
    let queue: Vec<(f64, i64)> = liquidity::states(book, lo, asof)
        .iter()
        .filter_map(|s| {
            let total = s.bid_sz? + s.ask_sz?;
            (total > 0.0).then(|| {
                (
                    (s.bid_sz.unwrap_or(0.0) - s.ask_sz.unwrap_or(0.0)) / total,
                    s.stood,
                )
            })
        })
        .collect();
    if queue.is_empty() {
        sheet.absent(
            &["queue_imbalance_twa", "queue_imbalance_extreme_share"],
            "no valid quote state in the hour",
            None,
        );
    } else {
        let n = Some(queue.len() as f64);
        let stood: i64 = queue.iter().map(|q| q.1).sum();
        let weighted: f64 = queue.iter().map(|q| q.0 * q.1 as f64).sum();
        let beyond: i64 = queue
            .iter()
            .filter(|q| q.0.abs() > EXTREME)
            .map(|q| q.1)
            .sum();
        sheet.put(
            "queue_imbalance_twa",
            Some(weighted / stood as f64),
            None,
            n,
        );
        sheet.put(
            "queue_imbalance_extreme_share",
            Some(beyond as f64 / stood as f64),
            None,
            n,
        );
    }
    sheet.rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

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

    /// A quote every second for `seconds` from the hour's open: the bid's
    /// size and the price step by a fixed pseudo-random sequence.
    fn book(seconds: i64, bid_sz: f64, ask_sz: f64) -> Book {
        let mut out = Book::default();
        let (mut state, mut mid) = (0x9E37_79B9_7F4A_7C15u64, 100.0f64);
        for k in 0..seconds {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let u = (state >> 11) as f64 / (1u64 << 53) as f64;
            mid += 0.01 * (2.0 * u - 1.0);
            out.venue.push(Arc::from("hyperliquid"));
            out.ts.push(LO + k * 1_000_000);
            out.bid_px.push(Some(mid - 0.05));
            out.ask_px.push(Some(mid + 0.05));
            out.bid_sz.push(Some(bid_sz * (1.0 + u)));
            out.ask_sz.push(Some(ask_sz));
        }
        out
    }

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

    #[test]
    fn an_hour_with_nothing_is_absent_by_name() {
        let rows = rows("BTC", ASOF, &Book::default(), &Prints::default(), &run());
        assert_eq!(rows.len(), 7);
        assert!(rows.iter().all(|r| r.value.is_none()));
        assert_eq!(
            found(&rows, "ofi_r2").absent.as_deref(),
            Some("no quotes in the hour")
        );
        assert_eq!(
            found(&rows, "trade_r2").absent.as_deref(),
            Some("no trades in the hour")
        );
        assert_eq!(
            found(&rows, "queue_imbalance_twa").absent.as_deref(),
            Some("no valid quote state in the hour")
        );
    }

    #[test]
    fn a_whole_hour_of_quotes_is_fitted() {
        let rows = rows(
            "BTC",
            ASOF,
            &book(3600, 1.0, 1.5),
            &Prints::default(),
            &run(),
        );
        let total = found(&rows, "ofi_norm_1h");
        assert_eq!(total.n_eff, Some(360.0));
        assert!(total.value.is_some());
        let r2 = found(&rows, "ofi_r2");
        // Every bucket but the first has a return.
        assert_eq!(r2.n_eff, Some(359.0));
        assert!((0.0..=1.0).contains(&r2.value.unwrap()));
        assert!(found(&rows, "ofi_beta_bps").value.is_some());
    }

    #[test]
    fn a_fit_needs_a_hundred_buckets() {
        // Ten minutes of quotes: 60 buckets, 59 with a return.
        let rows = rows(
            "BTC",
            ASOF,
            &book(600, 1.0, 1.5),
            &Prints::default(),
            &run(),
        );
        assert!(found(&rows, "ofi_norm_1h").value.is_some());
        for measure in ["ofi_beta_bps", "ofi_r2"] {
            assert_eq!(
                found(&rows, measure).absent.as_deref(),
                Some("59 buckets with both ofi_norm and return_bps, under 100")
            );
        }
    }

    #[test]
    fn trades_are_signed_by_their_aggressor() {
        let trades = prints(&[
            (LO + MINUTE, 100.0, 3.0, true),
            (LO + 2 * MINUTE, 100.0, 1.0, false),
        ]);
        let rows = rows("BTC", ASOF, &book(3600, 1.0, 1.5), &trades, &run());
        let imbalance = found(&rows, "trade_imbalance_1h");
        assert_eq!(imbalance.value, Some(0.5));
        assert_eq!(imbalance.n_eff, Some(2.0));
        assert_eq!(
            found(&rows, "trade_r2").absent.as_deref(),
            Some("2 buckets with both imbalance and return_bps, under 100")
        );
        // Without a book there is no mid to take a return from.
        let alone = super::rows("BTC", ASOF, &Book::default(), &trades, &run());
        assert_eq!(
            found(&alone, "trade_r2").absent.as_deref(),
            Some("no quotes to take the mid's return from")
        );
    }

    #[test]
    fn the_queue_imbalance_weighs_as_long_as_it_stood() {
        let mut quotes = Book::default();
        // (9 − 1)/10 for a quarter of the hour, then balanced.
        for (ts, bid_sz) in [(LO, 9.0), (LO + 15 * MINUTE, 1.0)] {
            quotes.venue.push(Arc::from("hyperliquid"));
            quotes.ts.push(ts);
            quotes.bid_px.push(Some(99.95));
            quotes.ask_px.push(Some(100.05));
            quotes.bid_sz.push(Some(bid_sz));
            quotes.ask_sz.push(Some(1.0));
        }
        let rows = rows("BTC", ASOF, &quotes, &Prints::default(), &run());
        let twa = found(&rows, "queue_imbalance_twa");
        assert!((twa.value.unwrap() - 0.2).abs() < 1e-12);
        assert_eq!(twa.n_eff, Some(2.0));
        assert_eq!(
            found(&rows, "queue_imbalance_extreme_share").value,
            Some(0.25)
        );
    }
}
