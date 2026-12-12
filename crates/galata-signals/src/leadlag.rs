//! `leadlag`: whether BTC moves first, and by how long, hour by hour
//! (Tier 16).
//!
//! Per closed hour, for BTC against each other instrument, from the tape's
//! top of book (mid prices, on each instrument's own clock): Hoffmann,
//! Rosenbaum and Yoshida's (2013) shifted Hayashi–Yoshida correlation
//! (`galata_quant::leadlag`) over Huth and Abergel's (2014) lag grid to
//! ±30 s:
//!
//! - `lead_ms`, the shift that maximises |ρ|: positive, BTC leads;
//! - `rho_lead` and `rho_0`, the correlation there and without a shift;
//! - `llr`, Σ_{lag>0} ρ² / Σ_{lag<0} ρ²: above 1, BTC leads.
//!
//! No resampling: a previous-tick grid would make the more often quoted price
//! look like the leader whatever the truth. A lead on the grid's edge (±30 s)
//! is reported but flagged in params, and an hour with under 300 quote
//! updates on either side is absent.
//!
//! **One venue's blocks set the resolution.** Every instrument is stamped
//! with the venue's block time (about every 84 ms), and about 80% of each
//! instrument's update times are one of BTC's. With tied stamps,
//! Hayashi–Yoshida at a shift of exactly 0 pairs each interval only with its
//! twin, while any shift, however small, also takes in the adjacent block on
//! one side: on 2026-09-28 13:00–14:00 ETH's ρ was 0.24 at 0 and 0.40 at
//! −25 ms, and a simulation of two prices with no lead on a shared 84 ms grid
//! is flat within a block. With 0 and then ±100 ms on the grid, the peak fell
//! to −100 ms for every instrument: the notch, not a lead
//! (`resolve-the-block`, 2026-09-29). So:
//!
//! - the grid holds ±1 ms, a shift that takes in exactly one adjacent block;
//! - `rho_btc_first` is ρ at +1 ms (the other's move paired with BTC's in the
//!   block before, too), `rho_other_first` at −1 ms, and `block_asymmetry`
//!   their difference: positive, BTC's quote more often moves a block first;
//! - a peak within one block (|θ| ≤ 100 ms) is stored as `lead_ms` 0, flagged
//!   `within_one_block`, with `rho_lead` the correlation there;
//! - a peak beyond the block that beats the block's best |ρ| by under 2/√n
//!   (n the fewer updates; about a correlation's standard error under
//!   independence, a rule of thumb for HY) is flagged `indistinct` and stored
//!   as 0 too: on the xyz perps the curve is flat to ±0.01 over ±300 ms, and
//!   its argmax there is noise;
//! - `rho_0` stays the correlation at exactly 0, which ties understate.

use std::collections::BTreeMap;
use std::path::Path;

use galata_quant::leadlag::{self, Ticks};

use crate::calc::{self, Fail, J, Outcome, Run, Sheet};
use crate::quotes;
use crate::rows::Row;

/// The signal's name.
pub const SIGNAL: &str = "leadlag";
const HORIZON: &str = "1h";
const HOUR: i64 = 3_600_000_000;
const LEADER: &str = "BTC";
const MIN_TICKS: usize = 300;
const BLOCK_MS: i64 = 100;
const GRID: [i64; 24] = [
    0, 1, 100, 200, 300, 400, 500, 600, 700, 800, 900, 1000, 2000, 3000, 4000, 5000, 6000, 7000,
    8000, 9000, 10000, 15000, 20000, 30000,
];
const GRID_MAX: i64 = 30_000;
const MEASURES: [&str; 7] = [
    "lead_ms",
    "rho_lead",
    "rho_0",
    "llr",
    "rho_btc_first",
    "rho_other_first",
    "block_asymmetry",
];

/// The grid's lags on both sides of zero, ascending.
pub fn lags_ms() -> Vec<i64> {
    let mut lags: Vec<i64> = GRID.iter().flat_map(|g| [*g, -*g]).collect();
    lags.sort_unstable();
    lags.dedup();
    lags
}

/// One instrument's valid mids of the hour, in the order they were read.
#[derive(Debug, Clone, Default)]
pub struct Mids {
    pub ts: Vec<i64>,
    pub price: Vec<f64>,
}

impl Mids {
    /// How many distinct times it has.
    pub fn distinct(&self) -> usize {
        let mut ts = self.ts.clone();
        ts.sort_unstable();
        ts.dedup();
        ts.len()
    }
}

/// The hour that closed, if no lead-lag for it is stored yet.
pub fn compute(tape: &Path, run: &Run) -> Result<Outcome, Fail> {
    // The last whole hour on the tape as well as by the clock.
    let (asof, stored) = calc::cursor(tape, run, HORIZON, HOUR, &["quotes"])?;
    let Some(asof) = asof else {
        return Ok(Outcome::nothing(format!(
            "leadlag: nothing new since {}",
            calc::minute(stored.unwrap_or_default())
        )));
    };
    let lo = asof - HOUR;
    let read = quotes::quotes(tape, None, lo, asof)?;
    let mut mids: BTreeMap<String, Mids> = BTreeMap::new();
    for k in 0..read.ts.len() {
        let (Some(bid), Some(ask)) = (read.bid_px[k], read.ask_px[k]) else {
            continue;
        };
        if !(ask > bid && read.ts[k] >= lo) {
            continue;
        }
        let of = match mids.get_mut(&*read.ticker[k]) {
            Some(of) => of,
            None => mids.entry(read.ticker[k].to_string()).or_default(),
        };
        of.ts.push(read.ts[k]);
        of.price.push((bid + ask) / 2.0);
    }
    drop(read);
    let none = Mids::default();
    let lead = mids.get(LEADER).unwrap_or(&none);
    let mut out = Outcome::default();
    for (ticker, other) in &mids {
        if ticker != LEADER {
            out.rows.extend(rows(ticker, asof, lead, other, run)?);
        }
    }
    out.said.push(format!(
        "leadlag: {LEADER} against {} for the hour to {}",
        mids.len().saturating_sub(1),
        calc::minute(asof)
    ));
    Ok(out)
}

/// The seven measures of the leader against one follower for the hour to
/// `asof`.
pub fn rows(
    follower: &str,
    asof: i64,
    lead: &Mids,
    other: &Mids,
    run: &Run,
) -> Result<Vec<Row>, String> {
    let mut params = vec![
        ("grid_ms", J::Int(GRID_MAX)),
        ("min_ticks", J::Int(MIN_TICKS as i64)),
        ("block_ms", J::Int(BLOCK_MS)),
        ("sub_block_ms", J::Int(1)),
    ];
    let mut sheet = Sheet::new(
        run,
        HORIZON,
        LEADER,
        asof,
        "shifted-hayashi-yoshida/mid/block",
        &J::Map(params.clone()),
    )
    .with_second(follower);

    let ticks = (lead.distinct(), other.distinct());
    if ticks.0.min(ticks.1) < MIN_TICKS {
        let why = format!(
            "{LEADER} has {} and {follower} {} quote updates in the hour, under {MIN_TICKS}",
            ticks.0, ticks.1
        );
        sheet.absent(&MEASURES, &why, None);
        return Ok(sheet.rows);
    }
    let x: Ticks = leadlag::ticks(&lead.ts, &lead.price, "x").map_err(|why| why.reason)?;
    let y: Ticks = leadlag::ticks(&other.ts, &other.price, "y").map_err(|why| why.reason)?;
    let found = leadlag::summary(&leadlag::curve(&x, &y, &lags_ms()));
    let raw_lead = found.lead_ms;
    let edge = raw_lead.is_some_and(|lead| lead.abs() == GRID_MAX as f64);
    let within = raw_lead.is_some_and(|lead| lead.abs() <= BLOCK_MS as f64);
    let n = x.t.len().min(y.t.len());
    // The block: one adjacent block on either side, and none.
    let block = leadlag::curve(&x, &y, &[-BLOCK_MS, -1, 0, 1, BLOCK_MS]);
    let at = |lag: f64| block.iter().find(|p| p.lag_ms == lag).and_then(|p| p.rho);
    let (btc_first, other_first) = (at(1.0), at(-1.0));
    // The block's largest |ρ|, the first of equals.
    let mut block_rho: Option<f64> = None;
    for rho in block.iter().filter_map(|p| p.rho) {
        if block_rho.is_none_or(|held| rho.abs() > held.abs()) {
            block_rho = Some(rho);
        }
    }
    let indistinct = !within
        && found
            .rho_lead
            .zip(block_rho)
            .is_some_and(|(lead, block)| lead.abs() - block.abs() < 2.0 / (n as f64).sqrt());
    let (lead_ms, rho_lead) = if within || indistinct {
        (Some(0.0), block_rho)
    } else {
        (found.lead_ms, found.rho_lead)
    };
    params.push(("edge", J::Bool(edge)));
    params.push(("within_one_block", J::Bool(within)));
    params.push(("indistinct", J::Bool(indistinct)));
    sheet.params(&J::Map(params));
    let values = [
        lead_ms,
        rho_lead,
        found.rho_0,
        found.llr,
        btc_first,
        other_first,
        btc_first
            .zip(other_first)
            .map(|(first, second)| first - second),
    ];
    for (measure, value) in MEASURES.iter().zip(values) {
        let reason = (*measure == "llr").then_some("no correlation on either side of zero");
        sheet.put(measure, value, reason, Some(n as f64));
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
            computed_micros: ASOF + 60_000_000,
            code: "test".to_string(),
            asof: None,
            redo: false,
        }
    }

    /// A mid every second for `seconds`, a fixed pseudo-random walk, and the
    /// same walk `delay_ms` later.
    fn pair(seconds: i64, delay_ms: i64) -> (Mids, Mids) {
        let (mut lead, mut other) = (Mids::default(), Mids::default());
        let (mut state, mut mid) = (0x9E37_79B9_7F4A_7C15u64, 100.0f64);
        for k in 0..seconds {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let u = (state >> 11) as f64 / (1u64 << 53) as f64;
            mid *= (0.0002 * (2.0 * u - 1.0)).exp();
            // Off the second, so the two clocks share no stamp.
            lead.ts.push(LO + k * 1_000_000 + 137_000);
            lead.price.push(mid);
            other
                .ts
                .push(LO + k * 1_000_000 + 137_000 + delay_ms * 1_000);
            other.price.push(mid * 0.03);
        }
        (lead, other)
    }

    fn found<'a>(rows: &'a [Row], measure: &str) -> &'a Row {
        rows.iter().find(|r| r.measure == measure).unwrap()
    }

    #[test]
    fn the_grid_is_both_sides_of_zero() {
        let lags = lags_ms();
        assert_eq!(lags.len(), 47);
        assert_eq!((lags[0], lags[23], lags[46]), (-30_000, 0, 30_000));
        assert!(lags.contains(&1) && lags.contains(&-1));
    }

    #[test]
    fn an_hour_under_300_updates_is_absent() {
        let (lead, other) = pair(299, 2_000);
        let rows = rows("ETH", ASOF, &lead, &other, &run()).unwrap();
        assert_eq!(rows.len(), 7);
        assert!(
            rows.iter()
                .all(|r| r.ticker_i == "BTC" && r.ticker_j.as_deref() == Some("ETH"))
        );
        assert!(rows.iter().all(|r| r.absent.as_deref()
            == Some("BTC has 299 and ETH 299 quote updates in the hour, under 300")));
        assert!(!rows[0].params.contains("edge"));
    }

    #[test]
    fn a_follower_two_seconds_behind_is_led_by_two_seconds() {
        let (lead, other) = pair(3_000, 2_000);
        let rows = rows("ETH", ASOF, &lead, &other, &run()).unwrap();
        let lead_ms = found(&rows, "lead_ms");
        assert_eq!(lead_ms.value, Some(2_000.0));
        assert_eq!(lead_ms.n_eff, Some(3_000.0));
        assert!(found(&rows, "rho_lead").value.unwrap() > 0.95);
        assert!(found(&rows, "rho_0").value.unwrap().abs() < 0.2);
        assert!(found(&rows, "llr").value.unwrap() > 1.0);
        for flag in [
            "\"edge\": false",
            "\"within_one_block\": false",
            "\"indistinct\": false",
        ] {
            assert!(lead_ms.params.contains(flag), "{}", lead_ms.params);
        }
    }

    #[test]
    fn a_lead_on_the_grids_edge_is_flagged() {
        let (lead, other) = pair(3_000, 30_000);
        let rows = rows("ETH", ASOF, &lead, &other, &run()).unwrap();
        assert_eq!(found(&rows, "lead_ms").value, Some(30_000.0));
        assert!(
            rows[0].params.contains("\"edge\": true"),
            "{}",
            rows[0].params
        );
    }

    #[test]
    fn a_peak_within_one_block_is_stored_as_no_lead() {
        let (lead, other) = pair(3_000, 50);
        let rows = rows("ETH", ASOF, &lead, &other, &run()).unwrap();
        let lead_ms = found(&rows, "lead_ms");
        assert_eq!(lead_ms.value, Some(0.0));
        assert!(lead_ms.params.contains("\"within_one_block\": true"));
        // The follower moves in the block after the leader's.
        assert!(found(&rows, "block_asymmetry").value.is_some());
        assert!(found(&rows, "rho_lead").value.unwrap() > 0.95);
    }
}
