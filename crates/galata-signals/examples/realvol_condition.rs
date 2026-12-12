//! **How well `realvol`'s regressions are determined on a tape**, for fixing
//! the tolerance its two writers are compared at (`port-realvol-to-rust`, D2).
//!
//! ```text
//!   cargo run --release -p galata-signals --example realvol_condition -- <tape root> <day end>...
//! ```
//!
//! For each named day end (`2026-12-06T00:00:00Z`) it prints the designs the
//! calculator fits for that day and their largest condition number, as they
//! are and with each column scaled to unit length, then the largest over all
//! the days and the tolerance the design sets from it: 100 times the scaled
//! number times machine precision, no tighter than 1e-12. A tolerance looser
//! than 1e-8 exits 1: the regression would be too ill-conditioned for either
//! solver's digits to mean much. Figures are in `design/measured.md`.

use std::path::Path;

use galata_signals::{bars, realvol};

const HOUR: i64 = 3_600_000_000;

fn main() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (Some(tape), true) = (args.first(), args.len() >= 2) else {
        return Err("usage: realvol_condition <tape root> <day end>...".into());
    };
    let hourly = bars::candles(Path::new(tape), "1h", HOUR)?;
    let (mut designs, mut raw, mut scaled) = (0, 0.0f64, 0.0f64);
    for text in &args[1..] {
        let asof = text
            .parse::<jiff::Timestamp>()
            .map_err(|e| format!("{text} is not an instant: {e}"))?
            .as_microsecond();
        let c = realvol::conditioning(&hourly, asof);
        println!(
            "{text}  designs {}  largest condition {:.3e}  scaled {:.3e}",
            c.designs, c.raw, c.scaled
        );
        designs += c.designs;
        raw = raw.max(c.raw);
        scaled = scaled.max(c.scaled);
    }
    let tolerance = (100.0 * scaled * f64::EPSILON).max(1e-12);
    println!(
        "total: {designs} designs, largest condition {raw:.3e}, scaled {scaled:.3e}; fitted tolerance {tolerance:.3e}"
    );
    if tolerance > 1e-8 {
        return Err(format!(
            "the fitted tolerance would be {tolerance:e}, looser than 1e-8"
        ));
    }
    Ok(())
}
