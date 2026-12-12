//! **One read of one whole day**, for measuring what a reader costs.
//!
//! ```text
//!   cargo run --release -p galata-signals --example read_day -- <tape root> <read> <YYYY-MM-DD>
//! ```
//!
//! `<read>` is `trades`, `quotes`, `funding`, `funding_live`, `marks`, or the
//! last two with `_collapsed`. It prints the rows, the time, and on Linux the
//! process's peak resident memory (`VmHWM`): one read per process, because a
//! peak is the process's, not the read's. Figures are in `design/measured.md`.

use std::path::Path;
use std::time::Instant;

use galata_signals::{funding, marks, quotes, trades};

const DAY: i64 = 86_400_000_000;

fn main() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [tape, read, day] = args.as_slice() else {
        return Err("usage: read_day <tape root> <read> <YYYY-MM-DD>".into());
    };
    let tape = Path::new(tape);
    let date: jiff::civil::Date = day.parse().map_err(|e| format!("{day}: {e}"))?;
    let lo = date
        .to_zoned(jiff::tz::TimeZone::UTC)
        .map_err(|e| e.to_string())?
        .timestamp()
        .as_microsecond();
    let hi = lo + DAY;
    let began = Instant::now();
    let rows = match read.as_str() {
        "trades" => trades::trades(tape, None, lo, hi)?.len(),
        "quotes" => quotes::quotes(tape, None, lo, hi)?.len(),
        "funding" => funding::settled(tape, None, lo, hi)?.ts.len(),
        "funding_live" => funding::live(tape, None, lo, hi, false)?.recv.len(),
        "funding_live_collapsed" => funding::live(tape, None, lo, hi, true)?.recv.len(),
        "marks" => marks::marks(tape, None, lo, hi, false)?.len(),
        "marks_collapsed" => marks::marks(tape, None, lo, hi, true)?.len(),
        other => return Err(format!("no read named {other}")),
    };
    let took = began.elapsed().as_secs_f64();
    // Linux only: elsewhere the file is absent and no peak is claimed.
    let peak = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .map(|l| l[6..].trim().to_string())
        })
        .unwrap_or_else(|| "not read (not Linux)".into());
    println!("{read} {day}: {rows} rows in {took:.1} s, peak {peak}");
    Ok(())
}
