//! **One read of one whole day**, for measuring what a reader costs.
//!
//! ```text
//!   cargo run --release -p galata-signals --example read_day -- <tape root> <read> <YYYY-MM-DD> [<hour> [<ticker>]]
//! ```
//!
//! With `<hour>` (0 to 23) the read is that UTC hour of the day alone, and
//! with `<ticker>` one instrument's: what a calculator that reads quotes by
//! the hour asks for.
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
    let (Some(tape), Some(read), Some(day)) = (args.first(), args.get(1), args.get(2)) else {
        return Err("usage: read_day <tape root> <read> <YYYY-MM-DD> [<hour> [<ticker>]]".into());
    };
    if args.len() > 5 {
        return Err("usage: read_day <tape root> <read> <YYYY-MM-DD> [<hour> [<ticker>]]".into());
    }
    let hour = match args.get(3) {
        None => None,
        Some(text) => Some(
            text.parse::<i64>()
                .ok()
                .filter(|h| (0..24).contains(h))
                .ok_or_else(|| format!("{text} is not an hour of the day"))?,
        ),
    };
    let one = args.get(4).map(|ticker| vec![ticker.clone()]);
    let only = one.as_deref();
    let tape = Path::new(tape);
    let date: jiff::civil::Date = day.parse().map_err(|e| format!("{day}: {e}"))?;
    let lo = date
        .to_zoned(jiff::tz::TimeZone::UTC)
        .map_err(|e| e.to_string())?
        .timestamp()
        .as_microsecond();
    let (lo, hi) = match hour {
        Some(h) => (lo + h * DAY / 24, lo + (h + 1) * DAY / 24),
        None => (lo, lo + DAY),
    };
    let began = Instant::now();
    let rows = match read.as_str() {
        "trades" => trades::trades(tape, only, lo, hi)?.len(),
        "quotes" => quotes::quotes(tape, only, lo, hi)?.len(),
        "funding" => funding::settled(tape, only, lo, hi)?.ts.len(),
        "funding_live" => funding::live(tape, only, lo, hi, false)?.recv.len(),
        "funding_live_collapsed" => funding::live(tape, only, lo, hi, true)?.recv.len(),
        "marks" => marks::marks(tape, only, lo, hi, false)?.len(),
        "marks_collapsed" => marks::marks(tape, only, lo, hi, true)?.len(),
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
    let what = match (hour, args.get(4)) {
        (Some(h), Some(ticker)) => format!("{read} {day} {h:02}:00, {ticker}"),
        (Some(h), None) => format!("{read} {day} {h:02}:00"),
        _ => format!("{read} {day}"),
    };
    println!("{what}: {rows} rows in {took:.1} s, peak {peak}");
    Ok(())
}
