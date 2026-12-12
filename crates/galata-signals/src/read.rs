//! **What every tick read shares**: the window, the columns, the one
//! conversion, and each row's place in the read.
//!
//! The rules are galata-research's (`_scan.py`, `market.py`, `clocks.py`), as
//! `py/signals` reads through them, and each reader here is held to its
//! Python twin on `tests/fixture` with no tolerance.
//!
//! - **The window** is half-open, `[lo, hi)`, and the partitions read are the
//!   UTC days it touches. A row with no venue time is filed by its receipt
//!   day, so an untimed read's window is in receipt time.
//! - **A row's place** is its position in the read: partitions in date order,
//!   a partition's segments in name order, a segment's rows as stored. One
//!   message can carry many events under one `stream_seq` (up to 983 trades),
//!   and their order within it is only this.
//! - **A decimal is read as one stated double**: the stored integer as a
//!   double, divided by 10^18. That is polars' cast, and it is NOT always the
//!   nearest double (5,330 of 20,006 values of 27 digits differed in the last
//!   bit, 2026-12-12), so the nearest would disagree with every figure
//!   `py/signals` has written.
//! - **A missing column is a refusal**, naming the segment, unless the read
//!   declares it optional; an optional column a segment lacks reads absent.
//!
//! One difference from the Python readers, stated: an instrument asked for
//! that the tape holds nothing of returns no rows here; there it is refused
//! with the list of those held, which costs a pass over every footer.

use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, Decimal128Array, Int64Array, StringArray, UInt64Array};
use arrow::record_batch::RecordBatch;
use galata_datawatch::tape::{ReadError, Reader, Window, partition_of};
use galata_wire::Kind;

pub(crate) const DAY: i64 = 86_400_000_000;

/// What one read asks of a dataset.
pub(crate) struct Ask<'a> {
    pub kind: Kind,
    /// Decimal columns every segment must hold.
    pub floats: &'a [&'a str],
    /// Decimal columns a segment may lack; read after `floats`.
    pub optional: &'a [&'a str],
    /// String columns every segment must hold.
    pub texts: &'a [&'a str],
}

/// The rows of one read, column by column, in the order they were read.
pub(crate) struct Ticks {
    /// Each distinct (venue, ticker).
    pub keys: Vec<(Arc<str>, Arc<str>)>,
    /// Each row's index into `keys`.
    pub key: Vec<u32>,
    pub at: Vec<Option<i64>>,
    pub recv: Vec<i64>,
    pub seq: Vec<u64>,
    /// `floats` then `optional`, one vector per column.
    pub floats: Vec<Vec<Option<f64>>>,
    pub texts: Vec<Vec<Option<String>>>,
}

impl Ticks {
    pub fn len(&self) -> usize {
        self.key.len()
    }

    pub fn venue(&self, row: usize) -> &str {
        &self.keys[self.key[row] as usize].0
    }

    /// The venue's name, shared: a day of quotes is millions of rows of a
    /// handful of names.
    pub fn venue_name(&self, row: usize) -> Arc<str> {
        self.keys[self.key[row] as usize].0.clone()
    }

    /// The instrument's name, shared.
    pub fn ticker_name(&self, row: usize) -> Arc<str> {
        self.keys[self.key[row] as usize].1.clone()
    }

    pub fn ticker(&self, row: usize) -> &str {
        &self.keys[self.key[row] as usize].1
    }

    /// (venue, ticker), for a sort.
    pub fn series(&self, row: usize) -> (&str, &str) {
        (self.venue(row), self.ticker(row))
    }

    /// A required float, or the refusal a null in one is.
    pub fn required(&self, column: usize, row: usize, name: &str) -> Result<f64, String> {
        self.floats[column][row].ok_or_else(|| format!("a row holds no {name}"))
    }
}

/// The stored integer of an 18-place decimal as a double, over 10^18.
pub fn double(stored: i128) -> f64 {
    stored as f64 / 1e18
}

/// The segments of the days `[lo, hi)` touches, in date then name order.
fn segments(tape_root: &Path, kind: Kind, lo: i64, hi: i64) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut day = lo.div_euclid(DAY) * DAY;
    while day < hi {
        let dir = tape_root.join(partition_of(kind, day));
        out.extend(
            galata_segments::list_segments(&dir)
                .into_iter()
                .map(|(_, path)| path),
        );
        day += DAY;
    }
    out
}

/// Every row the window's partitions hold for `ask`, as stored. The caller
/// applies its own rule to `at` and `recv`: a view keeps a row with no venue
/// time, since no window can exclude it on the evidence.
pub(crate) fn read(
    tape_root: &Path,
    ask: &Ask<'_>,
    lo: i64,
    hi: i64,
    tickers: Option<&[String]>,
) -> Result<Ticks, String> {
    let width = ask.floats.len() + ask.optional.len();
    let mut out = Ticks {
        keys: Vec::new(),
        key: Vec::new(),
        at: Vec::new(),
        recv: Vec::new(),
        seq: Vec::new(),
        floats: vec![Vec::new(); width],
        texts: vec![Vec::new(); ask.texts.len()],
    };
    let mut index: std::collections::HashMap<(String, String), u32> = Default::default();
    each_day(tape_root, ask, lo, hi, |batches| {
        for batch in batches {
            fold(batch, ask, tickers, &mut out, &mut index)?;
        }
        Ok(())
    })?;
    Ok(out)
}

/// The same rows, **a UTC day's partition at a time**, each day's handed to
/// `each` as one read and then let go: a caller that folds a day into
/// something small never holds more than a day of the tape. A day of marks
/// is 2.3 million rows (`design/measured.md`), and a calculator that judges
/// a minute against the day before it reads two.
pub(crate) fn by_day(
    tape_root: &Path,
    ask: &Ask<'_>,
    lo: i64,
    hi: i64,
    tickers: Option<&[String]>,
    mut each: impl FnMut(Ticks) -> Result<(), String>,
) -> Result<(), String> {
    let width = ask.floats.len() + ask.optional.len();
    each_day(tape_root, ask, lo, hi, |batches| {
        let mut day = Ticks {
            keys: Vec::new(),
            key: Vec::new(),
            at: Vec::new(),
            recv: Vec::new(),
            seq: Vec::new(),
            floats: vec![Vec::new(); width],
            texts: vec![Vec::new(); ask.texts.len()],
        };
        let mut index: std::collections::HashMap<(String, String), u32> = Default::default();
        for batch in batches {
            fold(batch, ask, tickers, &mut day, &mut index)?;
        }
        each(day)
    })
}

/// The batches of each UTC day `[lo, hi)` touches, in date order, after the
/// window's segments were checked for the columns asked.
fn each_day(
    tape_root: &Path,
    ask: &Ask<'_>,
    lo: i64,
    hi: i64,
    mut each: impl FnMut(&[RecordBatch]) -> Result<(), String>,
) -> Result<(), String> {
    let kind = ask.kind;
    if hi <= lo {
        return Err(format!(
            "the window ends ({hi}) at or before its start ({lo})"
        ));
    }
    let scope = format!("kind={kind}");
    let reader = match Reader::open(tape_root, &[scope.as_str()]) {
        Ok(r) => r,
        Err(ReadError::NoFrontier { .. }) => {
            return Err(format!(
                "the tape holds no {kind} under {}",
                tape_root.join(&scope).display()
            ));
        }
        Err(e) => return Err(format!("the tape's {kind} cannot be read: {e}")),
    };
    for path in segments(tape_root, kind, lo, hi) {
        let segment = galata_segments::Segment::open(&path)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        let schema = segment.schema();
        let missing: Vec<&str> = ["venue", "ticker", "at_micros", "recv_micros", "stream_seq"]
            .iter()
            .chain(ask.floats)
            .chain(ask.texts)
            .copied()
            .filter(|c| schema.column_with_name(c).is_none())
            .collect();
        if !missing.is_empty() {
            return Err(format!("{} lacks {}", path.display(), missing.join(", ")));
        }
    }
    // A day at a time: the same partitions and the same rows as one view of
    // the whole window, without a second day's batches beside the first's.
    let mut from = lo;
    while from < hi {
        let to = ((from.div_euclid(DAY) + 1) * DAY).min(hi);
        let batches = reader
            .view(Window {
                kind,
                from_micros: from,
                to_micros: to,
                ticker: None,
            })
            .map_err(|e| format!("the tape's {kind} cannot be read: {e}"))?;
        each(&batches)?;
        from = to;
    }
    Ok(())
}

fn fold(
    batch: &RecordBatch,
    ask: &Ask<'_>,
    tickers: Option<&[String]>,
    out: &mut Ticks,
    index: &mut std::collections::HashMap<(String, String), u32>,
) -> Result<(), String> {
    let kind = ask.kind;
    fn col<'a, T: 'static>(b: &'a RecordBatch, name: &str, kind: Kind) -> Result<&'a T, String> {
        b.column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<T>())
            .ok_or_else(|| format!("a {kind} batch has no {name} of the expected type"))
    }
    let decimal = |name: &str| -> Result<Option<&Decimal128Array>, String> {
        let Some(column) = batch.column_by_name(name) else {
            return Ok(None);
        };
        let column = column
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .ok_or_else(|| format!("{kind}' {name} is not a decimal"))?;
        if column.scale() != 18 {
            return Err(format!(
                "{kind}' {name} has scale {}, not 18",
                column.scale()
            ));
        }
        Ok(Some(column))
    };
    let venue: &StringArray = col(batch, "venue", kind)?;
    let ticker: &StringArray = col(batch, "ticker", kind)?;
    let at: &Int64Array = col(batch, "at_micros", kind)?;
    let recv: &Int64Array = col(batch, "recv_micros", kind)?;
    let seq: &UInt64Array = col(batch, "stream_seq", kind)?;
    let mut floats = Vec::new();
    for name in ask.floats.iter().chain(ask.optional) {
        floats.push(decimal(name)?);
    }
    let mut texts: Vec<&StringArray> = Vec::new();
    for name in ask.texts {
        texts.push(col(batch, name, kind)?);
    }
    for i in 0..batch.num_rows() {
        if tickers.is_some_and(|asked| !asked.iter().any(|t| t == ticker.value(i))) {
            continue;
        }
        let series = (venue.value(i).to_string(), ticker.value(i).to_string());
        let key = match index.get(&series) {
            Some(k) => *k,
            None => {
                let k = out.keys.len() as u32;
                out.keys
                    .push((series.0.as_str().into(), series.1.as_str().into()));
                index.insert(series, k);
                k
            }
        };
        out.key.push(key);
        out.at.push((!at.is_null(i)).then(|| at.value(i)));
        out.recv.push(recv.value(i));
        out.seq.push(seq.value(i));
        for (c, column) in floats.iter().enumerate() {
            out.floats[c].push(column.and_then(|a| (!a.is_null(i)).then(|| double(a.value(i)))));
        }
        for (c, column) in texts.iter().enumerate() {
            out.texts[c].push((!column.is_null(i)).then(|| column.value(i).to_string()));
        }
    }
    Ok(())
}

/// The rows the venue timed inside `[lo, hi)`, unordered.
pub(crate) fn timed(ticks: &Ticks, lo: i64, hi: i64) -> Vec<usize> {
    (0..ticks.len())
        .filter(|r| ticks.at[*r].is_some_and(|at| at >= lo && at < hi))
        .collect()
}

/// The rows with no venue time received inside `[lo, hi)`, ordered by venue,
/// instrument, receipt, message and place; with `collapse`, only the first
/// row of each series and each row that differs from the one before it, an
/// absent value equal to an absent one.
pub(crate) fn untimed(ticks: &Ticks, lo: i64, hi: i64, collapse: bool) -> Vec<usize> {
    let mut rows: Vec<usize> = (0..ticks.len())
        .filter(|r| ticks.at[*r].is_none() && ticks.recv[*r] >= lo && ticks.recv[*r] < hi)
        .collect();
    rows.sort_by(|a, b| {
        (ticks.series(*a), ticks.recv[*a], ticks.seq[*a], *a).cmp(&(
            ticks.series(*b),
            ticks.recv[*b],
            ticks.seq[*b],
            *b,
        ))
    });
    if !collapse {
        return rows;
    }
    let mut kept = Vec::with_capacity(rows.len());
    let mut before: Option<usize> = None;
    for row in rows {
        let same = before.is_some_and(|b| {
            ticks.key[b] == ticks.key[row] && ticks.floats.iter().all(|c| c[b] == c[row])
        });
        if !same {
            kept.push(row);
        }
        before = Some(row);
    }
    kept
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_tenth_is_the_nearest_double() {
        assert_eq!(super::double(100_000_000_000_000_000), 0.1);
    }

    #[test]
    fn a_long_decimal_is_the_integer_over_ten_to_the_eighteenth() {
        // 123456789.123456789123456789: polars gives this double, which is
        // not the nearest to the decimal.
        let stored: i128 = 123_456_789_123_456_789_123_456_789;
        assert_eq!(super::double(stored), stored as f64 / 1e18);
    }
}
