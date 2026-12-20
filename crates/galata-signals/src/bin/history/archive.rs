//! **The crypto archive, read only**: its Hyperliquid 1m bars
//! (`crypto/candles_1m/year=/month=/data.parquet`), the gaps it states for
//! them (`crypto/gaps/year=/data.parquet`) and the days its coverage catalog
//! records (`crypto/_catalog/coverage.parquet`).
//!
//! This reader is the history tool's own: the library the lane runs never
//! reads the archive (`add-signal-history-from-archive`, D2). Each month's
//! file is taken by its name, so a `._` file macOS leaves beside it on the
//! share is never opened, and nothing under the root is ever written.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use arrow::array::{
    Array, ArrayRef, Float64Array, Int32Array, Int64Array, StringArray, UInt32Array,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, TimeUnit};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Serialize;
use sha2::{Digest, Sha256};

/// The archive's name for the venue whose bars these are.
pub const VENUE: &str = "hyperliquid-s3";
/// The bars' table, as the catalog names it.
pub const TABLE: &str = "candles_1m";
/// The series a gap of the bars is stated under.
const SERIES: &str = "candles";
pub const DAY: i64 = 86_400_000_000;
pub const MINUTE: i64 = 60_000_000;

/// One archived 1m bar.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bar {
    /// Its open.
    pub ts: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub trades: u32,
}

/// A span the archive states it could not give, for one instrument's bars or
/// for every instrument's.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct Gap {
    pub from_micros: i64,
    pub to_micros: i64,
    /// `None`: every instrument's.
    pub instrument: Option<String>,
    pub cause: String,
}

impl Gap {
    /// Whether a bar spanning `[ts, ts + width)` of `ticker` reaches into it.
    pub fn reaches(&self, ticker: &str, ts: i64, width: i64) -> bool {
        self.instrument.as_deref().is_none_or(|t| t == ticker)
            && ts < self.to_micros
            && ts + width > self.from_micros
    }
}

/// One file read, as the inputs state it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, serde::Deserialize)]
pub struct FileRead {
    /// Its path under the archive root.
    pub path: String,
    pub size: u64,
    pub sha256: String,
}

/// **An archive root**, refused when it or its bars table is not there.
#[derive(Debug, Clone)]
pub struct Archive {
    root: PathBuf,
}

/// The civil year and month of an instant (Howard Hinnant's algorithm).
pub fn year_month(micros: i64) -> (i32, u32) {
    let z = micros.div_euclid(DAY) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y as i32, m as u32)
}

/// Every month `[from, to)` touches, in order.
pub fn months(from: i64, to: i64) -> Vec<(i32, u32)> {
    let mut out = Vec::new();
    if to <= from {
        return out;
    }
    let (mut y, mut m) = year_month(from);
    let last = year_month(to - 1);
    while (y, m) <= last {
        out.push((y, m));
        (y, m) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
    }
    out
}

fn open(path: &Path, columns: &[&str]) -> Result<Vec<RecordBatch>, String> {
    let file = File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    for name in columns {
        if builder.schema().field_with_name(name).is_err() {
            return Err(format!("{} has no {name} column", path.display()));
        }
    }
    let mask = ProjectionMask::columns(builder.parquet_schema(), columns.iter().copied());
    builder
        .with_projection(mask)
        .build()
        .map_err(|e| format!("{}: {e}", path.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{}: {e}", path.display()))
}

/// A column as one type, whatever spelling the writer chose (text as
/// `Utf8` or a view; a time with or without a zone).
fn column(batch: &RecordBatch, name: &str, to: &DataType) -> Result<ArrayRef, String> {
    let array = batch
        .column_by_name(name)
        .ok_or_else(|| format!("the archive has no {name} column"))?;
    cast(array, to).map_err(|e| format!("the archive's {name} column: {e}"))
}

fn strings(batch: &RecordBatch, name: &str) -> Result<StringArray, String> {
    column(batch, name, &DataType::Utf8)?
        .as_any()
        .downcast_ref::<StringArray>()
        .cloned()
        .ok_or_else(|| format!("the archive's {name} column is not text"))
}

fn instants(batch: &RecordBatch, name: &str) -> Result<Int64Array, String> {
    let micros = column(
        batch,
        name,
        &DataType::Timestamp(TimeUnit::Microsecond, None),
    )?;
    cast(&micros, &DataType::Int64)
        .map_err(|e| format!("the archive's {name} column: {e}"))?
        .as_any()
        .downcast_ref::<Int64Array>()
        .cloned()
        .ok_or_else(|| format!("the archive's {name} column is not a time"))
}

fn floats(batch: &RecordBatch, name: &str) -> Result<Float64Array, String> {
    column(batch, name, &DataType::Float64)?
        .as_any()
        .downcast_ref::<Float64Array>()
        .cloned()
        .ok_or_else(|| format!("the archive's {name} column is not a number"))
}

fn counts(batch: &RecordBatch, name: &str) -> Result<UInt32Array, String> {
    column(batch, name, &DataType::UInt32)?
        .as_any()
        .downcast_ref::<UInt32Array>()
        .cloned()
        .ok_or_else(|| format!("the archive's {name} column is not a count"))
}

fn dates(batch: &RecordBatch, name: &str) -> Result<Int32Array, String> {
    let days = column(batch, name, &DataType::Date32)?;
    cast(&days, &DataType::Int32)
        .map_err(|e| format!("the archive's {name} column: {e}"))?
        .as_any()
        .downcast_ref::<Int32Array>()
        .cloned()
        .ok_or_else(|| format!("the archive's {name} column is not a date"))
}

/// **A file's size and SHA-256**, read in full.
pub fn digest(path: &Path) -> Result<(u64, String), String> {
    let mut file = File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    let mut size = 0u64;
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        size += n as u64;
        hasher.update(&buf[..n]);
    }
    let hex: String = hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    Ok((size, hex))
}

impl Archive {
    pub fn open(root: &Path) -> Result<Archive, String> {
        if !root.is_dir() {
            return Err(format!(
                "the archive root {} does not exist",
                root.display()
            ));
        }
        let table = root.join("crypto").join(TABLE);
        if !table.is_dir() {
            return Err(format!(
                "the archive under {} has no bars table ({} is missing)",
                root.display(),
                table.display()
            ));
        }
        Ok(Archive {
            root: root.to_path_buf(),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn month_file(&self, (year, month): (i32, u32)) -> PathBuf {
        self.root
            .join("crypto")
            .join(TABLE)
            .join(format!("year={year}"))
            .join(format!("month={month:02}"))
            .join("data.parquet")
    }

    fn gap_file(&self, year: i32) -> PathBuf {
        self.root
            .join("crypto/gaps")
            .join(format!("year={year}"))
            .join("data.parquet")
    }

    pub fn coverage_file(&self) -> PathBuf {
        self.root.join("crypto/_catalog/coverage.parquet")
    }

    /// The file `path` as the inputs state it: under the root, sized, digested.
    pub fn read_of(&self, path: &Path) -> Result<FileRead, String> {
        let (size, sha256) = digest(path)?;
        let rel = path
            .strip_prefix(&self.root)
            .unwrap_or(path)
            .to_string_lossy()
            .to_string();
        Ok(FileRead {
            path: rel,
            size,
            sha256,
        })
    }

    /// The bars files of `[from, to)` the archive holds, in order.
    pub fn bar_files(&self, from: i64, to: i64) -> Vec<((i32, u32), PathBuf)> {
        months(from, to)
            .into_iter()
            .map(|m| (m, self.month_file(m)))
            .filter(|(_, p)| p.is_file())
            .collect()
    }

    /// The gaps files of the years `[from, to)` touches that the archive holds.
    pub fn gap_files(&self, from: i64, to: i64) -> Vec<PathBuf> {
        let years: BTreeSet<i32> = months(from, to).into_iter().map(|(y, _)| y).collect();
        years
            .into_iter()
            .map(|y| self.gap_file(y))
            .filter(|p| p.is_file())
            .collect()
    }

    /// **One month's bars of the venue** for these instruments, each in time
    /// order, a bar opening in `[from, to)` only. A bar missing a price, its
    /// close or its count is left out.
    pub fn month_bars(
        &self,
        month: (i32, u32),
        tickers: &[String],
        from: i64,
        to: i64,
    ) -> Result<BTreeMap<String, Vec<Bar>>, String> {
        let mut out: BTreeMap<String, Vec<Bar>> = BTreeMap::new();
        let path = self.month_file(month);
        if !path.is_file() {
            return Ok(out);
        }
        let cols = [
            "key",
            "venue",
            "ts",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "trade_count",
        ];
        for batch in open(&path, &cols)? {
            let (key, venue) = (strings(&batch, "key")?, strings(&batch, "venue")?);
            let ts = instants(&batch, "ts")?;
            let (o, h) = (floats(&batch, "open")?, floats(&batch, "high")?);
            let (l, c) = (floats(&batch, "low")?, floats(&batch, "close")?);
            let v = floats(&batch, "volume")?;
            let n = counts(&batch, "trade_count")?;
            for row in 0..batch.num_rows() {
                if venue.is_null(row) || venue.value(row) != VENUE || key.is_null(row) {
                    continue;
                }
                if ts.is_null(row) || !(from..to).contains(&ts.value(row)) {
                    continue;
                }
                let ticker = key.value(row);
                if !tickers.iter().any(|t| t == ticker) {
                    continue;
                }
                if [&o, &h, &l, &c, &v].iter().any(|a| a.is_null(row)) || n.is_null(row) {
                    continue;
                }
                let bar = Bar {
                    ts: ts.value(row),
                    open: o.value(row),
                    high: h.value(row),
                    low: l.value(row),
                    close: c.value(row),
                    volume: v.value(row),
                    trades: n.value(row),
                };
                if ![bar.open, bar.high, bar.low, bar.close, bar.volume]
                    .iter()
                    .all(|x| x.is_finite())
                {
                    continue;
                }
                out.entry(ticker.to_string()).or_default().push(bar);
            }
        }
        for bars in out.values_mut() {
            bars.sort_by_key(|b| b.ts);
            bars.dedup_by_key(|b| b.ts);
        }
        Ok(out)
    }

    /// **The gaps the archive states for these instruments' bars** that
    /// overlap `[from, to)`: each one's own, and every instrument's.
    pub fn gaps(&self, from: i64, to: i64, tickers: &[String]) -> Result<Vec<Gap>, String> {
        let mut out = BTreeSet::new();
        for path in self.gap_files(from, to) {
            for batch in open(
                &path,
                &["key", "venue", "series", "cause", "from_ts", "to_ts"],
            )? {
                let (key, venue) = (strings(&batch, "key")?, strings(&batch, "venue")?);
                let (series, cause) = (strings(&batch, "series")?, strings(&batch, "cause")?);
                let (lo, hi) = (instants(&batch, "from_ts")?, instants(&batch, "to_ts")?);
                for row in 0..batch.num_rows() {
                    if venue.is_null(row) || venue.value(row) != VENUE {
                        continue;
                    }
                    if series.is_null(row) || series.value(row) != SERIES {
                        continue;
                    }
                    if lo.is_null(row) || hi.is_null(row) {
                        continue;
                    }
                    let (g_from, g_to) = (lo.value(row), hi.value(row));
                    if g_to <= from || g_from >= to {
                        continue;
                    }
                    let instrument = (!key.is_null(row) && !key.value(row).is_empty())
                        .then(|| key.value(row).to_string());
                    if instrument.as_ref().is_some_and(|t| !tickers.contains(t)) {
                        continue;
                    }
                    out.insert(Gap {
                        from_micros: g_from,
                        to_micros: g_to,
                        instrument,
                        cause: if cause.is_null(row) {
                            String::new()
                        } else {
                            cause.value(row).to_string()
                        },
                    });
                }
            }
        }
        Ok(out.into_iter().collect())
    }

    /// **The days the catalog records for the venue's bars**, by instrument
    /// then day (days since 1970-01-01), with their status. A missing catalog
    /// is refused.
    pub fn coverage(&self) -> Result<BTreeMap<String, BTreeMap<i64, String>>, String> {
        let path = self.coverage_file();
        if !path.is_file() {
            return Err(format!(
                "the archive under {} has no coverage table ({} is missing)",
                self.root.display(),
                path.display()
            ));
        }
        let mut out: BTreeMap<String, BTreeMap<i64, String>> = BTreeMap::new();
        for batch in open(&path, &["dataset", "venue", "key", "date", "status"])? {
            let (dataset, venue) = (strings(&batch, "dataset")?, strings(&batch, "venue")?);
            let (key, status) = (strings(&batch, "key")?, strings(&batch, "status")?);
            let date = dates(&batch, "date")?;
            for row in 0..batch.num_rows() {
                if dataset.is_null(row) || dataset.value(row) != TABLE {
                    continue;
                }
                if venue.is_null(row) || venue.value(row) != VENUE {
                    continue;
                }
                if key.is_null(row) || date.is_null(row) || status.is_null(row) {
                    continue;
                }
                out.entry(key.value(row).to_string())
                    .or_default()
                    .insert(i64::from(date.value(row)), status.value(row).to_string());
            }
        }
        Ok(out)
    }
}
