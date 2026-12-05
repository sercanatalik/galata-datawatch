//! **How little can a read of a wide segment hold?**
//!
//! ```text
//! cargo run --release --example wide -- write <dir>          # prints the segment's path
//! cargo run --release --example wide -- read <segment> 1
//! cargo run --release --example wide -- read <segment> 8
//! cargo run --release --example wide -- read <segment> whole
//! cargo run --release --example wide -- write-one-group <dir>  # as a day was written before the byte bound
//! cargo run --release --example wide -- relabel <segment>
//! ```
//!
//! A read cannot hold less than one parquet page, and a page is closed only
//! after the batch that crosses its limit. So a segment written from large
//! batches of large rows — what a fold of a day of order-history answers
//! writes — may hold pages far larger than the page limit, and a reader asked
//! for one row at a time still decodes a whole page. This writes such a
//! segment with this crate's own writer and reads it back at a stated batch,
//! which is the measurement the bounded read is built on (`bound-ledger-record-read`).
//!
//! `write` makes 800 rows of 750 KB in four write calls of 200 rows, and says
//! how many row groups that came to. While the writer bounded row groups by
//! rows alone it was one, and the figures in `design/measured.md` are of that
//! file; the writer now closes a group at `ROW_GROUP_BYTES` of decoded rows,
//! so the same calls write about twenty. `read` decodes every row at the
//! batch given, or collects the whole segment as `read_segment` does.
//!
//! `relabel` rewrites the segment under its own name, stating two labels, as
//! a ledger's start restores a segment a merge left stating no account
//! (`keep-segment-labels-through-compaction`). `write-one-group` makes the
//! same rows as **one** row group, written by the library's writer and not
//! this crate's: the shape of the 829 MB closed day that start has to
//! rewrite.
//!
//! One read per process, so the process's peak is that read's. On Linux the
//! peak is printed (`VmHWM`), and **Linux is where to measure**: it is where
//! the containers' limits apply, and macOS's peak resident figure counts
//! large blocks already freed (measured 2026-12-05: 589 MiB at sixteen rows
//! on macOS for the read Linux does in 34 MiB).

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{BinaryArray, Int64Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use galata_segments::{Codec, Cursor, Segment, SegmentWriter, read_segment, relabel};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

/// Rows in the segment.
const ROWS: usize = 800;
/// Rows a write call holds: an hour's segment, read whole, written whole.
const ROWS_PER_WRITE: usize = 200;
/// One row's payload: an order-history answer at the venue's cap.
const PAYLOAD_BYTES: usize = 750_000;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [mode, dir] if mode == "write" => {
            let path = write(Path::new(dir))?;
            println!("{}", path.display());
        }
        [mode, dir] if mode == "write-one-group" => {
            let path = write_one_group(Path::new(dir))?;
            println!("{}", path.display());
        }
        [mode, path] if mode == "relabel" => {
            let path = Path::new(path);
            let before = Segment::open(path)?.row_groups();
            let started = std::time::Instant::now();
            let rows = relabel(
                path,
                &[
                    ("example.account", "example"),
                    ("example.fp", "0123456789abcdef"),
                ],
                Codec::Zstd,
            )?;
            let after = Segment::open(path)?;
            println!(
                "relabelled {rows} rows in {:.1} s: {before} row group(s) before, {} after, {} labels stated",
                started.elapsed().as_secs_f64(),
                after.row_groups(),
                after.labels().len()
            );
            match peak_kib() {
                Some(kib) => println!("peak resident {:.0} MiB", kib as f64 / 1024.0),
                None => println!("peak resident: not stated on this system; measure on Linux"),
            }
        }
        [mode, path, batch] if mode == "read" => {
            let (rows, bytes) = if batch == "whole" {
                whole(Path::new(path))?
            } else {
                pieces(Path::new(path), batch.parse()?)?
            };
            println!(
                "read {rows} rows, {:.1} MB of payload, {batch} at a time",
                bytes as f64 / 1e6
            );
            match peak_kib() {
                Some(kib) => println!("peak resident {:.0} MiB", kib as f64 / 1024.0),
                None => println!("peak resident: not stated on this system; measure on Linux"),
            }
        }
        _ => {
            return Err(
                "usage: wide write <dir> | wide write-one-group <dir> | wide read <segment> \
                 <rows|whole> | wide relabel <segment>"
                    .into(),
            );
        }
    }
    Ok(())
}

/// The record's three columns that matter here.
fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("seq", DataType::UInt64, false),
        Field::new("recv_micros", DataType::Int64, false),
        Field::new("payload", DataType::Binary, false),
    ]))
}

/// A payload that is not one byte repeated, and still compresses: the text of
/// an answer that mostly repeats the one before.
fn payload(row: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(PAYLOAD_BYTES + 64);
    let mut order = row * 7;
    while out.len() < PAYLOAD_BYTES {
        out.extend_from_slice(
            format!("{{\"order\":{{\"oid\":{order},\"sz\":\"0.5\"}},\"status\":\"open\"}},")
                .as_bytes(),
        );
        order += 1;
    }
    out
}

fn write(dir: &Path) -> Result<std::path::PathBuf, Box<dyn std::error::Error>> {
    let cursor = Cursor::Time {
        first_micros: 0,
        last_micros: ROWS as i64 - 1,
        pid: std::process::id(),
        seq: 0,
    };
    let mut writer = SegmentWriter::create(dir, cursor, schema(), Codec::Zstd)?;
    for first in (0..ROWS).step_by(ROWS_PER_WRITE) {
        writer.write(&rows_from(first)?)?;
    }
    let path = writer.finish()?;
    let footer = ParquetRecordBatchReaderBuilder::try_new(File::open(&path)?)?;
    let groups = footer.metadata().num_row_groups();
    let uncompressed: i64 = (0..groups)
        .map(|i| footer.metadata().row_group(i).total_byte_size())
        .sum();
    eprintln!(
        "wrote {ROWS} rows in {groups} row group(s), {:.1} MB uncompressed, {:.1} MB on disk",
        uncompressed as f64 / 1e6,
        std::fs::metadata(&path)?.len() as f64 / 1e6
    );
    Ok(path)
}

/// The same rows as **one row group**, through the library's own writer: what
/// this crate's writer wrote before it closed a group at `ROW_GROUP_BYTES`.
/// Written a call of `ROWS_PER_WRITE` rows at a time, so making it holds no
/// more than a call.
fn write_one_group(dir: &Path) -> Result<std::path::PathBuf, Box<dyn std::error::Error>> {
    std::fs::create_dir_all(dir)?;
    let cursor = Cursor::Time {
        first_micros: 0,
        last_micros: ROWS as i64 - 1,
        pid: std::process::id(),
        seq: 0,
    };
    let path = dir.join(cursor.file_name());
    let properties = parquet::file::properties::WriterProperties::builder()
        .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
        .set_statistics_enabled(parquet::file::properties::EnabledStatistics::None)
        .set_column_statistics_enabled(
            parquet::schema::types::ColumnPath::from("recv_micros"),
            parquet::file::properties::EnabledStatistics::Chunk,
        )
        .build();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(File::create(&path)?, schema(), Some(properties))?;
    for first in (0..ROWS).step_by(ROWS_PER_WRITE) {
        writer.write(&rows_from(first)?)?;
    }
    writer.close()?;
    let groups = Segment::open(&path)?.row_groups();
    eprintln!(
        "wrote {ROWS} rows in {groups} row group(s), {:.1} MB on disk",
        std::fs::metadata(&path)?.len() as f64 / 1e6
    );
    Ok(path)
}

/// One write call's rows, starting at row `first`.
fn rows_from(first: usize) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    let rows = first..(first + ROWS_PER_WRITE).min(ROWS);
    let payloads: Vec<Vec<u8>> = rows.clone().map(payload).collect();
    Ok(RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(UInt64Array::from_iter_values(
                rows.clone().map(|r| r as u64),
            )),
            Arc::new(Int64Array::from_iter_values(rows.map(|r| r as i64))),
            Arc::new(BinaryArray::from_iter_values(
                payloads.iter().map(Vec::as_slice),
            )),
        ],
    )?)
}

/// Every row, `batch` rows decoded at a time.
fn pieces(path: &Path, batch: usize) -> Result<(usize, usize), Box<dyn std::error::Error>> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?
        .with_batch_size(batch)
        .build()?;
    let (mut rows, mut bytes) = (0, 0);
    for piece in reader {
        let piece = piece?;
        rows += piece.num_rows();
        bytes += payload_bytes(&piece);
    }
    Ok((rows, bytes))
}

/// Every row, the segment collected first: what `read_segment` does.
fn whole(path: &Path) -> Result<(usize, usize), Box<dyn std::error::Error>> {
    let batches = read_segment(path)?;
    Ok((
        batches.iter().map(RecordBatch::num_rows).sum(),
        batches.iter().map(payload_bytes).sum(),
    ))
}

fn payload_bytes(batch: &RecordBatch) -> usize {
    batch
        .column_by_name("payload")
        .and_then(|c| c.as_any().downcast_ref::<BinaryArray>())
        .map_or(0, |a| a.value_data().len())
}

/// This process's peak resident memory, where the system states it.
fn peak_kib() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status
        .lines()
        .find(|l| l.starts_with("VmHWM:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}
