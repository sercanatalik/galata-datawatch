//! **How little can a read of a wide segment hold?**
//!
//! ```text
//! cargo run --release --example wide -- write <dir>          # prints the segment's path
//! cargo run --release --example wide -- read <segment> 1
//! cargo run --release --example wide -- read <segment> 8
//! cargo run --release --example wide -- read <segment> whole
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
use galata_segments::{Codec, Cursor, SegmentWriter, read_segment};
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
        _ => return Err("usage: wide write <dir> | wide read <segment> <rows|whole>".into()),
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
        let rows = first..(first + ROWS_PER_WRITE).min(ROWS);
        let payloads: Vec<Vec<u8>> = rows.clone().map(payload).collect();
        let batch = RecordBatch::try_new(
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
        )?;
        writer.write(&batch)?;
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
