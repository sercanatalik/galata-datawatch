//! Writing a segment, and the commit discipline that makes it durable.
//!
//! **Order is the whole safety argument.** Write to a temporary, sync it,
//! rename it into place, sync the directory. A crash between the sync and the
//! rename leaves a temporary; a crash after leaves a complete segment. Neither
//! leaves a segment that is partly written.
//!
//! **A segment already there, byte for byte, is left alone.** A deterministic
//! rebuild writes most of its segments again under the same names with the
//! same bytes: 10,051 of the tape's 10,077 in one hourly projection
//! (2026-09-28). On macOS each commit's two syncs are `F_FULLFSYNC`s, about
//! 11 ms a segment measured here, and the rename changes the file every cache
//! and watcher keys on. The existing file was committed by this same
//! discipline, so it is already durable, and the temporary is discarded.

use std::fs::File;
use std::path::{Path, PathBuf};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;

use crate::cursor::Cursor;
use crate::error::SegmentError;

/// The column a range read prunes on, and therefore the only column the footer
/// carries statistics for.
pub const PRUNE_COLUMN: &str = "recv_micros";

/// **Declared, not inherited.**
///
/// The library's default is 1,048,576 rows, which put a whole compacted
/// five-hour partition in ONE row group — and a segment holding one row group
/// prunes to all-or-nothing however tight its statistics are, so a range read
/// had nothing to skip.
///
/// Measured on the predecessor's largest real segment (1,757,937 rows, 24.9 MB,
/// spanning 5 hours), reading a 60-second window at its end:
///
/// ```text
///   group size    groups   file MB   vs default   window MB
///    1,048,576         2     24.86         0.0%      10.034
///      262,144         7     27.38       +10.1%       2.972
///       65,536        27     30.58       +23.0%       0.918
///       16,384       108     31.46       +26.5%       0.373   ← chosen
///        8,192       215     32.23       +29.6%       0.233
///        4,096       430     32.05       +28.9%       0.156
/// ```
///
/// 16,384 is the knee. Below it each halving buys progressively less pruning
/// for the same few points of size; above it the window cost climbs fast. At
/// that partition's rate a group spans about three minutes, so a minute-scale
/// window selects one or two of a hundred.
///
/// **General guidance recommends roughly one million rows** for time-sorted
/// data read by range, and it is not wrong — it answers a different question.
/// It assumes large files read in large slices. Segments here are small and
/// frequent, and the read that matters is a minute inside a day.
///
/// It costs nothing on the write path: a flush writes a few rows, which is one
/// row group at any of these sizes.
///
/// # The byte bound, now measured and still unset
///
/// `parquet` 60 added
/// [`WriterPropertiesBuilder::set_max_row_group_bytes`](parquet::file::properties::WriterPropertiesBuilder::set_max_row_group_bytes),
/// which flushes a row group when its *estimated encoded size* crosses a
/// threshold. That expresses this
/// constant's actual intent — *how much gets decoded for one window* — far
/// more directly, and it is **row-width independent**.
///
/// This asked for encoded bytes per dataset. **Measured 2026-09-21**, from the
/// tape's own parquet metadata:
///
/// ```text
///   dataset       rows    bytes/row   16,384 rows ≈
///   ─────────────────────────────────────────────────
///   transfers   22,946       35.47        567 KiB
///   mints       14,843       37.55        601 KiB
/// ```
///
/// **567–601 KiB**, a sane row group by any general guidance, and close enough
/// between the two that a byte bound would change nothing for either. So it
/// stays unset — now for a measured reason rather than an unanswered one.
///
/// What would turn it is named precisely: **a wide dataset**. A `book` row is
/// many times the width of a transfer, and the row-count table above was
/// measured on `quotes`. The first partition of real book segments is the
/// measurement, and `cargo run --release --example codec` is the instrument.
///
/// When both bounds are set the smaller wins, so turning this on later narrows
/// groups rather than widening them — the safe direction to discover.
///
/// # The wide dataset arrived: see [`ROW_GROUP_BYTES`]
///
/// 2026-12-04, the ledger's record: a day of one account's order-history
/// answers, 1,753 rows of up to 750 KB, folded into **one** row group of 829 MB
/// (`bound-ledger-record-read`). The bound that answers it is not the
/// library's, which stays unset below: that one counts *encoded* bytes, and
/// those answers compress seventy to one, so 829 MB of them is 33 MB encoded
/// and still one group at any sane threshold. What a reader holds is decoded
/// bytes, so the writer counts those itself.
pub const MAX_ROW_GROUP_ROWS: usize = 16_384;

/// The most **decoded** bytes a row group holds, to within one row: a row
/// group is closed when the rows written into it reach this, as it is at
/// [`MAX_ROW_GROUP_ROWS`], whichever comes first.
///
/// **Decoded, counted by the writer** ([`SegmentWriter::write`]), for the
/// reason [`MAX_ROW_GROUP_ROWS`] gives. It is the same quantity a reader pays
/// for a group, and it does not move with the codec or with how well a day's
/// rows happen to compress.
///
/// **Narrow datasets are written as before.** At the row bound a group of
/// transfers or mints is about 600 KiB, quotes a few megabytes; none reaches
/// this, so the row bound closes their groups exactly as it did.
///
/// 32 MiB: a group a range read may have to decode whole stays a size any
/// process here can hold, and a day of large answers becomes a few dozen
/// groups a range can choose among, rather than one.
pub const ROW_GROUP_BYTES: usize = 32 * 1024 * 1024;

/// The codec a store writes with.
///
/// Declarable because the two stores have opposite read/write ratios: a record
/// is written every few seconds and read rarely, while a cache is written once
/// per window and read constantly.
///
/// # Measured 2026-09-21, and the reasoning it refutes
///
/// This carried a note saying *`LZ4_RAW` decompresses markedly faster at a
/// worse ratio, which is plainly one store's trade and plainly not the
/// other's*. **Both halves fail on this tree's bytes.**
///
/// The archive — 12 segments, each one whole `eth_getLogs` response, 278 MB
/// raw:
///
/// ```text
///   codec          bytes     of raw   full read   window
///   ───────────────────────────────────────────────────────
///   uncompressed  278.8 MB   100.0%      28.0 ms   0.20 ms
///   lz4            37.1 MB    13.3%     122.5 ms   0.21 ms
///   zstd           16.2 MB     5.8%     129.1 ms   1.50 ms   ← chosen
/// ```
///
/// lz4 is **not meaningfully faster** — 5% — and is **2.3× larger**. There is
/// no trade here: whole JSON frames are what a dictionary coder is for, and
/// lz4 leaves most of it on the table.
///
/// The tape — 3 segments, 37,791 typed rows:
///
/// ```text
///   codec          bytes     of raw   full read   window
///   ───────────────────────────────────────────────────────
///   uncompressed    3.2 MB   100.0%       4.7 ms   1.32 ms
///   lz4             2.7 MB    84.2%       5.5 ms   1.16 ms
///   zstd            1.6 MB    48.6%      11.6 ms   1.32 ms   ← chosen
/// ```
///
/// **The windowed read is flat across all three**, and that is the whole
/// finding. A query asks for a minute inside a day, so row-group pruning
/// decompresses one or two groups; the decompression *rate* the old note
/// reasoned about is multiplied by a quantity pruning already made small. zstd
/// halves the file for nothing a reader can feel. The full-scan cost is real
/// but it is a rebuild's shape, and the tape is a cache that gets rebuilt from
/// the archive anyway.
///
/// **Write time is not resolved by this instrument** and the figures are left
/// out rather than quoted: three segments of 1.3 MB are dominated by file
/// creation and the atomic rename, and tape write times swung between runs
/// with no consistent ordering by codec. The archive is the one place
/// compression is visible in the write — about 87 ms over 278 MB for 17× the
/// ratio.
///
/// `cargo run --release --example codec -- <root>` in `galata-datawatch`
/// re-runs all of it over any store's segments.
///
/// [`Codec::Lz4`] stays. It is not wrong for a store that does not exist yet;
/// it is wrong for these two, and this says which.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Codec {
    /// Zstandard at the library's default level. **Measured best for both
    /// stores in this tree** — see the type's documentation.
    #[default]
    Zstd,
    /// LZ4 raw. Worse ratio, and **not measurably faster on either store
    /// here**: pruning bounds how much is ever decompressed.
    Lz4,
    /// None, for a measurement that wants the codec out of the picture.
    Uncompressed,
}

impl Codec {
    fn to_parquet(self) -> Compression {
        match self {
            Codec::Zstd => Compression::ZSTD(ZstdLevel::default()),
            Codec::Lz4 => Compression::LZ4_RAW,
            Codec::Uncompressed => Compression::UNCOMPRESSED,
        }
    }
}

/// The writer properties every segment is written with.
///
/// `prune_on` names the columns whose chunk statistics are written. It is a
/// **parameter rather than a constant** because two stores prune on different
/// things: the archive reads by receipt time and nothing else, while the tape
/// reads by venue, ticker and venue time and never by receipt. A single
/// constant would have made one of them pay for statistics it cannot use and
/// left the other with none it can.
fn properties(codec: Codec, prune_on: &[&str], labels: &[(&str, &str)]) -> WriterProperties {
    let mut builder = WriterProperties::builder()
        .set_compression(codec.to_parquet())
        .set_max_row_group_row_count(Some(MAX_ROW_GROUP_ROWS))
        // Unset on purpose: it counts encoded bytes, which say little about
        // what a reader will hold. The byte bound is ROW_GROUP_BYTES, counted
        // decoded by SegmentWriter::write, which closes the groups itself.
        .set_max_row_group_bytes(None)
        // **The footer carries what reads prune on, and nothing else.**
        //
        // Range reads consult chunk-level statistics for one column — that is
        // all of the pruning — so that is all the writer pays for. The
        // library's default adds a page index and truncated min/max for every
        // column, including opaque payload columns nothing will ever push a
        // predicate down into; on a mean segment of a few kilobytes that is a
        // measurable share of the file, times the whole file count.
        .set_statistics_enabled(EnabledStatistics::None);
    for column in prune_on {
        builder = builder
            .set_column_statistics_enabled(ColumnPath::from(*column), EnabledStatistics::Chunk);
    }
    // **Labels are stated, not computed.** A statistic is the writer's
    // measurement of the rows and may answer only *no* — arrow-rs has shipped
    // wrong string bounds. A label is what the caller says the segment is, read
    // back byte for byte, so a reader may act on it as a *yes*.
    if !labels.is_empty() {
        builder = builder.set_key_value_metadata(Some(
            labels
                .iter()
                .map(|(key, value)| KeyValue::new((*key).to_string(), (*value).to_string()))
                .collect(),
        ));
    }
    builder.build()
}

/// A segment written incrementally, committed once, in [`SegmentWriter::finish`].
///
/// Batches stream into the temporary, so peak memory is one batch rather than a
/// whole partition. Compaction needs exactly this: its merged name is known
/// from the input names before any data is read, so batches flow straight
/// through.
///
/// A writer dropped without finishing removes its temporary. The temporary name
/// is already recognisably not a segment, so this is tidiness rather than
/// safety.
pub struct SegmentWriter {
    dir: PathBuf,
    temp_path: PathBuf,
    final_path: PathBuf,
    writer: Option<ArrowWriter<File>>,
    rows: usize,
    /// Rows in the row group being written.
    group_rows: usize,
    /// Their decoded bytes.
    group_bytes: usize,
}

impl SegmentWriter {
    /// Open a writer for one segment, pruning on [`PRUNE_COLUMN`].
    pub fn create(
        dir: &Path,
        cursor: Cursor,
        schema: SchemaRef,
        codec: Codec,
    ) -> Result<Self, SegmentError> {
        SegmentWriter::create_pruned(dir, cursor, schema, codec, &[PRUNE_COLUMN])
    }

    /// The same, naming the columns whose chunk statistics are written.
    ///
    /// A column named here that the schema does not hold costs nothing and
    /// prunes nothing — parquet writes statistics for the columns it has. It is
    /// not an error, because the alternative is a writer that refuses a batch
    /// over a column it would simply have ignored.
    pub fn create_pruned(
        dir: &Path,
        cursor: Cursor,
        schema: SchemaRef,
        codec: Codec,
        prune_on: &[&str],
    ) -> Result<Self, SegmentError> {
        SegmentWriter::create_labelled(dir, cursor, schema, codec, prune_on, &[])
    }

    /// The same, stating labels in the footer's key-value metadata.
    ///
    /// Read back with [`crate::label`]. For a fact the writer knows and a
    /// reader must be able to act on — whose rows these are — where a column
    /// statistic would only be an inference.
    pub fn create_labelled(
        dir: &Path,
        cursor: Cursor,
        schema: SchemaRef,
        codec: Codec,
        prune_on: &[&str],
        labels: &[(&str, &str)],
    ) -> Result<Self, SegmentError> {
        std::fs::create_dir_all(dir).map_err(|source| SegmentError::CreateDir {
            path: dir.to_path_buf(),
            source,
        })?;

        let final_path = dir.join(cursor.file_name());
        let temp_path = dir.join(cursor.temp_file_name());

        let file = File::create(&temp_path).map_err(|source| SegmentError::Write {
            path: temp_path.clone(),
            source,
        })?;

        // No embedded Arrow schema: every column type here round-trips exactly
        // from the parquet logical types, and a both-ways read-parity test
        // holds that claim rather than assuming it.
        let options = ArrowWriterOptions::new()
            .with_properties(properties(codec, prune_on, labels))
            .with_skip_arrow_metadata(true);

        let writer =
            ArrowWriter::try_new_with_options(file, schema, options).map_err(|source| {
                SegmentError::Parquet {
                    path: temp_path.clone(),
                    source,
                }
            })?;

        Ok(SegmentWriter {
            dir: dir.to_path_buf(),
            temp_path,
            final_path,
            writer: Some(writer),
            rows: 0,
            group_rows: 0,
            group_bytes: 0,
        })
    }

    /// Append a batch.
    ///
    /// **Row groups are closed here**, at [`MAX_ROW_GROUP_ROWS`] rows or
    /// [`ROW_GROUP_BYTES`] decoded bytes, whichever the group reaches first:
    /// the batch is handed on in slices that each fit the group being
    /// written, so a batch larger than a group is spread over several. A
    /// group holds no more than the byte bound, or it holds one row that is
    /// larger than the bound on its own.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<(), SegmentError> {
        let mut rest = batch.clone();
        while rest.num_rows() > 0 {
            let rows = rest.num_rows();
            let most = rows.min(MAX_ROW_GROUP_ROWS - self.group_rows);
            let room = ROW_GROUP_BYTES.saturating_sub(self.group_bytes);
            let take = match fitting(&rest, most, room) {
                // Not one more row fits a group that holds some: it is done.
                0 if self.group_rows > 0 => {
                    self.close_group()?;
                    continue;
                }
                // A row larger than the bound: a group of its own.
                0 => 1,
                take => take,
            };
            let head = rest.slice(0, take);
            self.writer
                .as_mut()
                .expect("present until finish")
                .write(&head)
                .map_err(|source| SegmentError::Parquet {
                    path: self.temp_path.clone(),
                    source,
                })?;
            self.rows += take;
            self.group_rows += take;
            self.group_bytes += decoded_bytes(&head);
            if self.group_rows >= MAX_ROW_GROUP_ROWS || self.group_bytes >= ROW_GROUP_BYTES {
                self.close_group()?;
            }
            rest = rest.slice(take, rows - take);
        }
        Ok(())
    }

    /// Close the row group being written. With none open this writes nothing.
    fn close_group(&mut self) -> Result<(), SegmentError> {
        self.writer
            .as_mut()
            .expect("present until finish")
            .flush()
            .map_err(|source| SegmentError::Parquet {
                path: self.temp_path.clone(),
                source,
            })?;
        self.group_rows = 0;
        self.group_bytes = 0;
        Ok(())
    }

    /// Rows written so far — what decides whether there is anything to commit.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Sync, rename, sync the directory. On return the bytes are on disk and
    /// the name is visible to a listing; before return neither is true.
    ///
    /// A writer holding no rows refuses and removes its temporary. A segment
    /// that says a range is covered and holds nothing is a lie a reader cannot
    /// detect.
    pub fn finish(mut self) -> Result<PathBuf, SegmentError> {
        if self.rows == 0 {
            return Err(SegmentError::Empty);
        }
        let file = self
            .writer
            .take()
            .expect("present until finish")
            .into_inner()
            .map_err(|source| SegmentError::Parquet {
                path: self.temp_path.clone(),
                source,
            })?;

        if same_bytes(&self.temp_path, &self.final_path) {
            // Nothing to commit: the segment it would be is already there.
            drop(file);
            let _ = std::fs::remove_file(&self.temp_path);
            return Ok(self.final_path.clone());
        }

        // Durable before visible — on the handle the writer wrote through,
        // rather than closing it and opening the path again to sync.
        file.sync_all().map_err(|source| SegmentError::Write {
            path: self.temp_path.clone(),
            source,
        })?;
        drop(file);

        std::fs::rename(&self.temp_path, &self.final_path).map_err(|source| {
            SegmentError::Commit {
                from: self.temp_path.clone(),
                to: self.final_path.clone(),
                source,
            }
        })?;

        // The directory entry itself has to be durable, or the rename can be
        // lost while the file survives — which is a segment that exists and
        // cannot be found.
        sync_dir(&self.dir)?;

        Ok(self.final_path.clone())
    }
}

/// How many of a batch's leading rows, up to `most`, decode to no more than
/// `room` bytes. Exact: a slice's bytes are read from its offsets, so rows of
/// uneven size are counted as they are, not by their mean.
fn fitting(batch: &RecordBatch, most: usize, room: usize) -> usize {
    if decoded_bytes(&batch.slice(0, most)) <= room {
        return most;
    }
    // `fits` rows fit, `over` do not.
    let (mut fits, mut over) = (0, most);
    while over - fits > 1 {
        let middle = fits + (over - fits) / 2;
        if decoded_bytes(&batch.slice(0, middle)) <= room {
            fits = middle;
        } else {
            over = middle;
        }
    }
    fits
}

/// The bytes of a batch's own rows, decoded: what a reader will hold of them.
/// A slice counts its rows and not the buffer it was cut from.
fn decoded_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| {
            column
                .to_data()
                .get_slice_memory_size()
                .unwrap_or_else(|_| column.get_array_memory_size())
        })
        .sum()
}

impl Drop for SegmentWriter {
    fn drop(&mut self) {
        if let Some(writer) = self.writer.take() {
            drop(writer);
            let _ = std::fs::remove_file(&self.temp_path);
        }
    }
}

/// Write one batch as a segment, durably, under `dir`.
///
/// Returns the committed path. On return the bytes are on disk and the name is
/// visible to a listing; before return neither is true, so a reader cannot
/// observe a partial segment.
pub fn write_segment(
    dir: &Path,
    cursor: Cursor,
    batch: &RecordBatch,
    codec: Codec,
) -> Result<PathBuf, SegmentError> {
    write_segment_pruned(dir, cursor, batch, codec, &[PRUNE_COLUMN])
}

/// The same, naming the columns whose chunk statistics are written.
pub fn write_segment_pruned(
    dir: &Path,
    cursor: Cursor,
    batch: &RecordBatch,
    codec: Codec,
    prune_on: &[&str],
) -> Result<PathBuf, SegmentError> {
    if batch.num_rows() == 0 {
        return Err(SegmentError::Empty);
    }
    write_segment_labelled(dir, cursor, batch, codec, prune_on, &[])
}

/// Write one batch as a labelled segment. See [`SegmentWriter::create_labelled`].
pub fn write_segment_labelled(
    dir: &Path,
    cursor: Cursor,
    batch: &RecordBatch,
    codec: Codec,
    prune_on: &[&str],
    labels: &[(&str, &str)],
) -> Result<PathBuf, SegmentError> {
    if batch.num_rows() == 0 {
        return Err(SegmentError::Empty);
    }
    let mut writer =
        SegmentWriter::create_labelled(dir, cursor, batch.schema(), codec, prune_on, labels)?;
    writer.write(batch)?;
    writer.finish()
}

/// Whether `existing` holds exactly the bytes of `fresh`: sizes first, which
/// settles almost every difference for the price of a `stat`. Anything that
/// cannot be read is *not* the same, so the commit proceeds.
///
/// **Compared a block at a time**, stopping at the first difference: reading
/// both whole held two copies of a compacted segment (25–30 MB each) in memory
/// to answer a yes or no.
fn same_bytes(fresh: &Path, existing: &Path) -> bool {
    use std::io::Read;
    const BLOCK: usize = 64 * 1024;
    let (Ok(a), Ok(b)) = (std::fs::metadata(fresh), std::fs::metadata(existing)) else {
        return false;
    };
    if a.len() != b.len() || !b.is_file() {
        return false;
    }
    let (Ok(mut x), Ok(mut y)) = (File::open(fresh), File::open(existing)) else {
        return false;
    };
    let (mut bx, mut by) = (vec![0u8; BLOCK], vec![0u8; BLOCK]);
    loop {
        let n = match x.read(&mut bx) {
            Ok(n) => n,
            Err(_) => return false,
        };
        if n == 0 {
            // Sizes matched, so the other is at its end too.
            return true;
        }
        if y.read_exact(&mut by[..n]).is_err() || bx[..n] != by[..n] {
            return false;
        }
    }
}

/// Make a directory's entries durable: what commits a rename.
///
/// **An error is an error.** It was discarded, so a commit could return `Ok`
/// with the rename not durable — and compaction takes that `Ok` as leave to
/// delete the originals. As PostgreSQL's `fsync_fname` does, the two answers a
/// filesystem gives for *directories cannot be synced here* (`EBADF`,
/// `EINVAL`) are not failures: there is nothing more to do on one.
fn sync_dir(dir: &Path) -> Result<(), SegmentError> {
    let synced = File::open(dir).and_then(|handle| handle.sync_all());
    match synced {
        Ok(()) => Ok(()),
        Err(error) if dir_sync_unsupported(&error) => Ok(()),
        Err(source) => Err(SegmentError::Write {
            path: dir.to_path_buf(),
            source,
        }),
    }
}

#[cfg(unix)]
fn dir_sync_unsupported(error: &std::io::Error) -> bool {
    // EBADF and EINVAL, numbered alike on Linux and the BSDs (macOS).
    matches!(error.raw_os_error(), Some(9) | Some(22))
}

#[cfg(not(unix))]
fn dir_sync_unsupported(_: &std::io::Error) -> bool {
    // A directory cannot be opened to sync off unix; the rename is what the
    // platform offers.
    true
}

/// Write one batch as the whole of the file at `path`, replacing it.
///
/// For a dataset rewritten whole each time (the ledger's projection) rather
/// than extended by segments: written to a temporary name in the same
/// directory, made durable, then renamed over `path`, so a reader sees the
/// previous file or this one, never a partial one and never both. **Zero rows
/// is allowed**, unlike a segment: a file saying *there are none* is a
/// statement a reader can find, where a missing file is an absence to guess
/// at.
pub fn write_file(path: &Path, batch: &RecordBatch, codec: Codec) -> Result<(), SegmentError> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(dir).map_err(|source| SegmentError::CreateDir {
        path: dir.to_path_buf(),
        source,
    })?;
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("file");
    let temp = dir.join(format!(".{name}.{}.tmp", std::process::id()));
    let result = (|| {
        let file = File::create(&temp).map_err(|source| SegmentError::Write {
            path: temp.clone(),
            source,
        })?;
        let mut writer =
            ArrowWriter::try_new(file, batch.schema(), Some(properties(codec, &[], &[]))).map_err(
                |source| SegmentError::Parquet {
                    path: temp.clone(),
                    source,
                },
            )?;
        writer
            .write(batch)
            .map_err(|source| SegmentError::Parquet {
                path: temp.clone(),
                source,
            })?;
        let file = writer
            .into_inner()
            .map_err(|source| SegmentError::Parquet {
                path: temp.clone(),
                source,
            })?;
        // Durable before visible, as a segment is.
        file.sync_all().map_err(|source| SegmentError::Write {
            path: temp.clone(),
            source,
        })?;
        std::fs::rename(&temp, path).map_err(|source| SegmentError::Commit {
            from: temp.clone(),
            to: path.to_path_buf(),
            source,
        })?;
        sync_dir(dir)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_is_replaced_whole() {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = |v: Vec<i64>| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(v))]).unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kind=x").join("rows.parquet");
        write_file(&path, &batch(vec![1, 2, 3]), Codec::Zstd).unwrap();
        write_file(&path, &batch(vec![4]), Codec::Zstd).unwrap();
        let read = crate::read_segment(&path).unwrap();
        let rows: usize = read.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 1, "replaced, not appended");
        // Nothing else left beside it: no temporary survives a commit.
        let names: Vec<_> = std::fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, ["rows.parquet"]);
        // And zero rows is a file, not an absence.
        write_file(&path, &batch(vec![]), Codec::Zstd).unwrap();
        assert!(path.exists());
    }

    #[test]
    fn statistics_are_written_for_the_named_columns_and_no_others() {
        // The footer carries what reads prune on, and nothing else. A page
        // index over an opaque payload column is a real share of a small file,
        // times the whole file count.
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("at_micros", DataType::Int64, false),
            Field::new("venue", DataType::Utf8, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1i64, 2])),
                Arc::new(StringArray::from(vec!["hyperliquid", "rh-crypto"])),
                Arc::new(StringArray::from(vec!["{}", "{}"])),
            ],
        )
        .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let path = write_segment_pruned(
            dir.path(),
            Cursor::Seq { first: 1, last: 2 },
            &batch,
            Codec::Uncompressed,
            &["at_micros", "venue"],
        )
        .unwrap();

        let file = File::open(&path).unwrap();
        let reader =
            parquet::file::reader::SerializedFileReader::new(file).expect("a readable segment");
        use parquet::file::reader::FileReader;
        let group = reader.metadata().row_group(0);
        let named: Vec<(String, bool)> = (0..group.num_columns())
            .map(|i| {
                let column = group.column(i);
                (column.column_path().string(), column.statistics().is_some())
            })
            .collect();

        for (name, has_statistics) in &named {
            let expected = name == "at_micros" || name == "venue";
            assert_eq!(
                *has_statistics, expected,
                "{name}: statistics present = {has_statistics}, wanted {expected}"
            );
        }
    }

    /// A record's columns that matter here, each payload its own.
    fn wide_batch(first: usize, widths: &[usize]) -> RecordBatch {
        use arrow::array::{BinaryArray, Int64Array};
        use arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;
        let schema = Arc::new(Schema::new(vec![
            Field::new(PRUNE_COLUMN, DataType::Int64, false),
            Field::new("payload", DataType::Binary, false),
        ]));
        let payloads: Vec<Vec<u8>> = widths
            .iter()
            .enumerate()
            .map(|(i, width)| {
                format!("{{\"oid\":{}}},", first + i)
                    .bytes()
                    .cycle()
                    .take(*width)
                    .collect()
            })
            .collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (first..first + widths.len()).map(|r| r as i64),
                )),
                Arc::new(BinaryArray::from_iter_values(
                    payloads.iter().map(Vec::as_slice),
                )),
            ],
        )
        .unwrap()
    }

    /// The payload bytes each row group of a segment holds, and its rows.
    fn groups(path: &Path) -> Vec<(usize, usize)> {
        use arrow::array::{Array, BinaryArray};
        let segment = crate::Segment::open(path).unwrap();
        (0..segment.row_groups())
            .map(|group| {
                let bytes = segment
                    .read_group(group, &["payload"])
                    .unwrap()
                    .iter()
                    .map(|batch| {
                        let payload: &BinaryArray =
                            batch.column(0).as_any().downcast_ref().unwrap();
                        payload.value_data().len()
                    })
                    .sum();
                (segment.rows_in(group), bytes)
            })
            .collect()
    }

    fn written(calls: &[RecordBatch]) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let rows: usize = calls.iter().map(RecordBatch::num_rows).sum();
        let cursor = Cursor::Time {
            first_micros: 0,
            last_micros: rows as i64 - 1,
            pid: 1,
            seq: 0,
        };
        let mut writer =
            SegmentWriter::create(dir.path(), cursor, calls[0].schema(), Codec::Zstd).unwrap();
        for call in calls {
            writer.write(call).unwrap();
        }
        assert_eq!(writer.rows(), rows);
        let path = writer.finish().unwrap();
        (dir, path)
    }

    #[test]
    fn wide_rows_are_written_as_several_row_groups_within_the_bound() {
        const MIB: usize = 1 << 20;
        // 100 MiB a call at a time, and all in one call: a batch larger than
        // a group is spread over several.
        let by_call: Vec<RecordBatch> = (0..4).map(|c| wide_batch(c * 25, &[MIB; 25])).collect();
        let at_once = vec![wide_batch(0, &[MIB; 100])];
        for calls in [by_call, at_once] {
            let (_dir, path) = written(&calls);
            let groups = groups(&path);
            assert!(groups.len() >= 4, "{groups:?}");
            assert_eq!(groups.iter().map(|g| g.0).sum::<usize>(), 100);
            for (rows, bytes) in &groups {
                assert!(*bytes <= ROW_GROUP_BYTES, "{rows} rows, {bytes} bytes");
            }
            // And none is cut short of the bound but the last.
            for (_, bytes) in &groups[..groups.len() - 1] {
                assert!(*bytes + MIB > ROW_GROUP_BYTES - MIB, "{bytes} bytes");
            }
        }
    }

    #[test]
    fn rows_of_uneven_size_are_counted_as_they_are() {
        const MIB: usize = 1 << 20;
        // Fifty large rows and then five thousand short ones, in one call:
        // by the batch's mean row the large ones would all be one group.
        let mut widths = vec![MIB; 50];
        widths.extend(std::iter::repeat_n(100, 5_000));
        let (_dir, path) = written(&[wide_batch(0, &widths)]);
        let groups = groups(&path);
        assert_eq!(groups.iter().map(|g| g.0).sum::<usize>(), 5_050);
        for (rows, bytes) in &groups {
            assert!(*bytes <= ROW_GROUP_BYTES, "{rows} rows, {bytes} bytes");
        }
    }

    #[test]
    fn a_row_larger_than_the_bound_is_a_row_group_of_its_own() {
        let large = ROW_GROUP_BYTES + (1 << 20);
        let (_dir, path) = written(&[
            wide_batch(0, &[2_000; 10]),
            wide_batch(10, &[large]),
            wide_batch(11, &[2_000; 10]),
        ]);
        assert_eq!(groups(&path), vec![(10, 20_000), (1, large), (10, 20_000)]);
    }

    #[test]
    fn short_rows_have_the_row_groups_they_had() {
        // Forty thousand rows of forty bytes, in uneven calls: the row bound
        // closes each group, exactly as when it was the only bound.
        let calls: Vec<RecordBatch> = [0usize, 7_000, 23_000, 23_001]
            .windows(2)
            .map(|w| wide_batch(w[0], &vec![40; w[1] - w[0]]))
            .chain([wide_batch(23_001, &vec![40; 40_000 - 23_001])])
            .collect();
        let (_dir, path) = written(&calls);
        let rows: Vec<usize> = groups(&path).iter().map(|g| g.0).collect();
        assert_eq!(
            rows,
            vec![
                MAX_ROW_GROUP_ROWS,
                MAX_ROW_GROUP_ROWS,
                40_000 - 2 * MAX_ROW_GROUP_ROWS
            ]
        );
    }
}
