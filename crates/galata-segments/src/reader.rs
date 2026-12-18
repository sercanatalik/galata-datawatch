//! Reading a segment, and pruning what is decoded.
//!
//! **Pruning may only ever answer "no".** A row group whose statistics are
//! absent, or which carries a statistic without both bounds, is included; a
//! file lacking the pruning column is read whole. Pruning on an absence drops
//! rows silently, and a read that can change an answer is worse than a read
//! that is slow.
//!
//! That rule is what makes the property testable as an *equality* rather than
//! as a performance assertion: for any range, a pruned read holds exactly what
//! a full read holds once filtered to the same range.
//!
//! **Two ways to read, by what the caller can hold.** [`read_segment`] and
//! [`read_segment_range`] return every batch at once, which is right where a
//! segment is small by construction (the tape, a projection, a flush of
//! seconds). [`stream_segment`] and [`stream_segment_range`] yield the same
//! rows in the same order a piece of at most [`BATCH_BYTES`] at a time, which
//! is what a record must be read with: one of its segments can be a day of
//! answers of most of a megabyte each. The equality is tested, as pruning's
//! is.

use std::collections::VecDeque;
use std::fs::File;
use std::path::{Path, PathBuf};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::{PageIndexPolicy, RowGroupMetaData};
use parquet::file::statistics::Statistics;

use crate::error::SegmentError;
use crate::writer::PRUNE_COLUMN;

/// Read every row of a segment back.
///
/// Every row, whatever range a caller wants — which is right for compaction and
/// for anything rebuilding a whole partition. Where a range is known, prefer
/// [`read_segment_range`], which decodes only the row groups that can hold it.
pub fn read_segment(path: &Path) -> Result<Vec<RecordBatch>, SegmentError> {
    let reader = builder(path)?
        .build()
        .map_err(|source| SegmentError::Parquet {
            path: path.to_path_buf(),
            source,
        })?;
    collect(path, reader)
}

/// The rows of a segment whose pruning column intersects `[from, to)`.
///
/// **Row groups outside the range are never decoded.** Selection is from each
/// group's statistics, which parquet stores in the footer — so choosing them
/// costs a footer read and no column data.
///
/// This prunes *decoding*, not rows: it returns whole batches from the groups
/// it selected, and a group straddling the range boundary comes back whole.
/// Callers already filter rows and must keep doing so.
///
/// How much this buys depends on how the store orders its rows. A record
/// written in arrival order has tight statistics and a range picks a contiguous
/// few. A cache sorted by `(identity, time)` has statistics that are wide on
/// arrival time — which is a fact about a sort order chosen for the predicate
/// that store's readers actually use, not a defect.
pub fn read_segment_range(
    path: &Path,
    from: i64,
    to: i64,
) -> Result<Vec<RecordBatch>, SegmentError> {
    let builder = builder(path)?;

    // Resolved once per file — the index is the same in every row group, and
    // joining a column path per group was a string allocation per group for a
    // constant.
    let column = builder
        .parquet_schema()
        .columns()
        .iter()
        .position(|c| c.path().string() == PRUNE_COLUMN);

    let selected: Vec<usize> = (0..builder.metadata().num_row_groups())
        .filter(|i| match column {
            Some(index) => intersects(builder.metadata().row_group(*i), index, from, to),
            // No such column: nothing can be ruled out, so read everything.
            None => true,
        })
        .collect();

    if selected.is_empty() {
        return Ok(Vec::new());
    }

    let reader = builder
        .with_row_groups(selected)
        .build()
        .map_err(|source| SegmentError::Parquet {
            path: path.to_path_buf(),
            source,
        })?;
    collect(path, reader)
}

/// **The largest value of one Int64 column**, decoding that column alone.
///
/// Exact, not read off statistics: a footer statistic may only ever answer
/// "no" here (the module's rule), and a maximum is a "yes". What this saves
/// is decoding every other column. `Ok(None)` where the segment has no row,
/// no such column, or the column is not Int64 or holds only nulls.
pub fn max_i64(path: &Path, column: &str) -> Result<Option<i64>, SegmentError> {
    let builder = builder(path)?;
    let Some(index) = builder
        .parquet_schema()
        .columns()
        .iter()
        .position(|c| c.path().string() == column)
    else {
        return Ok(None);
    };
    let mask = ProjectionMask::leaves(builder.parquet_schema(), [index]);
    let reader = builder
        .with_projection(mask)
        .build()
        .map_err(|source| SegmentError::Parquet {
            path: path.to_path_buf(),
            source,
        })?;
    let mut max = None;
    for batch in collect(path, reader)? {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>();
        if let Some(m) = values.and_then(arrow::compute::max) {
            max = max.max(Some(m));
        }
    }
    Ok(max)
}

/// How many row groups a range would decode, without decoding them.
///
/// Exists so a test can assert that pruning *happened* rather than only that
/// the answer was right — an equality test passes just as well against a reader
/// that prunes nothing.
pub fn row_groups_for_range(
    path: &Path,
    from: i64,
    to: i64,
) -> Result<(usize, usize), SegmentError> {
    let builder = builder(path)?;
    let column = builder
        .parquet_schema()
        .columns()
        .iter()
        .position(|c| c.path().string() == PRUNE_COLUMN);
    let total = builder.metadata().num_row_groups();
    let selected = (0..total)
        .filter(|i| match column {
            Some(index) => intersects(builder.metadata().row_group(*i), index, from, to),
            None => true,
        })
        .count();
    Ok((selected, total))
}

/// A label the writer stated in the footer, exactly as written.
///
/// `Ok(None)` when the segment carries no such key. Reads the footer only.
/// See [`crate::SegmentWriter::create_labelled`] for why this, and not a column
/// statistic, is what a reader may act on as a *yes*.
pub fn label(path: &Path, key: &str) -> Result<Option<String>, SegmentError> {
    let builder = builder(path)?;
    Ok(builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|pairs| pairs.iter().find(|pair| pair.key == key))
        .and_then(|pair| pair.value.clone()))
}

/// Every label the writer stated in the footer, as `(key, value)` in key
/// order: none where it stated none. Reads the footer only.
///
/// What a tool that rewrites a segment must state again ([`crate::relabel()`],
/// and a merge): asking by key carries the labels the asker knows of, and
/// drops the rest.
pub fn labels(path: &Path) -> Result<Vec<(String, String)>, SegmentError> {
    let builder = builder(path)?;
    Ok(stated(
        builder.metadata().file_metadata().key_value_metadata(),
    ))
}

/// A footer's key-value metadata as labels, in key order. This crate's writer
/// embeds no schema there, so what it holds is what a caller stated.
fn stated(pairs: Option<&Vec<parquet::file::metadata::KeyValue>>) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = pairs
        .into_iter()
        .flatten()
        .map(|pair| (pair.key.clone(), pair.value.clone().unwrap_or_default()))
        .collect();
    out.sort();
    out
}

/// What a row group must be able to hold to be decoded: the tests
/// [`Segment::read_where`] applies to each group's footer statistics.
///
/// Every test answers **"no" only on the evidence** of both bounds, as the
/// rest of this module does; an absent statistic reads the group.
#[derive(Debug, Clone)]
pub enum Prune<'a> {
    /// An `Int64` column with a value in `[from, to)`. With `keep_nulls`, a
    /// group holding any null in the column is read whatever its bounds say:
    /// statistics bound the values present, and a row with no value may be
    /// one the caller keeps.
    Int64Range {
        /// The column.
        column: &'a str,
        /// Inclusive.
        from: i64,
        /// Exclusive.
        to: i64,
        /// Read a group holding a null regardless.
        keep_nulls: bool,
    },
    /// A UTF-8 column equal to `value`.
    Equals {
        /// The column.
        column: &'a str,
        /// The value.
        value: &'a str,
    },
}

/// The most **decoded** bytes a streamed piece holds, as the segment's footer
/// states them: see [`Pieces`] for what "as the footer states" leaves open.
///
/// 8 MiB. Measured 2026-12-05 on Linux (`examples/wide.rs`, `design/measured.md`):
/// a 600 MB one-row-group segment of 750 KB rows reads in 21 MiB resident
/// eight rows at a time, against 583 MiB collected whole. Short rows are not
/// cut finer for it: a row group of them is under the bound and is one piece.
pub const BATCH_BYTES: usize = 8 * 1024 * 1024;

/// Every row of a segment, a piece of at most [`BATCH_BYTES`] at a time.
///
/// The rows [`read_segment`] returns, in the same order. What is held at once
/// does not follow the segment's size or its row groups'.
pub fn stream_segment(path: &Path) -> Result<Pieces, SegmentError> {
    let segment = Segment::open_paged(path)?;
    let groups = (0..segment.row_groups()).collect();
    segment.pieces(groups)
}

/// The rows [`read_segment_range`] returns for `[from, to)`, in the same order,
/// a piece of at most [`BATCH_BYTES`] at a time.
///
/// The same row groups are chosen by the same rule, and as there a group
/// comes back whole: the caller filters rows.
pub fn stream_segment_range(path: &Path, from: i64, to: i64) -> Result<Pieces, SegmentError> {
    let segment = Segment::open_paged(path)?;
    let groups = segment.groups_for_range(from, to);
    segment.pieces(groups)
}

/// One segment, opened once: its footer read, nothing decoded yet.
///
/// For a reader that asks the footer something — whose segment this is, which
/// row groups a range needs, what the earliest receipt in a group is — before
/// deciding what to decode. Asking [`label`] and then reading opened and
/// parsed the file twice.
///
/// **The file stays open while this does**, so a segment compacted away
/// part-way through a long read is still read to its end.
pub struct Segment {
    path: PathBuf,
    file: File,
    metadata: ArrowReaderMetadata,
}

impl Segment {
    /// Open a segment and read its footer.
    pub fn open(path: &Path) -> Result<Segment, SegmentError> {
        Segment::open_with(path, ArrowReaderOptions::new())
    }

    /// Open a segment and read, with its footer, where each page starts and
    /// what it decodes to: what [`Segment::pieces`] plans from. `pieces` reads
    /// it itself where the segment was opened without, at the cost of the
    /// footer a second time.
    pub fn open_paged(path: &Path) -> Result<Segment, SegmentError> {
        Segment::open_with(path, paged())
    }

    fn open_with(path: &Path, options: ArrowReaderOptions) -> Result<Segment, SegmentError> {
        let file = File::open(path).map_err(|source| SegmentError::Open {
            path: path.to_path_buf(),
            source,
        })?;
        let metadata =
            ArrowReaderMetadata::load(&file, options).map_err(|source| SegmentError::Parquet {
                path: path.to_path_buf(),
                source,
            })?;
        Ok(Segment {
            path: path.to_path_buf(),
            file,
            metadata,
        })
    }

    /// The segment's path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// A label the writer stated, as [`label`] reads it.
    pub fn label(&self, key: &str) -> Option<String> {
        self.metadata
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .and_then(|pairs| pairs.iter().find(|pair| pair.key == key))
            .and_then(|pair| pair.value.clone())
    }

    /// Every label the writer stated, as [`labels`] reads them.
    pub fn labels(&self) -> Vec<(String, String)> {
        stated(
            self.metadata
                .metadata()
                .file_metadata()
                .key_value_metadata(),
        )
    }

    /// The columns the footer states bounds for: what a writer was told to
    /// prune on, as far as the file shows it. Read from the first row group;
    /// a writer here states the same columns in every group.
    pub fn pruned_columns(&self) -> Vec<String> {
        let metadata = self.metadata.metadata();
        if metadata.num_row_groups() == 0 {
            return Vec::new();
        }
        metadata
            .row_group(0)
            .columns()
            .iter()
            .filter(|column| column.statistics().is_some())
            .map(|column| column.column_path().string())
            .collect()
    }

    /// The schema its batches are read with.
    pub fn schema(&self) -> SchemaRef {
        self.metadata.schema().clone()
    }

    /// How many row groups it holds.
    pub fn row_groups(&self) -> usize {
        self.metadata.metadata().num_row_groups()
    }

    /// How many rows a row group holds.
    pub fn rows_in(&self, group: usize) -> usize {
        self.metadata.metadata().row_group(group).num_rows().max(0) as usize
    }

    /// The row groups that can hold a row whose [`PRUNE_COLUMN`] is in
    /// `[from, to)`: what [`read_segment_range`] decodes, by its rule.
    pub fn groups_for_range(&self, from: i64, to: i64) -> Vec<usize> {
        let column = self.column(PRUNE_COLUMN);
        (0..self.row_groups())
            .filter(|i| match column {
                Some(index) => intersects(self.metadata.metadata().row_group(*i), index, from, to),
                None => true,
            })
            .collect()
    }

    /// The least value of an `Int64` column in a row group, **where the footer
    /// states one**. `None` is *not stated*, never *no rows*: a caller that
    /// rules something out on it must treat `None` as ruling nothing out.
    pub fn int64_min(&self, group: usize, column: &str) -> Option<i64> {
        let index = self.column(column)?;
        match self
            .metadata
            .metadata()
            .row_group(group)
            .column(index)
            .statistics()
        {
            Some(Statistics::Int64(s)) => s.min_opt().copied(),
            _ => None,
        }
    }

    /// The named columns of one row group, whole. For columns a few bytes
    /// wide, read ahead of the rest of the group: a row group's receipt times
    /// are 8 bytes a row, whatever its payloads weigh.
    ///
    /// A name the segment does not hold is left out, as a projection does.
    pub fn read_group(
        &self,
        group: usize,
        columns: &[&str],
    ) -> Result<Vec<RecordBatch>, SegmentError> {
        let mask = ProjectionMask::columns(self.metadata.parquet_schema(), columns.iter().copied());
        let reader = self
            .builder()?
            .with_row_groups(vec![group])
            .with_projection(mask)
            .build()
            .map_err(|source| SegmentError::Parquet {
                path: self.path.clone(),
                source,
            })?;
        collect(&self.path, reader)
    }

    /// The given row groups, in the order given, a piece at a time.
    pub fn pieces(mut self, groups: Vec<usize>) -> Result<Pieces, SegmentError> {
        if !self.paged() {
            self.metadata = ArrowReaderMetadata::load(&self.file, paged()).map_err(|source| {
                SegmentError::Parquet {
                    path: self.path.clone(),
                    source,
                }
            })?;
        }
        let mut plan = VecDeque::new();
        for group in groups {
            let mut offset = 0;
            for rows in self.plan(group) {
                plan.push_back(Piece {
                    group,
                    offset,
                    rows,
                });
                offset += rows;
            }
        }
        Ok(Pieces {
            segment: self,
            plan,
        })
    }

    /// The row groups every test can hold, decoded. Rows are not filtered:
    /// a group passing comes back whole, and the caller filters rows as it
    /// must anyway.
    pub fn read_where(self, prunes: &[Prune<'_>]) -> Result<Vec<RecordBatch>, SegmentError> {
        let columns = self.metadata.parquet_schema().columns();
        let resolved: Vec<(Option<usize>, &Prune<'_>)> = prunes
            .iter()
            .map(|p| {
                let name = match p {
                    Prune::Int64Range { column, .. } | Prune::Equals { column, .. } => *column,
                };
                (columns.iter().position(|c| c.path().string() == name), p)
            })
            .collect();
        let total = self.row_groups();
        let selected: Vec<usize> = (0..total)
            .filter(|i| {
                let group = self.metadata.metadata().row_group(*i);
                resolved.iter().all(|(index, prune)| match index {
                    Some(index) => may_hold(group, *index, prune),
                    None => true,
                })
            })
            .collect();
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        let path = self.path;
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(self.file, self.metadata);
        let builder = if selected.len() == total {
            builder
        } else {
            builder.with_row_groups(selected)
        };
        let reader = builder.build().map_err(|source| SegmentError::Parquet {
            path: path.clone(),
            source,
        })?;
        collect(&path, reader)
    }

    /// Whether where each page starts was read with the footer.
    fn paged(&self) -> bool {
        self.metadata
            .metadata()
            .page_index()
            .is_some_and(|index| index.has_offset_indexes())
    }

    /// What a row group decodes to, as the footer states it.
    ///
    /// A variable-length column states its decoded bytes: for the whole
    /// column where its statistics are written, and page by page beside where
    /// each page starts, which this crate's writer always writes. The encoded
    /// size is not used while either is there: a value stored once and
    /// repeated is a few bytes encoded and its whole length, each time,
    /// decoded. A fixed-width column is its width a row.
    fn decoded(&self, group: usize) -> Decoded {
        let meta = self.metadata.metadata().row_group(group);
        let rows = meta.num_rows().max(0) as u64;
        let mut out = Decoded {
            total: 0,
            widest: None,
        };
        for (index, column) in meta.columns().iter().enumerate() {
            out.total += match column.column_type() {
                PhysicalType::BYTE_ARRAY => {
                    let paged = || {
                        let pages = self.metadata.metadata().page_index()?;
                        let bytes = pages
                            .offset_index(group, index)?
                            .unencoded_byte_array_data_bytes()?;
                        Some(bytes.iter().sum::<i64>())
                    };
                    let values = column
                        .unencoded_byte_array_data_bytes()
                        .or_else(paged)
                        .unwrap_or_else(|| column.uncompressed_size())
                        .max(0) as u64;
                    if out.widest.is_none_or(|(_, most)| values > most) {
                        out.widest = Some((index, values));
                    }
                    // And an offset a row.
                    values + 4 * rows
                }
                PhysicalType::BOOLEAN => rows.div_ceil(8),
                PhysicalType::INT32 | PhysicalType::FLOAT => 4 * rows,
                PhysicalType::INT64 | PhysicalType::DOUBLE => 8 * rows,
                PhysicalType::INT96 => 12 * rows,
                PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                    column.column_descr().type_length().max(0) as u64 * rows
                }
            };
        }
        out
    }

    fn column(&self, name: &str) -> Option<usize> {
        self.metadata
            .parquet_schema()
            .columns()
            .iter()
            .position(|c| c.path().string() == name)
    }

    /// A reader over the open file, its footer not read again.
    fn builder(&self) -> Result<ParquetRecordBatchReaderBuilder<File>, SegmentError> {
        let file = self.file.try_clone().map_err(|source| SegmentError::Open {
            path: self.path.clone(),
            source,
        })?;
        Ok(ParquetRecordBatchReaderBuilder::new_with_metadata(
            file,
            self.metadata.clone(),
        ))
    }

    /// How many rows each piece of a row group holds.
    fn plan(&self, group: usize) -> Vec<usize> {
        let rows = self.rows_in(group);
        let size = self.decoded(group);
        if size.total <= BATCH_BYTES as u64 || rows <= 1 {
            return vec![rows];
        }
        // The rest of a row, beside its widest column: a few bytes, taken as
        // even over the group.
        let (wide, wide_bytes) = size.widest.unwrap_or((usize::MAX, 0));
        let narrow = (size.total - wide_bytes).div_ceil(rows as u64);
        let pages: Option<Vec<(usize, u64)>> = self
            .metadata
            .metadata()
            .page_index()
            .and_then(|index| index.offset_index(group, wide))
            .and_then(|index| {
                let bytes = index.unencoded_byte_array_data_bytes()?;
                let starts = index.page_locations();
                (bytes.len() == starts.len()).then(|| {
                    (0..starts.len())
                        .map(|i| {
                            let first = starts[i].first_row_index.max(0) as usize;
                            let next = starts
                                .get(i + 1)
                                .map_or(rows, |l| l.first_row_index.max(0) as usize);
                            (next.saturating_sub(first), bytes[i].max(0) as u64)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .filter(|pages| pages.iter().map(|p| p.0).sum::<usize>() == rows);
        match pages {
            Some(pages) => cut(&pages, narrow, BATCH_BYTES as u64),
            // No page states its size: the group's mean row is what is known.
            None => cut(&[(rows, wide_bytes)], narrow, BATCH_BYTES as u64),
        }
    }
}

/// What a row group decodes to, as its footer states it.
struct Decoded {
    /// Every column.
    total: u64,
    /// The widest variable-length column, and its bytes.
    widest: Option<(usize, u64)>,
}

/// Cut a row group into pieces of at most `bound` bytes, from what each of its
/// widest column's pages holds: `(rows, bytes)` a page, in file order, and
/// `narrow` bytes a row for every other column.
///
/// Whole pages are taken while they fit. A page over the bound on its own is
/// cut by its mean row, at least one row a piece: that is a page of one row
/// larger than the bound, or a page that stores a repeated value once and
/// decodes it many times.
fn cut(pages: &[(usize, u64)], narrow: u64, bound: u64) -> Vec<usize> {
    let mut pieces = Vec::new();
    let (mut held_rows, mut held_bytes) = (0usize, 0u64);
    for (rows, bytes) in pages.iter().copied().filter(|p| p.0 > 0) {
        let cost = bytes + narrow * rows as u64;
        if held_bytes + cost <= bound {
            held_rows += rows;
            held_bytes += cost;
            continue;
        }
        if held_rows > 0 {
            pieces.push(held_rows);
        }
        if cost <= bound {
            (held_rows, held_bytes) = (rows, cost);
            continue;
        }
        let each = ((bound as u128 * rows as u128 / cost as u128) as usize).max(1);
        let mut left = rows;
        while left > each {
            pieces.push(each);
            left -= each;
        }
        // What is left of the page opens the next piece, at the page's mean.
        (held_rows, held_bytes) = (left, cost * left as u64 / rows as u64);
    }
    if held_rows > 0 {
        pieces.push(held_rows);
    }
    pieces
}

/// One piece of a streamed read: rows `offset .. offset + rows` of a row group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Piece {
    group: usize,
    offset: usize,
    rows: usize,
}

/// A segment's rows, a piece at a time: what [`stream_segment`] returns.
///
/// Each item is one batch of whole rows, in file order. **A piece decodes at
/// most [`BATCH_BYTES`], as the footer states the bytes**:
///
/// - A row group under the bound is one piece.
/// - A larger one is cut along the pages of its widest column, each of which
///   states the bytes it decodes to. Pieces are whole pages while they fit.
/// - A page that is over the bound on its own is cut by its mean row, at
///   least one row a piece. So a row larger than the bound is read, in a
///   piece with at most the rest of its page; nothing is refused.
/// - A segment whose pages state no size (another writer's) is cut by the
///   group's mean row.
///
/// Segments written before row groups were bounded by size are read the same
/// way: a piece is a few pages, whatever the group holds.
///
/// After an error the read is over: the next item is `None`.
pub struct Pieces {
    segment: Segment,
    plan: VecDeque<Piece>,
}

impl Pieces {
    /// The segment being read: its footer, and its columns by name.
    pub fn segment(&self) -> &Segment {
        &self.segment
    }

    /// The row group the next piece is of, or `None` at the end. For a reader
    /// that prepares something a row group at a time.
    pub fn next_group(&self) -> Option<usize> {
        self.plan.front().map(|piece| piece.group)
    }

    /// How many pieces the row group of the next piece still has to give: one
    /// where the next piece is the rest of its group, zero at the end.
    pub fn next_group_pieces(&self) -> usize {
        let Some(group) = self.next_group() else {
            return 0;
        };
        self.plan
            .iter()
            .take_while(|piece| piece.group == group)
            .count()
    }

    /// How many pieces are left.
    pub fn remaining(&self) -> usize {
        self.plan.len()
    }

    fn read(&self, piece: Piece) -> Result<RecordBatch, SegmentError> {
        let reader = self
            .segment
            .builder()?
            .with_row_groups(vec![piece.group])
            .with_offset(piece.offset)
            .with_limit(piece.rows)
            .with_batch_size(piece.rows.max(1))
            .build()
            .map_err(|source| SegmentError::Parquet {
                path: self.segment.path.clone(),
                source,
            })?;
        let mut batches = collect(&self.segment.path, reader)?;
        if batches.len() == 1 {
            return Ok(batches.remove(0));
        }
        arrow::compute::concat_batches(&self.segment.schema(), &batches).map_err(|source| {
            SegmentError::Parquet {
                path: self.segment.path.clone(),
                source: source.into(),
            }
        })
    }
}

impl Iterator for Pieces {
    type Item = Result<RecordBatch, SegmentError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let piece = self.plan.pop_front()?;
            if piece.rows == 0 {
                continue;
            }
            let read = self.read(piece);
            if read.is_err() {
                self.plan.clear();
            }
            return Some(read);
        }
    }
}

/// The footer, and with it where each page starts where the file says.
fn paged() -> ArrowReaderOptions {
    ArrowReaderOptions::new().with_offset_index_policy(PageIndexPolicy::Optional)
}

fn may_hold(group: &RowGroupMetaData, index: usize, prune: &Prune<'_>) -> bool {
    let statistics = group.column(index).statistics();
    match (prune, statistics) {
        (
            Prune::Int64Range {
                from,
                to,
                keep_nulls,
                ..
            },
            Some(Statistics::Int64(s)),
        ) => {
            if *keep_nulls && s.null_count_opt() != Some(0) {
                return true;
            }
            match (s.min_opt(), s.max_opt()) {
                (Some(lo), Some(hi)) => *hi >= *from && *lo < *to,
                _ => true,
            }
        }
        (Prune::Equals { value, .. }, Some(Statistics::ByteArray(s))) => {
            // Truncated statistics still bound the values (a truncated max is
            // rounded up), so the comparison stays a safe "no".
            match (s.min_opt(), s.max_opt()) {
                (Some(lo), Some(hi)) => {
                    let v = value.as_bytes();
                    lo.data() <= v && v <= hi.data()
                }
                _ => true,
            }
        }
        _ => true,
    }
}

fn builder(path: &Path) -> Result<ParquetRecordBatchReaderBuilder<File>, SegmentError> {
    let file = File::open(path).map_err(|source| SegmentError::Open {
        path: path.to_path_buf(),
        source,
    })?;
    ParquetRecordBatchReaderBuilder::try_new(file).map_err(|source| SegmentError::Parquet {
        path: path.to_path_buf(),
        source,
    })
}

fn collect(
    path: &Path,
    reader: impl Iterator<Item = Result<RecordBatch, arrow::error::ArrowError>>,
) -> Result<Vec<RecordBatch>, SegmentError> {
    let mut out = Vec::new();
    for batch in reader {
        out.push(batch.map_err(|source| SegmentError::Parquet {
            path: path.to_path_buf(),
            source: source.into(),
        })?);
    }
    Ok(out)
}

/// Whether a row group can hold a row in `[from, to)`.
///
/// **`true` whenever it cannot be ruled out** — missing statistics, or a
/// statistic without both bounds, mean *read it*. The only answer this may give
/// confidently is "no".
fn intersects(group: &RowGroupMetaData, index: usize, from: i64, to: i64) -> bool {
    match group.column(index).statistics() {
        Some(Statistics::Int64(s)) => match (s.min_opt(), s.max_opt()) {
            // Half-open, matching every other range in the workspace.
            (Some(lo), Some(hi)) => *hi >= from && *lo < to,
            _ => true,
        },
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Array, BinaryArray, Int64Array, UInt64Array};
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;
    use crate::cursor::Cursor;
    use crate::writer::{Codec, SegmentWriter};

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("seq", DataType::UInt64, false),
            Field::new("recv_micros", DataType::Int64, false),
            Field::new("payload", DataType::Binary, false),
        ]))
    }

    /// A payload of `len` bytes that no other row's equals.
    fn payload(row: usize, len: usize) -> Vec<u8> {
        let stamp = format!("{{\"row\":{row},\"oid\":{}}},", row * 31);
        stamp.bytes().cycle().take(len).collect()
    }

    fn batch(first: usize, payloads: &[Vec<u8>]) -> RecordBatch {
        let rows = first..first + payloads.len();
        RecordBatch::try_new(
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
        )
        .unwrap()
    }

    /// One segment of the given write calls, each a list of payloads.
    fn segment(dir: &Path, calls: &[Vec<Vec<u8>>]) -> PathBuf {
        let rows: usize = calls.iter().map(Vec::len).sum();
        let cursor = Cursor::Time {
            first_micros: 0,
            last_micros: rows as i64 - 1,
            pid: 1,
            seq: 0,
        };
        let mut writer = SegmentWriter::create(dir, cursor, schema(), Codec::Zstd).unwrap();
        let mut first = 0;
        for call in calls {
            writer.write(&batch(first, call)).unwrap();
            first += call.len();
        }
        writer.finish().unwrap()
    }

    #[test]
    fn a_columns_maximum_is_read_exactly_and_is_none_where_there_is_no_such_column() {
        let dir = tempfile::tempdir().unwrap();
        // Three write calls, so more than one batch is read back.
        let rows = |n: usize| (0..n).map(|r| payload(r, 40)).collect::<Vec<_>>();
        let path = segment(dir.path(), &[rows(5), rows(3), rows(4)]);
        assert_eq!(max_i64(&path, "recv_micros").unwrap(), Some(11));
        assert_eq!(max_i64(&path, "no_such_column").unwrap(), None);
        assert_eq!(max_i64(&path, "seq").unwrap(), None, "not Int64");
    }

    fn payloads(batch: &RecordBatch) -> &BinaryArray {
        batch
            .column_by_name("payload")
            .unwrap()
            .as_any()
            .downcast_ref()
            .unwrap()
    }

    /// The bytes of a piece's payloads, and of its largest.
    fn weight(batch: &RecordBatch) -> (usize, usize) {
        let column = payloads(batch);
        let each = (0..column.len()).map(|i| column.value(i).len());
        (each.clone().sum(), each.max().unwrap_or(0))
    }

    fn seqs(batches: &[RecordBatch]) -> Vec<u64> {
        batches
            .iter()
            .flat_map(|b| {
                let column: &UInt64Array = b
                    .column_by_name("seq")
                    .unwrap()
                    .as_any()
                    .downcast_ref()
                    .unwrap();
                column.values().to_vec()
            })
            .collect()
    }

    #[test]
    fn whole_pages_are_taken_while_they_fit() {
        // Four pages of 3 bytes and a bound of 7: two a piece.
        assert_eq!(cut(&[(1, 3), (1, 3), (1, 3), (1, 3)], 0, 7), vec![2, 2]);
        // The rest of each row counts: 2 bytes a row more, one page a piece.
        assert_eq!(cut(&[(1, 3), (1, 3), (1, 3)], 2, 7), vec![1, 1, 1]);
        // Everything fits: one piece.
        assert_eq!(cut(&[(5, 3), (5, 3)], 0, 7), vec![10]);
    }

    #[test]
    fn a_page_over_the_bound_is_cut_by_its_mean_row() {
        // One page of ten rows and 40 bytes, bound 8: two rows a piece.
        assert_eq!(cut(&[(10, 40)], 0, 8), vec![2; 5]);
        // A row larger than the bound is a piece of its own.
        assert_eq!(cut(&[(1, 2), (1, 50), (1, 2)], 0, 8), vec![1, 1, 1]);
        // Rows that all exceed it: one each, never none.
        assert_eq!(cut(&[(3, 90)], 0, 8), vec![1, 1, 1]);
        // What is left of a cut page is joined by the pages after it.
        assert_eq!(cut(&[(5, 20), (1, 2), (1, 2)], 0, 8), vec![2, 2, 3]);
    }

    #[test]
    fn a_wide_segment_is_read_in_pieces_within_the_bound() {
        let dir = tempfile::tempdir().unwrap();
        // 48 rows of 1 MiB, written twelve a call: 48 MiB.
        let calls: Vec<Vec<Vec<u8>>> = (0..4)
            .map(|c| (0..12).map(|i| payload(c * 12 + i, 1 << 20)).collect())
            .collect();
        let path = segment(dir.path(), &calls);

        let pieces: Vec<RecordBatch> = stream_segment(&path).unwrap().map(Result::unwrap).collect();
        assert!(pieces.len() >= 6, "{} pieces", pieces.len());
        for piece in &pieces {
            let (bytes, _) = weight(piece);
            assert!(
                bytes <= BATCH_BYTES || piece.num_rows() == 1,
                "{} rows, {bytes} bytes",
                piece.num_rows()
            );
        }
        assert_eq!(seqs(&pieces), (0..48).collect::<Vec<u64>>());
        assert_eq!(seqs(&pieces), seqs(&read_segment(&path).unwrap()));
    }

    #[test]
    fn a_row_larger_than_the_bound_is_read_alone() {
        let dir = tempfile::tempdir().unwrap();
        let big = BATCH_BYTES + (1 << 20);
        let calls = vec![(0..3).map(|i| payload(i, big)).collect::<Vec<_>>()];
        let path = segment(dir.path(), &calls);

        let pieces: Vec<RecordBatch> = stream_segment(&path).unwrap().map(Result::unwrap).collect();
        assert_eq!(pieces.len(), 3);
        for piece in &pieces {
            assert_eq!(piece.num_rows(), 1);
            assert_eq!(weight(piece).0, big);
        }
    }

    #[test]
    fn a_large_row_among_short_ones_is_read_with_no_more_than_the_bound_beside_it() {
        let dir = tempfile::tempdir().unwrap();
        let big = BATCH_BYTES + (1 << 20);
        let short = |first: usize| (first..first + 400).map(|i| payload(i, 2_000)).collect();
        let calls: Vec<Vec<Vec<u8>>> = vec![short(0), vec![payload(400, big)], short(401)];
        let path = segment(dir.path(), &calls);

        let pieces: Vec<RecordBatch> = stream_segment(&path).unwrap().map(Result::unwrap).collect();
        assert_eq!(seqs(&pieces), (0..801).collect::<Vec<u64>>());
        let mut large = 0;
        for piece in &pieces {
            let (bytes, largest) = weight(piece);
            if largest == big {
                large += 1;
                assert!(bytes - big <= BATCH_BYTES, "{} beside it", bytes - big);
            } else {
                assert!(bytes <= BATCH_BYTES);
            }
        }
        assert_eq!(large, 1);
    }

    #[test]
    fn a_value_stored_once_and_repeated_is_weighed_as_it_decodes() {
        let dir = tempfile::tempdir().unwrap();
        // The same 600 KB answer sixty times: a page of sixty references to
        // one stored value, 36 MB once decoded.
        let same = payload(7, 600_000);
        let calls = vec![vec![same; 60]];
        let path = segment(dir.path(), &calls);
        assert!(std::fs::metadata(&path).unwrap().len() < 1 << 20);

        let pieces: Vec<RecordBatch> = stream_segment(&path).unwrap().map(Result::unwrap).collect();
        assert!(pieces.len() >= 5, "{} pieces", pieces.len());
        for piece in &pieces {
            assert!(weight(piece).0 <= BATCH_BYTES, "{} rows", piece.num_rows());
        }
        assert_eq!(seqs(&pieces), (0..60).collect::<Vec<u64>>());
    }

    #[test]
    fn a_segment_states_the_labels_it_was_written_with_and_no_other() {
        let dir = tempfile::tempdir().unwrap();
        let cursor = |seq| Cursor::Time {
            first_micros: 0,
            last_micros: 1,
            pid: 1,
            seq,
        };
        let rows = batch(0, &[payload(0, 10), payload(1, 10)]);
        // Stated out of key order: read back in it.
        let labelled = crate::writer::write_segment_labelled(
            dir.path(),
            cursor(0),
            &rows,
            Codec::Zstd,
            &[PRUNE_COLUMN],
            &[("who.fp", "9f"), ("who", "acct")],
        )
        .unwrap();
        let both = vec![
            ("who".to_string(), "acct".to_string()),
            ("who.fp".to_string(), "9f".to_string()),
        ];
        assert_eq!(labels(&labelled).unwrap(), both);
        assert_eq!(Segment::open(&labelled).unwrap().labels(), both);
        assert_eq!(stream_segment(&labelled).unwrap().segment().labels(), both);
        assert_eq!(label(&labelled, "who").unwrap().as_deref(), Some("acct"));

        let plain =
            crate::writer::write_segment(dir.path(), cursor(1), &rows, Codec::Zstd).unwrap();
        assert!(labels(&plain).unwrap().is_empty());
        assert!(Segment::open(&plain).unwrap().labels().is_empty());
    }

    #[test]
    fn a_short_segment_is_one_piece() {
        let dir = tempfile::tempdir().unwrap();
        let calls = vec![(0..500).map(|i| payload(i, 300)).collect::<Vec<_>>()];
        let path = segment(dir.path(), &calls);
        let mut pieces = stream_segment(&path).unwrap();
        assert_eq!(pieces.remaining(), 1);
        assert_eq!(pieces.next_group(), Some(0));
        assert_eq!(pieces.next().unwrap().unwrap().num_rows(), 500);
        assert!(pieces.next().is_none());
    }

    #[test]
    fn a_groups_keys_are_read_without_its_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let calls = vec![(0..40).map(|i| payload(i, 1 << 20)).collect::<Vec<_>>()];
        let path = segment(dir.path(), &calls);
        let segment = Segment::open(&path).unwrap();
        assert!(segment.row_groups() > 1);
        let mut seen = 0;
        for group in 0..segment.row_groups() {
            let keys = segment.read_group(group, &["recv_micros", "seq"]).unwrap();
            assert!(keys.iter().all(|b| b.num_columns() == 2));
            let rows: usize = keys.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, segment.rows_in(group));
            assert_eq!(segment.int64_min(group, "recv_micros"), Some(seen as i64));
            seen += rows;
        }
        assert_eq!(seen, 40);
        // Not a column whose bounds are written.
        assert_eq!(segment.int64_min(0, "seq"), None);
    }
}
