//! Merging a partition's closed receipt days into one segment
//! (`compact-tape-candles`).
//!
//! **Why the tape grows a segment a day in every old partition.** A segment
//! holds one venue's rows from one receipt day, because that is the unit a
//! replacing rebuild removes ([`crate::tape::SOURCE_DAY_LABEL`]). Capture's
//! history walk asks the venue for a width's whole reach on every boot, and the
//! rebuild files what it received under the venue's dates. So each receipt day
//! adds one segment to every date the walk reaches: about 2,300 candle
//! partitions held 12 segments each on 2026-12-05, one per receipt day, and a
//! year of daily bars opened about 4,400 files.
//!
//! **Only closed receipt days, merged per venue, labelled as a range.** The
//! segments of one venue whose receipt days all end before a cutoff are
//! rewritten as one segment. It states its first receipt day in
//! [`crate::tape::SOURCE_DAY_LABEL`] and its last in
//! [`crate::tape::SOURCE_DAY_LAST_LABEL`]. A rebuild removes it whole when it
//! re-derives every one of those days, and refuses a range that splits them. The
//! caller picks a cutoff behind every window a scheduled rebuild replaces.
//!
//! **Content-preserving, and in the writer's order.** Every row is kept, so an
//! answer read from the merged segment is the one read from its inputs. The
//! rows are sorted as the writer sorts them (ticker, then venue time, then
//! sequence) so a ticker's row groups stay contiguous for pruning.
//!
//! **Write, then remove.** The merged segment is written, synced and renamed
//! before any input is removed, one at a time, so an interruption leaves the
//! rows on disk twice, never zero times. The next run removes the leftovers: an
//! input whose sequences and receipt days both lie inside another segment's.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use arrow::array::RecordBatch;
use arrow::compute::{SortColumn, concat_batches, lexsort_to_indices, take_record_batch};
use galata_segments::{Codec, Cursor, Segment, SegmentError, SegmentWriter};

use crate::calendar::{date_of, midnight_of};
use crate::tape::schema::{PRUNE_ON, SOURCE_DAY_LABEL, SOURCE_DAY_LAST_LABEL, VENUE_LABEL};

const DAY: i64 = 86_400_000_000;

/// What one compaction did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ReceiptDaysCompacted {
    /// Partitions that held more than one closed receipt day of a venue.
    pub partitions: usize,
    /// Segments merged away, leftovers of an interrupted run included.
    pub segments_before: usize,
    /// Segments written in their place.
    pub segments_after: usize,
    /// Rows written.
    pub rows: usize,
}

impl ReceiptDaysCompacted {
    /// Nothing needed merging.
    pub fn is_empty(&self) -> bool {
        self.segments_before == 0
    }
}

/// Why a compaction stopped.
#[derive(Debug, thiserror::Error)]
pub enum CompactError {
    /// A segment would not read or write.
    #[error(transparent)]
    Segment(#[from] SegmentError),
    /// A segment does not state its venue or its receipt days. Merging it
    /// would hide whose rows, or which days, the merged segment holds.
    #[error(
        "{path}: states no venue or receipt day; {}",
        crate::tape::UNSOURCED_REMEDY
    )]
    Unlabelled {
        /// The segment.
        path: PathBuf,
    },
    /// The rows would not concatenate or sort.
    #[error("{path}: {message}")]
    Arrow {
        /// The partition.
        path: PathBuf,
        /// What arrow said.
        message: String,
    },
    /// A segment would not be removed.
    #[error("{path}: {source}")]
    Remove {
        /// The segment.
        path: PathBuf,
        /// Why.
        source: std::io::Error,
    },
}

/// One segment, as a merge sees it.
#[derive(Debug, Clone)]
struct Held {
    path: PathBuf,
    first_seq: i64,
    last_seq: i64,
    /// First receipt day's midnight.
    first_day: i64,
    /// The midnight after its last receipt day.
    end_day: i64,
}

impl Held {
    /// Whether `self` lies wholly inside `other`: a leftover of a merge that
    /// wrote `other` and was interrupted before removing `self`.
    fn inside(&self, other: &Held) -> bool {
        self.path != other.path
            && other.first_seq <= self.first_seq
            && self.last_seq <= other.last_seq
            && other.first_day <= self.first_day
            && self.end_day <= other.end_day
    }
}

/// Merge, in each partition of `kind`, each venue's segments whose receipt
/// days all end at or before `before_micros` into one segment.
///
/// A partition holding one such segment of a venue is left alone, so a second
/// run over an unchanged tape writes nothing.
pub fn compact_receipt_days(
    tape_root: &Path,
    kind: &str,
    before_micros: i64,
    codec: Codec,
) -> Result<ReceiptDaysCompacted, CompactError> {
    let mut report = ReceiptDaysCompacted::default();
    for (dir, segments) in
        galata_segments::partitions_listed(&tape_root.join(format!("kind={kind}")))
    {
        let mut venues: BTreeMap<String, Vec<Held>> = BTreeMap::new();
        for (cursor, path) in segments {
            let Cursor::Seq { first, last } = cursor else {
                continue;
            };
            let opened = Segment::open(&path)?;
            let venue = opened.label(VENUE_LABEL);
            let first_day = opened.label(SOURCE_DAY_LABEL).and_then(|d| midnight_of(&d));
            let (Some(venue), Some(first_day)) = (venue, first_day) else {
                return Err(CompactError::Unlabelled { path });
            };
            let last_day = match opened.label(SOURCE_DAY_LAST_LABEL) {
                None => first_day,
                Some(day) => match midnight_of(&day) {
                    Some(last) if last >= first_day => last,
                    _ => return Err(CompactError::Unlabelled { path }),
                },
            };
            let end_day = last_day + DAY;
            if end_day > before_micros {
                continue;
            }
            let (Ok(first_seq), Ok(last_seq)) = (i64::try_from(first), i64::try_from(last)) else {
                continue;
            };
            venues.entry(venue).or_default().push(Held {
                path,
                first_seq,
                last_seq,
                first_day,
                end_day,
            });
        }
        let mut touched = false;
        for (venue, held) in venues {
            // An interrupted merge left its inputs beside what it wrote.
            // Finishing it is removing them, never merging them in again.
            let (leftovers, held): (Vec<Held>, Vec<Held>) = held
                .iter()
                .cloned()
                .partition(|h| held.iter().any(|other| h.inside(other)));
            for leftover in &leftovers {
                remove(&leftover.path)?;
            }
            report.segments_before += leftovers.len();
            touched |= !leftovers.is_empty();
            if held.len() < 2 {
                continue;
            }
            let rows = merge(&dir, &venue, &held, codec)?;
            report.segments_before += held.len();
            report.segments_after += 1;
            report.rows += rows;
            touched = true;
        }
        if touched {
            report.partitions += 1;
        }
    }
    Ok(report)
}

/// Write `held` as one segment in `dir`, then remove them. Returns the rows.
fn merge(dir: &Path, venue: &str, held: &[Held], codec: Codec) -> Result<usize, CompactError> {
    let arrow = |message: arrow::error::ArrowError| CompactError::Arrow {
        path: dir.to_path_buf(),
        message: message.to_string(),
    };
    let mut batches: Vec<RecordBatch> = Vec::new();
    for h in held {
        batches.extend(galata_segments::read_segment(&h.path)?);
    }
    let Some(schema) = batches.first().map(|b| b.schema()) else {
        return Ok(0);
    };
    let all = concat_batches(&schema, &batches).map_err(arrow)?;
    drop(batches);
    let sorted = sort_as_written(&all).map_err(arrow)?;
    drop(all);

    let cursor = Cursor::Seq {
        first: held.iter().map(|h| h.first_seq).min().unwrap_or(0) as u64,
        last: held.iter().map(|h| h.last_seq).max().unwrap_or(0) as u64,
    };
    let first = date_of(held.iter().map(|h| h.first_day).min().unwrap_or(0));
    let last = date_of(held.iter().map(|h| h.end_day).max().unwrap_or(DAY) - DAY);
    let mut writer = SegmentWriter::create_labelled(
        dir,
        cursor,
        schema,
        codec,
        &PRUNE_ON,
        &[
            (VENUE_LABEL, venue),
            (SOURCE_DAY_LABEL, &first),
            (SOURCE_DAY_LAST_LABEL, &last),
        ],
    )?;
    writer.write(&sorted)?;
    let rows = writer.rows();
    let written = writer.finish()?;

    // One at a time, after the merged segment is in place: an interruption is
    // a duplicate read, never a loss.
    for h in held {
        if h.path != written {
            remove(&h.path)?;
        }
    }
    Ok(rows)
}

/// The rows in the tape writer's order: ticker, venue time, sequence, and
/// then the order they were read in, so the sort is stable as the writer's is.
fn sort_as_written(batch: &RecordBatch) -> Result<RecordBatch, arrow::error::ArrowError> {
    let mut columns: Vec<SortColumn> = ["ticker", "at_micros", "stream_seq"]
        .iter()
        .filter_map(|name| batch.column_by_name(name))
        .map(|values| SortColumn {
            values: values.clone(),
            options: None,
        })
        .collect();
    if columns.is_empty() {
        return Ok(batch.clone());
    }
    let read_order: arrow::array::ArrayRef = std::sync::Arc::new(
        arrow::array::UInt64Array::from_iter_values(0..batch.num_rows() as u64),
    );
    columns.push(SortColumn {
        values: read_order,
        options: None,
    });
    let order = lexsort_to_indices(&columns, None)?;
    take_record_batch(batch, &order)
}

fn remove(path: &Path) -> Result<(), CompactError> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(CompactError::Remove {
            path: path.to_path_buf(),
            source,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tape::{Reader, Row, Tape, Window};
    use galata_wire::{Candle, Envelope, Event, Kind, Num, Ticker, Venue};
    use std::str::FromStr;

    const MINUTE: i64 = 60_000_000;
    /// 2025-06-01, the venue's date every walked bar here is for.
    const BARS: i64 = 20_240 * DAY;
    /// The first receipt day, some months later.
    const R0: i64 = 20_400 * DAY;

    fn candle(venue: &str, ticker: &str, at: i64, seq: u64, recv: i64) -> Row {
        Row {
            stream_seq: seq,
            source_recv_micros: recv,
            envelope: Envelope::new(
                Venue::new(venue).unwrap(),
                Ticker::new(ticker).unwrap(),
                Some(at),
                recv,
                Event::Candle(Candle {
                    interval: "1d".into(),
                    open: Num::from_str("1").unwrap(),
                    high: Num::from_str("2").unwrap(),
                    low: Num::from_str("1").unwrap(),
                    close: Num::from_str("2").unwrap(),
                    volume: Num::from_str("3").unwrap(),
                    trade_count: None,
                    is_final: true,
                }),
            ),
        }
    }

    /// The same day's bars for two tickers, walked again on each of `days`
    /// receipt days, one commit each, as the history walk files them; and
    /// one other venue's segment in the same partition.
    fn walked(root: &Path, days: i64) {
        for d in 0..days {
            let mut tape = Tape::open(root);
            let recv = R0 + d * DAY + MINUTE;
            let seq = 1_000 * (d as u64 + 1);
            tape.take(candle("hyperliquid", "ETH", BARS, seq, recv));
            tape.take(candle("hyperliquid", "BTC", BARS, seq + 1, recv));
            tape.commit().unwrap();
        }
        let mut tape = Tape::open(root);
        tape.take(candle("other", "BTC", BARS, 7, R0 + MINUTE));
        tape.commit().unwrap();
    }

    fn partition(root: &Path) -> PathBuf {
        root.join(format!("kind=candles/date={}", date_of(BARS)))
    }

    /// Every row the tape gives for the partition's day, as `(venue,
    /// ticker, seq)`, sorted.
    fn rows(root: &Path) -> Vec<(String, String, u64)> {
        use arrow::array::{Array, StringArray, UInt64Array};
        let reader = Reader::open(root, &["kind=candles"]).unwrap();
        let mut out = Vec::new();
        for batch in reader
            .view(Window {
                kind: Kind::Candles,
                from_micros: BARS,
                to_micros: BARS + DAY,
                ticker: None,
            })
            .unwrap()
        {
            let s = |n: &str| {
                batch
                    .column_by_name(n)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .clone()
            };
            let (venue, ticker) = (s("venue"), s("ticker"));
            let seq = batch
                .column_by_name("stream_seq")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .clone();
            for i in 0..batch.num_rows() {
                out.push((
                    venue.value(i).to_string(),
                    ticker.value(i).to_string(),
                    seq.value(i),
                ));
            }
        }
        out.sort();
        out
    }

    fn labels(root: &Path) -> Vec<(String, String, Option<String>)> {
        let mut out: Vec<_> = galata_segments::list_segments(&partition(root))
            .into_iter()
            .map(|(_, path)| {
                let s = Segment::open(&path).unwrap();
                (
                    s.label(VENUE_LABEL).unwrap(),
                    s.label(SOURCE_DAY_LABEL).unwrap(),
                    s.label(SOURCE_DAY_LAST_LABEL),
                )
            })
            .collect();
        out.sort();
        out
    }

    #[test]
    fn closed_receipt_days_become_one_segment_with_every_row() {
        let dir = tempfile::tempdir().unwrap();
        walked(dir.path(), 5);
        let before = rows(dir.path());
        assert_eq!(
            galata_segments::list_segments(&partition(dir.path())).len(),
            6
        );

        // The first three receipt days are closed; the last two are not.
        let merged =
            compact_receipt_days(dir.path(), "candles", R0 + 3 * DAY, Codec::Zstd).unwrap();
        assert_eq!(
            merged,
            ReceiptDaysCompacted {
                partitions: 1,
                segments_before: 3,
                segments_after: 1,
                rows: 6
            }
        );
        assert_eq!(rows(dir.path()), before, "every row, and no other");
        assert_eq!(
            labels(dir.path()),
            vec![
                (
                    "hyperliquid".into(),
                    date_of(R0),
                    Some(date_of(R0 + 2 * DAY))
                ),
                ("hyperliquid".into(), date_of(R0 + 3 * DAY), None),
                ("hyperliquid".into(), date_of(R0 + 4 * DAY), None),
                ("other".into(), date_of(R0), None),
            ],
            "one venue's closed days merged, its open days and the other venue's left"
        );
        assert!(crate::tape::check_layout(dir.path()).is_empty());

        // Sorted as the writer sorts: ticker first, so BTC's rows lead.
        let merged_path = galata_segments::list_segments(&partition(dir.path()))
            .into_iter()
            .map(|(_, p)| p)
            .find(|p| {
                Segment::open(p)
                    .unwrap()
                    .label(SOURCE_DAY_LAST_LABEL)
                    .is_some()
            })
            .unwrap();
        let batch = galata_segments::read_segment(&merged_path)
            .unwrap()
            .remove(0);
        let tickers = batch.column_by_name("ticker").unwrap();
        let tickers = tickers
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(
            tickers.iter().flatten().collect::<Vec<_>>(),
            ["BTC", "BTC", "BTC", "ETH", "ETH", "ETH"]
        );

        // Again, over the same days and one more: the merged segment absorbs
        // the newly closed day, and an unchanged tape is left alone.
        let again = compact_receipt_days(dir.path(), "candles", R0 + 4 * DAY, Codec::Zstd).unwrap();
        assert_eq!((again.segments_before, again.segments_after), (2, 1));
        assert_eq!(rows(dir.path()), before);
        let idle = compact_receipt_days(dir.path(), "candles", R0 + 4 * DAY, Codec::Zstd).unwrap();
        assert!(idle.is_empty());
    }

    #[test]
    fn an_interrupted_merge_is_finished_not_doubled() {
        let dir = tempfile::tempdir().unwrap();
        walked(dir.path(), 3);
        let before = rows(dir.path());
        let kept = tempfile::tempdir().unwrap();
        let inputs: Vec<PathBuf> = galata_segments::list_segments(&partition(dir.path()))
            .into_iter()
            .map(|(_, p)| p)
            .filter(|p| {
                Segment::open(p).unwrap().label(VENUE_LABEL).as_deref() == Some("hyperliquid")
            })
            .collect();
        let copy = kept.path().join("input");
        std::fs::copy(&inputs[0], &copy).unwrap();

        compact_receipt_days(dir.path(), "candles", R0 + 3 * DAY, Codec::Zstd).unwrap();
        // As if the run had stopped before removing its first input.
        std::fs::copy(&copy, &inputs[0]).unwrap();
        assert!(
            !crate::tape::check_layout(dir.path()).is_empty(),
            "the leftover overlaps"
        );

        let finished =
            compact_receipt_days(dir.path(), "candles", R0 + 3 * DAY, Codec::Zstd).unwrap();
        assert_eq!((finished.segments_before, finished.segments_after), (1, 0));
        assert_eq!(
            rows(dir.path()),
            before,
            "the leftover was removed, not merged in"
        );
        assert!(crate::tape::check_layout(dir.path()).is_empty());
    }
}
