//! Compaction: many small segments into few large ones.
//!
//! It ships **with** the writer rather than after it. The predecessor measured
//! 145,387 segments a day at a two-second flush, and a compaction that has
//! never run is a compaction that does not work — whose first real run will be
//! under disk pressure.
//!
//! **Order is the whole safety argument.** Write the replacement, sync it,
//! rename it — *then* remove the originals, one at a time. Interrupted, the
//! range is on disk twice, which costs a duplicate read rather than a loss.
//!
//! **Cost is bounded by a segment, not a partition.** The merged name is a fold
//! over the input names, known before a byte is read, so batches stream from
//! each input straight into the replacement. A day-partition at a two-second
//! flush is tens of thousands of segments, and holding it decoded — then
//! doubling that with a concatenation — is an out-of-memory at this design's
//! own projected rate.
//!
//! Compaction is content-preserving repacking, which is what makes it safe on a
//! record. A *rebuild* would not be, and is not this.
//!
//! **What a segment states about itself is content too.** A writer can state
//! labels in a segment's footer: whose rows these are. A merge states its
//! inputs' labels in its replacement, compared whole, and merges no set whose
//! inputs state different ones: such a set is left as it was and named in
//! [`Compacted::left`]. Until 2026-12-05 a replacement stated none, and a
//! reader that addresses rows by a label read a week of the ledger's record
//! back as nobody's.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use crate::cursor::Cursor;
use crate::error::SegmentError;
use crate::listing::{
    list_segments, mixed_in, partitions, partitions_listed, partitions_listed_where,
};
use crate::reader::{read_segment, read_segment_range, stream_segment};
use crate::writer::{Codec, PRUNE_COLUMN, SegmentWriter};

/// What one partition's compaction did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Compacted {
    /// Segments present before, including any left by an interrupted run.
    pub segments_before: usize,
    /// Segments present after, counted rather than computed.
    pub segments_after: usize,
    /// Rows written into the replacement.
    pub rows: usize,
    /// Partitions left unmerged because their segments state different labels,
    /// one stating none beside one stating some included. Every segment of
    /// such a partition is still there with its rows. It is asked again on
    /// every run, and merged by the first that finds its segments agreeing.
    pub left: Vec<PathBuf>,
}

impl Compacted {
    /// Add what one more set did. A partition is named once, however many of
    /// its hours were left.
    fn add(&mut self, dir: &Path, before: usize, set: Set) {
        self.segments_before += before;
        self.segments_after += set.after;
        self.rows += set.rows;
        if set.left && self.left.last().is_none_or(|last| last != dir) {
            self.left.push(dir.to_path_buf());
        }
    }
}

/// What compacting one set did.
struct Set {
    /// The segments the set now holds.
    after: usize,
    /// The rows written into its replacement.
    rows: usize,
    /// Whether it was left for its mixed labels.
    left: bool,
}

/// What a merge made of its inputs.
enum Merged {
    /// Nothing to write: no input, or no row.
    Nothing,
    /// The replacement, and the rows in it.
    Written(PathBuf, usize),
    /// The inputs state different labels: nothing was written.
    Mixed,
}

/// Rewrite one partition into a single segment.
///
/// A partition already holding one segment is left alone — rewriting it would
/// churn disk for nothing.
pub fn compact_partition(dir: &Path, codec: Codec) -> Result<Compacted, SegmentError> {
    // Listed once, and the mixed-variant refusal asked of that listing: asking
    // `mixed_cursors` first read the directory a second time to learn nothing
    // the listing does not say.
    let listed = list_segments(dir);
    if let Some((a, b)) = mixed_in(&listed) {
        return Err(SegmentError::MixedCursors {
            path: dir.to_path_buf(),
            a,
            b,
        });
    }
    let started_with = listed.len();
    let set = compact_set(dir, listed, codec)?;

    // Counted rather than computed. Subtracting removals from the previous
    // count forgets the segment just written, which is exactly the kind of
    // arithmetic that reads as obviously right and is not.
    Ok(Compacted {
        segments_before: started_with,
        segments_after: list_segments(dir).len(),
        rows: set.rows,
        left: if set.left {
            vec![dir.to_path_buf()]
        } else {
            Vec::new()
        },
    })
}

/// Compact one set of a partition's segments into one: a whole closed day,
/// or one closed hour of today.
fn compact_set(
    dir: &Path,
    listed: Vec<(Cursor, PathBuf)>,
    codec: Codec,
) -> Result<Set, SegmentError> {
    // An interrupted compaction left the range on disk twice. Finishing it is
    // removing what the replacement already holds — NOT merging the duplicate
    // in again, which would make every resumed compaction double the partition
    // it was meant to shrink.
    let doomed: BTreeSet<PathBuf> = superseded(&listed).into_iter().collect();
    for path in &doomed {
        remove(path)?;
    }
    let existing: Vec<(Cursor, PathBuf)> = listed
        .into_iter()
        .filter(|(_, path)| !doomed.contains(path))
        .collect();

    let unmerged = |left| Set {
        after: existing.len(),
        rows: 0,
        left,
    };
    if existing.len() <= 1 {
        return Ok(unmerged(false));
    }

    // Written and synced **before** anything is removed. An interruption here
    // leaves both, which the names make visible.
    let (new_path, rows) = match merge(dir, &existing, codec)? {
        Merged::Written(path, rows) => (path, rows),
        Merged::Nothing => return Ok(unmerged(false)),
        // Nothing has been removed: removal follows a finished merge.
        Merged::Mixed => return Ok(unmerged(true)),
    };

    // One at a time, so an interruption is a partition holding the replacement
    // and some of what it replaced — a duplicate read, never a loss.
    for (_, path) in &existing {
        if path != &new_path {
            remove(path)?;
        }
    }
    Ok(Set {
        after: 1,
        rows,
        left: false,
    })
}

/// One hour, in micros.
pub const HOUR_MICROS: i64 = 3_600_000_000;

/// Compact **today's closed hours**: in each partition dated `today`, the
/// time-cursor segments whose range ends before `cutoff_micros`, grouped by
/// the hour their range ends in, each group of more than one merged into one.
///
/// **Why a closed hour is as safe as a closed day.** Capture writes only new
/// segments, named by its own receipt clock's now, and never modifies one; so
/// once an hour has ended, nothing will be written into it, and a compaction
/// that lists once touches only what it listed. The caller picks a cutoff with
/// room for the last flush (the binary: the start of the latest hour that
/// ended five minutes ago).
///
/// **Grouped by the hour the range ends in**, so consecutive hours' merges
/// abut — a flush straddling the boundary joins the later hour — and never
/// contain one another: [`nested`] stays a signal. A group of one is skipped,
/// so a re-run costs a listing. Everything else is [`compact_partition`]'s
/// rules, through the same routine: a late segment in a merged hour is merged
/// in, and an interrupted hour is finished rather than doubled.
///
/// Measured 2026-09-27: 2-second flushes put 128,691 segments in today's
/// partitions by 18:10, which every reader of today listed
/// (`compact-closed-hours`).
pub fn compact_closed_hours(
    root: &Path,
    today: &str,
    cutoff_micros: i64,
    codec: Codec,
) -> Result<Compacted, SegmentError> {
    use std::collections::BTreeMap;
    let mut total = Compacted::default();
    let day = format!("date={today}");
    // **Every other day pruned by name, unlisted.** Walking every partition
    // to keep today's read the whole history — 2,230 `date=` directories —
    // every hour, for the few written today.
    let today_only = |name: &str| !name.starts_with("date=") || name == day;
    for (dir, listed) in partitions_listed_where(root, &today_only) {
        if !dir
            .components()
            .any(|c| c.as_os_str().to_str() == Some(day.as_str()))
        {
            continue;
        }
        let mut hours: BTreeMap<i64, Vec<(Cursor, PathBuf)>> = BTreeMap::new();
        for (cursor, path) in listed {
            if let Cursor::Time { last_micros, .. } = cursor
                && last_micros < cutoff_micros
            {
                hours
                    .entry(last_micros.div_euclid(HOUR_MICROS))
                    .or_default()
                    .push((cursor, path));
            }
        }
        for (_, set) in hours {
            if set.len() <= 1 {
                continue;
            }
            let before = set.len();
            let set = compact_set(&dir, set, codec)?;
            total.add(&dir, before, set);
        }
    }
    Ok(total)
}

/// Compact every partition under a root whose `date=` level is strictly before
/// `today`.
///
/// **Closed days only.** Today's partitions are still being written, and a
/// compaction racing the writer is churn by design — so the race is removed by
/// construction rather than by schedule, and any cron line an operator picks is
/// safe.
pub fn compact_closed(root: &Path, today: &str, codec: Codec) -> Result<Compacted, SegmentError> {
    let mut total = Compacted::default();
    for dir in closed_partitions(root, today) {
        let one = compact_partition(&dir, codec)?;
        total.segments_before += one.segments_before;
        total.segments_after += one.segments_after;
        total.rows += one.rows;
        total.left.extend(one.left);
    }
    Ok(total)
}

/// Closed partitions still holding more segments than they should — the
/// **read-only twin** of [`compact_closed`].
///
/// A heartbeat says a process is alive. This says *this closed day still holds
/// 1,412 segments*, which is a fact on disk rather than a claim, and it catches
/// the wrong var directory, the stale binary and the `--dry-run` left in — none
/// of which a heartbeat notices.
///
/// It shares one definition of *closed* with the action above, deliberately:
/// two definitions of closed do not fail when they drift, they disagree.
///
/// The listing is cheap — directory entries only, no parquet decode.
pub fn overdue_closed(root: &Path, today: &str, max_segments: usize) -> Vec<(PathBuf, usize)> {
    overdue_in(&partitions_listed(root), today, max_segments)
}

/// [`overdue_closed`], from a listing already made.
pub fn overdue_in(
    listing: &[(PathBuf, Vec<(Cursor, PathBuf)>)],
    today: &str,
    max_segments: usize,
) -> Vec<(PathBuf, usize)> {
    let mut out: Vec<(PathBuf, usize)> = listing
        .iter()
        .filter(|(dir, _)| is_closed(dir, today))
        .map(|(dir, segments)| (dir.clone(), segments.len()))
        .filter(|(_, count)| *count > max_segments)
        .collect();
    // Worst first: an operator reading this wants the partition that has been
    // neglected longest at the top, not the alphabetically first one.
    out.sort_by_key(|(_, count)| std::cmp::Reverse(*count));
    out
}

/// Partitions whose `date=` level names a day strictly before `today`.
///
/// The day is handed in rather than read from a clock, so the rule stays
/// replayable and a test can drive it without waiting for midnight.
fn closed_partitions(root: &Path, today: &str) -> Vec<PathBuf> {
    partitions(root)
        .into_iter()
        .filter(|dir| is_closed(dir, today))
        .collect()
}

fn is_closed(dir: &Path, today: &str) -> bool {
    dir.components()
        .filter_map(|c| c.as_os_str().to_str())
        .filter_map(|level| level.strip_prefix("date="))
        // Lexicographic on YYYY-MM-DD is chronological, which is the one
        // thing the partition format buys that a shorter one would not.
        .any(|date| date < today)
}

/// **Segments an interrupted compaction left behind**, in one partition.
///
/// A compaction writes its replacement and syncs it **before** removing
/// anything, so a crash in that window costs a duplicate read and never a
/// loss. This is what that state looks like on disk, and
/// [`compact_partition`] removes it before merging anything — so a resumed
/// compaction finishes the interrupted one rather than merging the duplicate
/// in again.
///
/// **Nesting is not overlap, and only this one is diagnostic.** Two segments
/// sharing a range is ordinary in the archive: twenty-four gaps flushed in one
/// microsecond carry the same time range and are told apart by pid and flush
/// sequence. But *containment* cannot arise that way — a live writer flushes in
/// receipt order and a tape in sequence order, so segments written normally
/// **abut and never contain one another**. Finding one inside another is
/// therefore finding an interruption, in either store.
///
/// Exposed so a watcher can say the partition needs a sweep, in the window
/// between the crash and the sweep that repairs it. A rebuild over an
/// un-repaired partition doubles those rows **silently**: the duplicated
/// payloads keep their original sequences, so nothing downstream overlaps
/// either.
pub fn nested(dir: &Path) -> Vec<PathBuf> {
    superseded(&list_segments(dir))
}

/// [`nested`], from one partition's listing already made.
pub fn nested_in(listed: &[(Cursor, PathBuf)]) -> Vec<PathBuf> {
    superseded(listed)
}

/// Of the segments a wider one contains by range, the ones whose **every row
/// is in that wider segment**: what an interrupted compaction leaves.
///
/// **Containment by range is not duplication.** Measured 2026-09-27: 200 of a
/// live candle partition's 8,668 segments sat inside a wider segment's range,
/// each one `candleSnapshot` page the settle fetched mid-stream, sharing no
/// sequence with the live `candle` segment around it. Removing contained
/// segments on range alone deleted all 200 unmerged on every nightly
/// compaction: a copy of that partition compacted from 402 fetched pages to
/// 202. So a contained segment is removed only when its rows are proven to be
/// in its container, compared whole (arrow's row format), and merged
/// otherwise. A segment that cannot be read is kept: failing to spot a
/// duplicate costs a duplicate read; deleting an unmerged segment costs the
/// rows.
///
/// **Counted, not merely found.** A contained segment holding a row twice is
/// not proven by a container holding it once, and two contained segments
/// sharing a row are not both proven by one copy of it: each proof spends the
/// container's copies it relies on.
///
/// **Only what the contained segments can overlap is decoded.** On the
/// archive a segment's name is its receipt range and the footer carries
/// statistics on receipt time, so the container is read for the union of the
/// contained ranges alone — one late segment inside a compacted day no longer
/// decodes the day. Its rows are kept in arrow's row format, one buffer per
/// batch, and counted by reference into those buffers rather than copied out
/// one allocation per row.
fn proven_duplicates(pairs: Vec<(Cursor, PathBuf, PathBuf)>) -> Vec<PathBuf> {
    use std::collections::{BTreeMap, HashMap};
    let mut by_container: BTreeMap<PathBuf, Vec<(Cursor, PathBuf)>> = BTreeMap::new();
    for (cursor, contained, container) in pairs {
        by_container
            .entry(container)
            .or_default()
            .push((cursor, contained));
    }
    let mut proven = Vec::new();
    for (container, contained) in by_container {
        // A receipt-time window over every contained segment, where their
        // names are receipt times; anything else is read whole.
        let window = contained
            .iter()
            .map(|(cursor, _)| match cursor {
                Cursor::Time {
                    first_micros,
                    last_micros,
                    ..
                } => Some((*first_micros, *last_micros)),
                _ => None,
            })
            .try_fold(None, |acc: Option<(i64, i64)>, range| {
                let (lo, hi) = range?;
                Some(Some(acc.map_or((lo, hi), |(a, b)| (a.min(lo), b.max(hi)))))
            })
            .flatten();
        let held = match window {
            Some((lo, hi)) => read_segment_range(&container, lo, hi.saturating_add(1)),
            None => read_segment(&container),
        };
        let Ok(held) = held else {
            continue;
        };
        let Some(schema) = held.first().map(|b| b.schema()) else {
            continue;
        };
        let fields: Vec<arrow::row::SortField> = schema
            .fields()
            .iter()
            .map(|f| arrow::row::SortField::new(f.data_type().clone()))
            .collect();
        let Ok(converter) = arrow::row::RowConverter::new(fields) else {
            continue;
        };
        let Ok(converted) = held
            .iter()
            .map(|batch| converter.convert_columns(batch.columns()))
            .collect::<Result<Vec<_>, _>>()
        else {
            continue;
        };
        let mut available: HashMap<&[u8], usize> = HashMap::new();
        for rows in &converted {
            for row in rows.iter() {
                *available.entry(row.data()).or_default() += 1;
            }
        }
        for (_, path) in contained {
            let Ok(batches) = read_segment(&path) else {
                continue;
            };
            let Ok(mine) = batches
                .iter()
                .map(|batch| {
                    if batch.schema() == schema {
                        converter.convert_columns(batch.columns())
                    } else {
                        Err(arrow::error::ArrowError::SchemaError(
                            "schema differs".into(),
                        ))
                    }
                })
                .collect::<Result<Vec<_>, _>>()
            else {
                continue;
            };
            let mut needed: HashMap<&[u8], usize> = HashMap::new();
            for rows in &mine {
                for row in rows.iter() {
                    *needed.entry(row.data()).or_default() += 1;
                }
            }
            let held_enough = needed
                .iter()
                .all(|(row, n)| available.get(row).is_some_and(|have| have >= n));
            if held_enough {
                for (row, n) in needed {
                    if let Some(have) = available.get_mut(row) {
                        *have -= n;
                    }
                }
                proven.push(path);
            }
        }
    }
    proven
}

/// Segments a wider segment in the same partition already holds: contained by
/// range, **and** every row proven present in the container
/// ([`proven_duplicates`]).
fn superseded(listed: &[(Cursor, PathBuf)]) -> Vec<PathBuf> {
    proven_duplicates(contained_by_range(listed))
}

/// Each segment a wider one contains by range, with that container.
///
/// An ordered sweep rather than a cross-product: comparing every segment
/// against every other has billions of steps at a day-partition's segment
/// count.
fn contained_by_range(listed: &[(Cursor, PathBuf)]) -> Vec<(Cursor, PathBuf, PathBuf)> {
    // **A container must be seen before what it contains**, or the sweep walks
    // past the narrow one and only catches what follows the wide one.
    //
    // The ordinary listing sorts by `(first, last)` ascending, so `[100,199]`
    // precedes `[100,299]` and escapes. Sorting the LAST position descending
    // puts the widest segment starting at each position first. Done on a copy:
    // every other caller wants the listing in range order.
    let mut ordered: Vec<(Cursor, PathBuf)> = listed.to_vec();
    ordered.sort_by_key(|(c, _)| {
        (
            c.variant(),
            c.first_position(),
            std::cmp::Reverse(c.last_position()),
        )
    });

    let mut doomed = Vec::new();
    let mut widest: Option<(Cursor, PathBuf)> = None;
    for (cursor, path) in &ordered {
        match &widest {
            // **STRICTLY wider, in at least one direction.**
            //
            // `<=` and `>=` alone call an IDENTICAL range contained — and on
            // the archive an identical range is legal and common: twenty-four
            // gaps flushed in one microsecond share `[t, t]` and are told
            // apart by pid and flush sequence. They hold DIFFERENT ROWS.
            //
            // Treating one as superseded removed it **without merging it**,
            // because this runs before the merge — five rows of eight, gone
            // from the record, which is the one store that cannot be rebuilt.
            //
            // The cost of strictness is a corner that stays undetected: a
            // compaction interrupted in a partition whose segments all share
            // one range leaves a replacement with that same range, and this
            // will not see it. That is a duplicate read. **Failing to spot an
            // interruption costs a duplicate; deleting an unmerged segment
            // costs the rows.**
            Some((w, w_path))
                if w.variant() == cursor.variant()
                    && w.first_position() <= cursor.first_position()
                    && w.last_position() >= cursor.last_position()
                    && (w.first_position() < cursor.first_position()
                        || w.last_position() > cursor.last_position())
                    && w_path != path =>
            {
                doomed.push((*cursor, path.clone(), w_path.clone()));
            }
            _ => widest = Some((*cursor, path.clone())),
        }
    }
    doomed
}

/// Stream every input into one replacement, named by a fold over the inputs.
///
/// **A bounded piece of an input at a time** ([`stream_segment`]): each piece
/// is written as it is read, so what a merge holds is a piece and the row
/// group being written, whatever the inputs weigh. Reading an input whole held
/// a closed day of the ledger's order-history answers, 829 MB, to write it
/// (2026-12-04). The rows written, and their order — inputs in listing order,
/// each in file order — are what they were.
///
/// **The replacement states the labels its inputs state.** The first input's,
/// read from its footer with its schema; each later input's are compared with
/// them, whole, as it is opened to be streamed. One that differs ends the
/// merge: the writer is dropped, which removes what it had written, and the
/// set is [`Merged::Mixed`]. Compared whole and not by known keys, so this
/// crate need not know what a label means, and a store that states a new one
/// has it carried.
///
/// Checked while streaming rather than in a pass of its own: a closed day of
/// the archive is tens of thousands of segments, and a second open of each
/// would be paid on every run for a check that almost never fails. A mixed
/// set costs a discarded partial write.
fn merge(dir: &Path, existing: &[(Cursor, PathBuf)], codec: Codec) -> Result<Merged, SegmentError> {
    let Some(merged) = merged_cursor(existing) else {
        return Ok(Merged::Nothing);
    };

    // The schema comes from the first input's footer, before the writer is
    // opened. Every segment in a partition shares one schema; one that did
    // not would be a defect the writer refuses on the first batch.
    let mut writer: Option<(SegmentWriter, Vec<(String, String)>)> = None;
    for (_, path) in existing {
        let pieces = stream_segment(path)?;
        let labels = pieces.segment().labels();
        let writer = match &mut writer {
            Some((_, stated)) if *stated != labels => return Ok(Merged::Mixed),
            Some((writer, _)) => writer,
            None => {
                let opened = {
                    let stated: Vec<(&str, &str)> = labels
                        .iter()
                        .map(|(key, value)| (key.as_str(), value.as_str()))
                        .collect();
                    SegmentWriter::create_labelled(
                        dir,
                        merged,
                        pieces.segment().schema(),
                        codec,
                        &[PRUNE_COLUMN],
                        &stated,
                    )?
                };
                &mut writer.insert((opened, labels)).0
            }
        };
        for piece in pieces {
            writer.write(&piece?)?;
        }
    }
    let Some((writer, _)) = writer.filter(|(writer, _)| writer.rows() > 0) else {
        return Ok(Merged::Nothing);
    };
    let rows = writer.rows();
    Ok(Merged::Written(writer.finish()?, rows))
}

/// The name the replacement takes: the span of everything it holds.
///
/// A fold over the input names, so it is known before a byte is read.
fn merged_cursor(existing: &[(Cursor, PathBuf)]) -> Option<Cursor> {
    let (first, _) = existing.first()?;
    match first {
        Cursor::Time { pid, .. } => {
            let mut lo = i64::MAX;
            let mut hi = i64::MIN;
            for (cursor, _) in existing {
                if let Cursor::Time {
                    first_micros,
                    last_micros,
                    ..
                } = cursor
                {
                    lo = lo.min(*first_micros);
                    hi = hi.max(*last_micros);
                }
            }
            Some(Cursor::Time {
                first_micros: lo,
                last_micros: hi,
                pid: *pid,
                // Zero, deliberately: a compacted segment is not a flush, and
                // reusing a flush counter would make two runs over one
                // partition produce the same name for different content.
                seq: 0,
            })
        }
        Cursor::Block { .. } => {
            let lo = existing.iter().map(|(c, _)| c.first_position()).min()? as u64;
            let hi = existing.iter().map(|(c, _)| c.last_position()).max()? as u64;
            Some(Cursor::Block {
                first: lo,
                last: hi,
            })
        }
        Cursor::Seq { .. } => {
            let lo = existing.iter().map(|(c, _)| c.first_position()).min()? as u64;
            let hi = existing.iter().map(|(c, _)| c.last_position()).max()? as u64;
            Some(Cursor::Seq {
                first: lo,
                last: hi,
            })
        }
    }
}

fn remove(path: &Path) -> Result<(), SegmentError> {
    std::fs::remove_file(path).map_err(|source| SegmentError::Write {
        path: path.to_path_buf(),
        source,
    })
}
