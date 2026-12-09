//! Reading the archive back out, as payloads.
//!
//! **Replay reads the record and never grows it**, and that is held by a type
//! rather than by a field. Everything here comes back as a [`Replayed`], which
//! only this module constructs and which cannot be turned back into a
//! [`Payload`] by anyone else. It is accepted by
//! [`ingest_replayed`](crate::ingest::ingest_replayed), which does not archive,
//! and there is no way to hand it to the entry point that does.
//!
//! The previous form asked a caller to set `origin: Origin::Replay` correctly
//! and had `Archive::append` refuse it. That worked, and it spent the one slot
//! that should have said **how the bytes came to exist** on saying *which route
//! they are taking now* — which is why a payload the system generated had
//! nowhere to say so, and why twenty-four recorded gaps rebuilt as `unparsed`.
//!
//! **Payloads that failed to parse come back like any other.** Filtering an
//! archive by parse success discards exactly the evidence a normalisation
//! defect is diagnosed from; the `failures/` sibling is not read here at all,
//! because those rows *name* payloads rather than being them.
//!
//! # Two prunings, in this order
//!
//! ```text
//!   1. the NAME     t-<first>_<last>_<pid>_<seq> — a window outside that
//!                   range cannot be in the file, and no file is opened
//!
//!   2. the FOOTER   within a segment that could hold it, only the row groups
//!                   whose recv_micros statistics overlap
//! ```
//!
//! The first is a directory listing. The second is why `MAX_ROW_GROUP_ROWS` was
//! measured at all. A day of this venue is tens of thousands of segments, and
//! opening all of them to rebuild an hour is the cost these two exist to avoid.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};

use arrow::array::{Array, BinaryArray, Int64Array, StringArray, UInt64Array};
use galata_wire::Origin;

use crate::record::{ACCOUNT_FP_LABEL, AccountAddress, Payload, PayloadAddress};

/// A payload that came **out of** the record.
///
/// Constructible only here, and openable only by the one path. That is the
/// whole of it: a caller cannot route a replayed payload back into the
/// archiving entry point, because it cannot get the [`Payload`] out.
#[derive(Debug, Clone, PartialEq)]
pub struct Replayed(Payload);

impl Replayed {
    /// What it is about, for a caller deciding whether to ingest it at all.
    pub fn payload(&self) -> &Payload {
        &self.0
    }

    /// The sequence it was stored under.
    pub fn seq(&self) -> u64 {
        self.0.seq
    }

    /// Open it. `pub(crate)` on purpose — see the type's own documentation.
    pub(crate) fn into_payload(self) -> Payload {
        self.0
    }
}

/// Why a replay could not be read.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ReplayError {
    /// A segment would not read.
    #[error(transparent)]
    Segment(#[from] galata_segments::SegmentError),
    /// A segment is not the shape the archive writes.
    #[error("{path}: the archive segment is missing column {column}")]
    Shape {
        /// Which segment.
        path: PathBuf,
        /// Which column.
        column: &'static str,
    },
}

/// Every payload the archive holds, in receipt order.
///
/// Opens every segment under the root. Where a range is known, prefer
/// [`read_range`], which excludes segments from their names before opening
/// anything.
pub fn read_all(root: &Path) -> Result<Vec<Replayed>, ReplayError> {
    read_range(root, None, i64::MIN, i64::MAX)
}

/// The payloads a **half-open** receipt range `[from, to)` holds, in receipt
/// order.
///
/// `scopes` are subtrees under the root — `venue=hyperliquid`, or
/// `venue=hyperliquid/kind=candles` — matched at path-component boundaries, so
/// `venue=h` is not a prefix of `venue=hyperliquid`. `None` reads every scope;
/// an **empty slice reads none**, because a caller that declared nothing asked
/// for nothing.
///
/// **A scoped read lists only its scopes' subtrees** and the folders on the
/// way down to them: another venue, account or kind beside a scope is never
/// listed, let alone opened. A scope that is not a plain path below the root
/// (empty, absolute, beginning with `.`, or holding `..`) reads nothing and
/// lists nothing; the other scopes of the same read are read as usual. A
/// partition inside two scopes is read once.
pub fn read_range(
    root: &Path,
    scopes: Option<&[&str]>,
    from_micros: i64,
    to_micros: i64,
) -> Result<Vec<Replayed>, ReplayError> {
    stream_range(root, scopes, from_micros, to_micros).collect()
}

/// [`read_range`], **one payload at a time**: the same payloads in the same
/// order, without holding the range.
///
/// Reading a range used to decode every segment in it into one `Vec`, then
/// sort it — so memory grew with the range asked for. Here the segments are
/// merged by receipt time, and a segment is opened only when the merge
/// reaches its first receipt (its name says when that is).
///
/// **What is held at once is a piece of each segment overlapping the moment
/// being replayed** — not the range, and not those segments. An open segment
/// is read a piece of at most [`galata_segments::BATCH_BYTES`] at a time, and
/// a row is yielded as soon as nothing unread in its segment can precede it;
/// see [`Replay`] for how that is known. Opening a segment used to decode all
/// of it, so a start's memory followed the record's largest file: a closed
/// day of one account's order-history answers, 829 MB, on 2026-12-04.
///
/// The listing is made up front, so a segment written while this runs is not
/// read, and it covers the scopes' subtrees alone, as [`read_range`] states.
/// An error ends the iteration after it is yielded.
pub fn stream_range(
    root: &Path,
    scopes: Option<&[&str]>,
    from_micros: i64,
    to_micros: i64,
) -> Replay {
    let partitions = partitions_in_range(root, scopes, from_micros, to_micros);
    replay_of(root, partitions, scopes, from_micros, to_micros)
}

/// The replay of `partitions`, those found for `scopes` and the range.
///
/// Apart from the walk that finds them, so the walk can be checked against
/// the one it replaced on the same reading.
fn replay_of(
    root: &Path,
    partitions: Vec<PathBuf>,
    scopes: Option<&[&str]>,
    from_micros: i64,
    to_micros: i64,
) -> Replay {
    let mut pending = Vec::new();
    for partition in partitions {
        // The failure rows NAME payloads; they are not payloads. Replaying them
        // would ingest an error message as though it were a venue frame.
        if partition.ends_with("failures") {
            continue;
        }
        // The walk enters only the scopes' subtrees; this is the last word on
        // what a scope holds, so a walk that strayed could not widen a read.
        if !in_scope(root, &partition, scopes) {
            continue;
        }
        // Read from the path rather than stored twice: a second copy is a
        // second thing that can disagree.
        let kind = kind_of(&partition);
        let level = address_level(&partition);
        let account = account_of(&partition);

        for (cursor, path) in galata_segments::list_segments(&partition) {
            // The name carries the range, so a segment that cannot hold the
            // window is skipped without being opened.
            let first = match cursor {
                galata_segments::Cursor::Time {
                    first_micros,
                    last_micros,
                    ..
                } => {
                    if last_micros < from_micros || first_micros >= to_micros {
                        continue;
                    }
                    first_micros
                }
                // Not named by receipt time: nothing says when its rows
                // start, so it is opened before anything is yielded.
                _ => i64::MIN,
            };
            pending.push(Pending {
                first,
                path,
                level,
                kind: kind.clone(),
                account: account.clone(),
            });
        }
    }
    // Popped from the end: latest first-receipt first in the vector. Stable,
    // so segments sharing a first receipt open in listing order.
    pending.sort_by_key(|p| std::cmp::Reverse(p.first));
    Replay {
        pending,
        open: Vec::new(),
        heap: BinaryHeap::new(),
        from_micros,
        to_micros,
        failed: false,
        tally: Tally::default(),
    }
}

/// A segment listed for a replay and not yet opened.
#[derive(Debug)]
struct Pending {
    first: i64,
    path: PathBuf,
    level: &'static str,
    kind: Option<String>,
    account: Option<(String, String)>,
}

/// The payloads of a receipt range, in receipt order, read as they are
/// reached. See [`stream_range`].
///
/// # What an open segment holds, and why its rows still come out in order
///
/// A segment's rows are yielded by receipt time, then sequence, rows equal in
/// both in file order: what sorting the whole segment gave, which is how it
/// was read before. Almost every segment is already in that order. A few are
/// not — a compacted hour where a fetched answer was flushed a second after a
/// streamed frame it precedes — so order is restored, exactly, without
/// reading ahead:
///
/// - Rows are read a piece at a time and **held** until they can be yielded.
/// - A held row is yielded once no unread row of the segment can precede it.
///   Within the row group being read that is known from the group's receipt
///   and sequence columns, read on their own before its payloads (16 bytes a
///   row); a row group that is one piece needs no such read, its rows are all
///   in hand. For the row groups after it, it is known from the least receipt
///   each one's footer states: a row is yielded only when its receipt is
///   **strictly** earlier than all of them, so a row sharing a receipt with a
///   later group waits for that group.
/// - A row group whose footer states no least receipt rules nothing out
///   ([`galata_segments`]' standing rule: a statistic may only answer "no").
///   Every row before it is held until it is read, and the segment's path is
///   logged. For a segment with no statistics at all that is the segment read
///   whole, as it was before.
///
/// So what is held of a segment in order is one piece; of a segment out of
/// order, one piece and the rows that are out of place. The most payload
/// bytes held at once is counted ([`Replay::most_held_bytes`]) and logged
/// where it passes [`HELD_LOG_BYTES`].
#[derive(Debug)]
pub struct Replay {
    /// Listed and unopened, latest first-receipt first.
    pending: Vec<Pending>,
    /// Each opened segment: what is read of it and not yet yielded.
    open: Vec<Open>,
    /// The next row of each open segment: `(receipt, sequence, segment)`.
    heap: BinaryHeap<Reverse<(i64, u64, usize)>>,
    from_micros: i64,
    to_micros: i64,
    failed: bool,
    tally: Tally,
}

/// Above this many payload bytes held at once, a replay says so in the log,
/// once: a segment is being held that the bounds were meant to keep in
/// pieces — rows far out of receipt order, or row groups stating no bounds.
pub const HELD_LOG_BYTES: usize = 128 * 1024 * 1024;

/// The payload bytes a replay holds: read from a segment and not yet yielded.
#[derive(Debug, Default)]
struct Tally {
    held: usize,
    most: usize,
    logged: bool,
}

impl Tally {
    fn read(&mut self, bytes: usize, path: &Path) {
        self.held += bytes;
        if self.held > self.most {
            self.most = self.held;
            if self.most > HELD_LOG_BYTES && !self.logged {
                self.logged = true;
                tracing::warn!(
                    held_mib = self.most / (1024 * 1024),
                    reading = %path.display(),
                    "a replay holds more of the record than its bounds intend"
                );
            }
        }
    }

    fn yielded(&mut self, bytes: usize) {
        self.held = self.held.saturating_sub(bytes);
    }
}

/// A key no row has: nothing is unread.
const NOTHING_UNREAD: (i64, u64) = (i64::MAX, u64::MAX);

/// One row read from a segment and not yet yielded, ordered by receipt, then
/// sequence, then the order it was read in.
struct Held {
    recv: i64,
    seq: u64,
    order: u64,
    row: Replayed,
}

impl Held {
    fn key(&self) -> (i64, u64, u64) {
        (self.recv, self.seq, self.order)
    }
}

impl PartialEq for Held {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl Eq for Held {}

impl PartialOrd for Held {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Held {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key().cmp(&other.key())
    }
}

/// What is left of an open segment to read.
struct Source {
    pieces: galata_segments::Pieces,
    path: PathBuf,
    level: &'static str,
    kind: Option<String>,
    address: Option<PayloadAddress>,
    /// For each row group still to enter, the least receipt any row group
    /// after it can hold.
    later: VecDeque<i64>,
    /// The row group being read.
    group: Option<usize>,
    /// The least receipt a row group after the one being read can hold.
    beyond: i64,
    /// The least key from each row of the group being read to its end, where
    /// the group is read in more than one piece. Empty otherwise.
    after: Vec<(i64, u64)>,
    /// How many of the group's rows are read.
    at: usize,
}

impl Source {
    /// Start a row group: what follows it, and what its own rows hold.
    fn enter(&mut self, group: usize, from_micros: i64, to_micros: i64) -> Result<(), ReplayError> {
        self.group = Some(group);
        self.at = 0;
        self.beyond = self.later.pop_front().unwrap_or(i64::MAX);
        self.after = if self.pieces.next_group_pieces() > 1 {
            self.keys_after(group, from_micros, to_micros)?
        } else {
            // One piece: once it is read nothing of the group is unread.
            Vec::new()
        };
        Ok(())
    }

    /// For each row of a group, the least `(receipt, sequence)` from it to
    /// the group's end, and [`NOTHING_UNREAD`] after the last. A row outside
    /// the range is never yielded, so it precedes nothing.
    fn keys_after(
        &self,
        group: usize,
        from_micros: i64,
        to_micros: i64,
    ) -> Result<Vec<(i64, u64)>, ReplayError> {
        let shape = |column: &'static str| ReplayError::Shape {
            path: self.path.clone(),
            column,
        };
        let mut keys = Vec::new();
        for batch in self
            .pieces
            .segment()
            .read_group(group, &[galata_segments::PRUNE_COLUMN, "seq"])?
        {
            let recv = batch
                .column_by_name(galata_segments::PRUNE_COLUMN)
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(|| shape("recv_micros"))?;
            let seq = batch
                .column_by_name("seq")
                .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(|| shape("seq"))?;
            for i in 0..batch.num_rows() {
                let at = recv.value(i);
                keys.push(if at < from_micros || at >= to_micros {
                    NOTHING_UNREAD
                } else {
                    (at, seq.value(i))
                });
            }
        }
        keys.push(NOTHING_UNREAD);
        for i in (0..keys.len() - 1).rev() {
            keys[i] = keys[i].min(keys[i + 1]);
        }
        Ok(keys)
    }
}

/// One opened segment of a replay.
#[derive(Default)]
struct Open {
    /// What is left to read; `None` once read to its end.
    source: Option<Source>,
    /// Read, and not yet known to precede everything unread.
    held: BinaryHeap<Reverse<Held>>,
    /// Known to, in the order they are yielded.
    ready: VecDeque<Replayed>,
    /// Rows read so far.
    read: u64,
}

impl std::fmt::Debug for Open {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Open")
            .field("path", &self.source.as_ref().map(|s| &s.path))
            .field("held", &self.held.len())
            .field("ready", &self.ready.len())
            .finish()
    }
}

impl Open {
    /// Read until a row can be yielded, or the segment is read to its end.
    fn advance(
        &mut self,
        from_micros: i64,
        to_micros: i64,
        tally: &mut Tally,
    ) -> Result<(), ReplayError> {
        while self.ready.is_empty() {
            let Some(source) = self.source.as_mut() else {
                break;
            };
            let Some(group) = source.pieces.next_group() else {
                // Read to its end: nothing unread precedes anything held.
                self.source = None;
                while let Some(Reverse(held)) = self.held.pop() {
                    self.ready.push_back(held.row);
                }
                break;
            };
            if source.group != Some(group) {
                source.enter(group, from_micros, to_micros)?;
            }
            let Some(batch) = source.pieces.next() else {
                continue;
            };
            let batch = batch?;
            let rows = payloads_of(
                &batch,
                &source.path,
                source.level,
                source.kind.as_deref(),
                from_micros,
                to_micros,
            )?;
            source.at += batch.num_rows();
            drop(batch);
            for mut row in rows {
                if let Some(address) = &source.address {
                    row.0.address = address.clone();
                }
                tally.read(row.0.payload.len(), &source.path);
                self.held.push(Reverse(Held {
                    recv: row.0.recv_micros,
                    seq: row.0.seq,
                    order: self.read,
                    row,
                }));
                self.read += 1;
            }
            // Yield what nothing unread can precede. Within the group a held
            // row equal to an unread one goes first: it is earlier in the
            // file. Against a later group only the receipt is known, so an
            // equal receipt waits.
            let unread = source
                .after
                .get(source.at)
                .copied()
                .unwrap_or(NOTHING_UNREAD);
            let beyond = source.beyond;
            while let Some(Reverse(next)) = self.held.peek() {
                if (next.recv, next.seq) > unread || next.recv >= beyond {
                    break;
                }
                if let Some(Reverse(next)) = self.held.pop() {
                    self.ready.push_back(next.row);
                }
            }
        }
        Ok(())
    }
}

impl Replay {
    /// The most payload bytes this replay has held at once: rows read from
    /// their segments and not yet yielded. What a caller has been handed is
    /// the caller's.
    pub fn most_held_bytes(&self) -> usize {
        self.tally.most
    }

    fn open_segment(&mut self, segment: Pending) -> Result<(), ReplayError> {
        let file = galata_segments::Segment::open_paged(&segment.path)?;
        // An account's payloads come back addressed to the account, with the
        // fingerprint its segment's footer carries — not flattened to the
        // venue, which would lose whose they were.
        let address = segment.account.as_ref().map(|(venue, alias)| {
            PayloadAddress::Account(AccountAddress {
                venue: venue.clone(),
                account: alias.clone(),
                fingerprint: file.label(ACCOUNT_FP_LABEL).unwrap_or_default(),
            })
        });
        // The row groups the range needs, and for each the least receipt any
        // after it can hold. One that states none can hold anything.
        let groups = file.groups_for_range(self.from_micros, self.to_micros);
        let mut later = VecDeque::with_capacity(groups.len());
        let mut least = i64::MAX;
        let mut unstated = false;
        for group in groups.iter().rev() {
            later.push_front(least);
            let stated = file.int64_min(*group, galata_segments::PRUNE_COLUMN);
            unstated |= stated.is_none();
            // No row before the range is yielded, so none precedes anything.
            least = least.min(stated.map_or(i64::MIN, |at| at.max(self.from_micros)));
        }
        if unstated && groups.len() > 1 {
            tracing::warn!(
                path = %segment.path.display(),
                "a segment's row groups state no receipt bounds: its rows are held until read"
            );
        }
        let mut open = Open {
            source: Some(Source {
                pieces: file.pieces(groups)?,
                path: segment.path,
                level: segment.level,
                kind: segment.kind,
                address,
                later,
                group: None,
                beyond: i64::MAX,
                after: Vec::new(),
                at: 0,
            }),
            ..Open::default()
        };
        open.advance(self.from_micros, self.to_micros, &mut self.tally)?;
        let index = self.open.len();
        if let Some(first) = open.ready.front() {
            self.heap
                .push(Reverse((first.0.recv_micros, first.0.seq, index)));
        }
        self.open.push(open);
        Ok(())
    }
}

impl Iterator for Replay {
    type Item = Result<Replayed, ReplayError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        // Open every segment that could hold a row at or before the earliest
        // row held. A segment's rows all arrive at or after its first receipt,
        // so once the earliest held row is earlier than every unopened
        // segment's start, nothing unopened can come before it.
        while let Some(next) = self.pending.last() {
            let earliest = self.heap.peek().map(|Reverse((recv, _, _))| *recv);
            if earliest.is_some_and(|recv| recv < next.first) {
                break;
            }
            let Some(segment) = self.pending.pop() else {
                break;
            };
            if let Err(error) = self.open_segment(segment) {
                self.failed = true;
                return Some(Err(error));
            }
        }
        let Reverse((_, _, index)) = self.heap.pop()?;
        let open = &mut self.open[index];
        let row = open.ready.pop_front()?;
        self.tally.yielded(row.0.payload.len());
        if let Err(error) = open.advance(self.from_micros, self.to_micros, &mut self.tally) {
            self.failed = true;
            return Some(Err(error));
        }
        match open.ready.front() {
            Some(next) => self
                .heap
                .push(Reverse((next.0.recv_micros, next.0.seq, index))),
            // Done with this segment: give its memory and its file back now.
            None => *open = Open::default(),
        }
        Some(Ok(row))
    }
}

/// The receipt days the archive holds in scope and in `[from, to)`, as the
/// midnight each starts at, oldest first.
///
/// For a reader that goes **a day at a time**: stepping through the range
/// instead would visit every empty day of an open-ended one. Scopes are
/// followed as [`read_range`] follows them: only their subtrees are listed,
/// and a scope that is not a plain path below the root finds no day.
pub fn receipt_days(
    root: &Path,
    scopes: Option<&[&str]>,
    from_micros: i64,
    to_micros: i64,
) -> Vec<i64> {
    let partitions = partitions_in_range(root, scopes, from_micros, to_micros);
    days_of(root, partitions, scopes)
}

/// The receipt days of `partitions`, those found for `scopes`. Apart from the
/// walk for the reason [`replay_of`] is.
fn days_of(root: &Path, partitions: Vec<PathBuf>, scopes: Option<&[&str]>) -> Vec<i64> {
    let mut days: Vec<i64> = partitions
        .into_iter()
        .filter(|p| !p.ends_with("failures") && in_scope(root, p, scopes))
        .filter_map(|p| {
            p.components().rev().find_map(|c| {
                c.as_os_str()
                    .to_str()?
                    .strip_prefix("date=")
                    .and_then(crate::calendar::midnight_of)
            })
        })
        .collect();
    days.sort_unstable();
    days.dedup();
    days
}

fn payloads_of(
    batch: &arrow::record_batch::RecordBatch,
    path: &Path,
    level: &'static str,
    kind: Option<&str>,
    from_micros: i64,
    to_micros: i64,
) -> Result<Vec<Replayed>, ReplayError> {
    let shape = |column: &'static str| ReplayError::Shape {
        path: path.to_path_buf(),
        column,
    };
    let get = |name: &'static str| batch.column_by_name(name).ok_or_else(|| shape(name));

    let seq = get("seq")?
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| shape("seq"))?;
    let recv = get("recv_micros")?
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| shape("recv_micros"))?;
    let address = strings(get(level)?, path, level)?;
    let channel = strings(get("channel")?, path, "channel")?;
    let symbol = strings(get("symbol")?, path, "symbol")?;
    let payload = get("payload")?
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| shape("payload"))?;

    // The stored origin, read back rather than overwritten. It says how the
    // bytes came to exist, which is what the one path routes on — a generated
    // payload is decoded, a venue's frame is normalised.
    let origin = strings(get("origin")?, path, "origin")?;
    let mut out = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let recv_micros = recv.value(i);
        // The footer pruned whole row groups; this drops the rows inside a
        // group that straddles the edge.
        if recv_micros < from_micros || recv_micros >= to_micros {
            continue;
        }
        let value = address.value(i).to_string();
        out.push(Replayed(Payload {
            seq: seq.value(i),
            recv_micros,
            address: match level {
                "market" => PayloadAddress::Market(value),
                _ => PayloadAddress::Venue(value),
            },
            channel: channel.value(i).to_string(),
            kind: kind
                .map(str::to_string)
                .unwrap_or_else(|| channel.value(i).to_string()),
            symbol: (!symbol.is_null(i)).then(|| symbol.value(i).to_string()),
            origin: match origin.value(i) {
                "fetched" => Origin::Fetched,
                "generated" => Origin::Generated,
                // Anything else, including a discriminator written by a build
                // this one does not know, is treated as a venue's own bytes.
                // That is the conservative reading: it goes to the adapter,
                // which reports it unparsed rather than decoding it as
                // something it is not.
                _ => Origin::Streamed,
            },
            payload: payload.value(i).to_vec(),
        }));
    }
    Ok(out)
}

fn strings<'a>(
    array: &'a dyn Array,
    path: &Path,
    column: &'static str,
) -> Result<&'a StringArray, ReplayError> {
    array
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| ReplayError::Shape {
            path: path.to_path_buf(),
            column,
        })
}

/// The partitions that could hold a receipt range, **without descending into
/// the ones that cannot**.
///
/// `galata_segments::partitions` reads every directory entry under the root to
/// decide which directories hold segments — which for a day of this venue is
/// tens of thousands of file names, **measured at 25 seconds** to conclude
/// there was nothing to rebuild for an empty date.
///
/// The archive writes `date=YYYY-MM-DD` and that is a UTC day, so a directory
/// whose day cannot overlap the range is skipped before it is opened. The
/// knowledge lives here rather than in `galata-segments` because it is a fact
/// about **this store's layout**, and a segment store that knew one caller's
/// partitioning scheme would be wrong for the next.
///
/// **A scoped walk lists only its scopes' subtrees** (`scope-replay-to-its-
/// subtree`): a folder is entered only where it lies on the way down to a
/// scope or inside one. It used to list the whole root and let the scope drop
/// what it found afterwards, and over a shared folder every entry listed is a
/// file the host holds open: the derive-xyz ledger, publishing every second,
/// held 80,233 of Hyperliquid's on 2026-12-09, 78,446 of them already removed.
/// A scope is a path of components and nothing more, so the walk still knows
/// no layout. Scopes that are not plain paths below the root are dropped
/// ([`scope_paths`]); where scopes were given and none is left, nothing is
/// listed at all.
fn partitions_in_range(
    root: &Path,
    scopes: Option<&[&str]>,
    from_micros: i64,
    to_micros: i64,
) -> Vec<PathBuf> {
    let scopes = scope_paths(scopes);
    if scopes.as_ref().is_some_and(Vec::is_empty) {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut below = Vec::new();
    walk(
        root,
        &mut below,
        scopes.as_deref(),
        from_micros,
        to_micros,
        &mut out,
    );
    out.sort();
    out
}

/// Each scope's components, or `None` where no scope was given.
///
/// **A scope is a plain path below the root or it is nothing.** One that is
/// empty, absolute, or holds `.` or `..` as a component (a `.` inside a path
/// is dropped by the reading itself) names no subtree: it never matched one,
/// and it is dropped here rather than followed. Two scopes alike are one.
fn scope_paths(scopes: Option<&[&str]>) -> Option<Vec<Vec<OsString>>> {
    let mut paths: Vec<Vec<OsString>> = scopes?
        .iter()
        .filter_map(|scope| {
            let parts = Path::new(scope)
                .components()
                .map(|c| match c {
                    Component::Normal(name) => Some(name.to_os_string()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            (!parts.is_empty()).then_some(parts)
        })
        .collect();
    paths.sort();
    paths.dedup();
    Some(paths)
}

/// Whether a folder `below` the root is to be entered: it lies on the way down
/// to a scope, or inside one. Every folder is, where no scope was given.
fn enters(below: &[OsString], scopes: Option<&[Vec<OsString>]>) -> bool {
    scopes.is_none_or(|scopes| {
        scopes
            .iter()
            .any(|scope| scope.starts_with(below) || below.starts_with(scope))
    })
}

/// Whether a folder `below` the root lies inside a scope.
fn inside(below: &[OsString], scopes: Option<&[Vec<OsString>]>) -> bool {
    scopes.is_none_or(|scopes| scopes.iter().any(|scope| below.starts_with(scope)))
}

/// `dir` is `below` the root by those components.
fn walk(
    dir: &Path,
    below: &mut Vec<OsString>,
    scopes: Option<&[Vec<OsString>]>,
    from_micros: i64,
    to_micros: i64,
    out: &mut Vec<PathBuf>,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    #[cfg(test)]
    listing::record(dir);
    let mut has_segments = false;
    for entry in entries.filter_map(|e| e.ok()) {
        let is_dir = entry
            .file_type()
            .map(|t| t.is_dir() || (t.is_symlink() && entry.path().is_dir()))
            .unwrap_or(false);
        if is_dir {
            below.push(entry.file_name());
            let path = entry.path();
            if enters(below, scopes) && covers(&path, from_micros, to_micros) {
                walk(&path, below, scopes, from_micros, to_micros, out);
            }
            below.pop();
        } else if !has_segments
            && entry
                .file_name()
                .to_str()
                .is_some_and(|n| galata_segments::Cursor::parse(n).is_some())
        {
            // One is enough to know this is a partition. The names are read
            // again by `list_segments`, and reading them twice to count them
            // is the other half of the same waste.
            has_segments = true;
        }
    }
    if has_segments && inside(below, scopes) {
        out.push(dir.to_path_buf());
    }
}

/// Every folder the walk lists, **in test builds only**: what a scoped read
/// touched is the behaviour under test, and a folder it could not read would
/// pass a test that only looked for a failure. Each test reads the folders
/// under its own root, so tests running together do not see each other's.
#[cfg(test)]
pub(crate) mod listing {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    static LISTED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

    pub(super) fn record(dir: &Path) {
        LISTED
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(dir.to_path_buf());
    }

    /// The folders listed under `root`, the root included, in listing order.
    pub(crate) fn under(root: &Path) -> Vec<PathBuf> {
        LISTED
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|p| p.starts_with(root))
            .cloned()
            .collect()
    }
}

/// Whether a directory's own day can overlap the range.
///
/// **Only a `date=` component answers this.** Anything else — `venue=`,
/// `kind=`, or a directory nobody planned — is descended into, because a
/// pruning that guessed would skip data.
fn covers(path: &Path, from_micros: i64, to_micros: i64) -> bool {
    const DAY: i64 = 86_400_000_000;
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return true;
    };
    let Some(date) = name.strip_prefix("date=") else {
        return true;
    };
    let Some(midnight) = crate::calendar::midnight_of(date) else {
        // A directory named `date=` something that is not a date. Descended
        // into rather than skipped: `check_layout` reports it, and a reader
        // that silently dropped it would make a malformed partition look empty.
        return true;
    };
    midnight < to_micros && midnight.saturating_add(DAY) > from_micros
}

/// A scope names a subtree **at component boundaries**.
fn in_scope(root: &Path, partition: &Path, scopes: Option<&[&str]>) -> bool {
    let Some(scopes) = scopes else {
        return true;
    };
    let Ok(relative) = partition.strip_prefix(root) else {
        return false;
    };
    let relative: Vec<_> = relative.components().collect();
    scopes.iter().any(|scope| {
        let wanted: Vec<_> = Path::new(scope).components().collect();
        !wanted.is_empty() && relative.starts_with(&wanted)
    })
}

/// Which column carries the address, read from the partition rather than
/// guessed at.
fn address_level(partition: &Path) -> &'static str {
    partition
        .components()
        .filter_map(|c| c.as_os_str().to_str())
        .find_map(|c| c.starts_with("market=").then_some("market"))
        .unwrap_or("venue")
}

/// `(venue, alias)` where a partition sits under `venue=<v>/account=<alias>/`.
fn account_of(partition: &Path) -> Option<(String, String)> {
    let parts: Vec<&str> = partition
        .components()
        .filter_map(|c| c.as_os_str().to_str())
        .collect();
    parts.windows(2).find_map(|pair| {
        let venue = pair[0].strip_prefix("venue=")?;
        let alias = pair[1].strip_prefix("account=")?;
        Some((venue.to_string(), alias.to_string()))
    })
}

fn kind_of(partition: &Path) -> Option<String> {
    partition
        .components()
        .filter_map(|c| c.as_os_str().to_str())
        .find_map(|c| c.strip_prefix("kind=").map(str::to_string))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::Archive;

    const DAY: i64 = 86_400_000_000;

    fn payload(seq: u64, recv: i64, kind: &str, symbol: &str) -> Payload {
        Payload {
            seq,
            recv_micros: recv,
            address: PayloadAddress::Venue("hyperliquid".into()),
            channel: "bbo".into(),
            kind: kind.into(),
            symbol: Some(symbol.into()),
            origin: Origin::Streamed,
            payload: format!(r#"{{"seq":{seq}}}"#).into_bytes(),
        }
    }

    fn written(root: &Path, rows: Vec<Payload>) {
        let mut archive = Archive::open(root);
        for row in rows {
            archive.append(row).unwrap();
        }
        archive.flush().unwrap();
    }

    #[test]
    fn a_stream_merges_overlapping_segments_into_receipt_order() {
        // Segments of two partitions, overlapping in receipt time: a stream
        // gives exactly what reading everything and sorting gave.
        let dir = tempfile::tempdir().unwrap();
        written(
            dir.path(),
            vec![
                payload(1, DAY + 10, "quotes", "BTC"),
                payload(4, DAY + 30, "quotes", "BTC"),
            ],
        );
        written(
            dir.path(),
            vec![
                payload(2, DAY + 20, "trades", "BTC"),
                payload(6, DAY + 40, "trades", "BTC"),
            ],
        );
        written(
            dir.path(),
            vec![
                payload(3, DAY + 25, "quotes", "ETH"),
                payload(7, DAY + 50, "quotes", "ETH"),
            ],
        );
        let order: Vec<u64> = stream_range(dir.path(), None, i64::MIN, i64::MAX)
            .map(|r| r.unwrap().seq())
            .collect();
        assert_eq!(order, vec![1, 2, 3, 4, 6, 7]);
    }

    const MIB: usize = 1 << 20;

    /// A payload of `width` bytes, its own, of one kind.
    fn wide(seq: u64, recv: i64, kind: &str, width: usize) -> Payload {
        let mut row = payload(seq, recv, kind, "BTC");
        row.payload = format!(r#"{{"seq":{seq}}},"#)
            .bytes()
            .cycle()
            .take(width)
            .collect();
        row
    }

    /// One segment holding exactly these rows, **in this order**, under the
    /// day every fixture here is in. `prune_on` as the record writes it, or
    /// empty for a segment that states no bounds.
    fn segment(root: &Path, number: u64, rows: &[Payload], prune_on: &[&str]) -> PathBuf {
        let dir = root.join(format!(
            "venue=hyperliquid/kind={}/date=1970-01-02",
            rows[0].kind
        ));
        let batch = crate::record::payload_batch(rows).unwrap();
        let cursor = galata_segments::Cursor::Time {
            first_micros: rows.iter().map(|r| r.recv_micros).min().unwrap(),
            last_micros: rows.iter().map(|r| r.recv_micros).max().unwrap(),
            pid: 1,
            seq: number,
        };
        galata_segments::write_segment_pruned(
            &dir,
            cursor,
            &batch,
            galata_segments::Codec::Zstd,
            prune_on,
        )
        .unwrap()
    }

    const BOUNDS: &[&str] = &[galata_segments::PRUNE_COLUMN];

    /// What reading each segment whole and sorting it gave, which is how a
    /// replay read before it read in pieces: every segment's rows in the
    /// range, by receipt then sequence, equal rows in the order the segments
    /// open (by first receipt, then as given) and then in file order.
    fn sorted_whole(segments: &[&[Payload]], from: i64, to: i64) -> Vec<Payload> {
        let mut opened: Vec<&[Payload]> = segments.to_vec();
        opened.sort_by_key(|rows| rows.iter().map(|r| r.recv_micros).min());
        let mut rows: Vec<Payload> = opened
            .into_iter()
            .flatten()
            .filter(|r| r.recv_micros >= from && r.recv_micros < to)
            .cloned()
            .collect();
        rows.sort_by_key(|r| (r.recv_micros, r.seq));
        rows
    }

    fn replayed(replay: &mut Replay) -> Vec<Payload> {
        replay.map(|r| r.unwrap().into_payload()).collect()
    }

    /// Sequences only, for a failure a person can read.
    fn seqs(rows: &[Payload]) -> Vec<u64> {
        rows.iter().map(|r| r.seq).collect()
    }

    #[test]
    fn two_day_long_segments_of_two_kinds_merge_as_they_did_read_whole() {
        // A day of answers of a megabyte each, 60 MB in two row groups and
        // many pieces, and a day of short frames over the same hours.
        let dir = tempfile::tempdir().unwrap();
        let answers: Vec<Payload> = (0..60)
            .map(|i| wide(1_000 + i, DAY + i as i64 * 1_000, "answers", MIB))
            .collect();
        let frames: Vec<Payload> = (0..3_000)
            .map(|i| wide(i, DAY + i as i64 * 20 + 7, "frames", 150))
            .collect();
        let path = segment(dir.path(), 1, &answers, BOUNDS);
        segment(dir.path(), 2, &frames, BOUNDS);
        assert!(galata_segments::Segment::open(&path).unwrap().row_groups() > 1);

        let mut replay = stream_range(dir.path(), None, i64::MIN, i64::MAX);
        let got = replayed(&mut replay);
        let want = sorted_whole(&[&answers, &frames], i64::MIN, i64::MAX);
        assert_eq!(seqs(&got), seqs(&want));
        assert!(got == want, "the same payloads, whole");
        // And read_range, which collects, is the same read.
        let collected: Vec<Payload> = read_range(dir.path(), None, i64::MIN, i64::MAX)
            .unwrap()
            .into_iter()
            .map(Replayed::into_payload)
            .collect();
        assert!(collected == want);
    }

    #[test]
    fn rows_out_of_receipt_order_in_a_segment_come_out_in_order() {
        // A compacted segment in which a fetched answer was written after a
        // streamed frame it precedes, here and there: within a piece, across
        // two pieces, and across the two row groups.
        let dir = tempfile::tempdir().unwrap();
        let mut answers: Vec<Payload> = (0..60)
            .map(|i| wide(i, DAY + i as i64 * 1_000, "answers", MIB))
            .collect();
        let path = segment(dir.path(), 1, &answers, BOUNDS);
        let file = galata_segments::Segment::open(&path).unwrap();
        let first_group = file.rows_in(0);
        assert!(file.row_groups() == 2 && first_group > 12);
        std::fs::remove_file(&path).unwrap();
        for at in [2, 6, 7, 20, first_group - 1] {
            answers.swap(at, at + 1);
        }
        // And one row a long way late: the earliest of all, written last.
        answers.push(wide(999, DAY - 5, "answers", MIB));
        let path = segment(dir.path(), 1, &answers, BOUNDS);
        assert_eq!(
            galata_segments::Segment::open(&path).unwrap().rows_in(0),
            first_group
        );

        let mut replay = stream_range(dir.path(), None, i64::MIN, i64::MAX);
        let got = replayed(&mut replay);
        let want = sorted_whole(&[&answers], i64::MIN, i64::MAX);
        assert_eq!(seqs(&got), seqs(&want));
        assert_eq!(got[0].seq, 999);
        assert!(got == want);
    }

    #[test]
    fn a_few_rows_out_of_place_hold_a_few_rows() {
        // The same disorder without the row that is a whole segment late:
        // what is held is a piece and the rows out of place, not the segment.
        let dir = tempfile::tempdir().unwrap();
        let mut answers: Vec<Payload> = (0..60)
            .map(|i| wide(i, DAY + i as i64 * 1_000, "answers", MIB))
            .collect();
        for at in [2, 6, 7, 20, 30, 31, 45] {
            answers.swap(at, at + 1);
        }
        segment(dir.path(), 1, &answers, BOUNDS);
        let mut replay = stream_range(dir.path(), None, i64::MIN, i64::MAX);
        let got = replayed(&mut replay);
        assert!(got == sorted_whole(&[&answers], i64::MIN, i64::MAX));
        let held = replay.most_held_bytes();
        assert!(
            held <= galata_segments::BATCH_BYTES + 3 * MIB,
            "{} MiB held of 60",
            held / MIB
        );
    }

    #[test]
    fn rows_sharing_a_receipt_across_row_groups_come_out_by_sequence() {
        // The last rows of one row group and the first of the next were
        // received in the same microsecond, the later group's with the lower
        // sequences: the footer says only that the next group starts at that
        // receipt, so the rows wait for it.
        let dir = tempfile::tempdir().unwrap();
        let probe: Vec<Payload> = (0..60)
            .map(|i| wide(i, DAY + i as i64, "answers", MIB))
            .collect();
        let path = segment(dir.path(), 1, &probe, BOUNDS);
        let first_group = galata_segments::Segment::open(&path).unwrap().rows_in(0);
        std::fs::remove_file(&path).unwrap();

        let shared = DAY + 5_000;
        let answers: Vec<Payload> = (0..60)
            .map(|i| {
                let near = (first_group - 3..first_group + 3).contains(&i);
                let (seq, recv) = if near {
                    // Six rows at one receipt, sequences descending.
                    (500 - i as u64, shared)
                } else if i < first_group {
                    (i as u64, DAY + i as i64)
                } else {
                    (i as u64, DAY + 10_000 + i as i64)
                };
                wide(seq, recv, "answers", MIB)
            })
            .collect();
        segment(dir.path(), 1, &answers, BOUNDS);

        let mut replay = stream_range(dir.path(), None, i64::MIN, i64::MAX);
        let got = replayed(&mut replay);
        let want = sorted_whole(&[&answers], i64::MIN, i64::MAX);
        assert_eq!(seqs(&got), seqs(&want));
        assert!(got == want);
    }

    #[test]
    fn a_range_that_starts_and_ends_inside_segments_is_the_range_read_whole() {
        let dir = tempfile::tempdir().unwrap();
        let mut answers: Vec<Payload> = (0..60)
            .map(|i| wide(1_000 + i, DAY + i as i64 * 1_000, "answers", MIB))
            .collect();
        answers.swap(10, 11);
        answers.swap(40, 41);
        let frames: Vec<Payload> = (0..3_000)
            .map(|i| wide(i, DAY + i as i64 * 20 + 7, "frames", 150))
            .collect();
        segment(dir.path(), 1, &answers, BOUNDS);
        segment(dir.path(), 2, &frames, BOUNDS);

        for (from, to) in [
            (DAY + 9_500, DAY + 41_500),
            (DAY + 10_000, DAY + 11_000),
            (DAY + 11_000, DAY + 11_001),
            (DAY + 58_000, DAY + 900_000),
            (DAY - 50, DAY + 1),
            (DAY + 70_000, DAY + 80_000),
        ] {
            let mut replay = stream_range(dir.path(), None, from, to);
            let got = replayed(&mut replay);
            let want = sorted_whole(&[&answers, &frames], from, to);
            assert_eq!(seqs(&got), seqs(&want), "{from}..{to}");
            assert!(got == want, "{from}..{to}");
        }
    }

    #[test]
    fn a_segment_that_states_no_bounds_still_comes_out_in_receipt_order() {
        // No statistics at all, and its row groups out of order with each
        // other: nothing can be ruled out, so nothing is yielded early.
        let dir = tempfile::tempdir().unwrap();
        let answers: Vec<Payload> = (0..60)
            .map(|i| wide(i, DAY + (59 - i as i64) * 1_000, "answers", MIB))
            .collect();
        let path = segment(dir.path(), 1, &answers, &[]);
        let file = galata_segments::Segment::open(&path).unwrap();
        assert!(file.row_groups() > 1);
        assert_eq!(file.int64_min(0, galata_segments::PRUNE_COLUMN), None);

        let mut replay = stream_range(dir.path(), None, i64::MIN, i64::MAX);
        let got = replayed(&mut replay);
        let want = sorted_whole(&[&answers], i64::MIN, i64::MAX);
        assert_eq!(seqs(&got), seqs(&want));
        assert!(got == want);
        // Held whole, as it was before: there was no other way to be right.
        assert!(replay.most_held_bytes() >= 59 * MIB);
    }

    #[test]
    fn two_overlapping_segments_of_large_payloads_hold_a_piece_of_each() {
        // Two kinds folded into a segment each over the same day, 60 MB
        // apiece: what the replay holds is a piece of each, not either.
        let dir = tempfile::tempdir().unwrap();
        let one: Vec<Payload> = (0..60)
            .map(|i| wide(i, DAY + i as i64 * 1_000, "answers", MIB))
            .collect();
        let other: Vec<Payload> = (0..60)
            .map(|i| wide(100 + i, DAY + i as i64 * 1_000 + 500, "history", MIB))
            .collect();
        segment(dir.path(), 1, &one, BOUNDS);
        segment(dir.path(), 2, &other, BOUNDS);

        let mut replay = stream_range(dir.path(), None, i64::MIN, i64::MAX);
        let mut rows = 0;
        let mut last = (i64::MIN, 0);
        for row in replay.by_ref() {
            let row = row.unwrap();
            let key = (row.payload().recv_micros, row.seq());
            assert!(key > last);
            last = key;
            rows += 1;
        }
        assert_eq!(rows, 120);
        let held = replay.most_held_bytes();
        assert!(held > 0);
        assert!(
            held <= 2 * galata_segments::BATCH_BYTES + 2 * MIB,
            "{} MiB held of 120",
            held / MIB
        );
    }

    #[test]
    fn a_stream_opens_a_segment_only_when_the_merge_reaches_it() {
        // A day's replay holds the segments overlapping the moment being
        // replayed, not the day: the one ten days on is not opened to yield
        // the first row.
        let dir = tempfile::tempdir().unwrap();
        written(dir.path(), vec![payload(1, DAY, "quotes", "BTC")]);
        written(dir.path(), vec![payload(2, 10 * DAY, "quotes", "BTC")]);
        let mut replay = stream_range(dir.path(), None, i64::MIN, i64::MAX);
        assert_eq!(replay.next().unwrap().unwrap().seq(), 1);
        assert_eq!(replay.open.len(), 1, "the later segment is still unopened");
        assert_eq!(replay.next().unwrap().unwrap().seq(), 2);
        assert!(replay.next().is_none());
    }

    #[test]
    fn a_replayed_payload_keeps_the_origin_the_record_stored() {
        // Read back rather than overwritten. It says how the bytes came to
        // exist, which is what the one path routes on — and the route itself is
        // a type, not a field, so nothing is lost by keeping the fact.
        let dir = tempfile::tempdir().unwrap();
        written(dir.path(), vec![payload(1, DAY, "quotes", "BTC")]);

        let back = read_all(dir.path()).unwrap();
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].payload().origin, Origin::Streamed);
    }

    #[test]
    fn a_generated_payload_comes_back_as_generated() {
        // Which is how the one path knows to DECODE it rather than hand it to a
        // venue adapter that would rightly refuse it.
        let dir = tempfile::tempdir().unwrap();
        let mut p = payload(1, DAY, "gaps", "BTC");
        p.origin = Origin::Generated;
        written(dir.path(), vec![p]);

        let back = read_all(dir.path()).unwrap();
        assert_eq!(back[0].payload().origin, Origin::Generated);
    }

    #[test]
    fn a_replayed_payload_keeps_its_sequence_and_its_bytes() {
        let dir = tempfile::tempdir().unwrap();
        written(
            dir.path(),
            vec![
                payload(7, DAY, "quotes", "BTC"),
                payload(9, DAY + 1, "trades", "ETH"),
            ],
        );

        let back = read_all(dir.path()).unwrap();
        assert_eq!(back.len(), 2);
        // Receipt order, which is the order capture produced them in.
        assert_eq!(back[0].seq(), 7);
        assert_eq!(back[1].seq(), 9);
        assert_eq!(back[0].payload().payload, br#"{"seq":7}"#.to_vec());
        assert_eq!(back[1].payload().symbol.as_deref(), Some("ETH"));
        assert_eq!(back[1].payload().kind, "trades");
    }

    #[test]
    fn an_accounts_payload_comes_back_addressed_to_the_account() {
        let dir = tempfile::tempdir().unwrap();
        let mut archive = Archive::open(dir.path());
        let address = PayloadAddress::Account(AccountAddress {
            venue: "hyperliquid".into(),
            account: "acct".into(),
            fingerprint: "0123456789abcdef".into(),
        });
        archive
            .append(Payload {
                address: address.clone(),
                origin: Origin::Fetched,
                ..payload(1, DAY, "margin", "BTC")
            })
            .unwrap();
        let back = read_all(dir.path()).unwrap();
        assert_eq!(back.len(), 1);
        assert_eq!(
            back[0].payload().address,
            address,
            "the account and its fingerprint"
        );
    }

    #[test]
    fn a_failure_row_is_not_replayed_as_a_payload() {
        // Those rows NAME payloads; they are not payloads. Replaying one would
        // ingest an error message as though it were a venue frame.
        let dir = tempfile::tempdir().unwrap();
        let mut archive = Archive::open(dir.path());
        archive.append(payload(1, DAY, "quotes", "BTC")).unwrap();
        archive.append_failure(crate::record::Failure {
            seq: 1,
            recv_micros: DAY,
            venue: "hyperliquid".into(),
            account: None,
            channel: "bbo".into(),
            kind: "quotes".into(),
            error: "nope".into(),
        });
        archive.flush().unwrap();

        let back = read_all(dir.path()).unwrap();
        assert_eq!(back.len(), 1, "the failure row came back as a payload");
        assert_eq!(back[0].payload().payload, br#"{"seq":1}"#.to_vec());
    }

    #[test]
    fn a_range_excludes_what_lies_outside_it() {
        let dir = tempfile::tempdir().unwrap();
        // Three flushes, so three segments with three distinct name ranges.
        for (seq, recv) in [(1u64, 10 * DAY), (2, 20 * DAY), (3, 30 * DAY)] {
            written(dir.path(), vec![payload(seq, recv, "quotes", "BTC")]);
        }

        let middle = read_range(dir.path(), None, 15 * DAY, 25 * DAY).unwrap();
        assert_eq!(middle.len(), 1);
        assert_eq!(middle[0].seq(), 2);

        // Half-open: the row exactly at `to` is excluded, the one at `from` is
        // not.
        assert_eq!(
            read_range(dir.path(), None, 20 * DAY, 20 * DAY + 1)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            read_range(dir.path(), None, 20 * DAY + 1, 30 * DAY)
                .unwrap()
                .len(),
            0
        );
    }

    #[test]
    fn a_scope_names_a_subtree_at_component_boundaries() {
        // `venue=h` is not a prefix of `venue=hyperliquid`.
        let dir = tempfile::tempdir().unwrap();
        written(
            dir.path(),
            vec![
                payload(1, DAY, "quotes", "BTC"),
                payload(2, DAY + 1, "trades", "BTC"),
            ],
        );

        assert_eq!(
            read_range(dir.path(), None, i64::MIN, i64::MAX)
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            read_range(
                dir.path(),
                Some(&["venue=hyperliquid/kind=quotes"]),
                i64::MIN,
                i64::MAX
            )
            .unwrap()
            .len(),
            1
        );
        assert_eq!(
            read_range(dir.path(), Some(&["venue=h"]), i64::MIN, i64::MAX)
                .unwrap()
                .len(),
            0,
            "a partial component is not a scope"
        );
    }

    #[test]
    fn a_caller_that_declared_nothing_asked_for_nothing() {
        let dir = tempfile::tempdir().unwrap();
        written(dir.path(), vec![payload(1, DAY, "quotes", "BTC")]);
        assert_eq!(
            read_range(dir.path(), Some(&[]), i64::MIN, i64::MAX)
                .unwrap()
                .len(),
            0
        );
    }

    #[test]
    fn the_kind_comes_from_the_path_and_not_from_a_second_copy() {
        // A second copy is a second thing that can disagree.
        let dir = tempfile::tempdir().unwrap();
        written(dir.path(), vec![payload(1, DAY, "candles", "BTC")]);
        assert_eq!(read_all(dir.path()).unwrap()[0].payload().kind, "candles");
    }

    #[test]
    fn a_date_partition_outside_the_range_is_never_opened() {
        // Measured at 25 seconds to conclude "nothing to rebuild" over a
        // 17,000-segment tree, because the walk read every file name first.
        let dir = tempfile::tempdir().unwrap();
        for (seq, recv) in [(1u64, 10 * DAY), (2, 20 * DAY)] {
            written(dir.path(), vec![payload(seq, recv, "quotes", "BTC")]);
        }

        let all = partitions_in_range(dir.path(), None, i64::MIN, i64::MAX);
        assert_eq!(all.len(), 2, "both days are partitions");

        let one = partitions_in_range(dir.path(), None, 20 * DAY, 21 * DAY);
        assert_eq!(one.len(), 1);
        assert!(
            one[0]
                .to_string_lossy()
                .contains(&crate::calendar::date_of(20 * DAY))
        );

        assert!(partitions_in_range(dir.path(), None, 500 * DAY, 501 * DAY).is_empty());
    }

    #[test]
    fn a_day_that_straddles_the_edge_is_kept() {
        // The range is half-open and the day is a whole one, so a range ending
        // one microsecond into a day still needs that day.
        let dir = tempfile::tempdir().unwrap();
        written(dir.path(), vec![payload(1, 20 * DAY + 5, "quotes", "BTC")]);
        assert_eq!(
            partitions_in_range(dir.path(), None, 19 * DAY, 20 * DAY + 1).len(),
            1
        );
        assert_eq!(
            partitions_in_range(dir.path(), None, 19 * DAY, 20 * DAY).len(),
            0
        );
    }

    #[test]
    fn a_partition_level_that_is_not_a_date_is_always_descended_into() {
        // A pruning that guessed would skip data.
        let dir = tempfile::tempdir().unwrap();
        written(dir.path(), vec![payload(1, 20 * DAY, "quotes", "BTC")]);
        let found = partitions_in_range(dir.path(), None, 20 * DAY, 21 * DAY);
        assert_eq!(found.len(), 1);
        assert!(found[0].to_string_lossy().contains("venue=hyperliquid"));
        assert!(found[0].to_string_lossy().contains("kind=quotes"));
    }

    // ---- scope-replay-to-its-subtree -------------------------------------

    /// **The walk this change replaced**, kept as the reference: every folder
    /// under the root entered, `date=` folders outside the range skipped, and
    /// the scope applied to what was found, by [`replay_of`] and [`days_of`].
    fn reference_partitions(root: &Path, from: i64, to: i64) -> Vec<PathBuf> {
        fn walk(dir: &Path, from: i64, to: i64, out: &mut Vec<PathBuf>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            let mut has_segments = false;
            for entry in entries.filter_map(|e| e.ok()) {
                let is_dir = entry
                    .file_type()
                    .map(|t| t.is_dir() || (t.is_symlink() && entry.path().is_dir()))
                    .unwrap_or(false);
                if is_dir {
                    let path = entry.path();
                    if covers(&path, from, to) {
                        walk(&path, from, to, out);
                    }
                } else if entry
                    .file_name()
                    .to_str()
                    .is_some_and(|n| galata_segments::Cursor::parse(n).is_some())
                {
                    has_segments = true;
                }
            }
            if has_segments {
                out.push(dir.to_path_buf());
            }
        }
        let mut out = Vec::new();
        walk(root, from, to, &mut out);
        out.sort();
        out
    }

    fn reference_read(root: &Path, scopes: Option<&[&str]>, from: i64, to: i64) -> Vec<Replayed> {
        replay_of(root, reference_partitions(root, from, to), scopes, from, to)
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn reference_days(root: &Path, scopes: Option<&[&str]>, from: i64, to: i64) -> Vec<i64> {
        days_of(root, reference_partitions(root, from, to), scopes)
    }

    fn read(root: &Path, scopes: Option<&[&str]>, from: i64, to: i64) -> Vec<Replayed> {
        stream_range(root, scopes, from, to)
            .collect::<Result<_, _>>()
            .unwrap()
    }

    const VENUES: &[&str] = &["derive-xyz", "hyperliquid"];
    const ACCOUNTS: &[&str] = &["a", "b"];
    const ACCOUNT_KINDS: &[&str] = &["accounts", "fills", "positions"];
    const VENUE_KINDS: &[&str] = &["quotes", "trades"];
    const TREE_DAYS: &[i64] = &[20, 21, 22];

    /// **Two venues on one root**, as the ledgers record: two accounts each
    /// with three kinds, and two kinds of the venue's own, over three days,
    /// two segments a partition. Every payload's sequence is its own. Returns
    /// how many it wrote.
    fn tree(root: &Path) -> usize {
        let mut archive = Archive::open(root);
        let mut seq = 0;
        for &day in TREE_DAYS {
            for flush in 0..2 {
                for &venue in VENUES {
                    for &account in ACCOUNTS {
                        for &kind in ACCOUNT_KINDS {
                            seq += 1;
                            archive
                                .append(Payload {
                                    address: PayloadAddress::Account(AccountAddress {
                                        venue: venue.into(),
                                        account: account.into(),
                                        fingerprint: "0123456789abcdef".into(),
                                    }),
                                    origin: Origin::Fetched,
                                    ..payload(
                                        seq,
                                        day * DAY + 1_000 * flush + seq as i64,
                                        kind,
                                        "BTC",
                                    )
                                })
                                .unwrap();
                        }
                    }
                    for &kind in VENUE_KINDS {
                        seq += 1;
                        archive
                            .append(Payload {
                                address: PayloadAddress::Venue(venue.into()),
                                ..payload(seq, day * DAY + 1_000 * flush + seq as i64, kind, "BTC")
                            })
                            .unwrap();
                    }
                }
                archive.flush().unwrap();
            }
        }
        seq as usize
    }

    /// Every folder under `root`, the root included, sorted.
    fn every_folder(root: &Path) -> Vec<PathBuf> {
        fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
            out.push(dir.to_path_buf());
            for entry in std::fs::read_dir(dir).unwrap().flatten() {
                if entry.file_type().unwrap().is_dir() {
                    walk(&entry.path(), out);
                }
            }
        }
        let mut out = Vec::new();
        walk(root, &mut out);
        out.sort();
        out
    }

    fn listed(root: &Path) -> Vec<PathBuf> {
        let mut out = listing::under(root);
        out.sort();
        out.dedup();
        out
    }

    fn replayed_seqs(read: &[Replayed]) -> Vec<u64> {
        read.iter().map(Replayed::seq).collect()
    }

    /// Each payload once: no sequence twice.
    fn once_each(read: &[Replayed]) -> bool {
        let mut all = replayed_seqs(read);
        all.sort_unstable();
        all.windows(2).all(|w| w[0] != w[1])
    }

    #[test]
    fn the_tree_holds_every_payload_written() {
        let dir = tempfile::tempdir().unwrap();
        let written = tree(dir.path());
        let back = read_all(dir.path()).unwrap();
        assert_eq!(back.len(), written);
        assert!(once_each(&back));
    }

    #[test]
    fn the_reference_reads_what_the_walk_reads_with_no_scope() {
        let dir = tempfile::tempdir().unwrap();
        tree(dir.path());
        assert_eq!(
            reference_read(dir.path(), None, i64::MIN, i64::MAX),
            read(dir.path(), None, i64::MIN, i64::MAX)
        );
        assert_eq!(
            reference_partitions(dir.path(), i64::MIN, i64::MAX),
            partitions_in_range(dir.path(), None, i64::MIN, i64::MAX)
        );
    }

    #[test]
    fn the_listing_log_sees_the_root_it_walked() {
        let dir = tempfile::tempdir().unwrap();
        written(dir.path(), vec![payload(1, DAY, "quotes", "BTC")]);
        assert!(listed(dir.path()).is_empty());
        read(dir.path(), None, i64::MIN, i64::MAX);
        assert!(listed(dir.path()).contains(&dir.path().to_path_buf()));
    }

    #[test]
    fn with_no_scope_the_walk_lists_every_folder_as_it_did() {
        let dir = tempfile::tempdir().unwrap();
        tree(dir.path());
        read(dir.path(), None, i64::MIN, i64::MAX);
        assert_eq!(listed(dir.path()), every_folder(dir.path()));
    }

    #[test]
    fn a_scope_that_is_not_a_plain_path_reads_nothing() {
        for scope in [
            "/etc",
            "venue=x/../../outside",
            "..",
            ".",
            "./venue=hyperliquid",
            "",
        ] {
            let dir = tempfile::tempdir().unwrap();
            tree(dir.path());
            let got = read(dir.path(), Some(&[scope]), i64::MIN, i64::MAX);
            assert!(got.is_empty(), "{scope:?} read {} payloads", got.len());
            assert!(
                listed(dir.path()).is_empty(),
                "{scope:?} listed {:?}",
                listed(dir.path())
            );
            assert!(
                receipt_days(dir.path(), Some(&[scope]), i64::MIN, i64::MAX).is_empty(),
                "{scope:?} found days"
            );
        }
        assert!(
            listing::under(Path::new("/etc")).is_empty(),
            "an absolute scope is never followed"
        );
    }

    #[test]
    fn scopes_given_and_none_left_list_nothing() {
        let dir = tempfile::tempdir().unwrap();
        tree(dir.path());
        assert!(read(dir.path(), Some(&[]), i64::MIN, i64::MAX).is_empty());
        assert!(read(dir.path(), Some(&["..", "/"]), i64::MIN, i64::MAX).is_empty());
        assert!(listed(dir.path()).is_empty(), "not even the root");
    }

    #[test]
    fn a_refused_scope_beside_a_good_one_reads_the_good_one() {
        let dir = tempfile::tempdir().unwrap();
        tree(dir.path());
        let good = read(dir.path(), Some(&["venue=hyperliquid"]), i64::MIN, i64::MAX);
        let both = read(
            dir.path(),
            Some(&["..", "venue=hyperliquid"]),
            i64::MIN,
            i64::MAX,
        );
        assert!(!good.is_empty());
        assert_eq!(both, good);
        assert!(once_each(&both));
    }

    /// Whether every folder listed lies on the way down to `scope` or inside it.
    fn only_toward(root: &Path, scope: &str) -> Result<(), Vec<PathBuf>> {
        let target = root.join(scope);
        let strays: Vec<PathBuf> = listed(root)
            .into_iter()
            .filter(|p| !(target.starts_with(p) || p.starts_with(&target)))
            .collect();
        if strays.is_empty() {
            Ok(())
        } else {
            Err(strays)
        }
    }

    #[test]
    fn a_venue_scope_lists_nothing_of_another_venue() {
        let dir = tempfile::tempdir().unwrap();
        tree(dir.path());
        let got = read(dir.path(), Some(&["venue=derive-xyz"]), i64::MIN, i64::MAX);
        assert!(!got.is_empty());
        let listed = listed(dir.path());
        assert!(
            listed
                .iter()
                .all(|p| !p.starts_with(dir.path().join("venue=hyperliquid"))),
            "listed under venue=hyperliquid: {listed:?}"
        );
        assert_eq!(only_toward(dir.path(), "venue=derive-xyz"), Ok(()));
    }

    #[test]
    fn an_account_kind_scope_lists_nothing_of_another_account_or_kind() {
        let dir = tempfile::tempdir().unwrap();
        tree(dir.path());
        let scope = "venue=derive-xyz/account=a/kind=fills";
        let got = read(dir.path(), Some(&[scope]), i64::MIN, i64::MAX);
        assert_eq!(got.len(), TREE_DAYS.len() * 2);
        assert_eq!(only_toward(dir.path(), scope), Ok(()));
    }

    #[test]
    fn a_scope_whose_folder_does_not_exist_lists_only_the_root() {
        let dir = tempfile::tempdir().unwrap();
        tree(dir.path());
        let got = stream_range(dir.path(), Some(&["venue=paper"]), i64::MIN, i64::MAX)
            .collect::<Result<Vec<_>, _>>();
        assert!(got.unwrap().is_empty());
        assert_eq!(listed(dir.path()), vec![dir.path().to_path_buf()]);
    }

    #[test]
    fn overlapping_scopes_read_each_partition_once() {
        let dir = tempfile::tempdir().unwrap();
        tree(dir.path());
        let venue = read(dir.path(), Some(&["venue=hyperliquid"]), i64::MIN, i64::MAX);
        for scopes in [
            &["venue=hyperliquid", "venue=hyperliquid/kind=quotes"][..],
            &["venue=hyperliquid/kind=quotes", "venue=hyperliquid"][..],
            &["venue=hyperliquid", "venue=hyperliquid"][..],
        ] {
            let got = read(dir.path(), Some(scopes), i64::MIN, i64::MAX);
            assert_eq!(got, venue, "{scopes:?}");
            assert!(once_each(&got), "{scopes:?}");
        }
    }

    #[test]
    fn receipt_days_are_found_within_the_scopes_alone() {
        let dir = tempfile::tempdir().unwrap();
        written(
            dir.path(),
            vec![
                Payload {
                    address: PayloadAddress::Venue("a".into()),
                    ..payload(1, DAY, "quotes", "BTC")
                },
                Payload {
                    address: PayloadAddress::Venue("a".into()),
                    ..payload(2, 2 * DAY, "quotes", "BTC")
                },
                Payload {
                    address: PayloadAddress::Venue("b".into()),
                    ..payload(3, 3 * DAY, "quotes", "BTC")
                },
            ],
        );
        assert_eq!(
            receipt_days(dir.path(), Some(&["venue=a"]), i64::MIN, i64::MAX),
            vec![DAY, 2 * DAY]
        );
        assert!(
            listed(dir.path())
                .iter()
                .all(|p| !p.starts_with(dir.path().join("venue=b")))
        );
    }

    #[test]
    fn every_scope_the_callers_use_reads_what_the_reference_reads() {
        let dir = tempfile::tempdir().unwrap();
        tree(dir.path());
        let scope_sets: &[&[&str]] = &[
            // The publisher, `fill::reaches`.
            &["venue=hyperliquid"],
            &["venue=derive-xyz"],
            // The events pass: one scope a kind.
            &[
                "venue=derive-xyz/account=a/kind=fills",
                "venue=derive-xyz/account=a/kind=positions",
            ],
            // `Bindings::read`: each account's `accounts`.
            &[
                "venue=hyperliquid/account=a/kind=accounts",
                "venue=hyperliquid/account=b/kind=accounts",
            ],
            // The tape rebuild's `venue/kind`.
            &["venue=hyperliquid/kind=quotes"],
            // Overlapping, repeated and refused.
            &["venue=hyperliquid", "venue=hyperliquid/account=a"],
            &["venue=derive-xyz", "venue=derive-xyz"],
            &["..", "/etc", "venue=derive-xyz/kind=trades"],
            &["venue=h"],
            &[],
        ];
        let ranges = [
            (i64::MIN, i64::MAX),
            (21 * DAY, i64::MAX),
            (21 * DAY, 22 * DAY),
            (21 * DAY + 500, 22 * DAY + 500),
        ];
        for &scopes in scope_sets {
            for &(from, to) in &ranges {
                assert_eq!(
                    replayed_seqs(&read(dir.path(), Some(scopes), from, to)),
                    replayed_seqs(&reference_read(dir.path(), Some(scopes), from, to)),
                    "{scopes:?} [{from}, {to})"
                );
                assert_eq!(
                    read(dir.path(), Some(scopes), from, to),
                    reference_read(dir.path(), Some(scopes), from, to),
                    "{scopes:?} [{from}, {to})"
                );
                assert_eq!(
                    receipt_days(dir.path(), Some(scopes), from, to),
                    reference_days(dir.path(), Some(scopes), from, to),
                    "{scopes:?} [{from}, {to})"
                );
            }
        }
        for &(from, to) in &ranges {
            assert_eq!(
                read(dir.path(), None, from, to),
                reference_read(dir.path(), None, from, to)
            );
            assert_eq!(
                receipt_days(dir.path(), None, from, to),
                reference_days(dir.path(), None, from, to)
            );
        }
    }
}
