//! The record: one row per payload, verbatim, before any parse was attempted.
//!
//! Venue-agnostic by construction. It stays eight columns however many adapters
//! exist, because it stores what arrived rather than what it meant.
//!
//! ```text
//!   archive/
//!    venue=hyperliquid/
//!      kind=quotes/
//!        date=2026-09-20/
//!          t-1758326400000000_1758326460000000_4711_3.parquet
//!          failures/
//!            t-…_…_4711_4.parquet      ← shares the payload's seq
//! ```
//!
//! **The address sits above kind**, so one venue's bytes form a single subtree
//! that can be retained, replayed or dropped whole.

mod schema;

pub use schema::{
    FAILURE_COLUMNS, MARKET_COLUMNS, PAYLOAD_COLUMNS, failure_batch, failure_schema, market_schema,
    payload_batch, payload_schema, schema_for,
};

use std::path::{Path, PathBuf};

use galata_segments::{
    Codec, Cursor, PRUNE_COLUMN, SegmentError, last_durable, list_segments, read_segment_range,
    write_segment_labelled,
};
use galata_wire::{GapCause, Origin};

use crate::calendar::date_of;

/// Written when the process shuts down having flushed everything it held.
///
/// Its **absence** on restart is what distinguishes *we were killed with a
/// buffer outstanding* from *we were stopped*. Both are uncovered intervals;
/// only one of them is our own loss, and the discipline that makes a gap
/// trustworthy applies to our loss too.
const CLEAN_SHUTDOWN: &str = ".clean-shutdown";
/// The earliest receipt a failed flush could not make durable.
const UNFLUSHED: &str = ".unflushed";

/// Why a payload could not be recorded.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RecordError {
    /// The store refused.
    #[error(transparent)]
    Segment(#[from] SegmentError),
    /// A batch could not be built.
    #[error("arrow: {0}")]
    Arrow(String),
}

/// Where a payload partitions, above `kind=`.
///
/// One field rather than a venue beside a market, because exactly one applies
/// and a pair could hold both or neither. The record's top level is whatever
/// the retain/replay/drop-whole unit is — the venue for bytes a venue sent, and
/// the market for numbers this system computed, since a market spanning two
/// venues cannot be dropped with either without destroying half of itself.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum PayloadAddress {
    /// Bytes a venue sent.
    Venue(String),
    /// Numbers this system computed about a market.
    Market(String),
    /// What a venue said about one account: the ledger's.
    Account(AccountAddress),
}

/// One account's place in the record: `venue=<v>/account=<alias>/`.
///
/// **The fingerprint travels with the address and never reaches the path.** It
/// is written into each segment's footer, where the ledger reads it back at
/// boot to refuse an alias whose address changed.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AccountAddress {
    /// The venue holding the account.
    pub venue: String,
    /// Its alias. Never its address.
    pub account: String,
    /// The keyed fingerprint of its address.
    pub fingerprint: String,
}

/// The footer label naming a ledger segment's account alias.
pub const ACCOUNT_LABEL: &str = "galata.account";
/// The footer label carrying the keyed fingerprint of that account's address.
pub const ACCOUNT_FP_LABEL: &str = "galata.account_fp";

impl PayloadAddress {
    /// The name of the record's first column: what the row is addressed by.
    ///
    /// An account's rows carry its **venue** there: the alias is in the path
    /// and the footer, and a column of aliases would be one more place a
    /// consumer could mistake one for an address-shaped identity.
    pub fn key(&self) -> &'static str {
        match self {
            PayloadAddress::Venue(_) | PayloadAddress::Account(_) => "venue",
            PayloadAddress::Market(_) => "market",
        }
    }

    /// That column's value.
    pub fn value(&self) -> &str {
        match self {
            PayloadAddress::Venue(v) | PayloadAddress::Market(v) => v,
            PayloadAddress::Account(a) => &a.venue,
        }
    }

    /// What a segment of this address carries in its footer.
    pub fn labels(&self) -> Vec<(&'static str, &str)> {
        match self {
            PayloadAddress::Account(a) => vec![
                (ACCOUNT_LABEL, a.account.as_str()),
                (ACCOUNT_FP_LABEL, a.fingerprint.as_str()),
            ],
            PayloadAddress::Venue(_) | PayloadAddress::Market(_) => Vec::new(),
        }
    }
}

/// The partition levels above `kind=`.
impl std::fmt::Display for PayloadAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PayloadAddress::Account(a) => write!(f, "venue={}/account={}", a.venue, a.account),
            _ => write!(f, "{}={}", self.key(), self.value()),
        }
    }
}

/// One payload as it arrived.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Payload {
    /// Monotonic within the process. A failure row shares the seq of the
    /// payload it refers to.
    pub seq: u64,
    /// **Our** clock, when the bytes arrived. The join key back from any row
    /// derived from them.
    pub recv_micros: i64,
    /// Where this partitions above `kind=`.
    pub address: PayloadAddress,
    /// The venue's own channel name, verbatim.
    pub channel: String,
    /// The partition level this payload lands under — the series the channel
    /// belongs to, decided by the adapter, so the tree is stable across a venue
    /// renaming a channel.
    pub kind: String,
    /// The venue's own symbol on that channel. `None` where a payload covers
    /// many, as a universe fetch does.
    pub symbol: Option<String>,
    /// Where it came from, and therefore how durable it must be.
    pub origin: Origin,
    /// The bytes, untouched, before any parse was attempted.
    pub payload: Vec<u8>,
}

/// One payload that failed to normalise.
///
/// Written into a `failures/` sibling, **sharing the sequence of the payload it
/// refers to**, so the two join on a number rather than on an ordering
/// convention — which survives a flush boundary falling between them.
///
/// The payload itself stays in the main segment: filtering a record by parse
/// success discards exactly the evidence a normalisation defect is diagnosed
/// from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    /// The sequence of the payload this refers to.
    pub seq: u64,
    /// When those bytes arrived.
    pub recv_micros: i64,
    /// The venue that sent them.
    pub venue: String,
    /// The channel they came on.
    pub channel: String,
    /// The account the payload was about, where it was about one — so the
    /// failure row lands in the same account's subtree as its bytes.
    pub account: Option<AccountAddress>,
    /// The partition level the payload landed under.
    ///
    /// Carried separately from `channel` because **they are not the same
    /// thing**, which the predecessor's code assumes they are: it partitions a
    /// failure by channel and the payload by kind. For its venues the two
    /// coincided — a `trades` channel under a `trades` kind — so nothing ever
    /// showed. Here a `bbo` channel lands under a `quotes` kind, and a live run
    /// produced `kind=bbo/failures/` beside `kind=quotes/`: a failure row in a
    /// partition its payload is not in, which is exactly the join the seq was
    /// supposed to make findable.
    pub kind: String,
    /// What went wrong.
    pub error: String,
}

/// The record's writer.
///
/// **Durability follows the payload's [`Origin`], never a caller's choice:**
/// there is no durability parameter to get wrong.
pub struct Archive {
    root: PathBuf,
    /// The venue this process owns, where it owns one.
    ///
    /// Payloads partition by address regardless, so the scope changes nothing
    /// about where bytes land. What it changes is the two questions that are
    /// **about this process** rather than about the tree: how far *its* record
    /// is durable, and whether *it* stopped cleanly. One process per venue
    /// sharing a root would otherwise read the other's answer to both — and
    /// would report a colleague's clean stop as its own.
    scope: Option<String>,
    codec: Codec,
    pid: u32,
    flush_seq: u64,
    next_seq: u64,
    buffered: Vec<Payload>,
    failures: Vec<Failure>,
    /// Where commits are made durable first, where staging is on
    /// (`stage-capture-segments-in-its-volume`). See [`Archive::with_staging`].
    staging: Option<PathBuf>,
    /// What staging holds, as last counted.
    staged: Staged,
    /// When a promotion last finished, and why the last one did not.
    last_promoted_micros: Option<i64>,
    promote_error: Option<String>,
    /// The newest receipt any promotion has put in the archive.
    promoted_through: Option<i64>,
    /// Staged segments this process set aside for not reading.
    set_aside: usize,
}

/// What staging holds: payloads and failure rows, their bytes, and the
/// receipt of the oldest. All zero where nothing is staged.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Staged {
    /// Rows staged, payloads and failure rows alike.
    pub rows: usize,
    /// Bytes of the staged segments.
    pub bytes: u64,
    /// The earliest receipt staged.
    pub oldest_micros: Option<i64>,
}

/// What one promotion did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Promoted {
    /// Segments written into the archive.
    pub segments: usize,
    /// Rows they hold.
    pub rows: usize,
    /// Staged segments found already in the archive, whole, and removed.
    pub already_there: usize,
    /// Staged segments that did not read, set aside (see
    /// [`UNREADABLE_SUFFIX`]).
    pub set_aside: usize,
}

/// Appended to a staged segment that does not read, which **no listing
/// reads**: its name no longer parses as a segment's. Kept, not removed, so
/// whoever looks can see what was lost and when.
pub const UNREADABLE_SUFFIX: &str = ".unreadable";

/// Every segment of a staged partition that does not read whole, renamed with
/// [`UNREADABLE_SUFFIX`]. Each is decoded, which is paid only after a merge
/// of the partition failed. A segment that cannot be renamed is not named.
fn set_aside_unreadable(dir: &Path) -> Vec<PathBuf> {
    let mut set_aside = Vec::new();
    for (_, path) in list_segments(dir) {
        if galata_segments::read_segment(&path).is_ok() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let to = path.with_file_name(format!("{name}{UNREADABLE_SUFFIX}"));
        if std::fs::rename(&path, &to).is_ok() {
            set_aside.push(to);
        }
    }
    set_aside
}

impl Archive {
    /// Open the record under a root, **numbering from zero**.
    ///
    /// Which is right for a fresh tree, a test, and a tool that only reads —
    /// and **wrong for capture**, because a restart would hand out sequences
    /// that collide with the ones already on disk. Capture uses
    /// [`Archive::from_seq`], seeded by the component that owns the clock.
    pub fn open(root: impl Into<PathBuf>) -> Archive {
        Archive {
            root: root.into(),
            scope: None,
            codec: Codec::Zstd,
            pid: std::process::id(),
            flush_seq: 0,
            next_seq: 0,
            buffered: Vec::new(),
            failures: Vec::new(),
            staging: None,
            staged: Staged::default(),
            last_promoted_micros: None,
            promote_error: None,
            promoted_through: None,
            set_aside: 0,
        }
    }

    /// **Make each commit durable in `staging` first**, and send the archive
    /// only what [`Archive::promote`] merges (`stage-capture-segments-in-its-
    /// volume`).
    ///
    /// Staging is laid out as the archive is, partition for partition, so a
    /// flush there is the same write with the same guarantees: what is staged
    /// is durable, and a crash costs what it costs today, the flush window.
    /// The archive then receives one segment per partition per promotion
    /// rather than one per flush.
    ///
    /// Why it exists: where each container is a VM sharing the archive with
    /// the host, every file capture has seen pins one of the host's vnodes
    /// until its VM stops once another VM's compaction removes it. At a
    /// two-second flush that was about 5,700 an hour for one venue, measured
    /// 2026-12-09, and the host ran out of vnodes for every process.
    ///
    /// Nothing is moved here: call [`Archive::promote`] before reading the
    /// archive at a start, which promotes whatever a previous process left.
    pub fn with_staging(mut self, staging: impl Into<PathBuf>) -> Archive {
        self.staging = Some(staging.into());
        self.staged = self.count_staged();
        self
    }

    /// Where this handle's commits land: staging where it is on, else the
    /// archive.
    fn write_root(&self) -> &Path {
        self.staging.as_deref().unwrap_or(&self.root)
    }

    /// Start numbering from a given position.
    ///
    /// **The seed comes from the loop**, because
    /// `scripts/check-clock-discipline.sh` forbids a clock read below it — and
    /// for a reason worth repeating: a real `now()` in a helper does not make a
    /// test fail, it makes the test *stop asking*.
    ///
    /// Microseconds since the epoch rather than a counter in a file. A counter
    /// on disk is a second source of truth about the same fact, and this
    /// codebase has refused that twice: the walk resumes from the record rather
    /// than a bookmark, and the tape's frontier is read from segment names. A
    /// sequence file can be deleted while the data stays, and then the sequence
    /// restarts silently — which is this very bug, wearing a hat.
    ///
    /// Time gives monotonicity across restarts for free, and uniqueness unless
    /// two processes open one archive scope in the same microsecond, which one
    /// process per venue already rules out.
    pub fn from_seq(mut self, first: u64) -> Archive {
        self.next_seq = first;
        self
    }

    /// Scope this handle to one venue's subtree.
    pub fn scoped_to(mut self, venue: &str) -> Archive {
        self.scope = Some(format!("venue={venue}"));
        self
    }

    /// Write with a declared codec rather than the default.
    pub fn with_codec(mut self, codec: Codec) -> Archive {
        self.codec = codec;
        self
    }

    /// The tree this handle writes into.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Where commits are made durable first, where staging is on: the same
    /// layout as [`Archive::root`], holding what is not yet promoted.
    pub fn staging_root(&self) -> Option<&Path> {
        self.staging.as_deref()
    }

    /// The subtree this handle answers questions about.
    fn scope_path(&self) -> PathBuf {
        match &self.scope {
            Some(scope) => self.root.join(scope),
            None => self.root.clone(),
        }
    }

    /// The next sequence, taken by the caller before it appends.
    ///
    /// Monotonic within a process, so a failure row can name the payload it
    /// refers to — and, where the handle was seeded with [`Archive::from_seq`],
    /// monotonic **across** processes too, which is what makes `stream_seq` a
    /// road back rather than a road that forks.
    pub fn next_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    /// The sequence the next payload would take, without taking it.
    ///
    /// For asserting that the loop seeded this handle — see
    /// [`Archive::from_seq`].
    pub fn peek_seq(&self) -> u64 {
        self.next_seq
    }

    /// Payloads received and not yet durable.
    ///
    /// The live size of the window a crash would convert into a gap — the one
    /// number in the status surface that is a direct measure of standing risk.
    pub fn buffered(&self) -> usize {
        self.buffered.len()
    }

    /// Append a payload.
    ///
    /// `pub(crate)` on purpose: **the one path is the only caller.** Archive →
    /// normalise → emit holds because there is one function and everything
    /// calls it, and a second caller would not fail — it would quietly hold a
    /// weaker guarantee, for exactly the payloads that crossed it. The compiler
    /// holds this against every other crate; `check-ingest-callers.sh` holds it
    /// against every other module in this one.
    pub(crate) fn append(&mut self, payload: Payload) -> Result<(), RecordError> {
        match payload.origin {
            // Covers a range nothing will fetch again, so it is durable before
            // the walk advances past it.
            Origin::Fetched => self.commit(vec![payload]).map(|_| ()),
            // Made by this process, about something that did not cross a wire.
            // **Committed at once**, like a fetch and unlike a stream: a gap is
            // emitted straight after this returns, and a gap that reached the
            // sink but not the disk is exactly the evidence an outage would
            // otherwise erase.
            Origin::Generated => self.commit(vec![payload]).map(|_| ()),
            Origin::Streamed => {
                self.buffered.push(payload);
                Ok(())
            }
        }
    }

    // `append_batch` is deliberately absent.
    //
    // The predecessor has one, and its justification is a measurement from a
    // component that does not exist here: an algo host's restart backfill
    // committed 10,797 rows one at a time and produced 10,797 segments at
    // 2.9 KB each — 30.1 MB of almost pure segment overhead.
    //
    // Nothing in this design has that shape. A walked page goes through the
    // one path individually because each page must also be normalised and
    // emitted; a rebuild writes the tape, not the record. Adding the method
    // for a caller that does not exist would be a `pub(crate)` hole in the
    // one-path wall, held open for nobody. It goes in when something needs it,
    // with the reason beside it.

    /// Record that a payload would not normalise.
    ///
    /// Written into `failures/` on the next flush, sharing the payload's
    /// sequence.
    pub(crate) fn append_failure(&mut self, failure: Failure) {
        self.failures.push(failure);
    }

    /// Commit everything buffered. Called on the flush timer, and at shutdown.
    ///
    /// **A flush that fails part-way loses nothing it still holds.** One
    /// segment is written per partition, so a write failing on the third
    /// partition used to drop the third onward, and every failure row, with
    /// the first two already on disk. Those first two then dated the restart
    /// gap from *after* the rows that were lost, so the loss was not even
    /// reported. Now what was not written goes back in the buffer, and the
    /// earliest receipt it holds is marked on disk, so a restart dates its gap
    /// from there.
    pub fn flush(&mut self) -> Result<Vec<PathBuf>, RecordError> {
        let payloads = std::mem::take(&mut self.buffered);
        let failures = std::mem::take(&mut self.failures);
        let mut written = Vec::new();
        if let Err((error, unwritten)) = self.commit_or_return(payloads, &mut written) {
            self.buffered = unwritten;
            self.failures = failures;
            self.mark_unflushed();
            return Err(error);
        }
        match self.commit_failures(failures.clone()) {
            Ok(more) => written.extend(more),
            Err(error) => {
                self.failures = failures;
                self.mark_unflushed();
                return Err(error);
            }
        }
        // Everything held is durable: a marker from an earlier failure no
        // longer bounds anything.
        let _ = std::fs::remove_file(self.scope_path().join(UNFLUSHED));
        Ok(written)
    }

    /// Commit partition by partition; on a failure, hand back every payload
    /// not yet written — the failing partition's included.
    fn commit_or_return(
        &mut self,
        payloads: Vec<Payload>,
        written: &mut Vec<PathBuf>,
    ) -> Result<(), (RecordError, Vec<Payload>)> {
        let mut groups = group_by_partition(payloads).into_iter();
        while let Some((partition, group)) = groups.next() {
            match self.commit_group(partition, &group) {
                Ok(path) => written.push(path),
                Err(error) => {
                    let mut unwritten = group;
                    unwritten.extend(groups.flat_map(|(_, g)| g));
                    unwritten.sort_by_key(|p| p.seq);
                    return Err((error, unwritten));
                }
            }
        }
        Ok(())
    }

    /// Best effort, like the clean-shutdown marker: the earliest receipt held
    /// and not durable, for [`Archive::restart_window`] to date a gap from.
    fn mark_unflushed(&self) {
        let earliest = self
            .buffered
            .iter()
            .map(|p| p.recv_micros)
            .chain(self.failures.iter().map(|f| f.recv_micros))
            .min();
        if let Some(earliest) = earliest {
            let scope = self.scope_path();
            let _ = std::fs::create_dir_all(&scope);
            let _ = std::fs::write(scope.join(UNFLUSHED), earliest.to_string());
        }
    }

    fn commit(&mut self, payloads: Vec<Payload>) -> Result<Vec<PathBuf>, RecordError> {
        let mut written = Vec::new();
        for (partition, group) in group_by_partition(payloads) {
            written.push(self.commit_group(partition, &group)?);
        }
        Ok(written)
    }

    fn commit_group(
        &mut self,
        partition: PathBuf,
        group: &[Payload],
    ) -> Result<PathBuf, RecordError> {
        let dir = self.write_root().join(partition);
        let batch = payload_batch(group).map_err(|e| RecordError::Arrow(e.to_string()))?;
        let cursor = self.cursor_for(group.iter().map(|p| p.recv_micros));
        // One partition is one address, so the first payload's labels are
        // every payload's.
        let labels = group[0].address.labels();
        let path =
            write_segment_labelled(&dir, cursor, &batch, self.codec, &[PRUNE_COLUMN], &labels)?;
        self.note_staged(
            &path,
            group.len(),
            group.iter().map(|p| p.recv_micros).min(),
        );
        Ok(path)
    }

    /// Count a commit into staging, where staging is on.
    fn note_staged(&mut self, path: &Path, rows: usize, oldest: Option<i64>) {
        if self.staging.is_none() {
            return;
        }
        self.staged.rows += rows;
        self.staged.bytes += std::fs::metadata(path).map_or(0, |m| m.len());
        self.staged.oldest_micros = match (self.staged.oldest_micros, oldest) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }

    fn commit_failures(&mut self, failures: Vec<Failure>) -> Result<Vec<PathBuf>, RecordError> {
        let mut written = Vec::new();
        for (partition, group) in group_failures_by_partition(failures) {
            // The `failures/` sibling of the partition holding the bytes, so
            // the two are found together.
            let dir = self.write_root().join(partition).join("failures");
            let batch = failure_batch(&group).map_err(|e| RecordError::Arrow(e.to_string()))?;
            let cursor = self.cursor_for(group.iter().map(|f| f.recv_micros));
            let address = group[0].account.clone().map(PayloadAddress::Account);
            let labels = address
                .as_ref()
                .map(PayloadAddress::labels)
                .unwrap_or_default();
            let path =
                write_segment_labelled(&dir, cursor, &batch, self.codec, &[PRUNE_COLUMN], &labels)?;
            self.note_staged(
                &path,
                group.len(),
                group.iter().map(|f| f.recv_micros).min(),
            );
            written.push(path);
        }
        Ok(written)
    }

    fn cursor_for(&mut self, times: impl Iterator<Item = i64> + Clone) -> Cursor {
        let first = times.clone().min().unwrap_or(0);
        let last = times.max().unwrap_or(0);
        self.flush_seq += 1;
        Cursor::Time {
            first_micros: first,
            last_micros: last,
            pid: self.pid,
            seq: self.flush_seq,
        }
    }

    /// The last moment this handle's scope is durable to, read from segment
    /// names alone — **no file is opened**.
    ///
    /// **Staging counts**: a payload staged is durable, so a start whose
    /// promotion failed still dates its gap from what is staged rather than
    /// from the archive's older end.
    pub fn last_durable(&self) -> Option<i64> {
        let archived = last_durable(&self.scope_path()).map(|(_, position)| position as i64);
        let staged = self
            .staged_scope_path()
            .and_then(|path| last_durable(&path))
            .map(|(_, position)| position as i64);
        archived.max(staged)
    }

    /// Staging's subtree for this handle's scope, where staging is on.
    fn staged_scope_path(&self) -> Option<PathBuf> {
        let staging = self.staging.as_ref()?;
        Some(match &self.scope {
            Some(scope) => staging.join(scope),
            None => staging.clone(),
        })
    }

    /// The last moment **one venue's one kind** is durable to.
    ///
    /// This is a **receipt** clock, like every position the record keeps: the
    /// segment is named for when bytes arrived, not for the range they cover.
    /// For the bar width a venue pushes live that is within seconds of the
    /// truth; for anything else it is not, and the walk is shaped around that
    /// rather than pretending otherwise. See [`crate::capture::walk`].
    ///
    /// Unscoped on purpose: it names the venue it is asking about, so a handle
    /// scoped to one venue can still ask about another's subtree.
    pub fn last_durable_for(&self, venue: &str, kind: &str) -> Option<i64> {
        let below = PathBuf::from(format!("venue={venue}")).join(format!("kind={kind}"));
        let archived = last_durable(&self.root.join(&below)).map(|(_, position)| position as i64);
        let staged = self
            .staging
            .as_ref()
            .and_then(|staging| last_durable(&staging.join(&below)))
            .map(|(_, position)| position as i64);
        archived.max(staged)
    }

    /// The venue symbols this handle's scope holds records of, in one kind,
    /// received in the day up to `until_micros`.
    ///
    /// **What the record held before a restart** (record-restart-gaps-for-
    /// watched-pairs, D2): a pair the watchlist brings back after a start gets
    /// a restart gap only if the record was capturing it, and the record is
    /// the one place that can say so — not the previous process's memory, nor
    /// the status file a kill leaves stale. A day, because a pair silent for
    /// longer had its loss recorded already by whatever stopped it, and a
    /// quiet pair's silence is never a gap.
    ///
    /// Reads `until`'s UTC day and the one before, skips each segment whose
    /// name says it holds no receipt in the window, and decodes only the row
    /// groups that do.
    pub fn held_symbols(
        &self,
        kind: &str,
        until_micros: i64,
    ) -> std::collections::BTreeSet<String> {
        use arrow::array::{Array, StringArray};

        const DAY_MICROS: i64 = 86_400_000_000;
        let from = until_micros - DAY_MICROS;
        let mut held = std::collections::BTreeSet::new();
        let kind_dir = self.scope_path().join(format!("kind={kind}"));
        let mut days = vec![date_of(from), date_of(until_micros)];
        days.dedup();
        for day in days {
            for (cursor, path) in list_segments(&kind_dir.join(format!("date={day}"))) {
                let Cursor::Time {
                    first_micros,
                    last_micros,
                    ..
                } = cursor
                else {
                    continue;
                };
                if last_micros < from || first_micros > until_micros {
                    continue;
                }
                // A segment that will not read is the layout check's to report;
                // here it only holds no symbol.
                let Ok(batches) = read_segment_range(&path, from, until_micros + 1) else {
                    continue;
                };
                for batch in &batches {
                    let (Some(symbols), Some(recv)) = (
                        batch
                            .column_by_name("symbol")
                            .and_then(|c| c.as_any().downcast_ref::<StringArray>()),
                        batch
                            .column_by_name(PRUNE_COLUMN)
                            .and_then(|c| c.as_any().downcast_ref::<arrow::array::Int64Array>()),
                    ) else {
                        continue;
                    };
                    for i in 0..batch.num_rows() {
                        let at = recv.value(i);
                        if !symbols.is_null(i) && at >= from && at <= until_micros {
                            held.insert(symbols.value(i).to_string());
                        }
                    }
                }
            }
        }
        held
    }

    /// Record that this process stopped having flushed everything it held.
    ///
    /// **Best-effort by construction**: if writing this fails, the next start
    /// reports `crash_unflushed` over an interval that was in fact covered,
    /// which **overstates** the loss rather than erasing it. That is the safe
    /// direction — a gap that is too wide costs a re-fetch, while one that is
    /// too narrow is a hole nobody looks for.
    pub fn mark_clean_shutdown(&self, at_micros: i64) {
        let scope = self.scope_path();
        let _ = std::fs::create_dir_all(&scope);
        let _ = std::fs::write(scope.join(CLEAN_SHUTDOWN), at_micros.to_string());
    }

    /// Clear the marker, so a kill from here on is reported as one.
    ///
    /// Called once at startup, **after** the restart window has been read.
    pub fn clear_clean_shutdown(&self) {
        let _ = std::fs::remove_file(self.scope_path().join(CLEAN_SHUTDOWN));
        let _ = std::fs::remove_file(self.scope_path().join(UNFLUSHED));
    }

    /// The interval this process was not capturing, and why.
    ///
    /// Dated from the **last moment actually covered** — the last durable
    /// receipt — rather than from the moment the loss was noticed, which would
    /// understate it by exactly the buffer that was outstanding.
    ///
    /// `None` on a first-ever start: there is no covered moment to date a gap
    /// from, and a gap back to the beginning of time is not a fact.
    pub fn restart_window(&self, now_micros: i64) -> Option<(i64, i64, GapCause)> {
        let from = self.last_durable()?;
        // A flush that failed part-way left newer segments than what it lost:
        // the gap starts at the earliest receipt it could not write.
        let unflushed = std::fs::read_to_string(self.scope_path().join(UNFLUSHED))
            .ok()
            .and_then(|s| s.trim().parse::<i64>().ok());
        let from = unflushed.map_or(from, |u| from.min(u));
        if from >= now_micros {
            return None;
        }
        let clean = std::fs::read_to_string(self.scope_path().join(CLEAN_SHUTDOWN))
            .ok()
            .and_then(|s| s.trim().parse::<i64>().ok());
        let cause = match clean {
            // Stopped, having flushed. The interval is downtime.
            Some(_) => GapCause::Downtime,
            // Killed. What was received and not yet durable is our own loss.
            None => GapCause::CrashUnflushed,
        };
        Some((from, now_micros, cause))
    }
}

/// **Promotion**: what is staged, into the archive, a merged segment per
/// partition (`stage-capture-segments-in-its-volume`, design D2 and D3).
///
/// ```text
///   staging/<partition>/  t-…_1_7  t-…_1_8  t-…_1_9     every flush
///        | compact_partition, inside staging: the VM's own disk
///        v
///   staging/<partition>/  t-a_b_1_0                       one segment
///        | copied under the SAME name: temp, synced, renamed
///        v
///   archive/<partition>/  t-a_b_1_0                       then staged removed
/// ```
///
/// **Exactly once across a crash, by name and then by sequence.** Before a
/// staged segment is copied, the archive is asked whether it already holds
/// it: a file of its name means a copy finished (a rename is atomic) and the
/// staged one is removed. Absent that, its sequences are looked for in the
/// archive's segments overlapping its receipt range, because flows'
/// compaction may have merged a finished copy away since: all there, the
/// staged one is removed; some, only the rest is written. **Never by range
/// alone**: a compacted hour spans every segment inside it, promoted or not,
/// and taking range for presence would drop rows never promoted. Promotions
/// are disjoint in receipt time, so outside a crash nothing overlaps and the
/// question reads no file.
impl Archive {
    /// Promote everything staged. A no-op without staging.
    ///
    /// Called at a start before the archive is read, every promotion interval,
    /// at every flush while a span the broker missed is pending, and at a
    /// clean stop. What fails stays staged, is counted, and is tried again.
    pub fn promote(&mut self, now_micros: i64) -> Result<Promoted, RecordError> {
        let Some(staging) = self.staging.clone() else {
            return Ok(Promoted::default());
        };
        let result = self.promote_from(&staging);
        self.staged = self.count_staged();
        match &result {
            Ok(_) => {
                self.last_promoted_micros = Some(now_micros);
                self.promote_error = None;
            }
            Err(error) => self.promote_error = Some(error.to_string()),
        }
        result
    }

    fn promote_from(&mut self, staging: &Path) -> Result<Promoted, RecordError> {
        let mut done = Promoted::default();
        let mut failed = None;
        for dir in galata_segments::partitions(staging) {
            let Ok(below) = dir.strip_prefix(staging) else {
                continue;
            };
            let below = below.to_path_buf();
            // **One partition's failure is its own.** The others are promoted
            // and the first error is returned once every partition was tried:
            // ending at the first left every partition after it staged too.
            if let Err(error) = self.promote_partition(&below, &dir, &mut done) {
                failed.get_or_insert(error);
            }
            remove_empty_dirs(&dir, staging);
        }
        match failed {
            Some(error) => Err(error),
            None => Ok(done),
        }
    }

    fn promote_partition(
        &mut self,
        below: &Path,
        dir: &Path,
        done: &mut Promoted,
    ) -> Result<(), RecordError> {
        // Merged where it lies, on staging's own disk. Partitions whose
        // segments state different labels are left as they are and each
        // promoted alone, which is what an unstaged write gave.
        if let Err(error) = galata_segments::compact_partition(dir, self.codec) {
            // **A staged segment that does not read ends every merge of its
            // partition**, and so every promotion after it: on 2026-12-13 a
            // segment torn by a reboot of the host kept a venue's quotes out
            // of the archive for hours, retried every interval. Its rows are
            // gone whatever is done here; the rest are not. It is set aside
            // under a name no listing reads, kept for whoever looks, and the
            // merge is asked again. Where every segment reads, the failure is
            // the merge's own and stands.
            let set_aside = set_aside_unreadable(dir);
            if set_aside.is_empty() {
                return Err(error.into());
            }
            for path in &set_aside {
                tracing::error!(
                    path = %path.display(),
                    "a staged segment does not read; set aside, and its rows are not in the archive"
                );
            }
            done.set_aside += set_aside.len();
            self.set_aside += set_aside.len();
            galata_segments::compact_partition(dir, self.codec)?;
        }
        for (cursor, path) in list_segments(dir) {
            self.promote_segment(below, cursor, &path, done)?;
        }
        Ok(())
    }

    fn promote_segment(
        &mut self,
        below: &Path,
        cursor: Cursor,
        staged: &Path,
        done: &mut Promoted,
    ) -> Result<(), RecordError> {
        let dir = self.root.join(below);
        let target = dir.join(cursor.file_name());
        if target.exists() {
            done.already_there += 1;
            return remove_staged(staged);
        }
        let batches = galata_segments::read_segment(staged)?;
        let staged_seqs = seqs_of(&batches);
        let present = archived_seqs(&dir, cursor, &staged_seqs);
        if present.len() == staged_seqs.len() {
            done.already_there += 1;
            return remove_staged(staged);
        }
        let rows = if present.is_empty() {
            copy_segment(staged, &dir, cursor)?;
            staged_seqs.len()
        } else {
            self.write_missing(staged, &dir, &batches, &present)?
        };
        if let Cursor::Time { last_micros, .. } = cursor {
            self.promoted_through = self.promoted_through.max(Some(last_micros));
        }
        done.segments += 1;
        done.rows += rows;
        remove_staged(staged)
    }

    /// A staged segment some of whose rows are already archived: the rest,
    /// as a segment of their own with the staged one's labels.
    fn write_missing(
        &mut self,
        staged: &Path,
        dir: &Path,
        batches: &[arrow::record_batch::RecordBatch],
        present: &std::collections::HashSet<u64>,
    ) -> Result<usize, RecordError> {
        let arrow_error = |e: arrow::error::ArrowError| RecordError::Arrow(e.to_string());
        let mut kept = Vec::new();
        for batch in batches {
            let Some(seqs) = seq_column(batch) else {
                continue;
            };
            let mask: arrow::array::BooleanArray = (0..seqs.len())
                .map(|i| Some(!present.contains(&seqs.value(i))))
                .collect();
            let filtered =
                arrow::compute::filter_record_batch(batch, &mask).map_err(arrow_error)?;
            if filtered.num_rows() > 0 {
                kept.push(filtered);
            }
        }
        let Some(schema) = kept.first().map(|b| b.schema()) else {
            return Ok(0);
        };
        let batch = arrow::compute::concat_batches(&schema, &kept).map_err(arrow_error)?;
        let recv = batch
            .column_by_name(PRUNE_COLUMN)
            .and_then(|c| c.as_any().downcast_ref::<arrow::array::Int64Array>())
            .map(|a| a.values().to_vec())
            .unwrap_or_default();
        let cursor = self.cursor_for(recv.into_iter());
        let labels = galata_segments::labels(staged)?;
        let stated: Vec<(&str, &str)> = labels
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        write_segment_labelled(dir, cursor, &batch, self.codec, &[PRUNE_COLUMN], &stated)?;
        if let Cursor::Time { last_micros, .. } = cursor {
            self.promoted_through = self.promoted_through.max(Some(last_micros));
        }
        Ok(batch.num_rows())
    }

    /// What staging holds, counted from its segments' names and footers.
    fn count_staged(&self) -> Staged {
        let Some(staging) = &self.staging else {
            return Staged::default();
        };
        let mut staged = Staged::default();
        for dir in galata_segments::partitions(staging) {
            for (cursor, path) in list_segments(&dir) {
                if let Ok(segment) = galata_segments::Segment::open(&path) {
                    staged.rows += (0..segment.row_groups())
                        .map(|g| segment.rows_in(g))
                        .sum::<usize>();
                }
                staged.bytes += std::fs::metadata(&path).map_or(0, |m| m.len());
                if let Cursor::Time { first_micros, .. } = cursor {
                    staged.oldest_micros = Some(
                        staged
                            .oldest_micros
                            .map_or(first_micros, |o| o.min(first_micros)),
                    );
                }
            }
        }
        staged
    }

    /// What staging holds, where staging is on.
    pub fn staged(&self) -> Staged {
        self.staged
    }

    /// Whether this handle stages its commits.
    pub fn is_staging(&self) -> bool {
        self.staging.is_some()
    }

    /// When a promotion last finished.
    pub fn last_promoted_micros(&self) -> Option<i64> {
        self.last_promoted_micros
    }

    /// Why the last promotion did not finish, until one does.
    pub fn promote_error(&self) -> Option<&str> {
        self.promote_error.as_deref()
    }

    /// The newest receipt a promotion has put in the archive.
    pub fn promoted_through(&self) -> Option<i64> {
        self.promoted_through
    }

    /// Staged segments this process set aside for not reading.
    pub fn set_aside(&self) -> usize {
        self.set_aside
    }
}

/// The `seq` column of a record batch: payloads and failure rows both have one.
fn seq_column(batch: &arrow::record_batch::RecordBatch) -> Option<&arrow::array::UInt64Array> {
    batch
        .column_by_name("seq")
        .and_then(|c| c.as_any().downcast_ref::<arrow::array::UInt64Array>())
}

fn seqs_of(batches: &[arrow::record_batch::RecordBatch]) -> Vec<u64> {
    batches
        .iter()
        .filter_map(seq_column)
        .flat_map(|a| a.values().iter().copied())
        .collect()
}

/// Which of `seqs` the archive partition `dir` already holds, read only from
/// segments whose names overlap `cursor`'s receipt range.
fn archived_seqs(dir: &Path, cursor: Cursor, seqs: &[u64]) -> std::collections::HashSet<u64> {
    let mut present = std::collections::HashSet::new();
    let Cursor::Time {
        first_micros,
        last_micros,
        ..
    } = cursor
    else {
        return present;
    };
    let wanted: std::collections::HashSet<u64> = seqs.iter().copied().collect();
    for (other, path) in list_segments(dir) {
        let Cursor::Time {
            first_micros: lo,
            last_micros: hi,
            ..
        } = other
        else {
            continue;
        };
        if hi < first_micros || lo > last_micros {
            continue;
        }
        let Ok(batches) = read_segment_range(&path, first_micros, last_micros.saturating_add(1))
        else {
            continue;
        };
        for seq in seqs_of(&batches) {
            if wanted.contains(&seq) {
                present.insert(seq);
            }
        }
    }
    present
}

/// Copy a staged segment into `dir` under the same name: written to the
/// segment's temporary name, synced, then renamed, so a reader sees all of it
/// or nothing, and its name in the archive is proof the copy finished.
fn copy_segment(staged: &Path, dir: &Path, cursor: Cursor) -> Result<(), RecordError> {
    let io = |path: &Path, source: std::io::Error| {
        RecordError::Segment(SegmentError::Write {
            path: path.to_path_buf(),
            source,
        })
    };
    std::fs::create_dir_all(dir).map_err(|e| io(dir, e))?;
    let temp = dir.join(cursor.temp_file_name());
    let target = dir.join(cursor.file_name());
    std::fs::copy(staged, &temp).map_err(|e| io(&temp, e))?;
    std::fs::File::open(&temp)
        .and_then(|f| f.sync_all())
        .map_err(|e| io(&temp, e))?;
    std::fs::rename(&temp, &target).map_err(|e| io(&target, e))?;
    // The rename durable too, where the platform allows syncing a directory.
    let _ = std::fs::File::open(dir).and_then(|d| d.sync_all());
    Ok(())
}

fn remove_staged(path: &Path) -> Result<(), RecordError> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(RecordError::Segment(SegmentError::Write {
            path: path.to_path_buf(),
            source,
        })),
    }
}

/// Remove `dir` and its parents up to, not including, `root`, while each is
/// empty. Best effort: staging keeps no empty partitions.
fn remove_empty_dirs(dir: &Path, root: &Path) {
    let mut at = dir.to_path_buf();
    while at.starts_with(root) && at != root {
        if std::fs::remove_dir(&at).is_err() {
            return;
        }
        let Some(parent) = at.parent() else {
            return;
        };
        at = parent.to_path_buf();
    }
}

/// `<venue|market>=<value>/kind=<kind>/date=<yyyy-mm-dd>`
///
/// The address above kind: the record's unit is whatever is retained, replayed
/// or dropped as a subtree.
pub fn partition_of(address: &PayloadAddress, kind: &str, recv_micros: i64) -> PathBuf {
    PathBuf::from(address.to_string())
        .join(format!("kind={kind}"))
        .join(format!("date={}", date_of(recv_micros)))
}

/// The same, for bytes a venue sent.
pub fn venue_partition_of(venue: &str, kind: &str, recv_micros: i64) -> PathBuf {
    partition_of(&PayloadAddress::Venue(venue.to_string()), kind, recv_micros)
}

fn group_by_partition(payloads: Vec<Payload>) -> Vec<(PathBuf, Vec<Payload>)> {
    let mut out: Vec<(PathBuf, Vec<Payload>)> = Vec::new();
    for payload in payloads {
        let partition = partition_of(&payload.address, &payload.kind, payload.recv_micros);
        match out.iter_mut().find(|(p, _)| *p == partition) {
            Some((_, group)) => group.push(payload),
            None => out.push((partition, vec![payload])),
        }
    }
    out
}

fn group_failures_by_partition(failures: Vec<Failure>) -> Vec<(PathBuf, Vec<Failure>)> {
    let mut out: Vec<(PathBuf, Vec<Failure>)> = Vec::new();
    for failure in failures {
        // Beside the payload it refers to: the SAME partition, by kind. Not by
        // channel — see `Failure::kind`. And under the same account, where the
        // payload was about one.
        let partition = match &failure.account {
            Some(account) => partition_of(
                &PayloadAddress::Account(account.clone()),
                &failure.kind,
                failure.recv_micros,
            ),
            None => venue_partition_of(&failure.venue, &failure.kind, failure.recv_micros),
        };
        match out.iter_mut().find(|(p, _)| *p == partition) {
            Some((_, group)) => group.push(failure),
            None => out.push((partition, vec![failure])),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_address_sits_above_kind() {
        let p = venue_partition_of("hyperliquid", "quotes", 1_758_326_400_000_000);
        assert_eq!(
            p,
            PathBuf::from("venue=hyperliquid/kind=quotes/date=2025-09-20"),
            "one venue's bytes must be a single subtree"
        );
    }

    #[test]
    fn a_market_addressed_payload_names_no_venue() {
        let address = PayloadAddress::Market("btc_basis".into());
        let p = partition_of(&address, "signals", 0);
        assert_eq!(
            p,
            PathBuf::from("market=btc_basis/kind=signals/date=1970-01-01")
        );
        assert_eq!(address.key(), "market");
    }

    fn main_account() -> AccountAddress {
        AccountAddress {
            venue: "hyperliquid".into(),
            account: "acct".into(),
            fingerprint: "0123456789abcdef".into(),
        }
    }

    #[test]
    fn an_account_sits_under_its_venue_and_its_fingerprint_stays_out_of_the_path() {
        let address = PayloadAddress::Account(main_account());
        let p = partition_of(&address, "margin", 1_758_326_400_000_000);
        assert_eq!(
            p,
            PathBuf::from("venue=hyperliquid/account=acct/kind=margin/date=2025-09-20")
        );
        assert!(!p.to_string_lossy().contains("0123456789abcdef"));
        assert_eq!(
            address.value(),
            "hyperliquid",
            "the row's column is the venue"
        );
    }

    #[test]
    fn an_account_segment_carries_its_alias_and_fingerprint_in_the_footer() {
        let dir = tempfile::tempdir().unwrap();
        let mut archive = Archive::open(dir.path());
        archive
            .append(Payload {
                seq: 1,
                recv_micros: 1_758_326_400_000_000,
                address: PayloadAddress::Account(main_account()),
                channel: "clearinghouseState".into(),
                kind: "margin".into(),
                symbol: None,
                origin: Origin::Fetched,
                payload: b"{}".to_vec(),
            })
            .unwrap();
        let dir = dir
            .path()
            .join("venue=hyperliquid/account=acct/kind=margin/date=2025-09-20");
        let segment = std::fs::read_dir(&dir)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        assert_eq!(
            galata_segments::label(&segment, ACCOUNT_LABEL)
                .unwrap()
                .as_deref(),
            Some("acct")
        );
        assert_eq!(
            galata_segments::label(&segment, ACCOUNT_FP_LABEL)
                .unwrap()
                .as_deref(),
            Some("0123456789abcdef")
        );
    }

    #[test]
    fn an_accounts_failure_lands_beside_its_payload() {
        let dir = tempfile::tempdir().unwrap();
        let mut archive = Archive::open(dir.path());
        archive.append_failure(Failure {
            seq: 1,
            recv_micros: 1_758_326_400_000_000,
            venue: "hyperliquid".into(),
            account: Some(main_account()),
            channel: "clearinghouseState".into(),
            kind: "margin".into(),
            error: "nope".into(),
        });
        archive.flush().unwrap();
        assert!(
            dir.path()
                .join("venue=hyperliquid/account=acct/kind=margin/date=2025-09-20/failures")
                .is_dir()
        );
    }

    // ---- stage-capture-segments-in-its-volume ------------------------------

    const T0: i64 = 1_796_774_400_000_000; // 2026-12-09T00:00:00Z
    const SEC: i64 = 1_000_000;

    fn quote(seq: u64, recv: i64, kind: &str) -> Payload {
        Payload {
            seq,
            recv_micros: recv,
            address: PayloadAddress::Venue("hyperliquid".into()),
            channel: "bbo".into(),
            kind: kind.into(),
            symbol: Some("BTC".into()),
            origin: Origin::Streamed,
            payload: format!(r#"{{"seq":{seq}}}"#).into_bytes(),
        }
    }

    fn failure(seq: u64, recv: i64, kind: &str) -> Failure {
        Failure {
            seq,
            recv_micros: recv,
            venue: "hyperliquid".into(),
            account: None,
            channel: "bbo".into(),
            kind: kind.into(),
            error: "would not parse".into(),
        }
    }

    struct Roots {
        _dir: tempfile::TempDir,
        archive: PathBuf,
        staging: PathBuf,
    }

    fn roots() -> Roots {
        let dir = tempfile::tempdir().unwrap();
        let archive = dir.path().join("archive");
        let staging = dir.path().join("staging");
        std::fs::create_dir_all(&archive).unwrap();
        std::fs::create_dir_all(&staging).unwrap();
        Roots {
            _dir: dir,
            archive,
            staging,
        }
    }

    fn staged_archive(r: &Roots) -> Archive {
        Archive::open(&r.archive)
            .scoped_to("hyperliquid")
            .with_staging(&r.staging)
    }

    /// Segment files under `root`, temporaries excluded.
    fn segments_under(root: &Path) -> Vec<PathBuf> {
        galata_segments::partitions(root)
            .into_iter()
            .flat_map(|dir| list_segments(&dir).into_iter().map(|(_, p)| p))
            .collect()
    }

    fn quotes_dir(root: &Path) -> PathBuf {
        root.join("venue=hyperliquid/kind=quotes/date=2026-12-09")
    }

    /// Each payload's sequence in the archive, as replay reads it back.
    fn archived(root: &Path) -> Vec<u64> {
        crate::replay::read_all(root)
            .unwrap()
            .iter()
            .map(|r| r.seq())
            .collect()
    }

    /// Three flushes of quotes and one of trades, with a failure row.
    fn three_flushes(archive: &mut Archive) {
        for i in 0..3u64 {
            archive
                .append(quote(10 + i, T0 + i as i64 * 2 * SEC, "quotes"))
                .unwrap();
            archive.flush().unwrap();
        }
        archive.append(quote(20, T0 + 7 * SEC, "trades")).unwrap();
        archive.append_failure(failure(21, T0 + 7 * SEC, "quotes"));
        archive.flush().unwrap();
    }

    #[test]
    fn a_staged_flush_lands_in_staging_and_not_in_the_archive() {
        let r = roots();
        let mut archive = staged_archive(&r);
        three_flushes(&mut archive);
        // A fetched payload is committed at once, into staging too.
        archive
            .append(Payload {
                origin: Origin::Fetched,
                ..quote(30, T0 + 9 * SEC, "candles")
            })
            .unwrap();
        assert!(segments_under(&r.archive).is_empty());
        assert_eq!(
            segments_under(&r.staging).len(),
            6,
            "3 + trades + failure + candles"
        );
        let staged = archive.staged();
        assert_eq!(staged.rows, 6);
        assert_eq!(staged.oldest_micros, Some(T0));
        assert!(staged.bytes > 0);
        assert_eq!(
            archive.last_durable(),
            Some(T0 + 9 * SEC),
            "what is staged is durable"
        );
    }

    #[test]
    fn without_staging_nothing_changes() {
        let r = roots();
        let mut archive = Archive::open(&r.archive).scoped_to("hyperliquid");
        three_flushes(&mut archive);
        assert_eq!(segments_under(&r.archive).len(), 5);
        assert_eq!(archive.staged(), Staged::default());
        assert_eq!(archive.promote(T0).unwrap(), Promoted::default());
    }

    #[test]
    fn a_staged_flush_that_fails_keeps_its_payloads_and_marks_the_earliest() {
        let r = roots();
        // Staging that cannot hold a directory.
        std::fs::remove_dir(&r.staging).unwrap();
        std::fs::write(&r.staging, b"not a directory").unwrap();
        let mut archive = staged_archive(&r);
        archive.append(quote(1, T0 + 5 * SEC, "quotes")).unwrap();
        assert!(archive.flush().is_err());
        assert_eq!(archive.buffered(), 1, "nothing lost");
        let marked =
            std::fs::read_to_string(r.archive.join("venue=hyperliquid").join(UNFLUSHED)).unwrap();
        assert_eq!(marked, (T0 + 5 * SEC).to_string());
    }

    #[test]
    fn a_promotion_merges_each_partition_into_one_archive_segment() {
        let r = roots();
        let mut archive = staged_archive(&r);
        three_flushes(&mut archive);
        let done = archive.promote(T0 + 60 * SEC).unwrap();
        assert_eq!(done.rows, 5);
        assert_eq!(
            list_segments(&quotes_dir(&r.archive)).len(),
            1,
            "three flushes, one segment"
        );
        assert_eq!(
            list_segments(&quotes_dir(&r.archive).join("failures")).len(),
            1
        );
        assert_eq!(archived(&r.archive), vec![10, 11, 12, 20]);
        assert!(segments_under(&r.staging).is_empty());
        assert!(
            std::fs::read_dir(&r.staging).unwrap().next().is_none(),
            "staging keeps no empty partitions"
        );
        assert_eq!(archive.staged(), Staged::default());
        assert_eq!(archive.last_promoted_micros(), Some(T0 + 60 * SEC));
        assert_eq!(archive.promoted_through(), Some(T0 + 7 * SEC));
    }

    #[test]
    fn a_staged_segment_that_does_not_read_is_set_aside_and_the_rest_promoted() {
        let r = roots();
        let mut archive = staged_archive(&r);
        three_flushes(&mut archive);
        // What a reboot left: a segment whose name says it is whole and
        // whose bytes are not. The middle of the three quote flushes.
        let staged = list_segments(&quotes_dir(&r.staging));
        let torn = staged[1].1.clone();
        let len = std::fs::metadata(&torn).unwrap().len() as usize;
        let mut bytes = b"PAR1".to_vec();
        bytes.resize(len - 4, 0x0f);
        bytes.extend_from_slice(b"PAR1");
        std::fs::write(&torn, bytes).unwrap();

        let done = archive.promote(T0 + 60 * SEC).unwrap();
        assert_eq!(done.set_aside, 1);
        assert_eq!(archive.set_aside(), 1);
        assert_eq!(archive.promote_error(), None);
        assert_eq!(
            archived(&r.archive),
            vec![10, 12, 20],
            "the rest of its partition, and the partitions after it"
        );
        assert!(segments_under(&r.staging).is_empty());
        let kept = torn.with_file_name(format!(
            "{}{UNREADABLE_SUFFIX}",
            torn.file_name().unwrap().to_str().unwrap()
        ));
        assert!(
            kept.exists(),
            "kept for whoever looks, under a name no listing reads"
        );
        assert_eq!(archive.staged(), Staged::default());
        assert_eq!(
            archive.promote(T0 + 120 * SEC).unwrap().set_aside,
            0,
            "set aside once"
        );
    }

    #[test]
    fn a_promoted_account_segment_keeps_its_labels() {
        let r = roots();
        let mut archive = Archive::open(&r.archive).with_staging(&r.staging);
        for i in 0..2u64 {
            archive
                .append(Payload {
                    address: PayloadAddress::Account(main_account()),
                    origin: Origin::Fetched,
                    ..quote(i + 1, T0 + i as i64 * SEC, "margin")
                })
                .unwrap();
        }
        archive.promote(T0).unwrap();
        let dir = r
            .archive
            .join("venue=hyperliquid/account=acct/kind=margin/date=2026-12-09");
        let segments = list_segments(&dir);
        assert_eq!(segments.len(), 1);
        assert_eq!(
            galata_segments::label(&segments[0].1, ACCOUNT_FP_LABEL)
                .unwrap()
                .as_deref(),
            Some("0123456789abcdef")
        );
    }

    /// The staged segment a promotion would copy, merged as it merges it.
    fn merged_in_staging(r: &Roots) -> (Cursor, PathBuf) {
        galata_segments::compact_partition(&quotes_dir(&r.staging), Codec::Zstd).unwrap();
        let mut listed = list_segments(&quotes_dir(&r.staging));
        assert_eq!(listed.len(), 1);
        listed.remove(0)
    }

    #[test]
    fn killed_after_the_merge_in_staging() {
        let r = roots();
        let mut archive = staged_archive(&r);
        three_flushes(&mut archive);
        merged_in_staging(&r);
        drop(archive);
        let mut next = staged_archive(&r);
        next.promote(T0 + 60 * SEC).unwrap();
        assert_eq!(archived(&r.archive), vec![10, 11, 12, 20]);
        assert!(segments_under(&r.staging).is_empty());
    }

    #[test]
    fn killed_while_the_copy_was_a_temporary() {
        let r = roots();
        let mut archive = staged_archive(&r);
        three_flushes(&mut archive);
        let (cursor, staged) = merged_in_staging(&r);
        let dir = quotes_dir(&r.archive);
        std::fs::create_dir_all(&dir).unwrap();
        // Half a file, under the temporary name: never read.
        let bytes = std::fs::read(&staged).unwrap();
        std::fs::write(dir.join(cursor.temp_file_name()), &bytes[..bytes.len() / 2]).unwrap();
        drop(archive);
        let mut next = staged_archive(&r);
        next.promote(T0 + 60 * SEC).unwrap();
        assert_eq!(archived(&r.archive), vec![10, 11, 12, 20]);
    }

    #[test]
    fn killed_after_the_rename_before_the_staged_copy_was_removed() {
        let r = roots();
        let mut archive = staged_archive(&r);
        three_flushes(&mut archive);
        let (cursor, staged) = merged_in_staging(&r);
        copy_segment(&staged, &quotes_dir(&r.archive), cursor).unwrap();
        drop(archive);
        let mut next = staged_archive(&r);
        let done = next.promote(T0 + 60 * SEC).unwrap();
        assert_eq!(done.already_there, 1);
        assert_eq!(archived(&r.archive), vec![10, 11, 12, 20], "each once");
        assert!(segments_under(&r.staging).is_empty());
    }

    #[test]
    fn a_copy_compacted_away_before_the_drain_is_found_by_its_sequences() {
        let r = roots();
        // An archived segment from later in the same hour and day.
        let mut earlier = Archive::open(&r.archive).scoped_to("hyperliquid");
        earlier.append(quote(1, T0 + 600 * SEC, "quotes")).unwrap();
        earlier.flush().unwrap();
        let mut archive = staged_archive(&r);
        three_flushes(&mut archive);
        let (cursor, staged) = merged_in_staging(&r);
        copy_segment(&staged, &quotes_dir(&r.archive), cursor).unwrap();
        // Flows' compaction merges the copy away under another name.
        galata_segments::compact_partition(&quotes_dir(&r.archive), Codec::Zstd).unwrap();
        assert!(!quotes_dir(&r.archive).join(cursor.file_name()).exists());
        drop(archive);
        let mut next = staged_archive(&r);
        let done = next.promote(T0 + 60 * SEC).unwrap();
        assert_eq!(done.already_there, 1);
        assert_eq!(archived(&r.archive), vec![10, 11, 12, 20, 1], "none twice");
    }

    #[test]
    fn a_staged_segment_inside_a_compacted_hour_is_promoted_not_dropped() {
        let r = roots();
        // The archive holds receipts on both sides of the staged range,
        // compacted into one segment whose range spans it.
        let mut around = Archive::open(&r.archive).scoped_to("hyperliquid");
        around.append(quote(1, T0 + SEC, "quotes")).unwrap();
        around.flush().unwrap();
        around.append(quote(99, T0 + 100 * SEC, "quotes")).unwrap();
        around.flush().unwrap();
        galata_segments::compact_partition(&quotes_dir(&r.archive), Codec::Zstd).unwrap();
        let spanning = list_segments(&quotes_dir(&r.archive));
        assert_eq!(spanning.len(), 1, "one compacted segment");
        let mut archive = staged_archive(&r);
        for i in 0..3u64 {
            archive
                .append(quote(10 + i, T0 + (20 + i as i64 * 2) * SEC, "quotes"))
                .unwrap();
            archive.flush().unwrap();
        }
        archive.promote(T0 + 120 * SEC).unwrap();
        assert_eq!(archived(&r.archive), vec![1, 10, 11, 12, 99]);
    }

    #[test]
    fn a_staged_segment_partly_archived_writes_only_the_rest() {
        let r = roots();
        let mut archive = staged_archive(&r);
        for i in 0..3u64 {
            archive
                .append(quote(10 + i, T0 + i as i64 * 2 * SEC, "quotes"))
                .unwrap();
            archive.flush().unwrap();
        }
        // The archive somehow already holds the middle row.
        let mut other = Archive::open(&r.archive).scoped_to("hyperliquid");
        other.append(quote(11, T0 + 2 * SEC, "quotes")).unwrap();
        other.flush().unwrap();
        archive.promote(T0 + 60 * SEC).unwrap();
        assert_eq!(archived(&r.archive), vec![10, 11, 12], "11 once");
    }

    #[test]
    fn staged_and_unstaged_writes_read_back_the_same() {
        // Promotions at irregular points, fetched rows, failure rows, two
        // days: the record replay reads is the record an unstaged write gave.
        let plain = roots();
        let staged = roots();
        let mut a = Archive::open(&plain.archive).scoped_to("hyperliquid");
        let mut b = staged_archive(&staged);
        let mut seq = 0u64;
        for step in 0..200i64 {
            for kind in ["quotes", "trades"] {
                seq += 1;
                let recv = T0 - 60 * SEC + step * 2 * SEC + seq as i64;
                let row = if step % 37 == 0 {
                    Payload {
                        origin: Origin::Fetched,
                        ..quote(seq, recv, "candles")
                    }
                } else {
                    quote(seq, recv, kind)
                };
                a.append(row.clone()).unwrap();
                b.append(row).unwrap();
                if step % 23 == 0 {
                    a.append_failure(failure(seq, recv, kind));
                    b.append_failure(failure(seq, recv, kind));
                }
            }
            a.flush().unwrap();
            b.flush().unwrap();
            if [11, 12, 50, 97, 150].contains(&step) {
                b.promote(T0).unwrap();
            }
        }
        b.promote(T0).unwrap();
        assert_eq!(
            crate::replay::read_all(&plain.archive).unwrap(),
            crate::replay::read_all(&staged.archive).unwrap()
        );
        let failures = |root: &Path| -> Vec<u64> {
            let mut all: Vec<u64> = galata_segments::partitions(root)
                .into_iter()
                .filter(|d| d.ends_with("failures"))
                .flat_map(|d| list_segments(&d).into_iter().map(|(_, p)| p))
                .flat_map(|p| seqs_of(&galata_segments::read_segment(&p).unwrap()))
                .collect();
            all.sort_unstable();
            all
        };
        assert_eq!(failures(&plain.archive), failures(&staged.archive));
        assert!(!failures(&plain.archive).is_empty());
    }

    #[test]
    fn an_hour_of_two_second_flushes_is_at_most_thirteen_archive_segments() {
        let r = roots();
        let mut archive = staged_archive(&r);
        let start = T0 + 3_600 * SEC; // 01:00, inside one day
        let mut last_promotion = start;
        for step in 0..1_800i64 {
            let now = start + step * 2 * SEC;
            archive.append(quote(step as u64, now, "quotes")).unwrap();
            archive.flush().unwrap();
            if now - last_promotion >= 300 * SEC {
                archive.promote(now).unwrap();
                last_promotion = now;
            }
        }
        archive.promote(start + 3_600 * SEC).unwrap();
        let segments = list_segments(&quotes_dir(&r.archive)).len();
        assert!(segments <= 13, "{segments} segments for an hour");
        assert_eq!(archived(&r.archive).len(), 1_800);
    }

    /// **Measurement, not a check** (task 3.6): one promotion of 300 s of a
    /// Hyperliquid-shaped load, eight partitions flushed every two seconds,
    /// about 1.2 MB of payloads. Run with
    /// `cargo test --release -p galata-datawatch --lib one_promotion_of_five_minutes -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn one_promotion_of_five_minutes() {
        let r = roots();
        let mut archive = staged_archive(&r);
        let kinds = [
            "candles",
            "funding",
            "quotes",
            "trades",
            "pong",
            "instruments",
            "gaps",
            "subscriptionResponse",
        ];
        let mut seq = 0u64;
        for step in 0..150i64 {
            for kind in kinds {
                for row in 0..10i64 {
                    seq += 1;
                    let mut p = quote(seq, T0 + step * 2 * SEC + row, kind);
                    p.payload = vec![b'x'; 100];
                    archive.append(p).unwrap();
                }
            }
            archive.flush().unwrap();
        }
        let staged = archive.staged();
        let started = std::time::Instant::now();
        let done = archive.promote(T0 + 300 * SEC).unwrap();
        let took = started.elapsed();
        println!(
            "promoted {} rows ({} staged bytes) into {} segments in {:?}",
            done.rows, staged.bytes, done.segments, took
        );
        assert_eq!(done.segments, kinds.len());
    }

    #[test]
    fn a_failing_promotion_keeps_what_is_staged_and_says_why() {
        let r = roots();
        // An archive root that cannot hold a directory.
        std::fs::remove_dir(&r.archive).unwrap();
        std::fs::write(&r.archive, b"not a directory").unwrap();
        let mut archive = staged_archive(&r);
        for interval in 0..3i64 {
            archive
                .append(quote(
                    interval as u64 + 1,
                    T0 + interval * 300 * SEC,
                    "quotes",
                ))
                .unwrap();
            archive.flush().unwrap();
            assert!(archive.promote(T0 + interval * 300 * SEC).is_err());
            assert_eq!(archive.staged().rows, interval as usize + 1, "growing");
            assert_eq!(archive.staged().oldest_micros, Some(T0));
            assert!(archive.promote_error().is_some());
            assert_eq!(archive.last_promoted_micros(), None);
        }
        // The archive comes back.
        std::fs::remove_file(&r.archive).unwrap();
        std::fs::create_dir_all(&r.archive).unwrap();
        archive.promote(T0 + 900 * SEC).unwrap();
        assert_eq!(archive.promote_error(), None);
        assert_eq!(archive.staged(), Staged::default());
        assert_eq!(archived(&r.archive), vec![1, 2, 3], "nothing lost");
    }
}
