//! The ledger, projected: an account's rows as typed Parquet, under its own
//! owner-only root.
//!
//! ```text
//!   var/ledger          the record: venue payloads, verbatim
//!     ──events::read──▶ rows (normalised, one per identity, our own aliased)
//!     ──write──▶ <tape>/venue=<v>/account=<alias>/kind=<kind>/rows.parquet
//! ```
//!
//! **Never under the market tape.** An account's rows name an account, not
//! an instrument, and the market tape is what galata-markets serves
//! (`tape/schema.rs`, "Projecting the ledger is a later change, with its own
//! schema"). This root is held as `var/ledger` is: `0700`, refused otherwise.
//!
//! **Written by the ledger process, from the rows the fold read.** `read()`
//! aliases our own counterparties through the fingerprint key, and the lane
//! holds no credential, which is why the fold runs there (roadmap Tier 14).
//!
//! **Events: one file per kind, rewritten whole each pass** (`galata_segments::
//! write_file`): fills, funding, ledger updates, order updates and PnL points
//! are thousands of rows, so a rewrite is deterministic, never duplicates, and
//! needs no replacement rule. An empty kind is still a file, with zero rows:
//! *this account has no fills* is a statement a reader can find.
//!
//! **State: appended as segments** (`bound-ledger-memory`). Margin, positions,
//! balances and the rest of an account's state are a statement every read,
//! hundreds of thousands of rows within days, and writing them whole meant the
//! ledger holding them all. Each pass appends the state rows it read as one
//! segment per kind and receipt day, `<kind>/date=<day>/t-<first>_<last>_
//! <pid>_<seq>.parquet`, after the **mark**: the newest receipt the kind
//! already holds, read from disk at a start, so a start that reads the record
//! again appends nothing twice. A closed day's segments are merged into one
//! by the ledger's first pass of the next ([`StateWriter::compact_closed`]);
//! interrupted, a day is on disk twice and read once. The whole file a kind
//! was written as before this change stays, read before its segments: no
//! migration. A state kind with neither is written as an empty whole file,
//! the statement an empty kind always was ([`ensure_kind`]).
//!
//! [`read`] and [`newest`] read both forms. **To roll the ledger back** to a
//! build that writes state whole, remove the state kinds' `date=*` segments
//! first: that build rewrites every row whole from its record, and a reader
//! of both would see each twice.
//!
//! **`orders` is the newest read's set, and only that.** An open order is
//! state, and a read that found none leaves no row to be newest: kept with
//! every earlier set, the last non-empty one would read as resting still. So
//! the caller states when the open orders were last read, the file holds that
//! read's rows, zero where it found none, and **no file** is written for an
//! account whose open orders were never read, so that *nothing rests* and
//! *nothing known* stay apart.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanBuilder, Decimal128Builder, Int64Builder, StringBuilder, UInt16Builder,
    UInt32Builder, UInt64Builder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use galata_wire::{
    Collateral, Counterparty, Effect, Envelope, Event, Fill, FundingPayment, Kind, Margin,
    MarginState, Num, Order, PnlPoint, Position, PositionState,
};

use crate::ledger::accounts::LedgerError;

/// The kinds this projection writes: every kind the fold reads, and the
/// account's state read beside them — its balances, its borrowing and the
/// margin figures the venue states with them, and its open orders. The fold
/// pass reads all of these and folds only its own.
pub const PROJECTED: [Kind; 15] = [
    Kind::Fills,
    Kind::FundingPayments,
    Kind::Margin,
    Kind::Positions,
    Kind::LedgerUpdates,
    Kind::Balances,
    Kind::BorrowLend,
    Kind::LendHealth,
    Kind::PortfolioMargin,
    Kind::TokenMargin,
    Kind::Orders,
    Kind::OrderUpdates,
    Kind::PnlHistory,
    Kind::Liquidations,
    Kind::FillRevisions,
];

/// The kinds projected for a venue read by wallet (Derive): each subaccount's
/// margin, positions, collateral and open orders, as the venue states them,
/// and its order updates, fills, funding and value history, its deposits,
/// withdrawals and transfers, its liquidations and its options' settlements.
pub const WALLET_PROJECTED: [Kind; 12] = [
    Kind::MarginState,
    Kind::PositionState,
    Kind::Collateral,
    Kind::Orders,
    Kind::OrderUpdates,
    Kind::Fills,
    Kind::FundingPayments,
    Kind::PnlHistory,
    Kind::LedgerUpdates,
    Kind::Liquidations,
    Kind::OptionSettlements,
    Kind::FillRevisions,
];

/// An account's newest rows of one kind, and the time they were stated: the
/// rows of the latest read. **The time is the read's receipt**, since these
/// answers state none of their own. `None` where the kind holds no rows.
///
/// What a reader of the account's state asks — the margin engine, for one —
/// so that it never takes a balance from one read beside another's.
pub fn newest(
    root: &Path,
    venue: &str,
    account: &str,
    kind: Kind,
) -> Result<Option<(i64, RecordBatch)>, ProjectError> {
    let schema = schema_for(kind).ok_or(ProjectError::Arrow {
        kind,
        detail: "not a projected kind".into(),
    })?;
    // **The newest segment holds the newest read whole** (`bound-ledger-
    // memory`, D5): a pass writes each read's rows in one segment. Without
    // segments, the whole file, as before.
    let path = path_of(root, venue, account, kind);
    let newest_segment = segments(root, venue, account, kind)
        .into_iter()
        .max_by_key(|s| (s.last_micros, s.first_micros));
    let batches = match newest_segment {
        Some(segment) => galata_segments::read_segment(&segment.path)?,
        None => galata_segments::read_segment(&path)?,
    };
    let batches = to_schema(&schema, kind, batches)?;
    let all =
        arrow::compute::concat_batches(&schema, &batches).map_err(|e| ProjectError::Arrow {
            kind,
            detail: e.to_string(),
        })?;
    let recv = all
        .column_by_name("recv_micros")
        .and_then(|c| c.as_any().downcast_ref::<arrow::array::Int64Array>())
        .ok_or(ProjectError::Arrow {
            kind,
            detail: "no recv_micros column".into(),
        })?;
    let Some(latest) = arrow::compute::max(recv) else {
        return Ok(None);
    };
    let mask =
        arrow::compute::kernels::cmp::eq(recv, &arrow::array::Int64Array::new_scalar(latest))
            .map_err(|e| ProjectError::Arrow {
                kind,
                detail: e.to_string(),
            })?;
    let rows =
        arrow::compute::filter_record_batch(&all, &mask).map_err(|e| ProjectError::Arrow {
            kind,
            detail: e.to_string(),
        })?;
    Ok(Some((latest, rows)))
}

/// **A file written before a column was added reads with that column null.**
///
/// A kind gains a nullable column at its end now and then (`liquidated`;
/// `fill_model`, `strategy`, `reason`, `below_maintenance`, `margin_model`
/// with `add-paper-trading`), and the files already written lack it until
/// their writer rewrites them. A reader built after the change must still
/// read them. A column the file lacks that is NOT nullable, or one whose type
/// differs, is refused: that is not an older file, it is a different one.
fn to_schema(
    schema: &SchemaRef,
    kind: Kind,
    batches: Vec<RecordBatch>,
) -> Result<Vec<RecordBatch>, ProjectError> {
    batches
        .into_iter()
        .map(|batch| {
            if batch.schema().fields() == schema.fields() {
                return Ok(batch);
            }
            let columns = schema
                .fields()
                .iter()
                .map(|field| match batch.column_by_name(field.name()) {
                    Some(column) if column.data_type() == field.data_type() => Ok(column.clone()),
                    None if field.is_nullable() => Ok(arrow::array::new_null_array(
                        field.data_type(),
                        batch.num_rows(),
                    )),
                    _ => Err(ProjectError::Arrow {
                        kind,
                        detail: format!(
                            "the file's column {} is missing or of another type",
                            field.name()
                        ),
                    }),
                })
                .collect::<Result<Vec<ArrayRef>, _>>()?;
            RecordBatch::try_new(schema.clone(), columns).map_err(|e| ProjectError::Arrow {
                kind,
                detail: e.to_string(),
            })
        })
        .collect()
}

/// **Every row one account's kind holds**, as one batch in the kind's
/// columns: what galata-markets answers an account's history from, up to the
/// projection's bound (`add-markets-accounts`, design D4). `None` where no
/// file was written: for open orders, never read; for any other kind, never
/// projected.
pub fn read(
    root: &Path,
    venue: &str,
    account: &str,
    kind: Kind,
) -> Result<Option<RecordBatch>, ProjectError> {
    read_window(root, venue, account, kind, None)
}

/// [`read`], **skipping segments a receipt window cannot reach**: those whose
/// name says every row was received before `from` or after `to`, both
/// inclusive. The whole file a kind was written as before `bound-ledger-
/// memory` has no range in its name, so it is always read; rows outside the
/// window are the caller's to drop, as they always were.
pub fn read_window(
    root: &Path,
    venue: &str,
    account: &str,
    kind: Kind,
    window: Option<(i64, i64)>,
) -> Result<Option<RecordBatch>, ProjectError> {
    let path = path_of(root, venue, account, kind);
    let schema = schema_for(kind).ok_or(ProjectError::Arrow {
        kind,
        detail: "not a projected kind".into(),
    })?;
    let whole = path.is_file();
    let mut parts: Vec<Segment> = segments(root, venue, account, kind)
        .into_iter()
        .filter(|s| window.is_none_or(|(from, to)| s.last_micros >= from && s.first_micros <= to))
        .collect();
    if !whole && parts.is_empty() && !has_segments(root, venue, account, kind) {
        return Ok(None);
    }
    parts.sort_by_key(|s| (s.first_micros, s.last_micros));
    let mut batches = Vec::new();
    if whole {
        batches.extend(galata_segments::read_segment(&path)?);
    }
    for part in &parts {
        batches.extend(galata_segments::read_segment(&part.path)?);
    }
    let batches = to_schema(&schema, kind, batches)?;
    arrow::compute::concat_batches(&schema, &batches)
        .map(Some)
        .map_err(|e| ProjectError::Arrow {
            kind,
            detail: e.to_string(),
        })
}

/// **The newest receipt one account's kind holds**, without decoding its
/// rows: what a listing of accounts states for each kind. A state kind's
/// segments are named by the receipts they hold, so their newest is read off
/// the names; a whole file, by decoding its `recv_micros` column alone. Equal
/// to the largest `recv_micros` [`read`] returns. `Ok(None)` where nothing
/// was written, as [`read`]; `Ok(Some(None))` where what was written holds no
/// row.
pub fn newest_receipt(
    root: &Path,
    venue: &str,
    account: &str,
    kind: Kind,
) -> Result<Option<Option<i64>>, ProjectError> {
    let path = path_of(root, venue, account, kind);
    let whole = path.is_file();
    let parts = segments(root, venue, account, kind);
    if !whole && parts.is_empty() {
        return Ok(None);
    }
    let from_names = parts.iter().map(|s| s.last_micros).max();
    let from_whole = if whole {
        galata_segments::max_i64(&path, "recv_micros")?
    } else {
        None
    };
    Ok(Some(from_names.max(from_whole)))
}

/// **The kinds whose rows are an account's state, read again and again**
/// (`bound-ledger-memory`, D1): a statement per read, not an event. Their
/// history is projected as segments, appended, and never held whole by the
/// ledger. Open orders are state too, but only the newest read's set is
/// projected, whole, so they are not among these.
pub fn is_state(kind: Kind) -> bool {
    matches!(
        kind,
        Kind::Margin
            | Kind::Positions
            | Kind::Balances
            | Kind::BorrowLend
            | Kind::LendHealth
            | Kind::PortfolioMargin
            | Kind::TokenMargin
            | Kind::MarginState
            | Kind::PositionState
            | Kind::Collateral
    )
}

/// One appended segment of a state kind: `<kind>/date=<day>/t-<first>_<last>_
/// <pid>_<seq>.parquet`, named by the receipts it holds.
#[derive(Debug, Clone)]
struct Segment {
    first_micros: i64,
    last_micros: i64,
    path: PathBuf,
}

/// Every segment of one account's kind, **less what an interrupted
/// compaction left twice** (`galata_segments::nested_in`): a range on disk
/// twice is read once.
fn segments(root: &Path, venue: &str, account: &str, kind: Kind) -> Vec<Segment> {
    let Some(dir) = path_of(root, venue, account, kind)
        .parent()
        .map(Path::to_path_buf)
    else {
        return Vec::new();
    };
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut days: Vec<PathBuf> = entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| {
            p.is_dir()
                && p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("date="))
        })
        .collect();
    days.sort();
    for day in days {
        let listed = galata_segments::list_segments(&day);
        let doubled: std::collections::BTreeSet<PathBuf> =
            galata_segments::nested_in(&listed).into_iter().collect();
        for (cursor, path) in listed {
            if doubled.contains(&path) {
                continue;
            }
            if let galata_segments::Cursor::Time {
                first_micros,
                last_micros,
                ..
            } = cursor
            {
                out.push(Segment {
                    first_micros,
                    last_micros,
                    path,
                });
            }
        }
    }
    out
}

fn has_segments(root: &Path, venue: &str, account: &str, kind: Kind) -> bool {
    !segments(root, venue, account, kind).is_empty()
}

/// **The newest receipt one account's kind holds**, across the whole file and
/// the segments: what the ledger has already projected, so a start appends
/// only what came after it (`bound-ledger-memory`, D4). `None` where nothing
/// was ever projected.
pub fn mark(
    root: &Path,
    venue: &str,
    account: &str,
    kind: Kind,
) -> Result<Option<i64>, ProjectError> {
    Ok(newest_receipt(root, venue, account, kind)?.flatten())
}

/// **A state kind with nothing projected is still a statement** (`bound-
/// ledger-memory`): where an account's kind has neither a whole file nor a
/// segment, an empty whole file says *read, and none*, as an empty kind always
/// did, so a reader keeps telling it from *never projected*. Returns whether
/// it wrote one.
pub fn ensure_kind(
    root: &Path,
    venue: &str,
    account: &str,
    kind: Kind,
) -> Result<bool, ProjectError> {
    let path = path_of(root, venue, account, kind);
    if path.is_file() || has_segments(root, venue, account, kind) {
        return Ok(false);
    }
    crate::ledger::accounts::check_root(root)?;
    let batch = batch_for(kind, venue, account, &[])?;
    galata_segments::write_file(&path, &batch, galata_segments::Codec::Zstd)?;
    Ok(true)
}

/// Distinguishes two segments one process writes in one microsecond.
static SEGMENT_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// **Writes one account's state rows as they are read** (`bound-ledger-
/// memory`, D4): each call appends what is newer than the account's mark for
/// that kind, one segment per kind and receipt day, and moves the mark. The
/// rows given are kept by the caller until a call succeeds, so a write that
/// fails is a write that is tried again, never a hole; a row at or before the
/// mark is already on disk, and is dropped.
///
/// `by_account`: a wallet's rows (Derive) are its subaccounts', each written
/// under the row's own account, as [`write_by_account`] does.
#[derive(Debug)]
pub struct StateWriter {
    root: PathBuf,
    venue: String,
    account: String,
    by_account: bool,
    marks: std::collections::BTreeMap<(String, Kind), Option<i64>>,
    compacted_before: Option<String>,
}

impl StateWriter {
    /// A writer for one account's state, under the projection's `root`.
    pub fn new(root: &Path, venue: &str, account: &str, by_account: bool) -> StateWriter {
        StateWriter {
            root: root.to_path_buf(),
            venue: venue.to_string(),
            account: account.to_string(),
            by_account,
            marks: std::collections::BTreeMap::new(),
            compacted_before: None,
        }
    }

    /// Write `rows` and empty it; on an error, `rows` is left as it was given
    /// less nothing (what was written moved its mark, and is dropped on the
    /// retry). Rows of a kind that is not [`is_state`] are refused by
    /// leaving them out: they are not this writer's.
    pub fn write(&mut self, rows: &mut Vec<Envelope>) -> Result<usize, ProjectError> {
        if rows.is_empty() {
            return Ok(0);
        }
        crate::ledger::accounts::check_root(&self.root)?;
        type Group<'a> = std::collections::BTreeMap<(String, Kind, String), Vec<&'a Envelope>>;
        let mut groups: Group<'_> = std::collections::BTreeMap::new();
        for row in rows.iter() {
            let kind = row.kind();
            if !is_state(kind) {
                continue;
            }
            let account = if self.by_account {
                match row.account() {
                    Some(a) => a.as_str().to_string(),
                    None => continue,
                }
            } else {
                self.account.clone()
            };
            let day = crate::calendar::date_of(row.recv_micros);
            groups.entry((account, kind, day)).or_default().push(row);
        }
        let mut written = 0;
        for ((account, kind, day), group) in groups {
            let key = (account.clone(), kind);
            let mark = match self.marks.get(&key) {
                Some(mark) => *mark,
                None => {
                    let found = mark(&self.root, &self.venue, &account, kind)?;
                    self.marks.insert(key.clone(), found);
                    found
                }
            };
            let mut fresh: Vec<&Envelope> = group
                .into_iter()
                .filter(|e| mark.is_none_or(|m| e.recv_micros > m))
                .collect();
            if fresh.is_empty() {
                continue;
            }
            fresh.sort_by_key(|e| e.recv_micros);
            let first = fresh[0].recv_micros;
            let last = fresh[fresh.len() - 1].recv_micros;
            let batch = batch_for(kind, &self.venue, &account, &fresh)?;
            let cursor = galata_segments::Cursor::Time {
                first_micros: first,
                last_micros: last,
                pid: std::process::id(),
                seq: SEGMENT_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            };
            let dir = path_of(&self.root, &self.venue, &account, kind)
                .parent()
                .expect("a kind's file has a directory")
                .join(format!("date={day}"));
            galata_segments::write_file(
                &dir.join(cursor.file_name()),
                &batch,
                galata_segments::Codec::Zstd,
            )?;
            written += fresh.len();
            self.marks
                .insert(key, Some(mark.map_or(last, |m| m.max(last))));
        }
        rows.clear();
        Ok(written)
    }

    /// **Merge each closed day's segments into one**, once a day: the first
    /// call on a new `today` compacts every day before it, for every kind
    /// this writer has written. Streamed by `galata_segments`, a segment at a
    /// time; interrupted, a day is on disk twice and read once.
    pub fn compact_closed(&mut self, today: &str) -> Result<(), ProjectError> {
        if self.compacted_before.as_deref() == Some(today) {
            return Ok(());
        }
        for (account, kind) in self.marks.keys() {
            if let Some(dir) = path_of(&self.root, &self.venue, account, *kind).parent() {
                let done =
                    galata_segments::compact_closed(dir, today, galata_segments::Codec::Zstd)?;
                // The projection states no labels, so none is expected: one
                // named here holds a segment something else wrote.
                for left in &done.left {
                    tracing::warn!(
                        partition = %left.display(),
                        "a closed day of the projection was left unmerged: its segments state \
                         different labels"
                    );
                }
            }
        }
        self.compacted_before = Some(today.to_string());
        Ok(())
    }
}

/// **Rows in the projection's columns, from envelopes**: what the account
/// stream carries, made to read as the projection does, so one answer holds
/// both (`add-markets-accounts`, design D4). Rows of other kinds are left
/// out, and a ledger update is one row per dex effect, as [`write_kinds`]
/// writes it. A state set is given here row by row, each in an envelope of
/// its own.
pub fn batch(
    kind: Kind,
    venue: &str,
    account: &str,
    rows: &[Envelope],
) -> Result<RecordBatch, ProjectError> {
    if schema_for(kind).is_none() {
        return Err(ProjectError::Arrow {
            kind,
            detail: "not a projected kind".into(),
        });
    }
    let expanded: Vec<std::borrow::Cow<'_, Envelope>>;
    let of_kind: Vec<&Envelope> = if kind == Kind::LedgerUpdates {
        expanded = per_effect(rows);
        expanded.iter().map(|e| e.as_ref()).collect()
    } else if kind == Kind::Liquidations {
        expanded = per_entry(rows);
        expanded.iter().map(|e| e.as_ref()).collect()
    } else {
        rows.iter().filter(|e| e.kind() == kind).collect()
    };
    batch_for(kind, venue, account, &of_kind)
}

/// The file each kind is written to, under its directory.
pub const FILE: &str = "rows.parquet";

const SCALE: u32 = 18;
const MONEY: DataType = DataType::Decimal128(38, SCALE as i8);

/// Why a projection was not written.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ProjectError {
    /// The root is missing and cannot be made, or others can read it.
    #[error(transparent)]
    Root(#[from] LedgerError),
    /// A number with more decimal places than the column holds. Refused, not
    /// rounded: a rounded figure in a ledger is a wrong figure nobody sees.
    #[error("{value} has more than {SCALE} decimal places; the projection does not round money")]
    Precision {
        /// The value.
        value: String,
    },
    /// Arrow refused the batch.
    #[error("the {kind} batch could not be built: {detail}")]
    Arrow {
        /// The dataset.
        kind: Kind,
        /// Arrow's reason.
        detail: String,
    },
    /// The file could not be written.
    #[error(transparent)]
    Write(#[from] galata_segments::SegmentError),
}

/// Where one account's kind is written.
pub fn path_of(root: &Path, venue: &str, account: &str, kind: Kind) -> PathBuf {
    root.join(format!("venue={venue}"))
        .join(format!("account={account}"))
        .join(format!("kind={}", kind.as_str()))
        .join(FILE)
}

/// Write every projected kind for one account, each file whole.
///
/// `rows` are what `events::read` returned for that account; rows of other
/// kinds are ignored. Returns the files written.
pub fn write(
    root: &Path,
    venue: &str,
    account: &str,
    rows: &[Envelope],
) -> Result<Vec<PathBuf>, ProjectError> {
    write_kinds(root, venue, account, rows, &PROJECTED, None)
}

/// Write the given kinds for one account, each file whole.
///
/// `orders_read_micros` is the receipt of the newest answer that stated the
/// account's open orders whole ([`crate::ledger::events::History::read_at`]
/// of the venue's `orders_answer` channel);
/// `None` where none was read, and then no `orders` file is written.
pub fn write_kinds(
    root: &Path,
    venue: &str,
    account: &str,
    rows: &[Envelope],
    kinds: &[Kind],
    orders_read_micros: Option<i64>,
) -> Result<Vec<PathBuf>, ProjectError> {
    crate::ledger::accounts::check_root(root)?;
    let mut written = Vec::new();
    for &kind in kinds {
        let expanded: Vec<std::borrow::Cow<'_, Envelope>>;
        let of_kind: Vec<&Envelope> = if kind == Kind::LedgerUpdates {
            expanded = per_effect(rows);
            expanded.iter().map(|e| e.as_ref()).collect()
        } else if kind == Kind::Liquidations {
            expanded = per_entry(rows);
            expanded.iter().map(|e| e.as_ref()).collect()
        } else if kind == Kind::Orders {
            // The newest read's set only, and nothing where none was read.
            let Some(read) = orders_read_micros else {
                continue;
            };
            rows.iter()
                .filter(|e| e.kind() == kind && e.recv_micros == read)
                .collect()
        } else {
            rows.iter().filter(|e| e.kind() == kind).collect()
        };
        let stamps = (kind == Kind::Fills).then(|| client_ids_of(rows));
        let batch = batch_stamped(kind, venue, account, &of_kind, stamps.as_ref())?;
        let path = path_of(root, venue, account, kind);
        galata_segments::write_file(&path, &batch, galata_segments::Codec::Zstd)?;
        written.push(path);
    }
    Ok(written)
}

/// **Write one account's name and role**, the `accounts` dataset's single
/// row: what it goes by at the venue as the ledger's bindings hold it now,
/// `None` where it has none (`show-venue-account-labels`, design D2), and
/// its role, `master` or `sub_account`, `None` where none is recorded
/// (`account-labels`). The file is written whole, as every projected kind's
/// is.
pub fn write_name(
    root: &Path,
    venue: &str,
    account: &str,
    name: Option<&str>,
    role: Option<&str>,
    events_read_micros: Option<i64>,
    recv_micros: i64,
) -> Result<PathBuf, ProjectError> {
    crate::ledger::accounts::check_root(root)?;
    let kind = Kind::Accounts;
    let schema = schema_for(kind).expect("accounts is projected");
    let nothing = || -> ArrayRef {
        let mut b = StringBuilder::new();
        b.append_null();
        Arc::new(b.finish())
    };
    let columns: Vec<ArrayRef> = vec![
        constant(1, venue),
        constant(1, account),
        nothing(),
        nothing(),
        {
            let mut b = Int64Builder::with_capacity(1);
            b.append_null();
            Arc::new(b.finish())
        },
        {
            let mut b = Int64Builder::with_capacity(1);
            b.append_value(recv_micros);
            Arc::new(b.finish())
        },
        {
            let mut b = UInt16Builder::with_capacity(1);
            b.append_value(galata_wire::SCHEMA_VERSION);
            Arc::new(b.finish())
        },
        {
            let mut b = StringBuilder::new();
            b.append_option(name);
            Arc::new(b.finish())
        },
        {
            let mut b = StringBuilder::new();
            b.append_option(role);
            Arc::new(b.finish())
        },
        {
            let mut b = Int64Builder::with_capacity(1);
            b.append_option(events_read_micros);
            Arc::new(b.finish())
        },
    ];
    let batch = RecordBatch::try_new(schema, columns).map_err(|e| ProjectError::Arrow {
        kind,
        detail: e.to_string(),
    })?;
    let path = path_of(root, venue, account, kind);
    galata_segments::write_file(&path, &batch, galata_segments::Codec::Zstd)?;
    Ok(path)
}

/// Write the given kinds for **each account the rows name**, each under its
/// own alias: a wallet's rows, read in one answer, are its subaccounts' rows
/// (design D1 of `add-derive-account-ledger`). An account the rows do not
/// name is not written.
pub fn write_by_account(
    root: &Path,
    venue: &str,
    rows: &[Envelope],
    kinds: &[Kind],
    orders_read_micros: Option<i64>,
) -> Result<Vec<PathBuf>, ProjectError> {
    let mut by_account: std::collections::BTreeMap<&str, Vec<Envelope>> =
        std::collections::BTreeMap::new();
    for row in rows {
        if let Some(account) = row.account() {
            by_account
                .entry(account.as_str())
                .or_default()
                .push(row.clone());
        }
    }
    let mut written = Vec::new();
    for (account, rows) in by_account {
        // One wallet answer states every subaccount's open orders, so one
        // receipt is each subaccount's read.
        written.extend(write_kinds(
            root,
            venue,
            account,
            &rows,
            kinds,
            orders_read_micros,
        )?);
    }
    Ok(written)
}

/// The columns every account dataset opens with.
fn common() -> Vec<Field> {
    vec![
        Field::new("venue", DataType::Utf8, false),
        Field::new("account", DataType::Utf8, false),
        // `None` is the venue's main dex.
        Field::new("dex", DataType::Utf8, true),
        // The instrument, where the row names one: margin and ledger updates
        // do not.
        Field::new("ticker", DataType::Utf8, true),
        // The venue's own time; null where it stated none.
        Field::new("at_micros", DataType::Int64, true),
        Field::new("recv_micros", DataType::Int64, false),
        Field::new("schema_version", DataType::UInt16, false),
    ]
}

/// A projected kind's schema.
pub fn schema_for(kind: Kind) -> Option<SchemaRef> {
    let mut fields = common();
    match kind {
        Kind::Fills | Kind::FillRevisions => fields.extend([
            // `bid` bought, `ask` sold.
            Field::new("side", DataType::Utf8, false),
            Field::new("price", MONEY, false),
            Field::new("size", MONEY, false),
            Field::new("start_position", MONEY, true),
            Field::new("direction", DataType::Utf8, true),
            Field::new("closed_pnl", MONEY, true),
            Field::new("fee", MONEY, true),
            Field::new("fee_token", DataType::Utf8, true),
            Field::new("builder_fee", MONEY, true),
            Field::new("crossed", DataType::Boolean, true),
            // Text: Derive's are UUIDs.
            Field::new("order_id", DataType::Utf8, false),
            // Not unique alone: identity is (trade_id, order_id).
            Field::new("trade_id", DataType::Utf8, false),
            Field::new("twap_id", DataType::UInt64, true),
            // Whether the fill liquidated the account; null where the venue
            // does not say.
            Field::new("liquidated", DataType::Boolean, true),
            // How a paper fill was decided (`add-paper-trading`): `touch`,
            // `trade_through`, `settlement`. Null for a venue's own fill.
            Field::new("fill_model", DataType::Utf8, true),
            // The venue a paper row's instrument trades on (`add-algo-scope`):
            // null for a venue's own account, whose venue is the row's.
            Field::new("instrument_venue", DataType::Utf8, true),
            // The client id of the fill's order, from the order history the
            // ledger holds for the account (`account-data-access`, "A fill
            // takes its order's maker"); null where no order with its id is
            // held, and in a file projected before the column.
            Field::new("client_id", DataType::Utf8, true),
            // The RFQ a fill was a leg of, and whether the venue records it as
            // a position moved between accounts (`add-normalized-trade-model`):
            // null where the venue says neither, and in a file projected
            // before the columns.
            Field::new("package", DataType::Utf8, true),
            Field::new("is_transfer", DataType::Boolean, true),
        ]),
        Kind::FundingPayments => fields.extend([
            // As the venue signs it: negative when the position paid.
            Field::new("usdc", MONEY, false),
            // Null where the venue states none (Derive).
            Field::new("size", MONEY, true),
            Field::new("rate", MONEY, true),
            Field::new("samples", DataType::UInt32, true),
        ]),
        Kind::Margin => fields.extend([
            // The AccountMode, as the wire spells it: `unified`, `default`, …
            Field::new("mode", DataType::Utf8, false),
            // Why this account's equity is not in these figures, where it is
            // not: a unified account's collateral is spot USDC.
            Field::new("equity_not_held", DataType::Utf8, true),
            Field::new("account_value", MONEY, true),
            Field::new("total_notional", MONEY, true),
            Field::new("total_raw_usd", MONEY, true),
            Field::new("margin_used", MONEY, true),
            Field::new("maintenance_margin_used", MONEY, true),
            Field::new("withdrawable", MONEY, true),
            // A paper account's judgement and model (`add-paper-trading`,
            // design D8). Null for a venue's own margin.
            Field::new("below_maintenance", DataType::Boolean, true),
            Field::new("margin_model", DataType::Utf8, true),
        ]),
        Kind::Positions => fields.extend([
            // Signed.
            Field::new("size", MONEY, false),
            Field::new("entry_price", MONEY, true),
            Field::new("mark", MONEY, true),
            Field::new("position_value", MONEY, true),
            Field::new("unrealised_pnl", MONEY, true),
            Field::new("return_on_equity", MONEY, true),
            Field::new("liquidation_price", MONEY, true),
            Field::new("leverage", MONEY, true),
            Field::new("leverage_type", DataType::Utf8, true),
            Field::new("max_leverage", DataType::UInt32, true),
            Field::new("margin_used", MONEY, true),
            Field::new("funding_all_time", MONEY, true),
            Field::new("funding_since_open", MONEY, true),
            Field::new("funding_since_change", MONEY, true),
            // The venue a paper row's instrument trades on (`add-algo-scope`):
            // null for a venue's own account, whose venue is the row's.
            Field::new("instrument_venue", DataType::Utf8, true),
        ]),
        // Long: one row per (update, dex it moved); `dex` above is that dex.
        Kind::LedgerUpdates => fields.extend([
            // The venue's type, verbatim.
            Field::new("update_kind", DataType::Utf8, false),
            // False where this build does not know what the update did.
            Field::new("effect_known", DataType::Boolean, false),
            // What it moved on this row's dex; null where it moved nothing.
            Field::new("effect_usdc", MONEY, true),
            // `account` (our own, by alias) or `fingerprint`. Never an address.
            Field::new("counterparty_kind", DataType::Utf8, true),
            Field::new("counterparty", DataType::Utf8, true),
            Field::new("token", DataType::Utf8, true),
            Field::new("amount", MONEY, true),
            Field::new("fee", MONEY, true),
            // `in` or `out` of the account, where the venue's answer says
            // which; null where it does not, and in files written before the
            // column (`capture-liquidations-and-transfers`, design D4).
            Field::new("direction", DataType::Utf8, true),
            // The token of the fee, where the venue names one.
            Field::new("fee_token", DataType::Utf8, true),
        ]),
        // **One part of a liquidation per balance it changed**: a taking of
        // four positions and the cash with them is five rows that share its
        // `id`, and a part that changed none (an opening) is one. `ticker`
        // above is the instrument or asset, `amount` the signed change in
        // the account's balance. Every figure is as the venue stated it.
        // An option held to expiry and what it paid, as the venue states it.
        Kind::OptionSettlements => fields.extend([
            Field::new("expiry_micros", DataType::Int64, false),
            // Signed as the position was held.
            Field::new("amount", MONEY, false),
            // The underlying's.
            Field::new("settlement_price", MONEY, true),
            // Received, negative where paid.
            Field::new("value", MONEY, false),
            Field::new("realised_pnl", MONEY, true),
        ]),
        Kind::Liquidations => fields.extend([
            // `opened` or `taken`.
            Field::new("phase", DataType::Utf8, false),
            Field::new("id", DataType::Utf8, false),
            Field::new("auction", DataType::Utf8, true),
            Field::new("method", DataType::Utf8, true),
            Field::new("share", MONEY, true),
            Field::new("cash", MONEY, true),
            Field::new("fee", MONEY, true),
            Field::new("discount", MONEY, true),
            Field::new("realised_pnl", MONEY, true),
            Field::new("notional", MONEY, true),
            Field::new("account_value", MONEY, true),
            // `position` or `collateral`; null on a row with no balance.
            Field::new("entry", DataType::Utf8, true),
            Field::new("amount", MONEY, true),
            Field::new("price", MONEY, true),
            Field::new("entry_realised_pnl", MONEY, true),
            // The fills that carried it out, joined by commas.
            Field::new("trade_ids", DataType::Utf8, true),
        ]),
        // One coin held in spot per row, as stated: a negative hold included.
        Kind::Balances => fields.extend([
            Field::new("asset", DataType::Utf8, false),
            // The venue's index, the key the borrowing and token rows name.
            Field::new("token_index", DataType::UInt32, true),
            Field::new("total", MONEY, false),
            Field::new("hold", MONEY, true),
            Field::new("entry_notional", MONEY, true),
            // Stated on a collateral token only.
            Field::new("spot_hold", MONEY, true),
            Field::new("ltv", MONEY, true),
            Field::new("supplied", MONEY, true),
        ]),
        Kind::BorrowLend => fields.extend([
            Field::new("token_index", DataType::UInt32, false),
            // From the venue's reference data; null where it named none.
            Field::new("token", DataType::Utf8, true),
            Field::new("borrow_basis", MONEY, true),
            Field::new("borrow_value", MONEY, true),
            Field::new("supply_basis", MONEY, true),
            Field::new("supply_value", MONEY, true),
        ]),
        Kind::LendHealth => fields.extend([
            Field::new("health", DataType::Utf8, true),
            // Null where the venue stated null: absent, not zero.
            Field::new("health_factor", MONEY, true),
        ]),
        // The venue's own figures; none is computed here.
        Kind::PortfolioMargin => fields.extend([
            Field::new("enabled", DataType::Boolean, true),
            Field::new("ratio", MONEY, true),
        ]),
        Kind::TokenMargin => fields.extend([
            Field::new("token_index", DataType::UInt32, false),
            Field::new("token", DataType::Utf8, true),
            Field::new("borrow_ratio", MONEY, true),
            Field::new("supply_ratio", MONEY, true),
            Field::new("available_after_maintenance", MONEY, true),
        ]),
        // A subaccount's margin as the venue states it: on Derive, net of the
        // requirement, positive being headroom (`galata_wire::MarginState`).
        Kind::MarginState => fields.extend([
            Field::new("margin_type", DataType::Utf8, true),
            Field::new("manager", DataType::Utf8, true),
            Field::new("risk_universe", DataType::Utf8, true),
            Field::new("value", MONEY, true),
            Field::new("initial_margin", MONEY, true),
            Field::new("maintenance_margin", MONEY, true),
            Field::new("positions_value", MONEY, true),
            Field::new("collateral_value", MONEY, true),
            Field::new("open_orders_margin", MONEY, true),
            Field::new("under_liquidation", DataType::Boolean, true),
        ]),
        // One position per row, options and perpetuals alike; `ticker` above
        // is the venue's instrument name. The greeks are the venue's.
        Kind::PositionState => fields.extend([
            Field::new("instrument_type", DataType::Utf8, true),
            // Signed: positive is long.
            Field::new("amount", MONEY, true),
            Field::new("average_price", MONEY, true),
            Field::new("mark_price", MONEY, true),
            Field::new("mark_value", MONEY, true),
            Field::new("unrealised_pnl", MONEY, true),
            Field::new("delta", MONEY, true),
            Field::new("gamma", MONEY, true),
            Field::new("theta", MONEY, true),
            Field::new("vega", MONEY, true),
            // Its contribution to the subaccount's margin: negative where it
            // uses margin.
            Field::new("initial_margin", MONEY, true),
            Field::new("maintenance_margin", MONEY, true),
            Field::new("liquidation_price", MONEY, true),
            Field::new("cumulative_funding", MONEY, true),
        ]),
        // One collateral asset per row.
        Kind::Collateral => fields.extend([
            Field::new("asset", DataType::Utf8, false),
            Field::new("asset_type", DataType::Utf8, true),
            Field::new("amount", MONEY, true),
            Field::new("mark_price", MONEY, true),
            Field::new("mark_value", MONEY, true),
            // Its contribution to the subaccount's margin: positive where it
            // adds headroom.
            Field::new("initial_margin", MONEY, true),
            Field::new("maintenance_margin", MONEY, true),
            Field::new("cumulative_interest", MONEY, true),
            Field::new("pending_interest", MONEY, true),
        ]),
        // One order per row: a resting one in `orders`, one as it stood at a
        // change of its status in `order_updates`, whose `at_micros` is the
        // venue's time for that change. Type, trigger and status are the
        // venue's own words; `ticker` above is the instrument.
        Kind::Orders | Kind::OrderUpdates => fields.extend(order_fields()),
        // One point of a window the venue states; `at_micros` is its time.
        Kind::PnlHistory => fields.extend([
            Field::new("window", DataType::Utf8, false),
            Field::new("account_value", MONEY, true),
            Field::new("pnl", MONEY, true),
            Field::new("initial_margin", MONEY, true),
            Field::new("maintenance_margin", MONEY, true),
        ]),
        // One row: the name the account goes by at the venue, null where it
        // has none (`show-venue-account-labels`, design D2), and its role,
        // `master` or `sub_account`, null where none is recorded
        // (`account-labels`). Written by [`write_name`] from the ledger's
        // bindings and discovery, never from rows: no fingerprint, ordinal or
        // master's address is projected. A file written before the role has
        // no such column, which reads as none recorded.
        Kind::Accounts => fields.extend([
            Field::new("name", DataType::Utf8, true),
            Field::new("role", DataType::Utf8, true),
            // When the ledger last finished reading the account's events
            // from the venue, the oldest of its event channels' newest reads,
            // whether or not a read found rows (`account-data-access`, "Each
            // account says when its ledger last read it"); null where none
            // is recorded, and in a file written before the column.
            Field::new("events_read_micros", DataType::Int64, true),
        ]),
        _ => return None,
    }
    Some(Arc::new(Schema::new(fields)))
}

/// An order's columns, the same in `orders` and `order_updates`.
fn order_fields() -> [Field; 19] {
    [
        // `bid` buys, `ask` sells.
        Field::new("side", DataType::Utf8, false),
        // Text: Derive's are UUIDs.
        Field::new("order_id", DataType::Utf8, false),
        Field::new("client_id", DataType::Utf8, true),
        Field::new("order_type", DataType::Utf8, false),
        Field::new("trigger_type", DataType::Utf8, true),
        Field::new("is_trigger", DataType::Boolean, true),
        Field::new("position_tpsl", DataType::Boolean, true),
        Field::new("size", MONEY, true),
        Field::new("remaining", MONEY, true),
        Field::new("limit_price", MONEY, true),
        Field::new("trigger_price", MONEY, true),
        Field::new("trigger_condition", DataType::Utf8, true),
        Field::new("reduce_only", DataType::Boolean, true),
        Field::new("time_in_force", DataType::Utf8, true),
        Field::new("status", DataType::Utf8, true),
        Field::new("placed_micros", DataType::Int64, true),
        // The strategy a paper order was placed with, and why it reached its
        // status (`add-paper-trading`). Null for a venue's own order.
        Field::new("strategy", DataType::Utf8, true),
        Field::new("reason", DataType::Utf8, true),
        // The venue a paper order's instrument trades on (`add-algo-scope`).
        Field::new("instrument_venue", DataType::Utf8, true),
    ]
}

// **Borrowing accessors**, as plain functions so their lifetimes are the
// envelope's. Each column's closure used to clone the whole event out of the
// envelope — a fill's strings, a ledger update's effects — once per column,
// some thirteen times a row, on every pass over the account's history.
fn fill_of(e: &Envelope) -> Option<&Fill> {
    match &e.event {
        Event::Fill(f) | Event::FillRevision(f) => Some(f),
        _ => None,
    }
}
fn funding_of(e: &Envelope) -> Option<&FundingPayment> {
    match &e.event {
        Event::FundingPayment(p) => Some(p),
        _ => None,
    }
}
fn margin_of(e: &Envelope) -> Option<&Margin> {
    match &e.event {
        Event::Margin(m) => Some(m),
        _ => None,
    }
}
fn position_of(e: &Envelope) -> Option<&Position> {
    match &e.event {
        Event::Position(p) => Some(p),
        _ => None,
    }
}
fn update_of(e: &Envelope) -> Option<&galata_wire::LedgerUpdate> {
    match &e.event {
        Event::LedgerUpdate(u) => Some(u),
        _ => None,
    }
}
fn balance_of(e: &Envelope) -> Option<&galata_wire::Balance> {
    match &e.event {
        Event::Balance(b) => Some(b),
        _ => None,
    }
}
fn borrow_lend_of(e: &Envelope) -> Option<&galata_wire::BorrowLend> {
    match &e.event {
        Event::BorrowLend(b) => Some(b),
        _ => None,
    }
}
fn lend_health_of(e: &Envelope) -> Option<&galata_wire::LendHealth> {
    match &e.event {
        Event::LendHealth(h) => Some(h),
        _ => None,
    }
}
fn portfolio_margin_of(e: &Envelope) -> Option<&galata_wire::PortfolioMargin> {
    match &e.event {
        Event::PortfolioMargin(p) => Some(p),
        _ => None,
    }
}
fn token_margin_of(e: &Envelope) -> Option<&galata_wire::TokenMargin> {
    match &e.event {
        Event::TokenMargin(t) => Some(t),
        _ => None,
    }
}

fn order_of(e: &Envelope) -> Option<&Order> {
    match &e.event {
        Event::Order(o) | Event::OrderUpdate(o) => Some(o),
        _ => None,
    }
}
fn pnl_point_of(e: &Envelope) -> Option<&PnlPoint> {
    match &e.event {
        Event::PnlPoint(p) => Some(p),
        _ => None,
    }
}

fn bools(rows: &[&Envelope], f: impl Fn(&Envelope) -> Option<bool>) -> ArrayRef {
    let mut b = BooleanBuilder::with_capacity(rows.len());
    rows.iter().for_each(|e| b.append_option(f(e)));
    Arc::new(b.finish())
}

fn u32s(rows: &[&Envelope], f: impl Fn(&Envelope) -> Option<u32>) -> ArrayRef {
    let mut b = UInt32Builder::with_capacity(rows.len());
    rows.iter().for_each(|e| b.append_option(f(e)));
    Arc::new(b.finish())
}

fn dex_of(e: &Envelope) -> Option<&str> {
    match &e.event {
        Event::Fill(f) | Event::FillRevision(f) => f.dex.as_deref(),
        Event::FundingPayment(p) => p.dex.as_deref(),
        Event::Margin(m) => m.dex.as_deref(),
        Event::Position(p) => p.dex.as_deref(),
        Event::Order(o) | Event::OrderUpdate(o) => o.dex.as_deref(),
        // Expanded to one effect per row by `per_effect`.
        Event::LedgerUpdate(u) => match &u.effect {
            Effect::Known(effects) => effects.first().and_then(|d| d.dex.as_deref()),
            _ => None,
        },
        // Expanded to one balance per row by `per_entry`.
        Event::Liquidation(l) => entry_of(l).and_then(|(_, e)| e.dex.as_deref()),
        _ => None,
    }
}

/// The one balance a liquidation row states once `per_entry` has split it,
/// and which list it came from.
fn entry_of(
    l: &galata_wire::Liquidation,
) -> Option<(&'static str, &galata_wire::LiquidationEntry)> {
    l.positions
        .first()
        .map(|e| ("position", e))
        .or_else(|| l.collateral.first().map(|e| ("collateral", e)))
}

fn settlement_of(e: &Envelope) -> Option<&galata_wire::OptionSettlement> {
    match &e.event {
        Event::OptionSettlement(s) => Some(s),
        _ => None,
    }
}

fn liquidation_of(e: &Envelope) -> Option<&galata_wire::Liquidation> {
    match &e.event {
        Event::Liquidation(l) => Some(l),
        _ => None,
    }
}

/// The instrument the event names: an account-addressed envelope carries no
/// instrument address of its own.
fn ticker_of(e: &Envelope) -> Option<&str> {
    match &e.event {
        Event::Fill(f) | Event::FillRevision(f) => Some(f.market.as_str()),
        Event::FundingPayment(p) => Some(p.ticker.as_str()),
        Event::Position(p) => Some(p.ticker.as_str()),
        Event::PositionState(p) => Some(p.instrument.as_str()),
        Event::Order(o) | Event::OrderUpdate(o) => Some(o.market.as_str()),
        Event::Liquidation(l) => entry_of(l).map(|(_, e)| e.market.as_str()),
        Event::OptionSettlement(s) => Some(s.instrument.as_str()),
        _ => None,
    }
}

fn margin_state_of(e: &Envelope) -> Option<&MarginState> {
    match &e.event {
        Event::MarginState(m) => Some(m),
        _ => None,
    }
}
fn position_state_of(e: &Envelope) -> Option<&PositionState> {
    match &e.event {
        Event::PositionState(p) => Some(p),
        _ => None,
    }
}
fn collateral_of(e: &Envelope) -> Option<&Collateral> {
    match &e.event {
        Event::Collateral(c) => Some(c),
        _ => None,
    }
}

/// Each order's client id, by the venue's order id, from the `orders` and
/// `order_updates` rows among `rows`: what a fill is stamped with. The
/// newest row that states one wins.
pub fn client_ids_of(rows: &[Envelope]) -> std::collections::HashMap<String, String> {
    let mut ids = std::collections::HashMap::new();
    let mut ordered: Vec<&Envelope> = rows
        .iter()
        .filter(|e| matches!(e.kind(), Kind::Orders | Kind::OrderUpdates))
        .collect();
    ordered.sort_by_key(|e| e.recv_micros);
    for e in ordered {
        if let Some(order) = order_of(e)
            && let Some(id) = order.client_id.as_deref()
        {
            ids.insert(order.order_id.clone(), id.to_string());
        }
    }
    ids
}

fn batch_for(
    kind: Kind,
    venue: &str,
    account: &str,
    rows: &[&Envelope],
) -> Result<RecordBatch, ProjectError> {
    batch_stamped(kind, venue, account, rows, None)
}

/// [`batch_for`], each fill stamped with its order's client id from
/// `client_ids` where given ([`client_ids_of`]).
fn batch_stamped(
    kind: Kind,
    venue: &str,
    account: &str,
    rows: &[&Envelope],
    client_ids: Option<&std::collections::HashMap<String, String>>,
) -> Result<RecordBatch, ProjectError> {
    let schema = schema_for(kind).expect("only projected kinds are built");
    let mut columns: Vec<ArrayRef> = vec![
        constant(rows.len(), venue),
        constant(rows.len(), account),
        text(rows, dex_of),
        text(rows, ticker_of),
        int(rows, |e| e.at_micros),
        int(rows, |e| Some(e.recv_micros)),
        {
            let mut b = UInt16Builder::with_capacity(rows.len());
            rows.iter()
                .for_each(|_| b.append_value(galata_wire::SCHEMA_VERSION));
            Arc::new(b.finish())
        },
    ];
    match kind {
        Kind::Fills | Kind::FillRevisions => {
            let each = |g: fn(&Fill) -> Option<Num>| move |e: &Envelope| fill_of(e).and_then(g);
            columns.push(text(rows, |e| fill_of(e).map(|x| x.side.as_str())));
            columns.push(dec(rows, each(|x| Some(x.price)))?);
            columns.push(dec(rows, each(|x| Some(x.size)))?);
            columns.push(dec(rows, each(|x| x.start_position))?);
            columns.push(text(rows, |e| {
                fill_of(e).and_then(|x| x.direction.as_deref())
            }));
            columns.push(dec(rows, each(|x| x.closed_pnl))?);
            columns.push(dec(rows, each(|x| x.fee))?);
            columns.push(text(rows, |e| {
                fill_of(e).and_then(|x| x.fee_token.as_deref())
            }));
            columns.push(dec(rows, each(|x| x.builder_fee))?);
            columns.push({
                let mut b = BooleanBuilder::with_capacity(rows.len());
                rows.iter()
                    .for_each(|e| b.append_option(fill_of(e).and_then(|x| x.crossed)));
                Arc::new(b.finish())
            });
            columns.push(text(rows, |e| fill_of(e).map(|x| x.order_id.as_str())));
            columns.push(text(rows, |e| fill_of(e).map(|x| x.trade_id.as_str())));
            columns.push(u64s(rows, |e| fill_of(e).and_then(|x| x.twap_id)));
            columns.push(bools(rows, |e| fill_of(e).and_then(|x| x.liquidated)));
            columns.push(text(rows, |e| {
                fill_of(e).and_then(|x| x.fill_model.as_deref())
            }));
            columns.push(text(rows, |e| {
                fill_of(e).and_then(|x| x.instrument_venue.as_deref())
            }));
            columns.push({
                let mut b = StringBuilder::with_capacity(rows.len(), rows.len() * 34);
                for e in rows {
                    let id = fill_of(e)
                        .and_then(|fill| client_ids.and_then(|ids| ids.get(&fill.order_id)));
                    b.append_option(id);
                }
                Arc::new(b.finish())
            });
            columns.push(text(rows, |e| {
                fill_of(e).and_then(|x| x.package.as_deref())
            }));
            columns.push(bools(rows, |e| fill_of(e).and_then(|x| x.is_transfer)));
        }
        Kind::FundingPayments => {
            let each = |g: fn(&FundingPayment) -> Option<Num>| {
                move |e: &Envelope| funding_of(e).and_then(g)
            };
            columns.push(dec(rows, each(|x| Some(x.usdc)))?);
            columns.push(dec(rows, each(|x| x.size))?);
            columns.push(dec(rows, each(|x| x.rate))?);
            columns.push({
                let mut b = UInt32Builder::with_capacity(rows.len());
                rows.iter()
                    .for_each(|e| b.append_option(funding_of(e).and_then(|x| x.samples)));
                Arc::new(b.finish())
            });
        }
        Kind::Margin => {
            let each = |g: fn(&Margin) -> Option<Num>| move |e: &Envelope| margin_of(e).and_then(g);
            // The mode's wire spelling, read once per distinct mode rather
            // than serialised per row.
            let mut spelled: Vec<(galata_wire::AccountMode, Option<String>)> = Vec::new();
            let mut spell = |mode: galata_wire::AccountMode| -> Option<String> {
                if let Some((_, s)) = spelled.iter().find(|(m, _)| *m == mode) {
                    return s.clone();
                }
                let s = serde_json::to_value(mode)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string));
                spelled.push((mode, s.clone()));
                s
            };
            let mut b = StringBuilder::with_capacity(rows.len(), rows.len() * 8);
            for e in rows {
                b.append_option(margin_of(e).and_then(|x| spell(x.mode)));
            }
            columns.push(Arc::new(b.finish()));
            columns.push(text(rows, |e| {
                margin_of(e).and_then(|x| x.equity_not_held.as_deref())
            }));
            columns.push(dec(rows, each(|x| x.account_value))?);
            columns.push(dec(rows, each(|x| x.total_notional))?);
            columns.push(dec(rows, each(|x| x.total_raw_usd))?);
            columns.push(dec(rows, each(|x| x.margin_used))?);
            columns.push(dec(rows, each(|x| x.maintenance_margin_used))?);
            columns.push(dec(rows, each(|x| x.withdrawable))?);
            columns.push(bools(rows, |e| {
                margin_of(e).and_then(|x| x.below_maintenance)
            }));
            columns.push(text(rows, |e| {
                margin_of(e).and_then(|x| x.margin_model.as_deref())
            }));
        }
        Kind::Positions => {
            let each =
                |g: fn(&Position) -> Option<Num>| move |e: &Envelope| position_of(e).and_then(g);
            columns.push(dec(rows, each(|x| Some(x.size)))?);
            columns.push(dec(rows, each(|x| x.entry_price))?);
            columns.push(dec(rows, each(|x| x.mark))?);
            columns.push(dec(rows, each(|x| x.position_value))?);
            columns.push(dec(rows, each(|x| x.unrealised_pnl))?);
            columns.push(dec(rows, each(|x| x.return_on_equity))?);
            columns.push(dec(rows, each(|x| x.liquidation_price))?);
            columns.push(dec(rows, each(|x| x.leverage))?);
            columns.push(text(rows, |e| {
                position_of(e).and_then(|x| x.leverage_type.as_deref())
            }));
            columns.push({
                let mut b = UInt32Builder::with_capacity(rows.len());
                rows.iter()
                    .for_each(|e| b.append_option(position_of(e).and_then(|x| x.max_leverage)));
                Arc::new(b.finish())
            });
            columns.push(dec(rows, each(|x| x.margin_used))?);
            columns.push(dec(rows, each(|x| x.funding_all_time))?);
            columns.push(dec(rows, each(|x| x.funding_since_open))?);
            columns.push(dec(rows, each(|x| x.funding_since_change))?);
            columns.push(text(rows, |e| {
                position_of(e).and_then(|x| x.instrument_venue.as_deref())
            }));
        }
        Kind::LedgerUpdates => {
            columns.push(text(rows, |e| update_of(e).map(|x| x.kind.as_str())));
            columns.push({
                let mut b = BooleanBuilder::with_capacity(rows.len());
                rows.iter().for_each(|e| {
                    b.append_option(update_of(e).map(|x| matches!(x.effect, Effect::Known(_))))
                });
                Arc::new(b.finish())
            });
            columns.push(dec(rows, |e| match update_of(e).map(|x| &x.effect) {
                Some(Effect::Known(effects)) => effects.first().map(|d| d.usdc),
                _ => None,
            })?);
            columns.push(text(rows, |e| {
                update_of(e)
                    .and_then(|x| x.counterparty.as_ref())
                    .map(|c| match c {
                        Counterparty::Account(_) => "account",
                        Counterparty::Fingerprint(_) => "fingerprint",
                    })
            }));
            columns.push(text(rows, |e| {
                update_of(e)
                    .and_then(|x| x.counterparty.as_ref())
                    .map(|c| match c {
                        Counterparty::Account(alias) => alias.as_str(),
                        Counterparty::Fingerprint(fp) => fp.as_str(),
                    })
            }));
            columns.push(text(rows, |e| {
                update_of(e).and_then(|x| x.token.as_deref())
            }));
            columns.push(dec(rows, |e| update_of(e).and_then(|x| x.amount))?);
            columns.push(dec(rows, |e| update_of(e).and_then(|x| x.fee))?);
            columns.push(text(rows, |e| {
                update_of(e).and_then(|x| x.direction).map(|d| d.as_str())
            }));
            columns.push(text(rows, |e| {
                update_of(e).and_then(|x| x.fee_token.as_deref())
            }));
        }
        Kind::Balances => {
            let each = |g: fn(&galata_wire::Balance) -> Option<Num>| {
                move |e: &Envelope| balance_of(e).and_then(g)
            };
            columns.push(text(rows, |e| balance_of(e).map(|x| x.asset.as_str())));
            columns.push(u32s(rows, |e| balance_of(e).and_then(|x| x.token_index)));
            columns.push(dec(rows, each(|x| Some(x.total)))?);
            columns.push(dec(rows, each(|x| x.hold))?);
            columns.push(dec(rows, each(|x| x.entry_notional))?);
            columns.push(dec(rows, each(|x| x.spot_hold))?);
            columns.push(dec(rows, each(|x| x.ltv))?);
            columns.push(dec(rows, each(|x| x.supplied))?);
        }
        Kind::BorrowLend => {
            let each = |g: fn(&galata_wire::BorrowLend) -> Option<Num>| {
                move |e: &Envelope| borrow_lend_of(e).and_then(g)
            };
            columns.push(u32s(rows, |e| borrow_lend_of(e).map(|x| x.token_index)));
            columns.push(text(rows, |e| {
                borrow_lend_of(e).and_then(|x| x.token.as_deref())
            }));
            columns.push(dec(rows, each(|x| x.borrow_basis))?);
            columns.push(dec(rows, each(|x| x.borrow_value))?);
            columns.push(dec(rows, each(|x| x.supply_basis))?);
            columns.push(dec(rows, each(|x| x.supply_value))?);
        }
        Kind::LendHealth => {
            columns.push(text(rows, |e| {
                lend_health_of(e).and_then(|x| x.health.as_deref())
            }));
            columns.push(dec(rows, |e| {
                lend_health_of(e).and_then(|x| x.health_factor)
            })?);
        }
        Kind::PortfolioMargin => {
            columns.push({
                let mut b = BooleanBuilder::with_capacity(rows.len());
                rows.iter()
                    .for_each(|e| b.append_option(portfolio_margin_of(e).and_then(|x| x.enabled)));
                Arc::new(b.finish())
            });
            columns.push(dec(rows, |e| portfolio_margin_of(e).and_then(|x| x.ratio))?);
        }
        Kind::TokenMargin => {
            let each = |g: fn(&galata_wire::TokenMargin) -> Option<Num>| {
                move |e: &Envelope| token_margin_of(e).and_then(g)
            };
            columns.push(u32s(rows, |e| token_margin_of(e).map(|x| x.token_index)));
            columns.push(text(rows, |e| {
                token_margin_of(e).and_then(|x| x.token.as_deref())
            }));
            columns.push(dec(rows, each(|x| x.borrow_ratio))?);
            columns.push(dec(rows, each(|x| x.supply_ratio))?);
            columns.push(dec(rows, each(|x| x.available_after_maintenance))?);
        }
        Kind::MarginState => {
            let each = |g: fn(&MarginState) -> Option<Num>| {
                move |e: &Envelope| margin_state_of(e).and_then(g)
            };
            columns.push(text(rows, |e| {
                margin_state_of(e).and_then(|x| x.margin_type.as_deref())
            }));
            columns.push(text(rows, |e| {
                margin_state_of(e).and_then(|x| x.manager.as_deref())
            }));
            columns.push(text(rows, |e| {
                margin_state_of(e).and_then(|x| x.risk_universe.as_deref())
            }));
            columns.push(dec(rows, each(|x| x.value))?);
            columns.push(dec(rows, each(|x| x.initial_margin))?);
            columns.push(dec(rows, each(|x| x.maintenance_margin))?);
            columns.push(dec(rows, each(|x| x.positions_value))?);
            columns.push(dec(rows, each(|x| x.collateral_value))?);
            columns.push(dec(rows, each(|x| x.open_orders_margin))?);
            columns.push({
                let mut b = BooleanBuilder::with_capacity(rows.len());
                rows.iter().for_each(|e| {
                    b.append_option(margin_state_of(e).and_then(|x| x.under_liquidation))
                });
                Arc::new(b.finish())
            });
        }
        Kind::PositionState => {
            let each = |g: fn(&PositionState) -> Option<Num>| {
                move |e: &Envelope| position_state_of(e).and_then(g)
            };
            columns.push(text(rows, |e| {
                position_state_of(e).and_then(|x| x.instrument_type.as_deref())
            }));
            columns.push(dec(rows, each(|x| x.amount))?);
            columns.push(dec(rows, each(|x| x.average_price))?);
            columns.push(dec(rows, each(|x| x.mark_price))?);
            columns.push(dec(rows, each(|x| x.mark_value))?);
            columns.push(dec(rows, each(|x| x.unrealised_pnl))?);
            columns.push(dec(rows, each(|x| x.delta))?);
            columns.push(dec(rows, each(|x| x.gamma))?);
            columns.push(dec(rows, each(|x| x.theta))?);
            columns.push(dec(rows, each(|x| x.vega))?);
            columns.push(dec(rows, each(|x| x.initial_margin))?);
            columns.push(dec(rows, each(|x| x.maintenance_margin))?);
            columns.push(dec(rows, each(|x| x.liquidation_price))?);
            columns.push(dec(rows, each(|x| x.cumulative_funding))?);
        }
        Kind::Collateral => {
            let each = |g: fn(&Collateral) -> Option<Num>| {
                move |e: &Envelope| collateral_of(e).and_then(g)
            };
            columns.push(text(rows, |e| collateral_of(e).map(|x| x.asset.as_str())));
            columns.push(text(rows, |e| {
                collateral_of(e).and_then(|x| x.asset_type.as_deref())
            }));
            columns.push(dec(rows, each(|x| x.amount))?);
            columns.push(dec(rows, each(|x| x.mark_price))?);
            columns.push(dec(rows, each(|x| x.mark_value))?);
            columns.push(dec(rows, each(|x| x.initial_margin))?);
            columns.push(dec(rows, each(|x| x.maintenance_margin))?);
            columns.push(dec(rows, each(|x| x.cumulative_interest))?);
            columns.push(dec(rows, each(|x| x.pending_interest))?);
        }
        Kind::Orders | Kind::OrderUpdates => {
            let each = |g: fn(&Order) -> Option<Num>| move |e: &Envelope| order_of(e).and_then(g);
            columns.push(text(rows, |e| order_of(e).map(|x| x.side.as_str())));
            columns.push(text(rows, |e| order_of(e).map(|x| x.order_id.as_str())));
            columns.push(text(rows, |e| {
                order_of(e).and_then(|x| x.client_id.as_deref())
            }));
            columns.push(text(rows, |e| order_of(e).map(|x| x.order_type.as_str())));
            columns.push(text(rows, |e| {
                order_of(e).and_then(|x| x.trigger_type.as_deref())
            }));
            columns.push(bools(rows, |e| order_of(e).and_then(|x| x.is_trigger)));
            columns.push(bools(rows, |e| order_of(e).and_then(|x| x.position_tpsl)));
            columns.push(dec(rows, each(|x| x.size))?);
            columns.push(dec(rows, each(|x| x.remaining))?);
            columns.push(dec(rows, each(|x| x.limit_price))?);
            columns.push(dec(rows, each(|x| x.trigger_price))?);
            columns.push(text(rows, |e| {
                order_of(e).and_then(|x| x.trigger_condition.as_deref())
            }));
            columns.push(bools(rows, |e| order_of(e).and_then(|x| x.reduce_only)));
            columns.push(text(rows, |e| {
                order_of(e).and_then(|x| x.time_in_force.as_deref())
            }));
            columns.push(text(rows, |e| {
                order_of(e).and_then(|x| x.status.as_deref())
            }));
            columns.push(int(rows, |e| order_of(e).and_then(|x| x.placed_micros)));
            columns.push(text(rows, |e| {
                order_of(e).and_then(|x| x.strategy.as_deref())
            }));
            columns.push(text(rows, |e| {
                order_of(e).and_then(|x| x.reason.as_deref())
            }));
            columns.push(text(rows, |e| {
                order_of(e).and_then(|x| x.instrument_venue.as_deref())
            }));
        }
        Kind::PnlHistory => {
            let each =
                |g: fn(&PnlPoint) -> Option<Num>| move |e: &Envelope| pnl_point_of(e).and_then(g);
            columns.push(text(rows, |e| pnl_point_of(e).map(|x| x.window.as_str())));
            columns.push(dec(rows, each(|x| x.account_value))?);
            columns.push(dec(rows, each(|x| x.pnl))?);
            columns.push(dec(rows, each(|x| x.initial_margin))?);
            columns.push(dec(rows, each(|x| x.maintenance_margin))?);
        }
        Kind::Liquidations => {
            let each = |g: fn(&galata_wire::Liquidation) -> Option<Num>| {
                move |e: &Envelope| liquidation_of(e).and_then(g)
            };
            let entry = |g: fn(&galata_wire::LiquidationEntry) -> Option<Num>| {
                move |e: &Envelope| liquidation_of(e).and_then(entry_of).and_then(|(_, x)| g(x))
            };
            columns.push(text(rows, |e| liquidation_of(e).map(|x| x.phase.as_str())));
            columns.push(text(rows, |e| liquidation_of(e).map(|x| x.id.as_str())));
            columns.push(text(rows, |e| {
                liquidation_of(e).and_then(|x| x.auction.as_deref())
            }));
            columns.push(text(rows, |e| {
                liquidation_of(e).and_then(|x| x.method.as_deref())
            }));
            columns.push(dec(rows, each(|x| x.share))?);
            columns.push(dec(rows, each(|x| x.cash))?);
            columns.push(dec(rows, each(|x| x.fee))?);
            columns.push(dec(rows, each(|x| x.discount))?);
            columns.push(dec(rows, each(|x| x.realised_pnl))?);
            columns.push(dec(rows, each(|x| x.notional))?);
            columns.push(dec(rows, each(|x| x.account_value))?);
            columns.push(text(rows, |e| {
                liquidation_of(e).and_then(entry_of).map(|(list, _)| list)
            }));
            columns.push(dec(rows, entry(|x| Some(x.amount)))?);
            columns.push(dec(rows, entry(|x| x.price))?);
            columns.push(dec(rows, entry(|x| x.realised_pnl))?);
            columns.push({
                let mut b = StringBuilder::with_capacity(rows.len(), rows.len() * 16);
                for e in rows {
                    b.append_option(
                        liquidation_of(e)
                            .filter(|x| !x.trade_ids.is_empty())
                            .map(|x| x.trade_ids.join(",")),
                    );
                }
                Arc::new(b.finish())
            });
        }
        Kind::OptionSettlements => {
            let each = |g: fn(&galata_wire::OptionSettlement) -> Option<Num>| {
                move |e: &Envelope| settlement_of(e).and_then(g)
            };
            columns.push({
                let mut b = Int64Builder::with_capacity(rows.len());
                rows.iter()
                    .for_each(|e| b.append_option(settlement_of(e).map(|x| x.expiry_micros)));
                Arc::new(b.finish())
            });
            columns.push(dec(rows, each(|x| Some(x.amount)))?);
            columns.push(dec(rows, each(|x| x.settlement_price))?);
            columns.push(dec(rows, each(|x| Some(x.value)))?);
            columns.push(dec(rows, each(|x| x.realised_pnl))?);
        }
        _ => unreachable!("only projected kinds are built"),
    }
    RecordBatch::try_new(schema, columns).map_err(|e| ProjectError::Arrow {
        kind,
        detail: e.to_string(),
    })
}

/// Ledger updates, one per dex effect: an update that moved margin on two
/// dexes becomes two, one that moved nothing (or in a way this build does not
/// know) stays one.
///
/// Borrowed where it is already one row; only an update that splits is copied.
fn per_effect(rows: &[Envelope]) -> Vec<std::borrow::Cow<'_, Envelope>> {
    use std::borrow::Cow;
    let mut out = Vec::new();
    for row in rows {
        let Event::LedgerUpdate(update) = &row.event else {
            continue;
        };
        match &update.effect {
            Effect::Known(effects) if effects.len() > 1 => {
                for effect in effects {
                    let mut one = row.clone();
                    if let Event::LedgerUpdate(u) = &mut one.event {
                        u.effect = Effect::Known(vec![effect.clone()]);
                    }
                    out.push(Cow::Owned(one));
                }
            }
            _ => out.push(Cow::Borrowed(row)),
        }
    }
    out
}

/// Liquidations, one row per balance changed: a part that took four positions
/// and the cash with them becomes five rows sharing its figures and `id`,
/// positions first; a part that changed none stays one row.
fn per_entry(rows: &[Envelope]) -> Vec<std::borrow::Cow<'_, Envelope>> {
    use std::borrow::Cow;
    let mut out = Vec::new();
    for row in rows {
        let Event::Liquidation(l) = &row.event else {
            continue;
        };
        if l.positions.len() + l.collateral.len() <= 1 {
            out.push(Cow::Borrowed(row));
            continue;
        }
        let one = |positions: Vec<galata_wire::LiquidationEntry>,
                   collateral: Vec<galata_wire::LiquidationEntry>| {
            let mut one = row.clone();
            if let Event::Liquidation(x) = &mut one.event {
                x.positions = positions;
                x.collateral = collateral;
            }
            Cow::Owned(one)
        };
        for entry in &l.positions {
            out.push(one(vec![entry.clone()], Vec::new()));
        }
        for entry in &l.collateral {
            out.push(one(Vec::new(), vec![entry.clone()]));
        }
    }
    out
}

fn scaled(value: Num) -> Result<i128, ProjectError> {
    let scale = value.scale();
    if scale > SCALE {
        return Err(ProjectError::Precision {
            value: value.to_string(),
        });
    }
    value
        .mantissa()
        .checked_mul(10i128.pow(SCALE - scale))
        .ok_or_else(|| ProjectError::Precision {
            value: value.to_string(),
        })
}

fn dec(rows: &[&Envelope], f: impl Fn(&Envelope) -> Option<Num>) -> Result<ArrayRef, ProjectError> {
    let mut b = Decimal128Builder::with_capacity(rows.len())
        .with_precision_and_scale(38, SCALE as i8)
        .map_err(|e| ProjectError::Arrow {
            kind: Kind::Fills,
            detail: e.to_string(),
        })?;
    for row in rows {
        match f(row) {
            Some(value) => b.append_value(scaled(value)?),
            None => b.append_null(),
        }
    }
    Ok(Arc::new(b.finish()))
}

/// A string column borrowed from the rows, sized by a first pass.
fn text(rows: &[&Envelope], f: impl Fn(&Envelope) -> Option<&str>) -> ArrayRef {
    let bytes: usize = rows.iter().filter_map(|e| f(e)).map(str::len).sum();
    let mut b = StringBuilder::with_capacity(rows.len(), bytes);
    rows.iter().for_each(|e| b.append_option(f(e)));
    Arc::new(b.finish())
}

/// One value on every row.
fn constant(rows: usize, value: &str) -> ArrayRef {
    let mut b = StringBuilder::with_capacity(rows, rows * value.len());
    (0..rows).for_each(|_| b.append_value(value));
    Arc::new(b.finish())
}

fn int(rows: &[&Envelope], f: impl Fn(&Envelope) -> Option<i64>) -> ArrayRef {
    let mut b = Int64Builder::with_capacity(rows.len());
    rows.iter().for_each(|e| b.append_option(f(e)));
    Arc::new(b.finish())
}

fn u64s(rows: &[&Envelope], f: impl Fn(&Envelope) -> Option<u64>) -> ArrayRef {
    let mut b = UInt64Builder::with_capacity(rows.len());
    rows.iter().for_each(|e| b.append_option(f(e)));
    Arc::new(b.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use galata_wire::{Side, Ticker, Venue};
    use std::str::FromStr;

    fn fill(trade_id: u64, order_id: u64, recv: i64) -> Envelope {
        let (trade_id, order_id) = (trade_id.to_string(), order_id.to_string());
        Envelope::new(
            Venue::new("hyperliquid").unwrap(),
            Ticker::new("BTC").unwrap(),
            Some(recv - 1),
            recv,
            Event::Fill(Fill {
                instrument_venue: None,
                dex: None,
                market: "BTC".into(),
                side: Side::Bid,
                price: Num::from_str("81213.5").unwrap(),
                size: Num::from_str("0.01").unwrap(),
                start_position: Some(Num::from_str("0").unwrap()),
                direction: Some("Open Long".into()),
                closed_pnl: Some(Num::from_str("0").unwrap()),
                fee: Some(Num::from_str("0.365461").unwrap()),
                fee_token: Some("USDC".into()),
                builder_fee: None,
                crossed: Some(true),
                order_id,
                trade_id,
                twap_id: None,
                liquidated: None,
                fill_model: None,
                package: None,
                is_transfer: None,
            }),
        )
    }

    #[test]
    fn a_fills_liquidation_mark_is_a_column_null_where_unsaid() {
        let mut marked = fill(1, 1, 10);
        let mut ordinary = fill(2, 2, 20);
        if let Event::Fill(f) = &mut marked.event {
            f.liquidated = Some(true);
        }
        if let Event::Fill(f) = &mut ordinary.event {
            f.liquidated = Some(false);
        }
        let unsaid = fill(3, 3, 30);
        let b = batch(
            Kind::Fills,
            "hyperliquid",
            "acct",
            &[marked, ordinary, unsaid],
        )
        .unwrap();
        let column = b
            .column_by_name("liquidated")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .unwrap()
            .clone();
        assert_eq!(
            column.iter().collect::<Vec<_>>(),
            [Some(true), Some(false), None]
        );
    }

    fn owner_only() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        dir
    }

    #[test]
    fn fills_are_projected_once_each() {
        // `read()` has already collapsed receipts to identities; the
        // projection writes what it was given, typed, and nothing twice.
        let root = owner_only();
        let rows = vec![fill(7, 100, 10), fill(7, 101, 11)];
        write(root.path(), "hyperliquid", "acct", &rows).unwrap();
        let path = path_of(root.path(), "hyperliquid", "acct", Kind::Fills);
        let batch = galata_segments::read_segment(&path).unwrap().remove(0);
        assert_eq!(batch.num_rows(), 2);
        let names: Vec<String> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(&names[..4], ["venue", "account", "dex", "ticker"]);
        let orders = batch
            .column_by_name("order_id")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!((orders.value(0), orders.value(1)), ("100", "101"));
        let price = batch
            .column_by_name("price")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .unwrap();
        // Exactly 81213.5 at scale 18.
        assert_eq!(price.value(0), 81_213_500_000_000_000_000_000);
    }

    fn resting(order_id: &str, recv: i64) -> Envelope {
        Envelope::for_account(
            Venue::new("hyperliquid").unwrap(),
            galata_wire::Account::new("acct").unwrap(),
            None,
            recv,
            Event::Order(Order {
                instrument_venue: None,
                dex: Some("xyz".into()),
                market: "GOLD".into(),
                side: Side::Ask,
                order_id: order_id.into(),
                client_id: None,
                order_type: "Stop Market".into(),
                trigger_type: None,
                is_trigger: Some(true),
                position_tpsl: Some(false),
                size: Some(Num::from_str("0.5").unwrap()),
                remaining: Some(Num::from_str("0.5").unwrap()),
                limit_price: Some(Num::from_str("4100").unwrap()),
                trigger_price: Some(Num::from_str("4120.5").unwrap()),
                trigger_condition: Some("Price below 4120.5".into()),
                reduce_only: Some(true),
                time_in_force: None,
                status: None,
                placed_micros: Some(3),
                strategy: None,
                reason: None,
            }),
        )
    }

    fn a_taking(at: i64) -> Envelope {
        let entry = |market: &str, amount: &str| galata_wire::LiquidationEntry {
            dex: None,
            market: market.into(),
            amount: Num::from_str(amount).unwrap(),
            price: None,
            realised_pnl: None,
        };
        Envelope::for_account(
            Venue::new("hyperliquid").unwrap(),
            galata_wire::Account::new("acct").unwrap(),
            Some(at),
            at + 1,
            Event::Liquidation(galata_wire::Liquidation {
                phase: galata_wire::LiquidationPhase::Taken,
                id: "op-1".into(),
                auction: Some("1796500200".into()),
                method: Some("solvent".into()),
                share: Some(Num::from_str("0.2").unwrap()),
                cash: Some(Num::from_str("5").unwrap()),
                fee: None,
                discount: None,
                realised_pnl: None,
                notional: None,
                account_value: None,
                positions: vec![
                    entry("ETH-20261225-4000-C", "-1.6"),
                    entry("ETH-PERP", "0.1"),
                ],
                collateral: vec![entry("USDC", "-20")],
                trade_ids: Vec::new(),
            }),
        )
    }

    /// `account-liquidations`: a recorded liquidation is projected, one row
    /// per balance it changed, and an opening as one row with none.
    #[test]
    fn a_liquidation_is_projected_a_row_per_balance_it_changed() {
        let root = owner_only();
        let mut opening = a_taking(5);
        if let Event::Liquidation(l) = &mut opening.event {
            l.phase = galata_wire::LiquidationPhase::Opened;
            l.id = "1796500200".into();
            l.share = None;
            l.cash = None;
            l.fee = Some(Num::from_str("1.5").unwrap());
            l.positions.clear();
            l.collateral.clear();
        }
        let mut by_fills = a_taking(30);
        if let Event::Liquidation(l) = &mut by_fills.event {
            l.id = "BTC:30".into();
            l.auction = None;
            l.share = None;
            l.cash = None;
            l.positions.truncate(1);
            l.positions[0].dex = Some("xyz".into());
            l.collateral.clear();
            l.trade_ids = vec!["7".into(), "8".into()];
        }
        write_kinds(
            root.path(),
            "hyperliquid",
            "acct",
            &[opening, a_taking(20), by_fills],
            &[Kind::Liquidations],
            None,
        )
        .unwrap();
        let rows = read_kind(root.path(), Kind::Liquidations);
        let s = |v: &str| Some(v.to_string());
        assert_eq!(
            strings(&rows, "phase"),
            [s("opened"), s("taken"), s("taken"), s("taken"), s("taken")]
        );
        assert_eq!(
            strings(&rows, "id"),
            [
                s("1796500200"),
                s("op-1"),
                s("op-1"),
                s("op-1"),
                s("BTC:30")
            ]
        );
        assert_eq!(
            strings(&rows, "entry"),
            [
                None,
                s("position"),
                s("position"),
                s("collateral"),
                s("position")
            ]
        );
        assert_eq!(
            strings(&rows, "ticker"),
            [
                None,
                s("ETH-20261225-4000-C"),
                s("ETH-PERP"),
                s("USDC"),
                s("ETH-20261225-4000-C")
            ]
        );
        assert_eq!(strings(&rows, "dex"), [None, None, None, None, s("xyz")]);
        let e18 = |v: i128| Some(v * 100_000_000_000_000_000);
        // The signed change in each balance, exact.
        assert_eq!(
            decimals(&rows, "amount"),
            [None, e18(-16), e18(1), e18(-200), e18(-16)]
        );
        // The part's own figures ride every row of it.
        assert_eq!(
            decimals(&rows, "share"),
            [None, e18(2), e18(2), e18(2), None]
        );
        assert_eq!(decimals(&rows, "fee"), [e18(15), None, None, None, None]);
        assert_eq!(
            strings(&rows, "trade_ids"),
            [None, None, None, None, s("7,8")]
        );
    }

    /// `account-transfers`: the direction is a nullable column at the end of
    /// ledger updates, and a file written before it still reads.
    #[test]
    fn a_ledger_updates_direction_and_fee_token_are_projected_and_an_older_file_reads_without_it() {
        let update = |direction: Option<galata_wire::Direction>, at: i64| {
            Envelope::for_account(
                Venue::new("hyperliquid").unwrap(),
                galata_wire::Account::new("acct").unwrap(),
                Some(at),
                at + 1,
                Event::LedgerUpdate(galata_wire::LedgerUpdate {
                    kind: "send".into(),
                    effect: Effect::Known(Vec::new()),
                    counterparty: None,
                    token: None,
                    amount: Some(Num::from_str("5").unwrap()),
                    fee: None,
                    direction,
                    fee_token: direction.map(|d| d.as_str().to_uppercase()),
                }),
            )
        };
        let root = owner_only();
        write_kinds(
            root.path(),
            "hyperliquid",
            "acct",
            &[
                update(Some(galata_wire::Direction::Out), 1),
                update(Some(galata_wire::Direction::In), 2),
                update(None, 3),
            ],
            &[Kind::LedgerUpdates],
            None,
        )
        .unwrap();
        let rows = read_kind(root.path(), Kind::LedgerUpdates);
        assert_eq!(
            strings(&rows, "direction"),
            [Some("out".to_string()), Some("in".to_string()), None]
        );
        let schema = schema_for(Kind::LedgerUpdates).unwrap();
        assert_eq!(
            schema.fields()[schema.fields().len() - 2..]
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            ["direction", "fee_token"],
            "added at the end, so an older file is a prefix of it"
        );
        assert_eq!(
            strings(&rows, "fee_token"),
            [Some("OUT".to_string()), Some("IN".to_string()), None]
        );

        // A file as a build before the columns wrote it: the same batch less
        // them.
        let older = rows
            .project(&(0..rows.num_columns() - 2).collect::<Vec<_>>())
            .unwrap();
        let read = to_schema(&schema, Kind::LedgerUpdates, vec![older]).unwrap();
        assert_eq!(strings(&read[0], "direction"), [None, None, None]);
        assert_eq!(
            strings(&read[0], "update_kind"),
            strings(&rows, "update_kind")
        );
    }

    fn rows_of(root: &Path, kind: Kind) -> usize {
        galata_segments::read_segment(&path_of(root, "hyperliquid", "acct", kind))
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum()
    }

    #[test]
    fn the_open_orders_are_the_newest_reads_set() {
        let root = owner_only();
        // Two reads: two orders at 10, one of them still resting at 20.
        let rows = vec![resting("1", 10), resting("2", 10), resting("2", 20)];
        write_kinds(
            root.path(),
            "hyperliquid",
            "acct",
            &rows,
            &[Kind::Orders],
            Some(20),
        )
        .unwrap();
        let batch = read_kind(root.path(), Kind::Orders);
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(strings(&batch, "order_id"), [Some("2".to_string())]);
        assert_eq!(strings(&batch, "dex"), [Some("xyz".to_string())]);
        assert_eq!(strings(&batch, "ticker"), [Some("GOLD".to_string())]);
        assert_eq!(
            strings(&batch, "order_type"),
            [Some("Stop Market".to_string())]
        );
        assert_eq!(
            strings(&batch, "trigger_condition"),
            [Some("Price below 4120.5".to_string())]
        );
        assert_eq!(
            decimals(&batch, "trigger_price"),
            [Some(4_120_500_000_000_000_000_000)]
        );
    }

    #[test]
    fn a_read_that_found_nothing_resting_is_a_file_of_zero_rows() {
        // The newest read stated no open order: the earlier set must not read
        // as resting still.
        let root = owner_only();
        let rows = vec![resting("1", 10), resting("2", 10)];
        write_kinds(
            root.path(),
            "hyperliquid",
            "acct",
            &rows,
            &[Kind::Orders],
            Some(30),
        )
        .unwrap();
        assert_eq!(rows_of(root.path(), Kind::Orders), 0);
    }

    #[test]
    fn open_orders_never_read_write_no_file() {
        // Nothing known is not nothing resting.
        let root = owner_only();
        let rows = vec![resting("1", 10)];
        let written = write_kinds(
            root.path(),
            "hyperliquid",
            "acct",
            &rows,
            &[Kind::Orders],
            None,
        )
        .unwrap();
        assert!(written.is_empty());
        assert!(!path_of(root.path(), "hyperliquid", "acct", Kind::Orders).exists());
    }

    #[test]
    fn a_fill_is_stamped_with_its_orders_client_id_and_null_where_none_is_held() {
        // account-data-access: "A fill takes its order's maker".
        let root = owner_only();
        let mut update = resting("7", 5);
        if let Event::Order(o) = update.event.clone() {
            update.event = Event::OrderUpdate(Order {
                client_id: Some("0x67630002000000000000000000000001".into()),
                status: Some("filled".into()),
                ..o
            });
        }
        // Its order is held; the other fill's order 99 is not.
        let rows = [update, fill(1, 7, 10), fill(2, 99, 20)];
        write_kinds(
            root.path(),
            "hyperliquid",
            "acct",
            &rows,
            &[Kind::Fills],
            None,
        )
        .unwrap();
        let fills = read_kind(root.path(), Kind::Fills);
        assert_eq!(
            strings(&fills, "client_id"),
            [Some("0x67630002000000000000000000000001".to_string()), None]
        );
    }

    #[test]
    fn order_updates_and_pnl_points_are_written_as_given() {
        // Each held once by identity before it arrives here (`events::read`);
        // the projection writes every one, typed.
        let root = owner_only();
        let mut update = resting("7", 10);
        if let Event::Order(o) = update.event.clone() {
            update.event = Event::OrderUpdate(Order {
                status: Some("triggered".into()),
                ..o
            });
            update.at_micros = Some(9);
        }
        let point = Envelope::for_account(
            Venue::new("hyperliquid").unwrap(),
            galata_wire::Account::new("acct").unwrap(),
            Some(8),
            10,
            Event::PnlPoint(PnlPoint {
                window: "perpWeek".into(),
                account_value: Some(Num::from_str("1520.25").unwrap()),
                pnl: Some(Num::from_str("-12.5").unwrap()),
                initial_margin: None,
                maintenance_margin: None,
            }),
        );
        write_kinds(
            root.path(),
            "hyperliquid",
            "acct",
            &[update, point],
            &[Kind::OrderUpdates, Kind::PnlHistory],
            None,
        )
        .unwrap();
        let updates = read_kind(root.path(), Kind::OrderUpdates);
        assert_eq!(strings(&updates, "status"), [Some("triggered".to_string())]);
        let points = read_kind(root.path(), Kind::PnlHistory);
        assert_eq!(strings(&points, "window"), [Some("perpWeek".to_string())]);
        assert_eq!(
            decimals(&points, "pnl"),
            [Some(-12_500_000_000_000_000_000)]
        );
        assert_eq!(decimals(&points, "maintenance_margin"), [None]);
    }

    #[test]
    fn a_kind_with_no_rows_still_writes_its_file() {
        let root = owner_only();
        write(root.path(), "hyperliquid", "acct", &[fill(1, 1, 5)]).unwrap();
        let path = path_of(root.path(), "hyperliquid", "acct", Kind::FundingPayments);
        assert!(path.exists(), "no funding payments is a file saying so");
        let rows: usize = galata_segments::read_segment(&path)
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 0);
    }

    #[cfg(unix)]
    #[test]
    fn a_root_others_can_read_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let err = write(root.path(), "hyperliquid", "acct", &[]).unwrap_err();
        assert!(matches!(err, ProjectError::Root(_)), "{err}");
    }

    fn account_row(event: Event, recv: i64) -> Envelope {
        Envelope::new(
            Venue::new("hyperliquid").unwrap(),
            Ticker::new("BTC").unwrap(),
            Some(recv),
            recv,
            event,
        )
    }

    fn margin(dex: Option<&str>, value: &str) -> Envelope {
        account_row(
            Event::Margin(galata_wire::Margin {
                dex: dex.map(str::to_string),
                mode: galata_wire::AccountMode::Default,
                equity_not_held: None,
                account_value: Some(Num::from_str(value).unwrap()),
                total_notional: None,
                total_raw_usd: None,
                margin_used: None,
                maintenance_margin_used: None,
                withdrawable: None,
                below_maintenance: None,
                margin_model: None,
            }),
            5,
        )
    }

    fn update(effect: Effect, counterparty: Option<Counterparty>) -> Envelope {
        account_row(
            Event::LedgerUpdate(galata_wire::LedgerUpdate {
                kind: "accountClassTransfer".into(),
                effect,
                counterparty,
                token: None,
                amount: Some(Num::from_str("10").unwrap()),
                fee: None,
                direction: None,
                fee_token: None,
            }),
            7,
        )
    }

    fn read_kind(root: &Path, kind: Kind) -> RecordBatch {
        let batches =
            galata_segments::read_segment(&path_of(root, "hyperliquid", "acct", kind)).unwrap();
        arrow::compute::concat_batches(&schema_for(kind).unwrap(), &batches).unwrap()
    }

    fn strings(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
        let a = batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        (0..a.len())
            .map(|i| (!arrow::array::Array::is_null(a, i)).then(|| a.value(i).to_string()))
            .collect()
    }

    fn decimals(batch: &RecordBatch, name: &str) -> Vec<Option<i128>> {
        let a = batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .unwrap();
        (0..a.len())
            .map(|i| (!arrow::array::Array::is_null(a, i)).then(|| a.value(i)))
            .collect()
    }

    const ONE: i128 = 1_000_000_000_000_000_000;

    #[test]
    fn margin_is_one_row_per_dex() {
        let root = owner_only();
        write(
            root.path(),
            "hyperliquid",
            "acct",
            &[margin(None, "0"), margin(Some("xyz"), "238.85")],
        )
        .unwrap();
        let b = read_kind(root.path(), Kind::Margin);
        assert_eq!(strings(&b, "dex"), [None, Some("xyz".into())]);
        assert_eq!(
            strings(&b, "mode"),
            [Some("default".into()), Some("default".into())]
        );
        assert_eq!(
            strings(&b, "ticker"),
            [None, None],
            "margin names no instrument"
        );
        assert_eq!(
            decimals(&b, "account_value")[1],
            Some(238_850_000_000_000_000_000)
        );
    }

    #[test]
    fn a_position_carries_its_figures_and_absences() {
        let root = owner_only();
        let position = account_row(
            Event::Position(galata_wire::Position {
                instrument_venue: None,
                dex: Some("xyz".into()),
                ticker: Ticker::new("GOLD").unwrap(),
                size: Num::from_str("-2").unwrap(),
                entry_price: Some(Num::from_str("4284").unwrap()),
                mark: None,
                position_value: None,
                unrealised_pnl: None,
                return_on_equity: None,
                liquidation_price: None,
                leverage: Some(Num::from_str("5").unwrap()),
                leverage_type: Some("cross".into()),
                max_leverage: Some(20),
                margin_used: None,
                funding_all_time: None,
                funding_since_open: None,
                funding_since_change: None,
            }),
            5,
        );
        write(root.path(), "hyperliquid", "acct", &[position]).unwrap();
        let b = read_kind(root.path(), Kind::Positions);
        assert_eq!(strings(&b, "ticker"), [Some("GOLD".into())]);
        assert_eq!(decimals(&b, "size"), [Some(-2 * ONE)], "signed");
        assert_eq!(
            decimals(&b, "mark"),
            [None],
            "not stated is null, never zero"
        );
    }

    #[test]
    fn a_transfer_between_dexes_is_two_rows() {
        let root = owner_only();
        let moved = Effect::Known(vec![
            galata_wire::DexEffect {
                dex: None,
                usdc: Num::from_str("-10").unwrap(),
            },
            galata_wire::DexEffect {
                dex: Some("xyz".into()),
                usdc: Num::from_str("10").unwrap(),
            },
        ]);
        write(root.path(), "hyperliquid", "acct", &[update(moved, None)]).unwrap();
        let b = read_kind(root.path(), Kind::LedgerUpdates);
        assert_eq!(strings(&b, "dex"), [None, Some("xyz".into())]);
        assert_eq!(
            decimals(&b, "effect_usdc"),
            [Some(-10 * ONE), Some(10 * ONE)]
        );
        assert_eq!(
            strings(&b, "update_kind"),
            [
                Some("accountClassTransfer".into()),
                Some("accountClassTransfer".into())
            ]
        );
    }

    #[test]
    fn an_update_that_moved_nothing_is_one_row() {
        let root = owner_only();
        write(
            root.path(),
            "hyperliquid",
            "acct",
            &[update(Effect::Known(vec![]), None)],
        )
        .unwrap();
        let b = read_kind(root.path(), Kind::LedgerUpdates);
        assert_eq!(b.num_rows(), 1);
        assert_eq!(decimals(&b, "effect_usdc"), [None]);
        assert_eq!(strings(&b, "dex"), [None]);
    }

    #[test]
    fn an_unknown_effect_says_so() {
        let root = owner_only();
        write(
            root.path(),
            "hyperliquid",
            "acct",
            &[update(Effect::Unknown, None)],
        )
        .unwrap();
        let b = read_kind(root.path(), Kind::LedgerUpdates);
        let known = b
            .column_by_name("effect_known")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .unwrap();
        assert!(!known.value(0));
    }

    #[test]
    fn a_counterparty_is_an_alias_or_a_fingerprint() {
        let root = owner_only();
        let ours = update(
            Effect::Known(vec![]),
            Some(Counterparty::Account(
                crate::ledger::accounts::sub_alias(&galata_wire::Account::new("acct").unwrap(), 1)
                    .unwrap(),
            )),
        );
        let theirs = update(
            Effect::Known(vec![]),
            Some(Counterparty::Fingerprint("fp_3a9c".into())),
        );
        write(root.path(), "hyperliquid", "acct", &[ours, theirs]).unwrap();
        let b = read_kind(root.path(), Kind::LedgerUpdates);
        assert_eq!(
            strings(&b, "counterparty_kind"),
            [Some("account".into()), Some("fingerprint".into())]
        );
        assert_eq!(
            strings(&b, "counterparty"),
            [Some("acct_s1".into()), Some("fp_3a9c".into())]
        );
    }

    #[test]
    fn a_second_pass_replaces_the_first() {
        let root = owner_only();
        write(root.path(), "hyperliquid", "acct", &[fill(1, 1, 5)]).unwrap();
        write(
            root.path(),
            "hyperliquid",
            "acct",
            &[fill(1, 1, 5), fill(2, 2, 6)],
        )
        .unwrap();
        let path = path_of(root.path(), "hyperliquid", "acct", Kind::Fills);
        let rows: usize = galata_segments::read_segment(&path)
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 2, "every fill once, the new one included");
    }

    #[test]
    fn a_paper_fills_model_is_a_column_null_for_a_venues_own() {
        // `add-paper-trading`: the projection carries what the stream does,
        // so galata-markets answers a paper fill's model from either source.
        let mut paper = fill(1, 1, 10);
        if let Event::Fill(f) = &mut paper.event {
            f.fill_model = Some("trade_through".into());
        }
        let venue = fill(2, 2, 20);
        let b = batch(Kind::Fills, "paper", "alpha", &[paper, venue]).unwrap();
        let model = b
            .column_by_name("fill_model")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        assert_eq!(model.value(0), "trade_through");
        assert!(model.is_null(1));
    }

    #[test]
    fn a_leg_of_an_rfq_and_a_transfer_are_columns() {
        let mut leg = fill(1, 1, 10);
        if let Event::Fill(f) = &mut leg.event {
            f.package = Some("rfq-1".into());
            f.is_transfer = Some(false);
        }
        let b = batch(Kind::Fills, "derive-xyz", "acct", &[leg, fill(2, 2, 20)]).unwrap();
        let said = |name: &str, row: usize| {
            let column = b.column_by_name(name).unwrap();
            (!column.is_null(row))
                .then(|| arrow::util::display::array_value_to_string(column, row).unwrap())
        };
        assert_eq!(said("package", 0).as_deref(), Some("rfq-1"));
        assert_eq!(said("is_transfer", 0).as_deref(), Some("false"));
        assert_eq!((said("package", 1), said("is_transfer", 1)), (None, None));
    }

    #[test]
    fn a_file_written_before_a_column_was_added_reads_with_it_null() {
        // A fills file as an older ledger wrote it: none of the columns
        // added since.
        let dir = tempfile::tempdir().unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let full = batch(Kind::Fills, "hyperliquid", "acct", &[fill(1, 1, 10)]).unwrap();
        let older_schema = Arc::new(Schema::new(
            full.schema()
                .fields()
                .iter()
                .filter(|f| {
                    !matches!(
                        f.name().as_str(),
                        "fill_model" | "instrument_venue" | "package" | "is_transfer"
                    )
                })
                .cloned()
                .collect::<Vec<_>>(),
        ));
        let kept: Vec<usize> = (0..full.num_columns())
            .filter(|&i| {
                !matches!(
                    full.schema().field(i).name().as_str(),
                    "fill_model" | "instrument_venue" | "package" | "is_transfer"
                )
            })
            .collect();
        let older = full.project(&kept).unwrap();
        assert_eq!(older.schema(), older_schema);
        let path = path_of(dir.path(), "hyperliquid", "acct", Kind::Fills);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        galata_segments::write_file(&path, &older, galata_segments::Codec::Zstd).unwrap();
        let read = read(dir.path(), "hyperliquid", "acct", Kind::Fills)
            .unwrap()
            .unwrap();
        assert_eq!(read.num_rows(), 1);
        assert!(read.column_by_name("fill_model").unwrap().is_null(0));
        assert!(read.column_by_name("instrument_venue").unwrap().is_null(0));
        assert!(read.column_by_name("package").unwrap().is_null(0));
        assert!(read.column_by_name("is_transfer").unwrap().is_null(0));
        assert!(
            newest(dir.path(), "hyperliquid", "acct", Kind::Fills)
                .unwrap()
                .is_some()
        );
    }

    mod segments {
        //! `bound-ledger-memory`, D4 and D5: state appended as segments,
        //! read with the whole file a kind was written as before.
        use super::*;
        use galata_wire::{Account, Balance};

        const DAY: i64 = 86_400_000_000;

        fn balance(asset: &str, total: &str, recv: i64) -> Envelope {
            Envelope::for_account(
                Venue::new("hyperliquid").unwrap(),
                Account::new("acct").unwrap(),
                None,
                recv,
                Event::Balance(Balance {
                    asset: asset.into(),
                    token_index: None,
                    total: Num::from_str(total).unwrap(),
                    hold: None,
                    entry_notional: None,
                    spot_hold: None,
                    ltv: None,
                    supplied: None,
                }),
            )
        }
        fn recvs(batch: &RecordBatch) -> Vec<i64> {
            batch
                .column_by_name("recv_micros")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        }
        fn read_all(root: &Path) -> Option<Vec<i64>> {
            read(root, "hyperliquid", "acct", Kind::Balances)
                .unwrap()
                .map(|b| recvs(&b))
        }
        fn writer(root: &Path) -> StateWriter {
            StateWriter::new(root, "hyperliquid", "acct", false)
        }
        fn receipt(root: &Path) -> Option<Option<i64>> {
            newest_receipt(root, "hyperliquid", "acct", Kind::Balances).unwrap()
        }

        #[test]
        fn a_kind_never_projected_reads_as_none() {
            let root = owner_only();
            assert_eq!(read_all(root.path()), None);
            assert_eq!(receipt(root.path()), None);
            assert!(!matches!(
                newest(root.path(), "hyperliquid", "acct", Kind::Balances),
                Ok(Some(_))
            ));
            assert_eq!(
                mark(root.path(), "hyperliquid", "acct", Kind::Balances).unwrap(),
                None
            );
        }

        #[test]
        fn the_whole_file_alone_reads_as_before() {
            let root = owner_only();
            write(
                root.path(),
                "hyperliquid",
                "acct",
                &[balance("USDC", "1", 10), balance("USDC", "2", 20)],
            )
            .unwrap();
            assert_eq!(read_all(root.path()), Some(vec![10, 20]));
            assert_eq!(receipt(root.path()), Some(Some(20)));
            let (at, rows) = newest(root.path(), "hyperliquid", "acct", Kind::Balances)
                .unwrap()
                .unwrap();
            assert_eq!((at, rows.num_rows()), (20, 1));
            assert_eq!(
                mark(root.path(), "hyperliquid", "acct", Kind::Balances).unwrap(),
                Some(20)
            );
        }

        #[test]
        fn segments_alone_read_in_receipt_order_and_the_newest_is_the_last_read() {
            let root = owner_only();
            let mut w = writer(root.path());
            let mut rows = vec![balance("USDC", "1", 10), balance("ETH", "1", 10)];
            assert_eq!(w.write(&mut rows).unwrap(), 2);
            assert!(rows.is_empty(), "taken once written");
            let mut rows = vec![balance("USDC", "3", 30), balance("ETH", "2", 30)];
            w.write(&mut rows).unwrap();
            assert_eq!(read_all(root.path()), Some(vec![10, 10, 30, 30]));
            assert_eq!(receipt(root.path()), Some(Some(30)), "off the names");
            let (at, newest_rows) = newest(root.path(), "hyperliquid", "acct", Kind::Balances)
                .unwrap()
                .unwrap();
            assert_eq!(
                (at, newest_rows.num_rows()),
                (30, 2),
                "the 30 read's set, whole"
            );
            assert!(
                !path_of(root.path(), "hyperliquid", "acct", Kind::Balances).exists(),
                "no whole file"
            );
        }

        #[test]
        fn a_whole_file_then_segments_read_each_row_once() {
            // The spec's scenario: margin history across the change.
            let root = owner_only();
            write(
                root.path(),
                "hyperliquid",
                "acct",
                &[balance("USDC", "1", 10), balance("USDC", "2", 20)],
            )
            .unwrap();
            let mut w = writer(root.path());
            // A start reads the record again: rows the whole file already
            // holds are dropped by the mark, only what came after is added.
            let mut rows = vec![
                balance("USDC", "1", 10),
                balance("USDC", "2", 20),
                balance("USDC", "3", 30),
            ];
            assert_eq!(w.write(&mut rows).unwrap(), 1);
            assert_eq!(read_all(root.path()), Some(vec![10, 20, 30]));
            assert_eq!(receipt(root.path()), Some(Some(30)));
            assert_eq!(
                mark(root.path(), "hyperliquid", "acct", Kind::Balances).unwrap(),
                Some(30)
            );
        }

        #[test]
        fn a_window_skips_segments_by_name_and_the_whole_file_is_always_read() {
            let root = owner_only();
            write(
                root.path(),
                "hyperliquid",
                "acct",
                &[balance("USDC", "1", 10)],
            )
            .unwrap();
            let mut w = writer(root.path());
            for recv in [100, 200, 300] {
                w.write(&mut vec![balance("USDC", "1", recv)]).unwrap();
            }
            let windowed = read_window(
                root.path(),
                "hyperliquid",
                "acct",
                Kind::Balances,
                Some((150, 250)),
            )
            .unwrap()
            .unwrap();
            assert_eq!(recvs(&windowed), vec![10, 200]);
            let empty = read_window(
                root.path(),
                "hyperliquid",
                "acct",
                Kind::Balances,
                Some((1_000, 2_000)),
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                recvs(&empty),
                vec![10],
                "Some, not None: the kind was projected"
            );
        }

        #[test]
        fn a_restart_appends_nothing_twice() {
            let root = owner_only();
            writer(root.path())
                .write(&mut vec![
                    balance("USDC", "1", 10),
                    balance("USDC", "2", 20),
                ])
                .unwrap();
            // A new process: its writer learns the mark from disk.
            let mut again = writer(root.path());
            again
                .write(&mut vec![
                    balance("USDC", "2", 20),
                    balance("USDC", "3", 30),
                ])
                .unwrap();
            assert_eq!(read_all(root.path()), Some(vec![10, 20, 30]));
        }

        #[test]
        fn an_unwritable_projection_keeps_the_rows_for_the_next_pass() {
            // The spec's scenario: a root that refuses one pass.
            let root = owner_only();
            let mut w = writer(root.path());
            w.write(&mut vec![balance("USDC", "1", 10)]).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o755))
                    .unwrap();
                let mut pending = vec![balance("USDC", "2", 20)];
                assert!(
                    w.write(&mut pending).is_err(),
                    "a root others can read is refused"
                );
                assert_eq!(pending.len(), 1, "kept");
                std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700))
                    .unwrap();
                pending.push(balance("USDC", "3", 30));
                w.write(&mut pending).unwrap();
                assert!(pending.is_empty());
            }
            assert_eq!(read_all(root.path()), Some(vec![10, 20, 30]));
        }

        #[test]
        fn a_closed_day_compacts_to_one_segment_and_reads_the_same() {
            let root = owner_only();
            let mut w = writer(root.path());
            let monday = 20_000 * DAY;
            for minute in 0..30 {
                w.write(&mut vec![balance(
                    "USDC",
                    "1",
                    monday + minute * 60_000_000,
                )])
                .unwrap();
            }
            w.write(&mut vec![balance("USDC", "2", monday + DAY)])
                .unwrap();
            let before = read_all(root.path()).unwrap();
            let day_dir = path_of(root.path(), "hyperliquid", "acct", Kind::Balances)
                .parent()
                .unwrap()
                .join(format!("date={}", crate::calendar::date_of(monday)));
            assert_eq!(galata_segments::list_segments(&day_dir).len(), 30);

            let tuesday = crate::calendar::date_of(monday + DAY);
            w.compact_closed(&tuesday).unwrap();
            assert_eq!(
                galata_segments::list_segments(&day_dir).len(),
                1,
                "a closed day is one segment"
            );
            assert_eq!(read_all(root.path()).unwrap(), before, "and reads the same");
            // Today is never touched.
            let today_dir = day_dir.with_file_name(format!("date={tuesday}"));
            assert_eq!(galata_segments::list_segments(&today_dir).len(), 1);
        }

        #[test]
        fn a_compaction_interrupted_after_its_merge_reads_each_row_once() {
            let root = owner_only();
            let mut w = writer(root.path());
            let monday = 20_000 * DAY;
            for minute in 0..5 {
                w.write(&mut vec![balance(
                    "USDC",
                    "1",
                    monday + minute * 60_000_000,
                )])
                .unwrap();
            }
            let day_dir = path_of(root.path(), "hyperliquid", "acct", Kind::Balances)
                .parent()
                .unwrap()
                .join(format!("date={}", crate::calendar::date_of(monday)));
            // Keep a copy of the parts, compact, then put the parts back: the
            // state a crash between the merge and the removals leaves.
            let parts: Vec<(PathBuf, Vec<u8>)> = galata_segments::list_segments(&day_dir)
                .into_iter()
                .map(|(_, p)| (p.clone(), std::fs::read(&p).unwrap()))
                .collect();
            w.compact_closed(&crate::calendar::date_of(monday + DAY))
                .unwrap();
            for (path, bytes) in &parts {
                std::fs::write(path, bytes).unwrap();
            }
            assert_eq!(galata_segments::list_segments(&day_dir).len(), 6);
            assert_eq!(read_all(root.path()).unwrap().len(), 5, "each row once");
        }

        #[test]
        fn an_empty_state_kind_is_a_statement() {
            let root = owner_only();
            assert!(ensure_kind(root.path(), "hyperliquid", "acct", Kind::Balances).unwrap());
            assert_eq!(read_all(root.path()), Some(vec![]), "read, and none");
            assert_eq!(receipt(root.path()), Some(None), "written, and no row");
            assert!(
                !ensure_kind(root.path(), "hyperliquid", "acct", Kind::Balances).unwrap(),
                "once"
            );
        }
    }
}
