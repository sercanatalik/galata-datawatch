//! Buffer, sort, write the segment, commit.
//!
//! **Nothing is durable until [`Tape::commit`] returns.** A crash before it
//! loses buffered rows, which costs nothing: the archive still holds every byte
//! they were derived from, and a rebuild produces them again. That is the whole
//! privilege of being a cache.
//!
//! A segment is named by the **stream-sequence range** it covers, so a rebuild
//! that re-derives the same rows writes the same name — and two segments
//! claiming overlapping ranges are visible from the listing alone rather than
//! double-counted silently.

use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use arrow::array::{
    ArrayRef, BooleanBuilder, Decimal128Builder, Int64Builder, StringBuilder, UInt32Builder,
    UInt64Builder,
};
use arrow::record_batch::RecordBatch;
use galata_segments::{Codec, Cursor, write_segment_labelled};
use galata_wire::{Envelope, Event, Kind, Num};

use crate::tape::layout::partition_of;
use crate::tape::schema::{PRUNE_ON, SOURCE_DAY_LABEL, VENUE_LABEL, schema_for};

/// The scale every price and size is written at: `decimal(38,18)`.
const SCALE: u32 = 18;

/// Why the tape refused.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TapeError {
    /// The segment store refused.
    #[error(transparent)]
    Segment(#[from] galata_segments::SegmentError),
    /// Arrow refused the batch.
    #[error("arrow: {0}")]
    Arrow(String),
    /// A number does not fit `decimal(38,18)`.
    #[error(
        "{value} does not fit decimal(38,18), so the tape would have to round it. The archive \
         still holds the bytes it came from"
    )]
    Precision {
        /// The offending number.
        value: String,
    },
    /// A dataset this build does not project.
    #[error(
        "{kind} is a dataset this build does not project. Its bytes are still in the archive, \
         and a rebuild after the projection is added will write them"
    )]
    NotProjected {
        /// Which one.
        kind: Kind,
    },
}

/// One row, and the archive position it came from.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    /// The archive sequence of the payload this was normalised from — the road
    /// back from any row to the bytes that produced it.
    pub stream_seq: u64,
    /// When that payload was **received** — our clock, as the archive filed it.
    ///
    /// Its UTC date is the segment's [`SOURCE_DAY_LABEL`]: the unit a rebuild
    /// reads, and therefore the unit it may replace. Carried from the payload
    /// rather than read off the envelope, because it is the payload the
    /// rebuild selected by.
    pub source_recv_micros: i64,
    /// The event.
    pub envelope: Envelope,
}

/// The tape writer.
#[derive(Debug)]
pub struct Tape {
    root: PathBuf,
    codec: Codec,
    buffered: Vec<Row>,
}

impl Tape {
    /// Open the tape under a root.
    pub fn open(root: impl Into<PathBuf>) -> Tape {
        Tape {
            root: root.into(),
            codec: Codec::Zstd,
            buffered: Vec::new(),
        }
    }

    /// Write with a declared codec rather than the default.
    pub fn with_codec(mut self, codec: Codec) -> Tape {
        self.codec = codec;
        self
    }

    /// The tree this writes into.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Rows taken and not yet durable.
    pub fn buffered(&self) -> usize {
        self.buffered.len()
    }

    /// The furthest stream position the tape holds, **read from the segment
    /// names** — no file is opened, and no bookmark is kept.
    ///
    /// `None` on a fresh tape, which is not an error.
    pub fn resume_from(&self) -> Option<u64> {
        galata_segments::last_durable(&self.root).and_then(|(variant, position)| {
            match variant {
                galata_segments::Variant::Seq => u64::try_from(position).ok(),
                // A tape holds sequence-named segments and nothing else. A
                // time- or block-named one under this root is somebody else's
                // tree, and answering from it would be a resume point measured
                // in the wrong unit.
                _ => None,
            }
        })
    }

    /// The partitions a commit would write to, **before** committing.
    ///
    /// For a rebuild that replaces: it needs to know what it is about to write
    /// over, and it needs to know before it writes. Derived from the buffered
    /// rows rather than from the tree, so a partition nothing will be written
    /// to is not named — and therefore not removed.
    pub fn pending_partitions(&self) -> Vec<PathBuf> {
        let mut out: Vec<PathBuf> = self
            .buffered
            .iter()
            .map(|row| {
                let at = row.envelope.at_micros.unwrap_or(row.envelope.recv_micros);
                partition_of(row.envelope.kind(), at)
            })
            .collect();
        out.sort();
        out.dedup();
        out
    }

    /// The venues among the buffered rows, sorted.
    ///
    /// What a replacing rebuild is entitled to remove: a partition is shared by
    /// every venue that supplies its dataset, so *this run's partitions* is not
    /// *this run's rows*, and the venue is what tells them apart.
    pub fn pending_venues(&self) -> std::collections::BTreeSet<String> {
        self.buffered
            .iter()
            .map(|row| venue_of(&row.envelope).to_string())
            .collect()
    }

    /// Take a row. Nothing is durable until [`Tape::commit`].
    pub fn take(&mut self, row: Row) {
        self.buffered.push(row);
    }

    /// Write and commit everything buffered.
    ///
    /// **Every batch is built before any is written.** Building is where a
    /// row is refused (a price past the column's precision), and that refusal
    /// is deterministic: when it came after some partitions were already
    /// written, a `--replace` rebuild returned before removing what those
    /// replaced, and every retry failed the same way — leaving the old and new
    /// copies side by side for good. Now a refused row writes nothing.
    pub fn commit(&mut self) -> Result<Vec<PathBuf>, TapeError> {
        let rows = std::mem::take(&mut self.buffered);
        let mut built = Vec::new();

        for (partition, kind, venue, source_day, mut group) in group(rows) {
            // **Sorted by ticker, then venue time** — and by venue first in
            // principle, but a group is one venue by construction (see
            // `group`), so comparing it on every step bought nothing. In that
            // order because it is decreasing cardinality and increasing
            // selectivity: a venue predicate skips whole row groups, a ticker
            // predicate skips within what is left, a time predicate within
            // that. Sorting by time first would interleave every ticker and
            // leave a ticker predicate nothing to prune on.
            //
            // `stream_seq` last, so the order is TOTAL and a rebuild over the
            // same rows produces byte-identical output. Stable, because rows
            // of one payload share a `stream_seq` and keep the order the
            // payload gave them.
            group.sort_by(|a, b| {
                ticker_of(&a.envelope)
                    .cmp(ticker_of(&b.envelope))
                    .then(a.envelope.at_micros.cmp(&b.envelope.at_micros))
                    .then(a.stream_seq.cmp(&b.stream_seq))
            });

            let first = group.iter().map(|r| r.stream_seq).min().unwrap_or(0);
            let last = group.iter().map(|r| r.stream_seq).max().unwrap_or(0);
            let batch = batch_for(kind, &group)?;
            drop(group);
            if batch.num_rows() == 0 {
                continue;
            }
            built.push((
                partition,
                Cursor::Seq { first, last },
                batch,
                venue,
                source_day,
            ));
        }

        let mut written = Vec::with_capacity(built.len());
        for (partition, cursor, batch, venue, source_day) in built {
            written.push(write_segment_labelled(
                &self.root.join(partition),
                cursor,
                &batch,
                self.codec,
                &PRUNE_ON,
                &[(VENUE_LABEL, &venue), (SOURCE_DAY_LABEL, &source_day)],
            )?);
        }
        Ok(written)
    }
}

/// The venue, or the empty string for a market-addressed event.
///
/// Every dataset the tape projects is venue-addressed today, so the empty
/// string is unreachable — but it is returned rather than unwrapped, because a
/// panic in a projection would lose a whole batch of rows over one odd
/// envelope, and the column is where an oddity should be visible.
fn venue_of(envelope: &Envelope) -> &str {
    envelope.venue().map(|v| v.as_str()).unwrap_or("")
}

/// The ticker, or the empty string for an event that names none.
///
/// Every event the tape projects carries one today. The empty string sorts
/// first and is written as-is rather than refused — losing a row from a cache
/// over a missing sort key would be a worse trade than an odd-looking one.
fn ticker_of(envelope: &Envelope) -> &str {
    envelope.ticker().map(|t| t.as_str()).unwrap_or("")
}

/// Group into partitions, by dataset and by the date the row belongs to.
fn group(rows: Vec<Row>) -> Vec<(PathBuf, Kind, String, String, Vec<Row>)> {
    // **One venue per segment.** A stream sequence is numbered per venue, from
    // that venue's own process, and a partition is shared by every venue that
    // supplies the dataset. So a segment is made to be *one venue's stream over
    // a range* — the unit every comparison of sequences needs — which legacy's
    // `venue=` directory gave for free and this layout gives by grouping.
    //
    // **And one receipt day per segment**, because the partition is by the
    // venue's time and a walk receives old history today: one partition holds
    // rows of several receipt days, and a rebuild re-derives one receipt day at
    // a time. A segment spanning two could be neither kept nor removed by a run
    // over one of them — measured 2026-09-25, when that cost a real partition
    // its rows (`design/measured.md`).
    let mut out: BTreeMap<(String, Kind, String, String), Vec<Row>> = BTreeMap::new();
    for row in rows {
        let kind = row.envelope.kind();
        // **Partitioned by the venue's own time where it states one**, and by
        // ours where it does not. A row's date is the date the event happened,
        // not the date we heard about it — otherwise a walk fetching last
        // March writes it under today, and a date predicate finds nothing.
        let at = row.envelope.at_micros.unwrap_or(row.envelope.recv_micros);
        let partition = partition_of(kind, at);
        let venue = venue_of(&row.envelope).to_string();
        let source_day = crate::calendar::date_of(row.source_recv_micros);
        out.entry((
            partition.to_string_lossy().to_string(),
            kind,
            venue,
            source_day,
        ))
        .or_default()
        .push(row);
    }
    out.into_iter()
        .map(|((partition, kind, venue, source_day), rows)| {
            (PathBuf::from(partition), kind, venue, source_day, rows)
        })
        .collect()
}

/// A number, at the scale the column holds.
///
/// **Refused rather than rounded** when it does not fit. A tape that quietly
/// rounded would disagree with the archive, and the archive is the thing that
/// is right.
fn scaled(value: Num) -> Result<i128, TapeError> {
    let scale = value.scale();
    let mantissa = value.mantissa();
    if scale > SCALE {
        return Err(TapeError::Precision {
            value: value.to_string(),
        });
    }
    mantissa
        .checked_mul(10i128.pow(SCALE - scale))
        .ok_or_else(|| TapeError::Precision {
            value: value.to_string(),
        })
}

/// A decimal column, sized from the row count.
fn dec<R: Borrow<Row>>(
    rows: &[R],
    f: impl Fn(&Envelope) -> Option<Num>,
) -> Result<ArrayRef, TapeError> {
    let mut builder = Decimal128Builder::with_capacity(rows.len())
        .with_precision_and_scale(38, SCALE as i8)
        .map_err(|e| TapeError::Arrow(e.to_string()))?;
    for row in rows {
        match f(&row.borrow().envelope) {
            Some(value) => builder.append_value(scaled(value)?),
            None => builder.append_null(),
        }
    }
    Ok(std::sync::Arc::new(builder.finish()))
}

/// A string column, sized from the row count **and the summed length**.
///
/// Both, because the default reallocates the value buffer every 32 KB and a
/// batch already knows how many bytes it holds.
///
/// **Borrowed, never owned.** Every value is a `&str` into the row it came
/// from, read twice — once to size, once to append — instead of a `String`
/// allocated per row per column to be copied into the builder and dropped.
fn text<R: Borrow<Row>>(rows: &[R], f: impl Fn(&Envelope) -> Option<&str>) -> ArrayRef {
    let bytes: usize = rows
        .iter()
        .filter_map(|r| f(&r.borrow().envelope))
        .map(str::len)
        .sum();
    let mut builder = StringBuilder::with_capacity(rows.len(), bytes);
    for row in rows {
        builder.append_option(f(&row.borrow().envelope));
    }
    std::sync::Arc::new(builder.finish())
}

fn int<R: Borrow<Row>>(rows: &[R], f: impl Fn(&Envelope) -> Option<i64>) -> ArrayRef {
    let mut builder = Int64Builder::with_capacity(rows.len());
    for row in rows {
        builder.append_option(f(&row.borrow().envelope));
    }
    std::sync::Arc::new(builder.finish())
}

fn u64s<R: Borrow<Row>>(rows: &[R], f: impl Fn(&Row) -> u64) -> ArrayRef {
    let mut builder = UInt64Builder::with_capacity(rows.len());
    for row in rows {
        builder.append_value(f(row.borrow()));
    }
    std::sync::Arc::new(builder.finish())
}

fn u32s<R: Borrow<Row>>(rows: &[R], f: impl Fn(&Envelope) -> Option<u32>) -> ArrayRef {
    let mut builder = UInt32Builder::with_capacity(rows.len());
    for row in rows {
        builder.append_option(f(&row.borrow().envelope));
    }
    std::sync::Arc::new(builder.finish())
}

fn flag<R: Borrow<Row>>(rows: &[R], f: impl Fn(&Envelope) -> bool) -> ArrayRef {
    let mut builder = BooleanBuilder::with_capacity(rows.len());
    for row in rows {
        builder.append_value(f(&row.borrow().envelope));
    }
    std::sync::Arc::new(builder.finish())
}

/// A flag the source may not state: null, not `false`, where it is silent.
fn maybe_flag<R: Borrow<Row>>(rows: &[R], f: impl Fn(&Envelope) -> Option<bool>) -> ArrayRef {
    let mut builder = BooleanBuilder::with_capacity(rows.len());
    for row in rows {
        builder.append_option(f(&row.borrow().envelope));
    }
    std::sync::Arc::new(builder.finish())
}

/// The five every dataset carries.
fn common<R: Borrow<Row>>(rows: &[R]) -> Vec<ArrayRef> {
    vec![
        text(rows, |e| Some(venue_of(e))),
        text(rows, |e| e.ticker().map(|t| t.as_str())),
        int(rows, |e| e.at_micros),
        int(rows, |e| Some(e.recv_micros)),
        u64s(rows, |r| r.stream_seq),
    ]
}

/// The batch for one dataset.
///
/// Matched **exhaustively**. A dataset added to [`Kind`] is a compile error
/// here, rather than a silent absence from the tape.
fn batch_for(kind: Kind, rows: &[Row]) -> Result<RecordBatch, TapeError> {
    // The book is the one dataset where one event becomes MANY rows, so its
    // rows are expanded before any column is built.
    if kind == Kind::Book {
        return book_batch(rows);
    }

    let mut columns = common(rows);
    match kind {
        Kind::Trades => {
            columns.push(dec(rows, |e| trade(e).map(|t| t.price))?);
            columns.push(dec(rows, |e| trade(e).map(|t| t.size))?);
            columns.push(text(rows, |e| trade(e).map(|t| t.aggressor.as_str())));
            columns.push(text(rows, |e| trade(e).and_then(|t| t.trade_id.as_deref())));
        }
        Kind::Candles => {
            columns.push(text(rows, |e| candle(e).map(|c| c.interval.as_str())));
            columns.push(dec(rows, |e| candle(e).map(|c| c.open))?);
            columns.push(dec(rows, |e| candle(e).map(|c| c.high))?);
            columns.push(dec(rows, |e| candle(e).map(|c| c.low))?);
            columns.push(dec(rows, |e| candle(e).map(|c| c.close))?);
            columns.push(dec(rows, |e| candle(e).map(|c| c.volume))?);
            columns.push(u32s(rows, |e| candle(e).and_then(|c| c.trade_count)));
            columns.push(flag(rows, |e| candle(e).is_some_and(|c| c.is_final)));
        }
        Kind::Funding => {
            columns.push(dec(rows, |e| funding(e).map(|f| f.rate))?);
            columns.push(int(rows, |e| funding(e).and_then(|f| f.next_micros)));
            columns.push(dec(rows, |e| funding(e).and_then(|f| f.premium))?);
        }
        Kind::Quotes => {
            columns.push(dec(rows, |e| quote(e).and_then(|q| q.bid_px))?);
            columns.push(dec(rows, |e| quote(e).and_then(|q| q.ask_px))?);
            columns.push(dec(rows, |e| quote(e).and_then(|q| q.bid_sz))?);
            columns.push(dec(rows, |e| quote(e).and_then(|q| q.ask_sz))?);
            columns.push(dec(rows, |e| quote(e).and_then(|q| q.bid_spread))?);
            columns.push(dec(rows, |e| quote(e).and_then(|q| q.ask_spread))?);
        }
        Kind::Transfers => {
            columns.push(u64s(rows, |r| {
                transfer(&r.envelope).map(|t| t.block).unwrap_or(0)
            }));
            columns.push(text(rows, |e| transfer(e).map(|t| t.from.as_str())));
            columns.push(text(rows, |e| transfer(e).map(|t| t.to.as_str())));
            columns.push(dec(rows, |e| transfer(e).map(|t| t.amount))?);
            columns.push(text(rows, |e| transfer(e).map(|t| t.tx_hash.as_str())));
            columns.push(u32s(rows, |e| transfer(e).map(|t| t.log_index)));
        }
        Kind::Mints => {
            columns.push(u64s(rows, |r| {
                mint(&r.envelope).map(|m| m.block).unwrap_or(0)
            }));
            columns.push(text(rows, |e| mint(e).map(|m| m.holder.as_str())));
            columns.push(dec(rows, |e| mint(e).map(|m| m.amount))?);
            columns.push(flag(rows, |e| mint(e).is_some_and(|m| m.is_issue)));
            columns.push(text(rows, |e| mint(e).map(|m| m.tx_hash.as_str())));
            columns.push(u32s(rows, |e| mint(e).map(|m| m.log_index)));
        }
        Kind::Marks => {
            columns.push(dec(rows, |e| mark(e).and_then(|m| m.mark))?);
            columns.push(dec(rows, |e| mark(e).and_then(|m| m.index))?);
            columns.push(dec(rows, |e| mark(e).and_then(|m| m.oracle))?);
            columns.push(dec(rows, |e| mark(e).and_then(|m| m.open_interest))?);
            columns.push(dec(rows, |e| mark(e).and_then(|m| m.mid))?);
            columns.push(dec(rows, |e| mark(e).and_then(|m| m.premium))?);
        }
        Kind::Gaps => {
            columns.push(text(rows, |e| gap(e).map(|g| g.series.as_str())));
            columns.push(int(rows, |e| gap(e).map(|g| g.from_micros)));
            columns.push(int(rows, |e| gap(e).map(|g| g.to_micros)));
            columns.push(text(rows, |e| gap(e).map(|g| g.cause.as_str())));
            columns.push(text(rows, |e| gap(e).map(|g| g.clipped.as_str())));
        }
        Kind::Unparsed => {
            columns.push(text(rows, |e| unparsed(e).map(|u| u.channel.as_str())));
            columns.push(u64s(rows, |r| {
                unparsed(&r.envelope).map(|u| u.archive_seq).unwrap_or(0)
            }));
            columns.push(text(rows, |e| unparsed(e).map(|u| u.error.as_str())));
        }
        Kind::Sessions => {
            columns.push(int(rows, |e| session(e).map(|s| s.session_start)));
            columns.push(int(rows, |e| session(e).map(|s| s.session_end)));
            columns.push(text(rows, |e| session(e).map(|s| s.session_kind.as_str())));
            columns.push(text(rows, |e| session(e).map(|s| s.tz.as_str())));
            columns.push(text(rows, |e| session(e).map(|s| s.source.as_str())));
            columns.push(int(rows, |e| session(e).map(|s| s.observed_at)));
        }
        Kind::Instruments => {
            columns.push(dec(rows, |e| instrument(e).map(|i| i.tick_size))?);
            columns.push(dec(rows, |e| instrument(e).map(|i| i.lot_size))?);
            columns.push(dec(rows, |e| instrument(e).map(|i| i.min_size))?);
            columns.push(text(rows, |e| {
                instrument(e).map(|i| i.contract_type.as_str())
            }));
            columns.push(text(rows, |e| instrument(e).map(|i| i.base.as_str())));
            columns.push(text(rows, |e| instrument(e).map(|i| i.quote.as_str())));
            columns.push(text(rows, |e| instrument(e).map(|i| i.hours.as_str())));
            columns.push(flag(rows, |e| instrument(e).is_some_and(|i| i.active)));
            columns.push(u32s(rows, |e| instrument(e).and_then(|i| i.venue_index)));
            columns.push(dec(rows, |e| instrument(e).and_then(|i| i.ui_multiplier))?);
            columns.push(int(rows, |e| instrument(e).map(|i| i.observed_at)));
            columns.push(dec(rows, |e| instrument(e).and_then(|i| i.strike))?);
            columns.push(int(rows, |e| instrument(e).and_then(|i| i.expiry_micros)));
            columns.push(text(rows, |e| {
                instrument(e).and_then(|i| i.right.as_deref())
            }));
            columns.push(text(rows, |e| {
                instrument(e).and_then(|i| i.venue_symbol.as_deref())
            }));
            columns.push(text(rows, |e| instrument(e).and_then(|i| i.dex.as_deref())));
            columns.push(u32s(rows, |e| {
                instrument(e).and_then(|i| i.price_figures.map(u32::from))
            }));
            columns.push(dec(rows, |e| instrument(e).and_then(|i| i.min_notional))?);
            columns.push(u32s(rows, |e| instrument(e).and_then(|i| i.max_leverage)));
            columns.push(maybe_flag(rows, |e| {
                instrument(e).and_then(|i| i.isolated_only)
            }));
            columns.push(text(rows, |e| {
                instrument(e).and_then(|i| i.asset_class.as_deref())
            }));
            columns.push(text(rows, |e| {
                instrument(e).and_then(|i| i.asset_class_source.as_deref())
            }));
        }
        Kind::OptionPricing => {
            columns.push(dec(rows, |e| pricing(e).and_then(|p| p.iv))?);
            columns.push(dec(rows, |e| pricing(e).and_then(|p| p.bid_iv))?);
            columns.push(dec(rows, |e| pricing(e).and_then(|p| p.ask_iv))?);
            columns.push(dec(rows, |e| pricing(e).and_then(|p| p.delta))?);
            columns.push(dec(rows, |e| pricing(e).and_then(|p| p.gamma))?);
            columns.push(dec(rows, |e| pricing(e).and_then(|p| p.vega))?);
            columns.push(dec(rows, |e| pricing(e).and_then(|p| p.theta))?);
            columns.push(dec(rows, |e| pricing(e).and_then(|p| p.rho))?);
            columns.push(dec(rows, |e| pricing(e).and_then(|p| p.forward))?);
            columns.push(dec(rows, |e| pricing(e).and_then(|p| p.discount_factor))?);
        }
        Kind::Reorgs => {
            columns.push(u64s(rows, |r| {
                reorg(&r.envelope).map(|o| o.from_block).unwrap_or(0)
            }));
            columns.push(u64s(rows, |r| {
                reorg(&r.envelope).map(|o| o.to_block).unwrap_or(0)
            }));
            columns.push(text(rows, |e| reorg(e).map(|o| o.old_hash.as_str())));
            columns.push(text(rows, |e| reorg(e).map(|o| o.new_hash.as_str())));
        }
        // Handled above, before any column was built.
        Kind::Book => unreachable!("the book expands its rows first"),

        // A dataset this build does not project. Refused by name rather than
        // written empty: rows that went nowhere while the run reported success
        // is the failure this whole store is built to avoid.
        other => return Err(TapeError::NotProjected { kind: other }),
    }

    let schema = schema_for(kind).ok_or(TapeError::NotProjected { kind })?;
    RecordBatch::try_new(schema, columns).map_err(|e| TapeError::Arrow(e.to_string()))
}

/// The book, expanded: **one row per price level touched.**
fn book_batch(rows: &[Row]) -> Result<RecordBatch, TapeError> {
    // **References, not copies.** One row per level used to clone the whole
    // row — the envelope and every level of its book — once per level: a
    // 500-level snapshot copied 250,000 levels to write 500.
    let mut flat: Vec<&Row> = Vec::new();
    let mut levels = Vec::new();
    for row in rows {
        if let Event::Book(book) = &row.envelope.event {
            flat.reserve(book.levels.len());
            levels.reserve(book.levels.len());
            for level in &book.levels {
                flat.push(row);
                levels.push((book.update_seq, book.is_snapshot, level));
            }
        }
    }

    let mut columns = common(&flat);
    let mut update_seq = Int64Builder::with_capacity(levels.len());
    let mut snapshot = BooleanBuilder::with_capacity(levels.len());
    let mut side = StringBuilder::with_capacity(levels.len(), levels.len() * 4);
    let mut price = Decimal128Builder::with_capacity(levels.len())
        .with_precision_and_scale(38, SCALE as i8)
        .map_err(|e| TapeError::Arrow(e.to_string()))?;
    let mut size = Decimal128Builder::with_capacity(levels.len())
        .with_precision_and_scale(38, SCALE as i8)
        .map_err(|e| TapeError::Arrow(e.to_string()))?;
    let mut depth = UInt32Builder::with_capacity(levels.len());

    for (seq, is_snapshot, level) in &levels {
        update_seq.append_value(*seq);
        snapshot.append_value(*is_snapshot);
        side.append_value(level.side.as_str());
        price.append_value(scaled(level.price)?);
        size.append_value(scaled(level.size)?);
        depth.append_option(level.level);
    }

    columns.push(std::sync::Arc::new(update_seq.finish()));
    columns.push(std::sync::Arc::new(snapshot.finish()));
    columns.push(std::sync::Arc::new(side.finish()));
    columns.push(std::sync::Arc::new(price.finish()));
    columns.push(std::sync::Arc::new(size.finish()));
    columns.push(std::sync::Arc::new(depth.finish()));

    let schema = schema_for(Kind::Book).ok_or(TapeError::NotProjected { kind: Kind::Book })?;
    RecordBatch::try_new(schema, columns).map_err(|e| TapeError::Arrow(e.to_string()))
}

macro_rules! project {
    ($name:ident, $variant:ident, $type:ty) => {
        /// The payload, where this envelope carries one.
        ///
        /// `None` is not an error here: rows are grouped by kind before a batch
        /// is built, so a mismatch cannot occur — and returning an option keeps
        /// the column builders total rather than panicking on a case the
        /// grouping already excluded.
        fn $name(envelope: &Envelope) -> Option<&$type> {
            match &envelope.event {
                Event::$variant(inner) => Some(inner),
                _ => None,
            }
        }
    };
}

project!(trade, Trade, galata_wire::Trade);
project!(candle, Candle, galata_wire::Candle);
project!(funding, Funding, galata_wire::Funding);
project!(quote, Quote, galata_wire::Quote);
project!(transfer, Transfer, galata_wire::Transfer);
project!(mint, Mint, galata_wire::Mint);
project!(mark, Mark, galata_wire::Mark);
project!(gap, Gap, galata_wire::Gap);
project!(unparsed, Unparsed, galata_wire::Unparsed);
project!(session, Session, galata_wire::Session);
project!(instrument, Instrument, galata_wire::Instrument);
project!(reorg, Reorg, galata_wire::Reorg);
project!(pricing, OptionPricing, galata_wire::OptionPricing);

#[cfg(test)]
mod tests {
    use super::*;
    use galata_wire::{Quote, Ticker, Venue};
    use std::str::FromStr;

    const DAY: i64 = 86_400_000_000;

    fn quote_row(seq: u64, venue: &str, ticker: &str, at: Option<i64>) -> Row {
        Row {
            stream_seq: seq,
            source_recv_micros: at.unwrap_or(0) + 1_000,
            envelope: Envelope::new(
                Venue::new(venue).unwrap(),
                Ticker::new(ticker).unwrap(),
                at,
                at.unwrap_or(0) + 1_000,
                Event::Quote(Quote {
                    bid_px: Some(Num::from_str("81213.0").unwrap()),
                    ask_px: Some(Num::from_str("81214.5").unwrap()),
                    bid_sz: Some(Num::from_str("15.826").unwrap()),
                    ask_sz: None,
                    bid_spread: None,
                    ask_spread: None,
                }),
            ),
        }
    }

    fn read(path: &Path) -> arrow::record_batch::RecordBatch {
        let mut batches = galata_segments::read_segment(path).unwrap();
        assert_eq!(batches.len(), 1);
        batches.remove(0)
    }

    fn strings(batch: &arrow::record_batch::RecordBatch, name: &str) -> Vec<String> {
        use arrow::array::Array;
        let column = batch.column_by_name(name).unwrap();
        let array = column
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        (0..array.len())
            .map(|i| array.value(i).to_string())
            .collect()
    }

    #[test]
    fn nothing_is_durable_before_commit() {
        // Losing buffered rows costs nothing: the archive holds every byte they
        // came from, and a rebuild produces them again.
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        tape.take(quote_row(1, "hyperliquid", "BTC", Some(DAY)));
        assert_eq!(tape.buffered(), 1);
        assert!(galata_segments::list_segments(root.path()).is_empty());

        let written = tape.commit().unwrap();
        assert_eq!(written.len(), 1);
        assert_eq!(tape.buffered(), 0);
    }

    #[test]
    fn rows_are_sorted_by_venue_then_ticker_then_time() {
        // Decreasing cardinality, increasing selectivity. A venue predicate now
        // skips whole SEGMENTS — one venue per segment — and within one, a
        // ticker predicate skips row groups and time orders what is left.
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        for row in [
            quote_row(4, "rh-crypto", "BTC", Some(DAY + 1)),
            quote_row(1, "hyperliquid", "ETH", Some(DAY + 9)),
            quote_row(2, "hyperliquid", "BTC", Some(DAY + 7)),
            quote_row(3, "hyperliquid", "BTC", Some(DAY + 2)),
        ] {
            tape.take(row);
        }
        let written = tape.commit().unwrap();
        assert_eq!(written.len(), 2, "one segment per venue");
        assert_eq!(strings(&read(&written[1]), "venue"), ["rh-crypto"]);
        let batch = read(&written[0]);

        assert_eq!(
            strings(&batch, "venue"),
            ["hyperliquid", "hyperliquid", "hyperliquid"]
        );
        assert_eq!(strings(&batch, "ticker"), ["BTC", "BTC", "ETH"]);
        let at = batch.column_by_name("at_micros").unwrap();
        let at = at
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert!(
            at.value(0) < at.value(1),
            "BTC's two rows are in time order"
        );
    }

    #[test]
    fn a_segment_is_named_for_the_sequence_range_it_covers() {
        // So a rebuild over the same rows writes the same name, and two
        // segments claiming overlapping ranges are visible from the listing.
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        tape.take(quote_row(17, "hyperliquid", "BTC", Some(DAY)));
        tape.take(quote_row(42, "hyperliquid", "ETH", Some(DAY)));
        let written = tape.commit().unwrap();

        let name = written[0]
            .file_name()
            .unwrap()
            .to_string_lossy()
            .to_string();
        assert!(name.starts_with("s-"), "{name}");
        let listed = galata_segments::list_segments(written[0].parent().unwrap());
        assert_eq!(
            listed[0].0,
            Cursor::Seq {
                first: 17,
                last: 42
            }
        );
    }

    #[test]
    fn the_venue_is_in_the_data_and_not_in_the_path() {
        // The whole correction. Measured on DuckDB 1.5.5: written both ways,
        // the value depends on whether the reader passes hive_partitioning.
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        tape.take(quote_row(1, "hyperliquid", "BTC", Some(DAY)));
        let written = tape.commit().unwrap();

        let path = written[0].to_string_lossy().to_string();
        assert!(!path.contains("venue="), "{path}");
        assert!(path.contains("kind=quotes"), "{path}");
        assert_eq!(strings(&read(&written[0]), "venue"), ["hyperliquid"]);
    }

    #[test]
    fn a_row_is_dated_by_the_venues_clock_where_it_states_one() {
        // Otherwise a walk fetching last March writes it under today, and a
        // date predicate finds nothing.
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        // Venue time on day 100; receipt a day later.
        let mut row = quote_row(1, "hyperliquid", "BTC", Some(100 * DAY));
        row.envelope.recv_micros = 101 * DAY;
        tape.take(row);
        let written = tape.commit().unwrap();
        assert!(
            written[0]
                .to_string_lossy()
                .contains(&format!("date={}", crate::calendar::date_of(100 * DAY))),
            "{}",
            written[0].display()
        );
    }

    #[test]
    fn an_event_with_no_venue_time_falls_back_to_ours_and_is_null_in_the_column() {
        // Two different questions: it must be FILED somewhere, and it is not
        // *at* any venue time.
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        let mut row = quote_row(1, "hyperliquid", "BTC", None);
        row.envelope.recv_micros = 100 * DAY;
        tape.take(row);
        let written = tape.commit().unwrap();

        assert!(
            written[0].to_string_lossy().contains("date=1970"),
            "filed by our clock"
        );
        let batch = read(&written[0]);
        assert!(batch.column_by_name("at_micros").unwrap().is_null(0));
        assert!(!batch.column_by_name("recv_micros").unwrap().is_null(0));
    }

    #[test]
    fn a_number_too_precise_for_the_column_is_refused_rather_than_rounded() {
        // A tape that quietly rounded would disagree with the archive, and the
        // archive is the thing that is right.
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        let mut row = quote_row(1, "hyperliquid", "BTC", Some(DAY));
        if let Event::Quote(q) = &mut row.envelope.event {
            // Twenty decimal places, against a column that holds eighteen.
            q.bid_px = Some(Num::from_str("0.00000000000000000001").unwrap());
        }
        tape.take(row);
        let error = tape.commit().unwrap_err();
        assert!(matches!(error, TapeError::Precision { .. }), "{error}");
        assert!(error.to_string().contains("archive"), "{error}");
    }

    #[test]
    fn a_refused_row_writes_nothing_not_even_the_partitions_before_it() {
        // A `--replace` rebuild removes what it replaces only after a commit
        // succeeds; a partition written ahead of a refusal stayed beside the
        // copy it was meant to replace, and every retry refused the same way.
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        tape.take(quote_row(1, "hyperliquid", "BTC", Some(DAY)));
        let mut bad = quote_row(2, "hyperliquid", "BTC", Some(3 * DAY));
        if let Event::Quote(q) = &mut bad.envelope.event {
            q.bid_px = Some(Num::from_str("0.00000000000000000001").unwrap());
        }
        tape.take(bad);
        assert!(matches!(tape.commit(), Err(TapeError::Precision { .. })));
        let written: Vec<_> = galata_segments::partitions_listed(root.path())
            .into_iter()
            .flat_map(|(_, segments)| segments)
            .collect();
        assert!(written.is_empty(), "{written:?}");
    }

    #[test]
    fn two_datasets_land_in_two_partitions() {
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        tape.take(quote_row(1, "hyperliquid", "BTC", Some(DAY)));
        tape.take(Row {
            stream_seq: 2,
            source_recv_micros: DAY,
            envelope: Envelope::new(
                Venue::new("hyperliquid").unwrap(),
                Ticker::new("BTC").unwrap(),
                Some(DAY),
                DAY,
                Event::Funding(galata_wire::Funding {
                    rate: Num::from_str("0.0000125").unwrap(),
                    next_micros: None,
                    premium: None,
                }),
            ),
        });
        let written = tape.commit().unwrap();
        assert_eq!(written.len(), 2);
        assert_eq!(crate::tape::check_layout(root.path()), Vec::new());
    }

    #[test]
    fn the_funding_columns_end_with_premium() {
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        tape.take(Row {
            stream_seq: 2,
            source_recv_micros: DAY,
            envelope: Envelope::new(
                Venue::new("hyperliquid").unwrap(),
                Ticker::new("BTC").unwrap(),
                Some(DAY),
                DAY,
                Event::Funding(galata_wire::Funding {
                    rate: Num::from_str("0.0000125").unwrap(),
                    next_micros: None,
                    premium: Some(Num::from_str("-0.0000586636").unwrap()),
                }),
            ),
        });
        let written = tape.commit().unwrap();
        let batch = galata_segments::read_segment(&written[0])
            .unwrap()
            .remove(0);
        let schema = batch.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        // Appended: the columns before it keep their places.
        assert_eq!(
            &names[names.len() - 3..],
            ["rate", "next_micros", "premium"]
        );
        let premium = batch
            .column_by_name("premium")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .unwrap();
        // Exactly: -0.0000586636 at scale 18.
        assert_eq!(premium.value(0), -58_663_600_000_000);
    }

    #[test]
    fn a_fresh_tape_resumes_from_nowhere_and_a_written_one_from_its_own_names() {
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        assert_eq!(tape.resume_from(), None);

        tape.take(quote_row(9, "hyperliquid", "BTC", Some(DAY)));
        tape.commit().unwrap();
        assert_eq!(tape.resume_from(), Some(9));
    }

    #[test]
    fn a_book_event_becomes_one_row_per_level() {
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        let level = |side, px: &str| galata_wire::BookLevel {
            side,
            price: Num::from_str(px).unwrap(),
            size: Num::from_str("1.5").unwrap(),
            level: Some(0),
        };
        tape.take(Row {
            stream_seq: 1,
            source_recv_micros: DAY,
            envelope: Envelope::new(
                Venue::new("hyperliquid").unwrap(),
                Ticker::new("BTC").unwrap(),
                Some(DAY),
                DAY,
                Event::Book(galata_wire::Book {
                    update_seq: 7,
                    is_snapshot: true,
                    levels: vec![
                        level(galata_wire::Side::Bid, "100"),
                        level(galata_wire::Side::Ask, "101"),
                    ],
                }),
            ),
        });
        let written = tape.commit().unwrap();
        let batch = read(&written[0]);
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(strings(&batch, "side").len(), 2);
    }
    fn decimals(batch: &arrow::record_batch::RecordBatch, name: &str) -> Vec<Option<i128>> {
        use arrow::array::Array;
        let array = batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .unwrap()
            .clone();
        (0..array.len())
            .map(|i| (!array.is_null(i)).then(|| array.value(i)))
            .collect()
    }

    fn an_option(ticker: &str, event: Event) -> Row {
        Row {
            stream_seq: 4,
            source_recv_micros: DAY,
            envelope: Envelope::new(
                Venue::new("derive-xyz").unwrap(),
                Ticker::new(ticker).unwrap(),
                Some(DAY),
                DAY,
                event,
            ),
        }
    }

    #[test]
    fn an_option_pricing_row_is_exact_and_an_absent_volatility_is_null() {
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        tape.take(an_option(
            "ETH-20261127-1650-C",
            Event::OptionPricing(galata_wire::OptionPricing {
                iv: Some(Num::from_str("0.66267").unwrap()),
                // Nobody bids it: absent, where the venue printed a zero.
                bid_iv: None,
                ask_iv: Some(Num::from_str("0.68990").unwrap()),
                // A greek of zero is a value, and is written as one.
                delta: Some(Num::from_str("0").unwrap()),
                gamma: Some(Num::from_str("0.00410149").unwrap()),
                vega: Some(Num::from_str("0.50759").unwrap()),
                theta: Some(Num::from_str("-6.97601").unwrap()),
                rho: Some(Num::from_str("0.35471").unwrap()),
                forward: Some(Num::from_str("1681.4").unwrap()),
                discount_factor: Some(Num::from_str("0.999").unwrap()),
            }),
        ));
        let written = tape.commit().unwrap();
        assert_eq!(written.len(), 1);
        assert!(
            written[0].to_string_lossy().contains("kind=option_pricing"),
            "{}",
            written[0].display()
        );
        let batch = read(&written[0]);
        // Exactly: 0.00410149 at scale 18.
        assert_eq!(decimals(&batch, "gamma"), vec![Some(4_101_490_000_000_000)]);
        assert_eq!(
            decimals(&batch, "theta"),
            vec![Some(-6_976_010_000_000_000_000)]
        );
        assert_eq!(decimals(&batch, "delta"), vec![Some(0)]);
        assert_eq!(decimals(&batch, "bid_iv"), vec![None]);
        assert_eq!(strings(&batch, "ticker"), vec!["ETH-20261127-1650-C"]);
    }

    fn an_instrument(strike: Option<&str>, right: Option<&str>) -> Event {
        Event::Instrument(galata_wire::Instrument {
            tick_size: Num::from_str("1").unwrap(),
            lot_size: Num::from_str("0.00001").unwrap(),
            min_size: Num::from_str("0.01").unwrap(),
            contract_type: "option".into(),
            base: "BTC".into(),
            quote: "USDC".into(),
            hours: "continuous".into(),
            active: true,
            venue_index: None,
            ui_multiplier: None,
            observed_at: DAY,
            strike: strike.map(|s| Num::from_str(s).unwrap()),
            expiry_micros: strike.map(|_| 1_798_185_600_000_000),
            right: right.map(str::to_string),
            venue_symbol: None,
            dex: None,
            price_figures: None,
            min_notional: None,
            max_leverage: None,
            isolated_only: None,
            asset_class: None,
            asset_class_source: None,
        })
    }

    /// The asset class's two columns, appended after the one format.
    const ASSET_CLASS: usize = 2;

    /// The columns `normalise-instrument-reference` appended, before the class.
    const ONE_FORMAT: [&str; 6] = [
        "venue_symbol",
        "dex",
        "price_figures",
        "min_notional",
        "max_leverage",
        "isolated_only",
    ];

    #[test]
    fn the_instrument_columns_end_with_an_options_terms_then_the_one_format() {
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        tape.take(an_option(
            "BTC-20261225-60000-P",
            an_instrument(Some("60000"), Some("put")),
        ));
        let written = tape.commit().unwrap();
        let batch = read(&written[0]);
        let schema = batch.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        // Appended: every column an older reader knows keeps its place.
        // The asset class, appended after the one format.
        let classes = ["asset_class", "asset_class_source"];
        assert_eq!(&names[names.len() - 2..], classes);
        let names = &names[..names.len() - 2];
        let options = names.len() - ONE_FORMAT.len() - 4;
        assert_eq!(
            &names[options..options + 4],
            ["observed_at", "strike", "expiry_micros", "right"]
        );
        assert_eq!(&names[names.len() - ONE_FORMAT.len()..], ONE_FORMAT);
        for column in ONE_FORMAT {
            assert_eq!(
                batch.column_by_name(column).unwrap().null_count(),
                1,
                "{column}: a venue that states nothing writes null"
            );
        }
        assert_eq!(
            decimals(&batch, "strike"),
            vec![Some(60_000_000_000_000_000_000_000)]
        );
        assert_eq!(strings(&batch, "right"), vec!["put"]);
    }

    #[test]
    fn an_instruments_segment_written_before_options_is_still_read() {
        // A segment on disk from before the three option columns holds eleven
        // dataset columns, not fourteen. The tape is a cache and a rebuild
        // rewrites it, but until one runs the reader must still return it.
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        tape.take(an_option("BTC", an_instrument(None, None)));
        let written = tape.commit().unwrap();
        let new = read(&written[0]);
        let old_width = new.num_columns() - 3 - ONE_FORMAT.len() - ASSET_CLASS;
        let old = new.project(&(0..old_width).collect::<Vec<_>>()).unwrap();
        std::fs::remove_file(&written[0]).unwrap();
        galata_segments::write_segment_labelled(
            written[0].parent().unwrap(),
            Cursor::Seq { first: 4, last: 4 },
            &old,
            Codec::Zstd,
            &PRUNE_ON,
            &[
                (VENUE_LABEL, "derive-xyz"),
                (SOURCE_DAY_LABEL, "1970-01-02"),
            ],
        )
        .unwrap();

        let reader = crate::tape::Reader::open(root.path(), &["kind=instruments"]).unwrap();
        let rows = reader
            .view(crate::tape::Window {
                kind: Kind::Instruments,
                from_micros: 0,
                to_micros: 3 * DAY,
                ticker: None,
            })
            .unwrap();
        assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        assert_eq!(rows[0].num_columns(), old_width);
        assert!(rows[0].column_by_name("strike").is_none());
    }

    #[test]
    fn an_instruments_segment_written_before_the_one_format_is_still_read() {
        // Derive's rows on disk from before `normalise-instrument-reference`
        // hold the option terms and none of the six: still a segment, read
        // with those columns absent.
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        tape.take(an_option("BTC-PERP", an_instrument(None, None)));
        let written = tape.commit().unwrap();
        let new = read(&written[0]);
        let old_width = new.num_columns() - ONE_FORMAT.len() - ASSET_CLASS;
        let old = new.project(&(0..old_width).collect::<Vec<_>>()).unwrap();
        std::fs::remove_file(&written[0]).unwrap();
        galata_segments::write_segment_labelled(
            written[0].parent().unwrap(),
            Cursor::Seq { first: 4, last: 4 },
            &old,
            Codec::Zstd,
            &PRUNE_ON,
            &[
                (VENUE_LABEL, "derive-xyz"),
                (SOURCE_DAY_LABEL, "1970-01-02"),
            ],
        )
        .unwrap();

        let reader = crate::tape::Reader::open(root.path(), &["kind=instruments"]).unwrap();
        let rows = reader
            .view(crate::tape::Window {
                kind: Kind::Instruments,
                from_micros: 0,
                to_micros: 3 * DAY,
                ticker: None,
            })
            .unwrap();
        assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        assert!(rows[0].column_by_name("right").is_some());
        for column in ONE_FORMAT
            .iter()
            .chain(["asset_class", "asset_class_source"].iter())
        {
            assert!(rows[0].column_by_name(column).is_none(), "{column}");
        }
    }

    #[test]
    fn a_venue_stating_the_one_format_writes_every_column() {
        use arrow::array::{Array, BooleanArray, UInt32Array};
        let root = tempfile::tempdir().unwrap();
        let mut tape = Tape::open(root.path());
        let Event::Instrument(mut perp) = an_instrument(None, None) else {
            unreachable!()
        };
        perp.contract_type = "perp".into();
        perp.venue_symbol = Some("xyz:GOLD".into());
        perp.dex = Some("xyz".into());
        perp.price_figures = Some(5);
        perp.min_notional = Some(Num::from_str("10").unwrap());
        perp.max_leverage = Some(20);
        perp.isolated_only = Some(false);
        tape.take(an_option("GOLD", Event::Instrument(perp)));
        let written = tape.commit().unwrap();
        let batch = read(&written[0]);
        assert_eq!(strings(&batch, "venue_symbol"), vec!["xyz:GOLD"]);
        assert_eq!(strings(&batch, "dex"), vec!["xyz"]);
        assert_eq!(
            decimals(&batch, "min_notional"),
            vec![Some(10_000_000_000_000_000_000)]
        );
        let u32s = |name: &str| {
            let column = batch.column_by_name(name).unwrap();
            column
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap()
                .value(0)
        };
        assert_eq!(u32s("price_figures"), 5);
        assert_eq!(u32s("max_leverage"), 20);
        let isolated = batch.column_by_name("isolated_only").unwrap();
        let isolated = isolated.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(!isolated.is_null(0) && !isolated.value(0));
    }
}
