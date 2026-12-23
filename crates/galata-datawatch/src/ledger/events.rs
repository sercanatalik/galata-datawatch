//! An account's history, read back: **one row per event**, however often its
//! bytes were archived.
//!
//! ```text
//!   record  (every page, verbatim, overlaps and all)
//!     ──normalise──▶ rows ──dedupe by identity──▶ ──alias our own──▶ read()
//! ```
//!
//! Legacy recorded 8,214 rows for 3,270 fills (`design/risk/risk.md`,
//! 2026-09-07). Here the archive keeps every page, because the record is
//! verbatim; what a reader gets is one row per identity:
//!
//! | kind | identity |
//! |---|---|
//! | fill | `(trade_id, order_id)`: a trade id alone is shared by two sides |
//! | funding payment, ledger update | venue time and the whole row |
//! | order update | the account, order id, status and the status's time |
//! | PnL point | the account, window and the point's time |
//! | liquidation | the account, the part (opened or taken) and its identifier |
//! | an account's state, open orders among it | its receipt and the whole row |
//!
//! A ledger update's identity is its time and content rather than its hash,
//! because the hash is kept out of rows (it resolves to an address). Two
//! identical updates in one millisecond would read as one; none was seen in
//! 5,275 measured.
//!
//! **What the running ledger holds** is bounded (`bound-ledger-memory`): the
//! events, and an account's state only until it is folded and projected. See
//! [`History`].
//!
//! Also here, pure: the reach judged by evidence, and the check that says a
//! page after a break starts beyond what the venue still holds.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::Path;

use galata_wire::{Account, Counterparty, Envelope, Event, Kind, Reach};

use crate::ledger::accounts::LedgerError;
use crate::normalise::Normalise;

/// The kinds that make an account's history, in the order a walk asks them:
/// funding before fills, because a funding payment is the evidence a fill
/// history is judged against.
pub const EVENT_KINDS: [Kind; 3] = [Kind::FundingPayments, Kind::Fills, Kind::LedgerUpdates];

/// A row's identity: equal for two receipts of one event, and only for those.
pub fn identity(envelope: &Envelope) -> String {
    match &envelope.event {
        Event::Fill(f) => format!("fill:{}:{}", f.trade_id, f.order_id),
        // **An account's state, read**: the answers state no time of their
        // own, so two reads that found the same balance are two statements,
        // told apart by when each was received. A payload read twice keeps
        // its receipt, so a replay still collapses to one.
        Event::Balance(_)
        | Event::BorrowLend(_)
        | Event::LendHealth(_)
        | Event::PortfolioMargin(_)
        | Event::TokenMargin(_) => format!(
            "{}:recv:{}:{}",
            envelope.kind(),
            envelope.recv_micros,
            serde_json::to_string(&envelope.event).unwrap_or_default()
        ),
        // **A wallet's subaccounts, read in one answer** (Derive): states, as
        // above, told apart by receipt — and by the subaccount, since one
        // wallet's history holds every subaccount's rows, and two flat ones
        // state the same figures.
        Event::MarginState(_)
        | Event::PositionState(_)
        | Event::Collateral(_)
        | Event::Order(_) => format!(
            "{}:{}:recv:{}:{}",
            envelope.kind(),
            envelope.account().map(|a| a.as_str()).unwrap_or_default(),
            envelope.recv_micros,
            serde_json::to_string(&envelope.event).unwrap_or_default()
        ),
        // **A change of an order's status, once** (design D5 of
        // `add-account-vocabulary-orders`): the venue states it again on every
        // read of the history, by order id, status and the time it gives the
        // change. The account, since a wallet's answer holds every
        // subaccount's.
        Event::OrderUpdate(o) => format!(
            "{}:{}:{}:{}:{}",
            envelope.kind(),
            envelope.account().map(|a| a.as_str()).unwrap_or_default(),
            o.order_id,
            o.status.as_deref().unwrap_or_default(),
            envelope.at_micros.unwrap_or_default(),
        ),
        // **A point of a window the venue states, once**: by window and time.
        // A value the venue later revises at the same point keeps the first.
        Event::PnlPoint(p) => format!(
            "{}:{}:{}:{}",
            envelope.kind(),
            envelope.account().map(|a| a.as_str()).unwrap_or_default(),
            p.window,
            envelope.at_micros.unwrap_or_default(),
        ),
        // **A liquidation, or a part of one, once**: by the account and the
        // row's own identifier, which each venue's normaliser makes stable
        // across reads. The first statement of it is the one kept.
        Event::Liquidation(l) => format!(
            "{}:{}:{}:{}",
            envelope.kind(),
            envelope.account().map(|a| a.as_str()).unwrap_or_default(),
            l.phase.as_str(),
            l.id,
        ),
        // **An option settles once** on an account: the venue states the whole
        // history on every read, with no settlement id.
        Event::OptionSettlement(s) => format!(
            "{}:{}:{}:{}",
            envelope.kind(),
            envelope.account().map(|a| a.as_str()).unwrap_or_default(),
            s.instrument,
            s.expiry_micros,
        ),
        // A restatement of a fill, told from another by what it says.
        Event::FillRevision(f) => format!(
            "{}:{}",
            envelope.kind(),
            serde_json::to_string(f).unwrap_or_default()
        ),
        other => format!(
            "{}:{}:{}",
            envelope.kind(),
            envelope.at_micros.unwrap_or_default(),
            serde_json::to_string(other).unwrap_or_default()
        ),
    }
}

/// One account's rows of the given kinds, one row per identity, oldest
/// first, a counterparty that is one of ours named by alias. **Every kind is
/// kept**, state included: a reader asking for a few kinds of a record, not
/// the running ledger, whose [`History`] holds a bounded set.
///
/// `ours` maps an address fingerprint to the alias it is bound to: every
/// declared master and every bound sub-account.
pub fn read(
    root: &Path,
    venue: &str,
    account: &str,
    kinds: &[Kind],
    normaliser: &dyn Normalise,
    ours: &BTreeMap<String, Account>,
) -> Result<Vec<Envelope>, LedgerError> {
    let mut history = History {
        keep_state: true,
        ..History::default()
    };
    history.extend(root, venue, account, kinds, normaliser, ours)?;
    Ok(history.rows)
}

/// The kinds the fold reads that are events, not snapshots: an events read
/// of any of them is what settles the rows before it (D2).
const SETTLING_KINDS: [Kind; 4] = [
    Kind::Fills,
    Kind::FundingPayments,
    Kind::LedgerUpdates,
    Kind::Liquidations,
];

/// How much venue time a state row's identity is kept for: an hour. A
/// snapshot is reached again within minutes, if at all.
const STATE_IDENTITY_MICROS: i64 = 3_600_000_000;

/// Rows written as a segment during a read once this many are waiting, so a
/// start over a record never projected holds no more than this
/// (`bound-ledger-memory`, D4).
pub const FLUSH_ROWS: usize = 50_000;

/// How the fold is fed as rows settle (`bound-ledger-memory`, D2 and D3).
#[derive(Debug)]
struct Settling {
    /// How long after an events read a row's venue time must lie behind it
    /// to be folded: the venue returns a fill to the read after it.
    allowance_micros: i64,
    /// A wallet's rows are its subaccounts', each folded on its own.
    by_account: bool,
    tolerances: crate::ledger::fold::Tolerances,
    /// Rows at or before this venue time have been folded.
    horizon: Option<i64>,
    /// The newest venue time of a snapshot checked: a row at or before it
    /// came too late for a check it belonged to.
    checked_through: Option<i64>,
    /// The fold's rows read and not yet folded.
    unsettled: Vec<Envelope>,
    /// One fold per account the rows name (`""` unless `by_account`).
    folders: BTreeMap<String, crate::ledger::fold::Folder>,
}

impl Settling {
    fn new(
        tolerances: crate::ledger::fold::Tolerances,
        allowance_micros: i64,
        by_account: bool,
    ) -> Settling {
        Settling {
            allowance_micros,
            by_account,
            tolerances,
            horizon: None,
            checked_through: None,
            unsettled: Vec::new(),
            folders: BTreeMap::new(),
        }
    }

    /// Fold every waiting row at or before `horizon`, and release it.
    fn settle(&mut self, horizon: i64) {
        let horizon = self.horizon.map_or(horizon, |h| h.max(horizon));
        self.horizon = Some(horizon);
        let (ready, waiting): (Vec<Envelope>, Vec<Envelope>) = std::mem::take(&mut self.unsettled)
            .into_iter()
            .partition(|e| e.at_micros.unwrap_or(e.recv_micros) <= horizon);
        self.unsettled = waiting;
        if ready.is_empty() {
            return;
        }
        if let Some(newest) = ready
            .iter()
            .filter(|e| matches!(e.event, Event::Margin(_) | Event::MarginState(_)))
            .map(|e| e.at_micros.unwrap_or(e.recv_micros))
            .max()
        {
            self.checked_through = Some(self.checked_through.map_or(newest, |c| c.max(newest)));
        }
        let mut by_folder: BTreeMap<String, Vec<Envelope>> = BTreeMap::new();
        for row in ready {
            let key = if self.by_account {
                match row.account() {
                    Some(a) => a.as_str().to_string(),
                    None => continue,
                }
            } else {
                String::new()
            };
            by_folder.entry(key).or_default().push(row);
        }
        for (key, rows) in by_folder {
            let tolerances = self.tolerances;
            self.folders
                .entry(key)
                .or_insert_with(|| crate::ledger::fold::Folder::new(tolerances))
                .apply(&rows);
        }
    }
}

/// One account's history, kept between reads and **extended** rather than
/// read again — and **bounded** (`bound-ledger-memory`).
///
/// What it holds, and no more:
///
/// - **the events**: fills, funding payments, ledger updates, order updates,
///   PnL points and the ledger's own rows, one per identity. They grow with
///   trading, not with time;
/// - **each channel's newest open orders**, the set the projection writes;
/// - **the fold's rows not yet settled**: a snapshot waits until an events
///   read received the allowance after its venue time has been taken, so the
///   fills before it are in the books it is checked against, then it is
///   folded once and released (D2). The fold itself is kept here, one per
///   account, so the rows of a whole record are never held at once;
/// - **state rows not yet projected**: written as segments by the
///   [`crate::ledger::project::StateWriter`] each pass, and during a read
///   once [`FLUSH_ROWS`] wait.
///
/// Until 2026-11-30 it held every row of every kind since the record began:
/// 416,000 rows by then, 402,000 of them snapshots, about 1 GB resident, and
/// the ledger was killed at its 512 MiB limit on every start.
///
/// **Resumable, not all or nothing.** The record is read in receipt order and
/// each payload is taken whole before the next: a read that fails part way
/// keeps what it took, and the next starts at the newest receipt taken,
/// inclusive, where identity drops what was taken already. Holding a whole
/// read back for an all-or-nothing merge was holding the whole record, on a
/// start.
///
/// Rebuilt from nothing when the kinds asked for or the aliases of our own
/// accounts change, since rows carry the aliasing they were read with.
#[derive(Debug, Default)]
pub struct History {
    rows: Vec<Envelope>,
    seen: HashSet<String>,
    /// What each fill last said, and when: a later answer saying otherwise is
    /// a revision of it.
    said: HashMap<String, (i64, u64)>,
    /// Identities of state rows, by venue time, for the last
    /// [`STATE_IDENTITY_MICROS`] of it: a snapshot reached twice (streamed and
    /// read, or re-read at the inclusive boundary) arrives within minutes of
    /// itself, so that is all a state row's identity is kept for.
    recent: BTreeMap<i64, Vec<String>>,
    /// The same identities, to look up.
    recent_ids: HashSet<String>,
    /// The newest receipt taken. The next read starts **at** it, inclusive:
    /// two payloads can share a microsecond, and identity drops the repeat.
    through_micros: Option<i64>,
    /// The newest receipt of an answer on each channel that normalised, rows
    /// or none: when a state was last read, which a read that found nothing
    /// leaves no row to say. **By channel, not by kind**: a streamed frame of
    /// one dex shares its kind with the read of every dex, and must not stand
    /// for it.
    read_at: BTreeMap<String, i64>,
    /// Each channel's newest open orders: its receipt and rows.
    orders: BTreeMap<String, (i64, Vec<Envelope>)>,
    kinds: Vec<Kind>,
    ours: BTreeMap<String, Account>,
    /// Keep state rows among `rows`, as [`read`] does.
    keep_state: bool,
    settling: Option<Settling>,
    writer: Option<crate::ledger::project::StateWriter>,
    unprojected: Vec<Envelope>,
    /// Rows that arrived with a venue time the fold had already passed,
    /// by kind, since last taken.
    late: BTreeMap<Kind, u64>,
    /// The newest receipt the first read took: what a start replays. Rows
    /// received by then are folded as they were, but not reported late
    /// again: the ledger said so when they arrived.
    replayed_through: Option<i64>,
}

impl History {
    /// **Fold as rows settle**: from now on the fold's rows are kept until
    /// settled and folded once ([`History::folds`]). Set before the first
    /// read; asked again, it changes nothing.
    pub fn fold_with(
        &mut self,
        tolerances: crate::ledger::fold::Tolerances,
        allowance_micros: i64,
        by_account: bool,
    ) {
        if self.settling.is_none() {
            self.settling = Some(Settling::new(tolerances, allowance_micros, by_account));
        }
    }

    /// **Project state as it is read**, through `writer`. Set before the
    /// first read; asked again, it changes nothing.
    pub fn project_with(&mut self, writer: crate::ledger::project::StateWriter) {
        if self.writer.is_none() {
            self.writer = Some(writer);
        }
    }

    /// The events so far, venue time then receipt. State rows are not among
    /// them (unless read by [`read`]); see [`History::orders`] for the open
    /// orders.
    pub fn rows(&self) -> &[Envelope] {
        &self.rows
    }

    /// The receipt of the newest answer on `channel` read, **whether it held
    /// rows or none**: an open-orders answer that found nothing resting was
    /// still read. `None` where no answer on that channel has normalised.
    pub fn read_at(&self, channel: &str) -> Option<i64> {
        self.read_at.get(channel).copied()
    }

    /// The open orders the newest answer on `channel` held: empty where it
    /// held none or none was read.
    pub fn orders(&self, channel: &str) -> &[Envelope] {
        self.orders
            .get(channel)
            .map(|(_, rows)| rows.as_slice())
            .unwrap_or_default()
    }

    /// Each fold's report, by the account its rows name (`""` for one not
    /// folded by account). Empty where nothing settled yet, or no fold is set.
    pub fn folds(&self) -> BTreeMap<String, crate::ledger::fold::AccountFold> {
        self.settling
            .as_ref()
            .map(|s| {
                s.folders
                    .iter()
                    .map(|(k, f)| (k.clone(), f.report()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// **Everything held**, counted in rows and identities: the events, the
    /// rows waiting to settle or to be projected, the open orders and the
    /// state identities kept. What `bound-ledger-memory` bounds.
    pub fn held(&self) -> usize {
        self.rows.len()
            + self.seen.len()
            + self.said.len()
            + self.unsettled()
            + self.unprojected.len()
            + self
                .orders
                .values()
                .map(|(_, rows)| rows.len())
                .sum::<usize>()
            + self.recent_ids.len()
    }

    /// Whether a fold holds an option that expired after `since_micros` and
    /// whose settlement has not been read.
    pub fn awaits_settlement(&self, since_micros: i64) -> bool {
        self.settling.as_ref().is_some_and(|s| {
            s.folders
                .values()
                .any(|f| f.awaits_settlement(since_micros))
        })
    }

    /// The rows the fold has not yet taken: how far the settling lags.
    pub fn unsettled(&self) -> usize {
        self.settling.as_ref().map_or(0, |s| s.unsettled.len())
    }

    /// Rows that arrived after the fold had passed their venue time, by kind,
    /// since last asked; the count is reset.
    pub fn take_late(&mut self) -> BTreeMap<Kind, u64> {
        std::mem::take(&mut self.late)
    }

    /// Write the state rows waiting to be projected. On an error they stay,
    /// for the next call.
    pub fn flush_state(&mut self) -> Result<usize, crate::ledger::project::ProjectError> {
        match &mut self.writer {
            Some(writer) => writer.write(&mut self.unprojected),
            None => {
                self.unprojected.clear();
                Ok(0)
            }
        }
    }

    /// Merge each closed day's state segments, once a day.
    pub fn compact_state(
        &mut self,
        today: &str,
    ) -> Result<(), crate::ledger::project::ProjectError> {
        match &mut self.writer {
            Some(writer) => writer.compact_closed(today),
            None => Ok(()),
        }
    }

    /// Read what the record gained since the last call, and take it in.
    ///
    /// **Resumable**: a read that fails keeps every payload taken before the
    /// failure, and the next call resumes there (see the type's docs).
    pub fn extend(
        &mut self,
        root: &Path,
        venue: &str,
        account: &str,
        kinds: &[Kind],
        normaliser: &dyn Normalise,
        ours: &BTreeMap<String, Account>,
    ) -> Result<usize, LedgerError> {
        if self.kinds != kinds || &self.ours != ours {
            let settling = self
                .settling
                .take()
                .map(|s| Settling::new(s.tolerances, s.allowance_micros, s.by_account));
            *self = History {
                kinds: kinds.to_vec(),
                ours: ours.clone(),
                keep_state: self.keep_state,
                settling,
                writer: self.writer.take(),
                ..History::default()
            };
        }
        // **One scope per kind**, so a partition of a kind not asked for is
        // never opened. Reading the account's whole subtree and dropping
        // kinds afterwards decoded every snapshot to answer a question about
        // fills.
        let scopes: Vec<String> = kinds
            .iter()
            .map(|k| format!("venue={venue}/account={account}/kind={}", k.as_str()))
            .collect();
        let scopes: Vec<&str> = scopes.iter().map(String::as_str).collect();
        let from = self.through_micros.unwrap_or(i64::MIN);
        // **Streamed, never collected.** The first pass after a start reads
        // the account's whole record: 171 MiB of raw answers by 2026-11-30.
        let replayed = crate::replay::stream_range(root, Some(&scopes), from, i64::MAX);
        let wanted: BTreeSet<&str> = kinds.iter().map(|k| k.as_str()).collect();

        let mut added = 0;
        let mut outcome = Ok(());
        for replayed in replayed {
            let replayed = match replayed {
                Ok(r) => r,
                Err(error) => {
                    outcome = Err(LedgerError::from(error));
                    break;
                }
            };
            added += self.take(replayed.payload(), &wanted, normaliser, ours);
            if self.unprojected.len() >= FLUSH_ROWS
                && let Err(error) = self.flush_state()
            {
                tracing::warn!(account, %error, "state rows were not projected; kept for the next pass");
            }
        }
        if self.replayed_through.is_none() {
            self.replayed_through = self.through_micros;
        }
        // Venue time, then receipt: the order the events happened in. The
        // rows already held are sorted, so this is a sorted run plus a short
        // tail, which the standard library's stable sort merges in close to
        // linear time.
        self.rows
            .sort_by_key(|e| (e.at_micros.unwrap_or(e.recv_micros), e.recv_micros));
        outcome.map(|()| added)
    }

    /// Take one payload whole: its rows, its channel's read time, and what
    /// it settles. Returns the rows it added.
    fn take(
        &mut self,
        payload: &crate::record::Payload,
        wanted: &BTreeSet<&str>,
        normaliser: &dyn Normalise,
        ours: &BTreeMap<String, Account>,
    ) -> usize {
        let recv = payload.recv_micros;
        if self.through_micros.is_none_or(|t| recv > t) {
            self.through_micros = Some(recv);
        }
        if !wanted.contains(payload.kind.as_str()) {
            return 0;
        }
        // A page that would not normalise is still in the record, with a
        // failure row naming it; it contributes no rows here.
        let Ok(rows) = normaliser.normalise(payload) else {
            return 0;
        };
        let at = self.read_at.entry(payload.channel.clone()).or_insert(recv);
        *at = (*at).max(recv);

        let mut added = 0;
        for mut row in rows {
            let kind = row.kind();
            if !wanted.contains(kind.as_str()) {
                continue;
            }
            let state = crate::ledger::project::is_state(kind) || kind == Kind::Orders;
            let id = identity(&row);
            if state && !self.keep_state {
                let at = row.at_micros.unwrap_or(row.recv_micros);
                if !self.recent_ids.insert(id.clone()) {
                    continue;
                }
                self.recent.entry(at).or_default().push(id);
                // Forget what lies more than the window behind the newest.
                if let Some((&newest, _)) = self.recent.last_key_value() {
                    let keep = self.recent.split_off(&(newest - STATE_IDENTITY_MICROS));
                    for ids in std::mem::replace(&mut self.recent, keep).into_values() {
                        for id in ids {
                            self.recent_ids.remove(&id);
                        }
                    }
                }
            } else if let Event::Fill(fill) = &row.event {
                let says = digest(fill);
                match self.said.get_mut(&id) {
                    None => {
                        self.said.insert(id.clone(), (recv, says));
                        self.seen.insert(id);
                    }
                    // Read again: the same fill, or one the venue has since
                    // restated. An answer no newer than the last says nothing
                    // new, and is only reached twice.
                    Some(last) if recv > last.0 && says != last.1 => {
                        *last = (recv, says);
                        if !wanted.contains(Kind::FillRevisions.as_str()) {
                            continue;
                        }
                        row.event = Event::FillRevision(fill.clone());
                        added += 1;
                        self.rows.push(row);
                        continue;
                    }
                    Some(_) => continue,
                }
            } else if !self.seen.insert(id) {
                continue;
            }
            if let Event::LedgerUpdate(update) = &mut row.event
                && let Some(Counterparty::Fingerprint(fp)) = &update.counterparty
                && let Some(alias) = ours.get(fp)
            {
                update.counterparty = Some(Counterparty::Account(alias.clone()));
            }
            added += 1;

            self.admit(&row);
            if kind == Kind::Orders {
                let entry = self
                    .orders
                    .entry(payload.channel.clone())
                    .or_insert((recv, Vec::new()));
                if recv > entry.0 {
                    *entry = (recv, Vec::new());
                }
                if recv == entry.0 {
                    entry.1.push(row.clone());
                }
            }
            if self.keep_state || !state {
                self.rows.push(row);
            } else if crate::ledger::project::is_state(kind) && self.writer.is_some() {
                self.unprojected.push(row);
            }
        }
        // **An events read settles what lies the allowance behind it.**
        if SETTLING_KINDS
            .iter()
            .any(|k| k.as_str() == payload.kind.as_str())
        {
            self.events_read(recv);
        }
        added
    }

    /// A row the fold reads waits to settle. One at or before a snapshot
    /// already checked came too late for that check: it is counted late, and
    /// folded at the next settling. A row older than every snapshot checked
    /// (the venue's history, walked back on a first read) is not late: no
    /// check it belongs to has been made.
    fn admit(&mut self, row: &Envelope) {
        let kind = row.kind();
        let Some(settling) = &mut self.settling else {
            return;
        };
        if !crate::ledger::fold::FOLD_KINDS.contains(&kind) {
            return;
        }
        // A settlement is dated by its expiry and stated after it, so it is
        // never early enough for the check it belongs to.
        if kind != Kind::OptionSettlements
            && settling
                .checked_through
                .is_some_and(|c| row.at_micros.unwrap_or(row.recv_micros) <= c)
            && self.replayed_through.is_some_and(|r| row.recv_micros > r)
        {
            *self.late.entry(kind).or_default() += 1;
        }
        settling.unsettled.push(row.clone());
    }

    /// An events read received at `recv` was taken: fold what lies the
    /// allowance behind it (D2).
    fn events_read(&mut self, recv: i64) {
        if let Some(settling) = &mut self.settling {
            settling.settle(recv - settling.allowance_micros);
        }
    }
}

/// What a fill says that an account is booked by, to compare with what it
/// said before. **Not the whole row**: a stream and a history describe one
/// fill in different words, which is no revision of it.
fn digest(fill: &galata_wire::Fill) -> u64 {
    let mut hasher = DefaultHasher::new();
    (
        &fill.dex,
        &fill.market,
        fill.side == galata_wire::Side::Bid,
        fill.price.normalize().to_string(),
        fill.size.normalize().to_string(),
        fill.fee.map(|fee| fee.normalize().to_string()),
        &fill.fee_token,
        fill.is_transfer,
    )
        .hash(&mut hasher);
    hasher.finish()
}

/// The newest venue time recorded for one account and kind: where the next
/// ask starts. Read from the record, never from a cursor file.
pub fn newest(rows: &[Envelope], kind: Kind) -> Option<i64> {
    rows.iter()
        .filter(|e| e.kind() == kind)
        .filter_map(|e| e.at_micros)
        .max()
}

/// The fill history's reach, **by evidence**: a funding payment on an open
/// position proves a fill at or before it.
///
/// Measured 2026-09-25: the venue's documented bound is not its reach, and
/// it does drop fills by a rule this ledger cannot apply, so no count is a
/// verdict here.
pub fn fills_reach(earliest_fill: Option<i64>, earliest_funding_held: Option<i64>) -> Reach {
    match (earliest_fill, earliest_funding_held) {
        // A position paid funding before any fill the venue still holds.
        (Some(fill), Some(funding)) if funding < fill => Reach::Lost,
        (None, Some(_)) => Reach::Lost,
        (Some(_), _) => Reach::Consistent,
        (None, None) => Reach::Unknown,
    }
}

/// The reach of an account's movements (deposits, withdrawals, transfers),
/// **by evidence**: an account trades only what was moved into it, so any
/// other event before the earliest movement held proves a movement missing.
pub fn movements_reach(earliest_movement: Option<i64>, earliest_other: Option<i64>) -> Reach {
    match (earliest_movement, earliest_other) {
        (Some(movement), Some(other)) if other < movement => Reach::Lost,
        (None, Some(_)) => Reach::Lost,
        (Some(_), _) => Reach::Consistent,
        (None, None) => Reach::Unknown,
    }
}

/// Whether a page asked from the newest recorded event starts **beyond** it:
/// a full page whose earliest event is later than our newest is the venue no
/// longer holding what lay between. Never judged from a short page, which is
/// simply a quiet account.
pub fn beyond_reach(newest_recorded: i64, page_first: i64, page_full: bool) -> bool {
    page_full && page_first > newest_recorded
}

#[cfg(test)]
mod tests {
    use super::*;
    use galata_wire::{Order, PnlPoint, Side, Venue};
    use std::str::FromStr;

    fn on(account: &str, at: Option<i64>, recv: i64, event: Event) -> Envelope {
        Envelope::for_account(
            Venue::new("derive-xyz").unwrap(),
            Account::new(account).unwrap(),
            at,
            recv,
            event,
        )
    }

    fn order(id: &str, status: Option<&str>, remaining: &str) -> Order {
        Order {
            instrument_venue: None,
            dex: None,
            market: "ETH-20261225-4000-P".into(),
            side: Side::Ask,
            order_id: id.into(),
            client_id: None,
            order_type: "limit".into(),
            trigger_type: Some("stoploss".into()),
            is_trigger: None,
            position_tpsl: None,
            size: galata_wire::Num::from_str("2").ok(),
            remaining: galata_wire::Num::from_str(remaining).ok(),
            limit_price: galata_wire::Num::from_str("101.5").ok(),
            trigger_price: galata_wire::Num::from_str("120").ok(),
            trigger_condition: Some("mark".into()),
            reduce_only: Some(true),
            time_in_force: Some("gtc".into()),
            status: status.map(str::to_string),
            placed_micros: Some(1),
            strategy: None,
            reason: None,
        }
    }

    fn point(window: &str, value: &str) -> Event {
        Event::PnlPoint(PnlPoint {
            window: window.into(),
            account_value: galata_wire::Num::from_str(value).ok(),
            pnl: None,
            initial_margin: None,
            maintenance_margin: None,
        })
    }

    #[test]
    fn an_order_update_stated_again_is_one_row() {
        // Read again on the next pass: another receipt, the same change.
        let first = on(
            "purse_s3",
            Some(500),
            10,
            Event::OrderUpdate(order("a1", Some("open"), "2")),
        );
        let again = on(
            "purse_s3",
            Some(500),
            99,
            Event::OrderUpdate(order("a1", Some("open"), "2")),
        );
        assert_eq!(identity(&first), identity(&again));
        // A new status, a new time, another order or another subaccount: a
        // change of its own.
        for other in [
            on(
                "purse_s3",
                Some(500),
                10,
                Event::OrderUpdate(order("a1", Some("filled"), "0")),
            ),
            on(
                "purse_s3",
                Some(600),
                10,
                Event::OrderUpdate(order("a1", Some("open"), "1")),
            ),
            on(
                "purse_s3",
                Some(500),
                10,
                Event::OrderUpdate(order("b2", Some("open"), "2")),
            ),
            on(
                "purse_s4",
                Some(500),
                10,
                Event::OrderUpdate(order("a1", Some("open"), "2")),
            ),
        ] {
            assert_ne!(identity(&first), identity(&other), "{other:?}");
        }
    }

    #[test]
    fn a_pnl_point_stated_again_is_one_row() {
        let first = on("acct", Some(1_000), 10, point("day", "1520.25"));
        let again = on("acct", Some(1_000), 70, point("day", "1520.25"));
        assert_eq!(identity(&first), identity(&again));
        // Revised at the same point, the first is kept: identity is the window
        // and the time (design D5).
        let revised = on("acct", Some(1_000), 70, point("day", "1521"));
        assert_eq!(identity(&first), identity(&revised));
        for other in [
            on("acct", Some(2_000), 10, point("day", "1520.25")),
            on("acct", Some(1_000), 10, point("perpDay", "1520.25")),
            on("acct_s1", Some(1_000), 10, point("day", "1520.25")),
        ] {
            assert_ne!(identity(&first), identity(&other), "{other:?}");
        }
    }

    #[test]
    fn two_reads_of_one_resting_order_are_two_statements() {
        // State, as a position is: each read says it rests, told apart by
        // receipt, so the newest set can be found.
        let one = on(
            "purse_s3",
            None,
            10,
            Event::Order(order("a1", Some("open"), "2")),
        );
        let two = on(
            "purse_s3",
            None,
            20,
            Event::Order(order("a1", Some("open"), "2")),
        );
        assert_ne!(identity(&one), identity(&two));
        assert_eq!(identity(&one), identity(&one.clone()));
    }

    mod settling {
        use super::*;
        use galata_wire::{AccountMode, Fill, Margin, Position, Ticker};

        const MINUTE: i64 = 60_000_000;

        fn hl(at: i64, recv: i64, event: Event) -> Envelope {
            Envelope::for_account(
                Venue::new("hyperliquid").unwrap(),
                Account::new("acct").unwrap(),
                Some(at),
                recv,
                event,
            )
        }
        fn n(s: &str) -> galata_wire::Num {
            galata_wire::Num::from_str(s).unwrap()
        }
        fn buy(id: u64, at: i64, recv: i64) -> Envelope {
            hl(
                at,
                recv,
                Event::Fill(Fill {
                    instrument_venue: None,
                    dex: None,
                    market: "BTC".into(),
                    side: Side::Bid,
                    price: n("100"),
                    size: n("1"),
                    start_position: Some(n("0")),
                    direction: None,
                    closed_pnl: None,
                    fee: Some(n("0")),
                    fee_token: None,
                    builder_fee: None,
                    crossed: None,
                    order_id: id.to_string(),
                    trade_id: id.to_string(),
                    twap_id: None,
                    liquidated: None,
                    fill_model: None,
                    package: None,
                    is_transfer: None,
                }),
            )
        }
        /// A snapshot holding one BTC at 100: a margin row and its position.
        fn holding_one(at: i64, recv: i64) -> Vec<Envelope> {
            vec![
                hl(
                    at,
                    recv,
                    Event::Margin(Margin {
                        dex: None,
                        mode: AccountMode::Disabled,
                        equity_not_held: None,
                        account_value: None,
                        total_notional: None,
                        total_raw_usd: None,
                        margin_used: None,
                        maintenance_margin_used: None,
                        withdrawable: None,
                        below_maintenance: None,
                        margin_model: None,
                    }),
                ),
                hl(
                    at,
                    recv,
                    Event::Position(Position {
                        instrument_venue: None,
                        dex: None,
                        ticker: Ticker::new("BTC").unwrap(),
                        size: n("1"),
                        entry_price: Some(n("100")),
                        mark: None,
                        position_value: None,
                        unrealised_pnl: None,
                        return_on_equity: None,
                        liquidation_price: None,
                        leverage: None,
                        leverage_type: None,
                        max_leverage: None,
                        margin_used: None,
                        funding_all_time: None,
                        funding_since_open: None,
                        funding_since_change: None,
                    }),
                ),
            ]
        }
        fn folding() -> History {
            let mut history = History::default();
            history.fold_with(
                crate::ledger::fold::Tolerances {
                    position: n("0"),
                    relative: n("0.00002"),
                },
                10 * MINUTE,
                false,
            );
            history
        }
        fn agreements(history: &History) -> (u64, usize) {
            let folds = history.folds();
            let f = &folds[""];
            (f.snapshot_agreements, f.snapshot_differences.len())
        }

        #[test]
        fn a_fill_read_after_the_snapshot_it_precedes_is_in_its_books() {
            // The spec's scenario: a snapshot streamed at 12:00:10, the fill
            // at 12:00:05 returned by the 12:05 events read.
            let t = 12 * 60 * MINUTE;
            let mut history = folding();
            for row in holding_one(t + 10_000_000, t + 10_000_000) {
                history.admit(&row);
            }
            // The 12:05 read brings the fill; nothing is the allowance old.
            history.admit(&buy(1, t + 5_000_000, t + 5 * MINUTE));
            history.events_read(t + 5 * MINUTE);
            assert_eq!(history.unsettled(), 3, "nothing settled yet");
            // The next read, ten minutes on, settles both, in venue order.
            history.events_read(t + 20 * MINUTE + 10_000_000);
            assert_eq!(history.unsettled(), 0, "folded and released");
            // Its position and its basis, each agreeing: two checks.
            assert_eq!(agreements(&history), (2, 0), "the fill is in its books");
            assert!(history.take_late().is_empty());
        }

        #[test]
        fn a_snapshot_is_counted_once_however_many_reads_follow() {
            let mut history = folding();
            history.admit(&buy(1, MINUTE, MINUTE));
            for row in holding_one(2 * MINUTE, 2 * MINUTE) {
                history.admit(&row);
            }
            for read in 1..=20 {
                history.events_read(read * 15 * MINUTE);
            }
            // One snapshot: its position and basis checked, once each.
            assert_eq!(agreements(&history), (2, 0));
        }

        #[test]
        fn a_row_behind_a_checked_snapshot_is_counted_late_and_folded() {
            let mut history = folding();
            history.replayed_through = Some(0);
            for row in holding_one(10 * MINUTE, 10 * MINUTE) {
                history.admit(&row);
            }
            history.events_read(60 * MINUTE);
            // The fill that snapshot held, returned an hour after it was made:
            // the check it belonged to has been made without it.
            history.admit(&buy(1, 5 * MINUTE, 61 * MINUTE));
            assert_eq!(history.take_late(), BTreeMap::from([(Kind::Fills, 1)]));
            assert!(history.take_late().is_empty(), "taken once");
            history.events_read(75 * MINUTE);
            let folds = history.folds();
            assert_eq!(folds[""].books[0].position, Some(n("1")), "folded, late");
            assert_eq!(agreements(&history).1, 1, "and the check it missed differs");
        }

        #[test]
        fn lateness_a_start_replays_is_not_reported_again() {
            // The record holds a fill that arrived late at 121 minutes; the
            // ledger said so then. A start reads it again: it is folded as
            // it was, and not reported a second time.
            let mut history = folding();
            history.replayed_through = Some(200 * MINUTE);
            for row in holding_one(100 * MINUTE, 100 * MINUTE) {
                history.admit(&row);
            }
            history.events_read(120 * MINUTE);
            history.admit(&buy(2, MINUTE, 121 * MINUTE));
            assert!(history.take_late().is_empty());
        }

        #[test]
        fn without_a_fold_nothing_waits() {
            let mut history = History::default();
            for row in holding_one(MINUTE, MINUTE) {
                history.admit(&row);
            }
            assert_eq!(history.unsettled(), 0);
            assert!(history.folds().is_empty());
        }
    }

    #[test]
    fn fills_that_start_after_a_funding_payment_are_lost() {
        assert_eq!(fills_reach(Some(200), Some(100)), Reach::Lost);
        assert_eq!(
            fills_reach(None, Some(100)),
            Reach::Lost,
            "a position with no fill at all"
        );
    }

    #[test]
    fn a_history_with_nothing_against_it_is_consistent() {
        assert_eq!(fills_reach(Some(100), Some(200)), Reach::Consistent);
        assert_eq!(fills_reach(Some(100), None), Reach::Consistent);
        assert_eq!(fills_reach(None, None), Reach::Unknown);
        // A movement before every other event; one after an event; none.
        assert_eq!(movements_reach(Some(100), Some(200)), Reach::Consistent);
        assert_eq!(movements_reach(Some(100), None), Reach::Consistent);
        assert_eq!(movements_reach(Some(200), Some(100)), Reach::Lost);
        assert_eq!(movements_reach(None, Some(100)), Reach::Lost);
        assert_eq!(movements_reach(None, None), Reach::Unknown);
    }

    #[test]
    fn more_than_a_count_is_not_a_verdict() {
        // The judgement takes times, never a count: 25,655 fills reaching
        // back to before the first funding payment is consistent.
        assert_eq!(
            fills_reach(Some(1_692_203_037), Some(1_700_524_800)),
            Reach::Consistent
        );
    }

    #[test]
    fn a_quiet_account_is_not_a_gap() {
        assert!(
            !beyond_reach(100, 500, false),
            "a short page is a quiet account"
        );
        assert!(
            !beyond_reach(100, 100, true),
            "a page that starts at our newest reaches it"
        );
        assert!(beyond_reach(100, 500, true));
    }
}
