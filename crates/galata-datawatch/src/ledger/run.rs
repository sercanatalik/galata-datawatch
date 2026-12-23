//! The ledger's loop: **ask, record, and say what happened**.
//!
//! ```text
//!   boot        each declared master's role, once   ──▶ refuse a sub-account
//!               discovery                            ──▶ bindings, modes
//!   every snapshot_secs   each (account, dex)        ──▶ the one path
//!                         each account, account-wide ──▶ balances, borrow and lend
//!                         a failure                  ──▶ a gap, from the last answer
//!   every discover_secs   discovery again            ──▶ a report, always
//! ```
//!
//! **Venue-free.** What to ask and how to read the answers is an
//! [`AccountVenue`](crate::ledger::run::AccountVenue)'s; this module holds the order and the rules, which are
//! the poll lane's: a failed poll is a gap bounded by the cadence
//! ([`Cadence`](crate::venue::Cadence)), throttling backs off and unreachability does not
//! ([`Backoff`](crate::source::Backoff)), and every answer is archived before anything reads it.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::time::Duration;

use galata_wire::{
    Account, Effect, Envelope, Event, EventsReach, Gap, GapCause, Kind, Origin, Reach, Series,
    Venue,
};

use crate::capture::{Clock, Refusal, StatusFile};
use crate::config::Secret;
use crate::ingest::{ingest, record_generated_at};
use crate::ledger::Listed;
use crate::ledger::accounts::{
    Bindings, FingerprintKey, KeyRefusal, KeyStanding, LedgerError, ResolvedAccount, Seen, utc,
};
use crate::normalise::{Normalise, NormaliseError};
use crate::record::{Archive, Payload, PayloadAddress, RecordError};
use crate::sink::Sink;
use crate::source::stream::StreamSource;
use crate::source::{Backoff, Frame};
use crate::venue::{Cadence, Endpoint, Keepalive, Polled};

/// A list of the given elements, each as it was given: `[a,b]`, and `[]` for
/// none. What is archived of a [repeating list](AccountVenue::repeated_elements).
///
/// # An order history is archived once
///
/// Hyperliquid's order history is the account's newest 2,000 orders, whole,
/// on every read, and it is read after every fill and every streamed order
/// change as well as at the events cadence. Archived verbatim that was 830 MB
/// of text in a day for one busy account (2026-12-04), of which 0.09% had not
/// been stated by the answer before. So of each such answer the record keeps
/// **the elements the last archived answer did not hold**:
///
/// - Compared **byte for byte**, as the venue wrote them. An order stated
///   again with anything changed is archived again; nothing the venue said is
///   lost, and a change in how the venue writes an unchanged order only
///   archives more.
/// - Against **the last answer archived for that account in this run**, kept
///   whole in memory. A read that was refused changes nothing: the next
///   answer is compared with the last one archived.
/// - **The first answer of a run is archived whole**: nothing is held to
///   compare it with. So every element dropped later is a copy of one
///   archived earlier in the same run.
/// - **An answer that adds nothing is archived as `[]`**: the read happened,
///   and the record, the read's cadence and the status all say so. It is not
///   a missed read, which archives nothing and is a gap.
///
/// What is read back is unchanged. Reading back keeps the first row of each
/// identity; the first is always archived, and a dropped element is a literal
/// copy of a row already there.
pub fn list_of(elements: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(elements.iter().map(|e| e.len() + 1).sum::<usize>() + 2);
    out.push(b'[');
    for (index, element) in elements.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        out.extend_from_slice(element);
    }
    out.push(b']');
    out
}

/// What is archived of an answer, by [`AccountVenue::repeated_elements`].
enum Unrepeated {
    /// Not a list that repeats: the answer, as it is.
    NotAList,
    /// The first such answer of a run: whole, and remembered.
    Whole,
    /// These bytes in its place: the elements the last one did not hold.
    Fresh(Vec<u8>),
}

/// What one frame of a venue's account stream is, to the loop.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum StreamFrame {
    /// About the account the venue names by its address: recorded under
    /// `channel`, a payload of `kind`.
    Account {
        /// The channel it is recorded under.
        channel: &'static str,
        /// The dataset it lands in.
        kind: Kind,
        /// The account's address as the frame names it, held so that it cannot
        /// print itself; fingerprinted to find the account, and kept nowhere.
        address: Secret,
        /// What it asks for at once, where it states a change but not the
        /// whole of it.
        then: Then,
    },
    /// Something changed that the frame does not state whole, on an account it
    /// does not name: recorded under each master, and answered by reading
    /// every account's history at once.
    Changed {
        /// The channel it is recorded under.
        channel: &'static str,
        /// The dataset its rows would land in.
        kind: Kind,
    },
    /// The venue acknowledging, or answering a keepalive: the connection is
    /// alive; nothing to record.
    Control,
    /// Anything else.
    Other,
}

/// What a frame asks the loop to read at once, as soon as the last such read
/// allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Then {
    /// Nothing: the frame states what changed.
    Nothing,
    /// The accounts' history: a fill whose order is to be read with its type.
    History,
    /// The accounts' state: a change the frame names and does not state whole
    /// (Derive's balance updates).
    Snapshot,
}

/// How often a stream is kept alive: inside every minute, which Hyperliquid
/// closes a silent connection after.
pub const STREAM_KEEPALIVE_MICROS: i64 = 30_000_000;

/// How often the record is flushed and published.
pub const PUBLISH_EVERY_MICROS: i64 = 1_000_000;

/// How often the ledger compacts its own record's closed hours (task 4.3).
pub const COMPACT_EVERY_MICROS: i64 = 3_600_000_000;

/// The room left for an hour's last flush before it counts as closed.
const COMPACT_GRACE_MICROS: i64 = 300_000_000;

/// The least time between two history reads a stream frame asks for.
const HISTORY_SOONEST_MICROS: i64 = 2_000_000;

/// When each of the loop's timers is next due.
#[derive(Debug, Clone, Copy)]
struct Due {
    snapshot: i64,
    events: i64,
    discovery: i64,
    connect: i64,
    keepalive: i64,
    publish: i64,
    compact: i64,
    /// A history read a frame asked for, where one did.
    history: Option<i64>,
    /// When the last asked-for history read ran.
    history_ran: i64,
    /// When the last snapshot pass ran.
    snapshot_ran: i64,
}

/// Which question an answer was to, for the channel it is recorded under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Ask {
    /// One account's perp state on one dex.
    Snapshot,
    /// A master's sub-accounts.
    Listing,
    /// What an address is.
    Role,
    /// How an account's collateral is held.
    Mode,
    /// What an account holds in spot: account-wide, asked once per account.
    Balances,
    /// What an account has borrowed and supplied: account-wide.
    BorrowLend,
    /// An account's open orders on every dex it is declared on, as one
    /// complete set: account-wide, though the venue may answer per dex.
    OpenOrders,
    /// An account's recent orders, one row per change of status: a whole
    /// read at the events cadence.
    OrderHistory,
    /// An account's value and PnL history, per window: a whole read at the
    /// events cadence.
    Portfolio,
    /// A wallet's trades over a window, read by wallet.
    TradeHistory,
    /// A wallet's funding payments over a window, read by wallet.
    FundingHistory,
    /// A wallet's subaccounts' value history over a window, read by wallet.
    ValueHistory,
    /// A wallet's deposits, withdrawals and transfers, read by wallet and
    /// recorded as one answer (`capture-liquidations-and-transfers`).
    TransferHistory,
    /// The liquidations of each of a wallet's subaccounts, recorded as one
    /// answer.
    LiquidationHistory,
    /// What a wallet's expired options paid: its whole history, read by
    /// wallet (`add-normalized-trade-model`).
    SettlementHistory,
}

/// A read that did not answer: why, and how long the venue said to wait
/// before it is asked again, where it said.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refused {
    /// Why.
    pub refusal: Refusal,
    /// The wait the venue stated, in microseconds.
    pub wait_micros: Option<i64>,
}

impl From<Refusal> for Refused {
    fn from(refusal: Refusal) -> Refused {
        Refused {
            refusal,
            wait_micros: None,
        }
    }
}

/// What a venue must answer for its ledger to run. Its adapter implements it.
pub trait AccountVenue: Send + Sync {
    /// Which venue.
    fn venue(&self) -> &Venue;
    /// The name each subaccount a wallet snapshot holds goes by at the venue,
    /// by the fingerprint of its identifier, `None` where it has none
    /// (`show-venue-account-labels`, design D1). A venue whose snapshot names
    /// none gives nothing.
    fn wallet_names(&self, _answer: &[u8]) -> Vec<(String, Option<String>)> {
        Vec::new()
    }
    /// Whether this venue's sub-account listing states each one's name. A
    /// venue whose listing does not keeps the name a snapshot gave, rather
    /// than renaming to none at every discovery.
    fn lists_names(&self) -> bool {
        true
    }
    /// Its ledger normaliser: recorded answers to rows.
    fn normaliser(&self) -> &dyn Normalise;
    /// The channel an answer to `ask` is recorded under.
    fn channel(&self, ask: Ask) -> &'static str;
    /// One account's perp state on one dex, raw.
    fn snapshot(
        &self,
        address: &Secret,
        dex: &str,
    ) -> impl Future<Output = Result<Vec<u8>, Refusal>> + Send;
    /// A master's sub-accounts, raw.
    fn listing(&self, address: &Secret) -> impl Future<Output = Result<Vec<u8>, Refusal>> + Send;
    /// What the venue says an address is, raw.
    fn role(&self, address: &Secret) -> impl Future<Output = Result<Vec<u8>, Refusal>> + Send;
    /// How an account's collateral is held, raw.
    fn mode(&self, address: &Secret) -> impl Future<Output = Result<Vec<u8>, Refusal>> + Send;
    /// Whether the venue knows a dex: `Ok(false)` **only** where it said so.
    fn dex_known(&self, dex: &str) -> impl Future<Output = Result<bool, Refusal>> + Send;
    /// A snapshot payload from the dex, the mode last heard and the state.
    fn compose(&self, dex: &str, mode: Option<(&[u8], i64)>, state: &[u8]) -> Vec<u8>;
    /// The account-wide reads this venue makes at each snapshot, each with the
    /// series a miss is a gap in. Asked once per account, never per dex.
    fn account_wide_asks(&self) -> &'static [(Ask, Series)];
    /// One account's answer to an account-wide `ask`, raw, on the `dexes` the
    /// account is declared on where the venue answers that ask per dex.
    fn account_wide(
        &self,
        ask: Ask,
        address: &Secret,
        dexes: &[String],
    ) -> impl Future<Output = Result<Vec<u8>, Refusal>> + Send;
    /// The venue's reference data that names what account-wide answers refer
    /// to by index, raw. Read at each discovery run.
    fn reference(&self) -> impl Future<Output = Result<Vec<u8>, Refusal>> + Send;
    /// An account-wide payload: the answer verbatim, with what the reference
    /// last read says of it. `None` where no reference has been read.
    fn compose_wide(&self, ask: Ask, reference: Option<&[u8]>, answer: &[u8]) -> Vec<u8>;
    /// The sub-accounts a listing names.
    fn listed(&self, answer: &[u8]) -> Result<Vec<Listed>, NormaliseError>;
    /// Whether a role answer says the address is a sub-account.
    fn is_sub_account(&self, answer: &[u8]) -> Result<bool, NormaliseError>;
    /// The channel a page of `kind` is recorded under, where the venue keeps
    /// that history.
    fn events_channel(&self, kind: Kind) -> Option<&'static str>;
    /// One page of `kind`, the oldest at or after `start_micros`, raw.
    fn events_page(
        &self,
        kind: Kind,
        address: &Secret,
        start_micros: i64,
    ) -> impl Future<Output = Result<Vec<u8>, Refusal>> + Send;
    /// How many rows a full page of `kind` holds: a full page asks for the next.
    fn page_size(&self, kind: Kind) -> usize;
    /// A page's earliest and newest venue time and its row count. `None` for
    /// an empty page.
    fn page_span(&self, page: &[u8]) -> Option<(i64, i64, usize)>;
    /// Check the session key a declared account is read with: its standing,
    /// or why it is not read with. Asked at boot and at each discovery run,
    /// before any account request. A venue that reads by address alone holds
    /// no key and has nothing to check.
    fn check_key(
        &self,
        _account: &ResolvedAccount,
        _now_micros: i64,
    ) -> impl Future<Output = Result<Option<KeyStanding>, KeyRefusal>> + Send {
        async { Ok(None) }
    }

    /// Whether a snapshot is **one request for a whole wallet**, whose rows
    /// name the subaccount each belongs to (design D1 of
    /// `add-derive-account-ledger`), rather than one per account and dex.
    fn reads_by_wallet(&self) -> bool {
        false
    }
    /// Whether the venue says what a declared address is: a master or a
    /// sub-account. A venue read by wallet has nothing to ask.
    fn has_roles(&self) -> bool {
        true
    }
    /// Whether the venue answers how each account's collateral is held.
    fn has_modes(&self) -> bool {
        true
    }
    /// The series a snapshot answer is recorded in, and a missed one is a gap
    /// in.
    fn snapshot_series(&self) -> Series {
        Series::Margin
    }
    /// A master's sub-accounts, raw, asked with whatever the venue needs of
    /// the master: its address alone, unless the venue signs its reads.
    fn list(
        &self,
        master: &ResolvedAccount,
        _now_micros: i64,
    ) -> impl Future<Output = Result<Vec<u8>, Refused>> + Send {
        let listing = self.listing(master.address());
        async move { listing.await.map_err(Refused::from) }
    }
    /// A whole wallet's state in one answer, raw. Asked only of a venue that
    /// [reads by wallet](AccountVenue::reads_by_wallet).
    fn wallet_snapshot(
        &self,
        _master: &ResolvedAccount,
        _now_micros: i64,
    ) -> impl Future<Output = Result<Vec<u8>, Refused>> + Send {
        async { Err(Refusal::Unreachable.into()) }
    }
    /// The whole reads this venue makes of each account at the **events**
    /// cadence, each with the series a miss is a gap in: answers that repeat
    /// what they held before, kept once by identity rather than walked from a
    /// cursor. Asked through [`AccountVenue::account_wide`].
    fn history_asks(&self) -> &'static [(Ask, Series)] {
        &[]
    }
    /// Of [`history_asks`](AccountVenue::history_asks), the ones a streamed
    /// change is answered by: what is read at once when a frame states that
    /// something changed and not the whole of it. All of them, unless the
    /// venue says fewer.
    fn history_asks_on_change(&self) -> &'static [(Ask, Series)] {
        self.history_asks()
    }
    /// The elements of an answer to `ask`, each as the venue's own bytes,
    /// **where that answer is a list that states again what it stated
    /// before**: the newest orders, whole, on every read. `None` for every
    /// other answer, and for one that is not the list it should be; those are
    /// archived as they are.
    ///
    /// The loop archives of such an answer only the elements the last one
    /// archived did not hold, byte for byte; see [`list_of`].
    fn repeated_elements<'a>(&self, _ask: Ask, _answer: &'a [u8]) -> Option<Vec<&'a [u8]>> {
        None
    }
    /// The history a venue [read by wallet](AccountVenue::reads_by_wallet)
    /// keeps, at the events cadence, each with the series a miss is a gap in
    /// and whether it is read **from its cursor** (`true`: rows that never
    /// change, the newest held being where the next window starts) or over a
    /// fixed reach back (`false`: rows that change after they first appear).
    fn wallet_history_asks(&self) -> &'static [(Ask, Series, bool)] {
        &[]
    }
    /// Whether a wallet's snapshot, as archived, **says a subaccount is being
    /// liquidated or is about to be**: the venue's own flag, or a maintenance
    /// margin below zero. Such a snapshot is followed at once by the
    /// liquidation history, not at the next events pass
    /// (`capture-liquidations-and-transfers`, design D8).
    fn wallet_states_liquidation(&self, _composed: &[u8]) -> bool {
        false
    }
    /// Whether a wallet's history for `ask` is read this events pass, where
    /// the record's newest answer to it was received at `last` and `awaited`
    /// is whether an option expired within the last day has no settlement yet.
    /// A history the venue only states whole is not read at every pass.
    fn wallet_history_due(
        &self,
        _ask: Ask,
        _last: Option<i64>,
        _now_micros: i64,
        _awaited: bool,
    ) -> bool {
        true
    }
    /// Whether a history read from its cursor starts **at the beginning**
    /// where the record holds none of it, and not the first reach back: a
    /// wallet's deposits, which its value is read net of, however old.
    fn wallet_history_from_start(&self, _ask: Ask) -> bool {
        false
    }
    /// One whole window of a wallet's history for `ask`, from `from_micros`
    /// to `now_micros`, every page composed, raw. `subs` are the wallet's
    /// bound subaccounts, for a history the venue states one at a time.
    /// **Refused if any page did not answer**: a window is recorded whole or
    /// not at all, so the cursor the record gives never passes an unread
    /// page.
    fn wallet_history(
        &self,
        _master: &ResolvedAccount,
        _subs: &[ResolvedAccount],
        _ask: Ask,
        _from_micros: i64,
        _now_micros: i64,
    ) -> impl Future<Output = Result<Vec<u8>, Refused>> + Send {
        async { Err(Refusal::Unreachable.into()) }
    }
    /// The venue's account stream, where it has one (`add-realtime-account-
    /// ledger`, design D1): one connection carrying every account.
    fn stream_endpoint(&self) -> Option<Endpoint> {
        None
    }
    /// The frames that subscribe one account's streams.
    fn stream_subscriptions(&self, _account: &ResolvedAccount) -> Vec<String> {
        Vec::new()
    }
    /// The keepalive the stream wants.
    fn stream_keepalive(&self) -> Keepalive {
        Keepalive::None
    }
    /// What a frame is.
    fn stream_frame(&self, _frame: &[u8]) -> StreamFrame {
        StreamFrame::Other
    }
    /// A frame as it is recorded: verbatim, beside what its rows need — the
    /// mode last heard, the reference last read, the alias of the account it
    /// is about.
    fn compose_stream(
        &self,
        _account: &ResolvedAccount,
        _mode: Option<(&[u8], i64)>,
        _reference: Option<&[u8]>,
        frame: &[u8],
    ) -> Vec<u8> {
        frame.to_vec()
    }
    /// The frame that logs the connection in for a master's accounts, where
    /// the venue's private channels need one (Derive's `public/login`), sent
    /// before any subscription.
    fn stream_hello(&self, _master: &ResolvedAccount, _now_micros: i64) -> Option<String> {
        None
    }
    /// Whether a frame answers the login: `Some(true)` accepted, `Some(false)`
    /// refused, `None` another frame.
    fn stream_hello_answer(&self, _frame: &[u8]) -> Option<bool> {
        None
    }
    /// The kinds the ledger projects for this venue's accounts, and reads
    /// back for the fold.
    fn projected_kinds(&self) -> &'static [Kind] {
        &crate::ledger::project::PROJECTED
    }
    /// What a recorded payload states whole, for the publication: each account
    /// and state kind it holds the whole of, in its scope. None, by default.
    fn states(
        &self,
        _payload: &Payload,
        _rows: &[Envelope],
    ) -> Vec<crate::ledger::publish::Stated> {
        Vec::new()
    }
    /// The channel of the answer that states this venue's open orders
    /// **whole**: their own read of every dex, or the answer they ride. Its
    /// newest receipt is the open-orders set the projection writes; a streamed
    /// frame of one dex is not it. `None` where the venue keeps no open
    /// orders.
    fn orders_answer(&self) -> Option<&'static str> {
        None
    }
    /// A wallet payload: the answer verbatim, with the alias each subaccount
    /// it names is bound to. `aliases` is keyed by the subaccount's
    /// fingerprint, so the loop never holds an identifier in the clear.
    fn compose_wallet(&self, _aliases: &BTreeMap<String, Account>, answer: &[u8]) -> Vec<u8> {
        answer.to_vec()
    }
}

/// How often, in microseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cadences {
    /// Between snapshots of each account and dex. Also a failed one's gap width.
    pub snapshot_micros: i64,
    /// Between discovery runs.
    pub discover_micros: i64,
    /// Between asking each account for its new events.
    pub events_micros: i64,
    /// Between two pages of one walk, so a catch-up stays inside the
    /// ledger's share of the venue's budget.
    pub page_pause_micros: i64,
}

/// One discovery run under one master, as reported.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Discovery {
    /// The master.
    pub master: String,
    /// When it ran.
    pub at_micros: i64,
    /// Whether the listing answered. A run that could not ask is reported too.
    pub answered: bool,
    /// Sub-accounts the listing named.
    pub seen: usize,
    /// Of those, bound for the first time.
    pub new: Vec<String>,
    /// Bound earlier and absent from this listing. Kept, and no longer polled.
    pub missing: Vec<String>,
}

/// One account as the status surface shows it: **states and counts, never a
/// verdict**, and never an address.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct AccountStatus {
    /// Declared, or the master it was discovered under.
    pub master: Option<String>,
    /// Whether it is polled now.
    pub polled: bool,
    /// When each dex last answered, by dex (`""` is the main one).
    pub answered_micros: BTreeMap<String, i64>,
    /// When each account-wide read last answered, by series (`balances`,
    /// `borrow_lend`).
    pub account_wide_micros: BTreeMap<String, i64>,
    /// Snapshots that did not answer, since start.
    pub missed: u64,
    /// When a discovery run last did not list it, where one did not.
    pub not_seen_since_micros: Option<i64>,
    /// Its history, by kind.
    pub events: BTreeMap<String, EventsStatus>,
    /// When its session key expires, on a venue whose reads are signed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_expires_micros: Option<i64>,
    /// A warning that the key expires soon, once fewer than the declared days
    /// remain.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_warning: Option<String>,
    /// Whether its account stream is connected, on a venue that streams
    /// (`add-realtime-account-ledger`, design D7).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_connected: Option<bool>,
    /// When its stream last connected.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_connected_micros: Option<i64>,
    /// When its stream last delivered a frame about it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_frame_micros: Option<i64>,
    /// When its stream went down, while it is down: closed, or not connected
    /// when asked. Cleared on connecting.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_down_micros: Option<i64>,
}

/// One kind of an account's history, as the status surface shows it.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct EventsStatus {
    /// The newest event recorded: where the next ask starts.
    pub newest_micros: Option<i64>,
    /// What the record says about how much of this history it holds.
    pub reach: Option<Reach>,
    /// Pages asked for since start.
    pub pages: u64,
    /// Asks that did not answer since start. Not gaps: the venue still holds
    /// the history, and the next ask fetches it.
    pub missed: u64,
    /// A walk stopped because a full page did not advance, where one did.
    pub stalled_at_micros: Option<i64>,
    /// Ledger update types whose effect on perp margin is unknown.
    pub unknown_types: BTreeSet<String>,
}

/// What the ledger says about itself.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct LedgerStatus {
    /// Which venue.
    pub venue: String,
    /// When this was written.
    pub at_micros: i64,
    /// By alias.
    pub accounts: BTreeMap<String, AccountStatus>,
    /// The most recent discovery run per master.
    pub discovery: BTreeMap<String, Discovery>,
    /// Masters whose role could not yet be asked; asked again each discovery
    /// run until answered.
    pub role_unverified: Vec<String>,
    /// Declared dexes the venue could not be asked about at boot.
    pub dex_unverified: BTreeSet<String>,
    /// Until when the venue is not asked, holding to the wait it stated with
    /// a rate refusal.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub held_until_micros: Option<i64>,
    /// The account segments of this venue left stating no account by the
    /// start's restore: rows read back from one are addressed to nobody, so a
    /// transfer in it has no side and no effect on cash. **Zero is written.**
    /// Absent, the status is of a build that did not look.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unlabelled_segments: Option<u64>,
    /// Why the ledger stopped, where it stopped because it refused to run: a
    /// refused session key, an unknown dex, a sub-account declared as a
    /// master. Written before it exits; absent while it runs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stopped: Option<String>,
}

/// Say in a ledger's status file why it stopped, before it exits: what the
/// file already says is kept, and `stopped` and the time are set. For a
/// refusal before any run could write the file, it starts one.
/// (`add-service-health-monitoring`, design D6.) Best effort, as every status
/// write is.
pub fn record_stop(file: &StatusFile, venue: &str, reason: &str, now_micros: i64) {
    let mut status = std::fs::read_to_string(file.path())
        .ok()
        .and_then(|text| serde_json::from_str::<serde_json::Value>(&text).ok())
        .filter(serde_json::Value::is_object)
        .unwrap_or_else(|| serde_json::json!({ "venue": venue }));
    status["stopped"] = reason.into();
    status["at_micros"] = now_micros.into();
    if let Ok(json) = serde_json::to_string_pretty(&status) {
        let _ = file.write(&json);
    }
}

/// What an account's `accounts` row last held: name, role and when its
/// events were last read.
type Projected = (Option<String>, Option<&'static str>, Option<i64>);

/// The role a declared master is projected with (`account-labels`).
pub const ROLE_MASTER: &str = "master";

/// The role a bound sub-account is projected with, on every venue: a Derive
/// subaccount too (`account-labels`).
pub const ROLE_SUB_ACCOUNT: &str = "sub_account";

/// The ledger for one venue.
pub struct LedgerRun<V: AccountVenue, C: Clock> {
    venue: V,
    clock: C,
    archive: Archive,
    sink: Box<dyn Sink>,
    key: FingerprintKey,
    cadences: Cadences,
    status_file: Option<StatusFile>,
    masters: Vec<ResolvedAccount>,
    /// alias → (master alias, the sub-account).
    subs: BTreeMap<Account, (Account, ResolvedAccount)>,
    polled_subs: BTreeSet<Account>,
    bindings: Bindings,
    /// The most recent mode answer per account, raw, and when it arrived.
    modes: BTreeMap<Account, (Vec<u8>, i64)>,
    /// (account, dex) → its cadence.
    polls: BTreeMap<(Account, String), Cadence>,
    /// (account, series) → the cadence of an account-wide read.
    wide_polls: BTreeMap<(Account, Series), Cadence>,
    /// The last answer archived, whole, of each account's
    /// [repeating list](AccountVenue::repeated_elements): what the next
    /// answer's elements are compared with. Empty at a start, so the first
    /// answer of a run is archived whole.
    last_lists: BTreeMap<(Account, Series), Vec<u8>>,
    /// wallet → the cadence of its one read, on a venue read by wallet.
    wallet_polls: BTreeMap<Account, Cadence>,
    /// Not asked before this, holding to a wait the venue stated.
    held_until: Option<i64>,
    /// The venue's reference data as last read at discovery, raw.
    reference: Option<Vec<u8>>,
    role_unverified: BTreeSet<Account>,
    backoff: Backoff,
    status: LedgerStatus,
    /// (account, kind) → the newest venue time recorded. Read from the record
    /// the first time an account's history is asked for.
    newest: BTreeMap<(Account, Kind), i64>,
    /// (account, kind) → the earliest venue time the venue returned.
    earliest: BTreeMap<(Account, Kind), i64>,
    /// Accounts whose history has been read back from the record.
    loaded: BTreeSet<Account>,
    /// Each account's folded history, extended pass by pass rather than read
    /// again from the start. See [`crate::ledger::events::History`].
    histories: BTreeMap<Account, crate::ledger::events::History>,
    /// (account, kind) whose reach has been recorded.
    reached: BTreeSet<(Account, Kind)>,
    /// Where the fold's report goes, and the tolerances it checks at.
    fold: Option<(StatusFile, crate::ledger::fold::Tolerances)>,
    /// Where each fold pass projects the rows it read, if anywhere.
    projection: Option<std::path::PathBuf>,
    /// How far behind an events read a row must lie to be folded
    /// (`bound-ledger-memory`, D2). `None`: twice the events cadence.
    settle_allowance_micros: Option<i64>,
    /// The name last projected for each sub-account, so an unchanged one is
    /// not written again (`show-venue-account-labels`, design D2).
    names_projected: BTreeMap<Account, Projected>,
    /// When each account's events were last read whole, as the newest fold
    /// found it in the record: what [`Self::project_names`] writes beside
    /// the name and role.
    events_read: BTreeMap<Account, Option<i64>>,
    /// The venue's account stream, where it has one.
    stream: Option<StreamSource>,
    /// The waits between reconnections.
    reconnect: Backoff,
    /// The loop's timers, once it runs.
    due: Option<Due>,
    /// The record, published to the account stream, where a bus is given.
    publication: Option<(
        crate::ledger::publish::Publication,
        Box<dyn crate::ledger::publish::AccountBus>,
    )>,
}

/// What one pass over the accounts' histories did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EventsPass {
    /// Pages recorded.
    pub pages: u32,
    /// Whole reads recorded ([`AccountVenue::history_asks`]).
    pub reads: u32,
    /// Asks that did not answer.
    pub missed: u32,
    /// Gaps recorded: `beyond_reach`, or a whole read missed.
    pub gaps: u32,
    /// Walks stopped because a full page did not advance.
    pub stalled: u32,
    /// Whether any refusal was a throttle.
    pub throttled: bool,
}

/// What one pass of snapshots did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Pass {
    /// Snapshots that answered, all archived.
    pub answered: u32,
    /// Snapshots that did not.
    pub missed: u32,
    /// Account-wide reads that answered, all archived.
    pub wide_answered: u32,
    /// Account-wide reads that did not.
    pub wide_missed: u32,
    /// Gaps recorded, of either.
    pub gaps: u32,
    /// Whether any refusal was a throttle, which backs the loop off.
    pub throttled: bool,
    /// Liquidation histories read at once, because a snapshot said so.
    pub liquidation_reads: u32,
}

impl<V: AccountVenue, C: Clock> LedgerRun<V, C> {
    /// A ledger over resolved masters, writing into an archive rooted at the
    /// ledger root. The bindings come from that root, read back by the caller.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        venue: V,
        clock: C,
        archive: Archive,
        sink: Box<dyn Sink>,
        key: FingerprintKey,
        cadences: Cadences,
        masters: Vec<ResolvedAccount>,
        bindings: Bindings,
    ) -> LedgerRun<V, C> {
        let status = LedgerStatus {
            venue: venue.venue().to_string(),
            ..LedgerStatus::default()
        };
        LedgerRun {
            venue,
            clock,
            archive,
            sink,
            key,
            cadences,
            status_file: None,
            masters,
            subs: BTreeMap::new(),
            polled_subs: BTreeSet::new(),
            bindings,
            modes: BTreeMap::new(),
            polls: BTreeMap::new(),
            wide_polls: BTreeMap::new(),
            last_lists: BTreeMap::new(),
            wallet_polls: BTreeMap::new(),
            held_until: None,
            reference: None,
            role_unverified: BTreeSet::new(),
            backoff: Backoff::default(),
            status,
            newest: BTreeMap::new(),
            earliest: BTreeMap::new(),
            loaded: BTreeSet::new(),
            histories: BTreeMap::new(),
            reached: BTreeSet::new(),
            fold: None,
            projection: None,
            settle_allowance_micros: None,
            names_projected: BTreeMap::new(),
            events_read: BTreeMap::new(),
            stream: None,
            reconnect: Backoff::new(Duration::from_secs(1), Duration::from_secs(60), 0.2),
            due: None,
            publication: None,
        }
    }

    /// Fold every polled account after each events pass, writing the report
    /// here.
    pub fn with_fold(
        mut self,
        file: StatusFile,
        tolerances: crate::ledger::fold::Tolerances,
    ) -> LedgerRun<V, C> {
        self.fold = Some((file, tolerances));
        self
    }

    /// Project the rows each fold pass reads into `root` (`ledger.tape`).
    pub fn with_projection(mut self, root: Option<std::path::PathBuf>) -> LedgerRun<V, C> {
        self.projection = root;
        self
    }

    /// Fold a row once an events read received this long after its venue
    /// time has been taken (`[ledger] settle_secs`). `None` keeps the
    /// default: twice the events cadence, so the read after a fill has
    /// always run.
    pub fn with_settle_allowance(mut self, micros: Option<i64>) -> LedgerRun<V, C> {
        self.settle_allowance_micros = micros;
        self
    }

    /// Make one account's history **the same way whoever asks first**: folded
    /// as rows settle where a fold is kept, and its state projected as read
    /// where a projection is.
    fn configure_history(&mut self, account: &ResolvedAccount) {
        let fold = self.fold.as_ref().map(|(_, tolerances)| *tolerances);
        let allowance = self
            .settle_allowance_micros
            .unwrap_or(2 * self.cadences.events_micros);
        let by_wallet = self.venue.reads_by_wallet();
        let projection = self.projection.clone();
        let history = self.histories.entry(account.alias.clone()).or_default();
        if let Some(tolerances) = fold {
            history.fold_with(tolerances, allowance, by_wallet);
            if let Some(root) = projection {
                history.project_with(crate::ledger::project::StateWriter::new(
                    &root,
                    account.venue.as_str(),
                    account.alias.as_str(),
                    by_wallet,
                ));
            }
        }
    }

    /// Publish the record to the account stream through `bus`
    /// (`add-realtime-account-ledger`), keeping the cursor beside the record.
    pub fn with_publication(
        mut self,
        bus: Box<dyn crate::ledger::publish::AccountBus>,
    ) -> LedgerRun<V, C> {
        let venue = self.venue.venue().clone();
        let cursor =
            crate::ledger::publish::Publication::cursor_path(self.archive.root(), venue.as_str());
        self.publication = Some((crate::ledger::publish::Publication::new(venue, cursor), bus));
        self
    }

    /// Publish what the record holds past the cursor. `None` where no bus was
    /// given. **Best effort**, as the fold is: a publication that stops short
    /// leaves the cursor where the stream last acknowledged, and the next pass
    /// asks again from there; the ledger goes on recording either way.
    pub async fn publish(&mut self) -> Option<crate::ledger::publish::Published> {
        let now = self.clock.now_micros();
        let (publication, bus) = self.publication.as_mut()?;
        let venue = &self.venue;
        let states = |payload: &Payload, rows: &[Envelope]| venue.states(payload, rows);
        match publication
            .publish(
                self.archive.root(),
                self.venue.normaliser(),
                &states,
                bus.as_ref(),
                now,
            )
            .await
        {
            Ok(published) => {
                if published.stopped {
                    tracing::warn!(
                        cursor = ?publication.cursor(),
                        "the account stream did not acknowledge; publication resumes from the cursor"
                    );
                }
                Some(published)
            }
            Err(error) => {
                tracing::warn!(%error, "the record was not published");
                None
            }
        }
    }

    /// Fold every polled account from the record, and write the report.
    ///
    /// Best effort in the way the status file is: a report that cannot be
    /// written must not stop the ledger recording, which is what it reports on.
    pub fn fold_all(&mut self) -> Result<Option<crate::ledger::fold::FoldReport>, LedgerError> {
        // Names first: they need the projection only, not the fold.
        self.project_names();
        let Some((file, tolerances)) = self.fold.clone() else {
            return Ok(None);
        };
        let ours = self.ours();
        let now = self.clock.now_micros();
        let mut report = crate::ledger::fold::FoldReport {
            venue: self.venue.venue().to_string(),
            at_micros: now,
            position_tolerance: tolerances.position,
            relative_tolerance: tolerances.relative,
            ..Default::default()
        };
        let kinds = self.venue.projected_kinds();
        // Written whole each pass: the events, and the newest open orders.
        // State kinds are appended as segments by the history as it reads.
        let whole: Vec<Kind> = kinds
            .iter()
            .copied()
            .filter(|k| !crate::ledger::project::is_state(*k))
            .collect();
        let by_wallet = self.venue.reads_by_wallet();
        let orders_answer = self.venue.orders_answer();
        // The channels each account's events are read on: per kind where the
        // venue reads them by account, else its wallet's history reads.
        let event_channels: Vec<&'static str> = {
            let direct: Vec<&'static str> = crate::ledger::events::EVENT_KINDS
                .iter()
                .filter_map(|k| self.venue.events_channel(*k))
                .collect();
            if direct.is_empty() && by_wallet {
                [Ask::TradeHistory, Ask::FundingHistory, Ask::TransferHistory]
                    .into_iter()
                    .map(|ask| self.venue.channel(ask))
                    .collect()
            } else {
                direct
            }
        };
        let mut read_times: Vec<(String, Option<i64>)> = Vec::new();
        let projection = self.projection.clone();
        let today = crate::calendar::date_of(now);
        for account in self.polled() {
            // On a venue read by wallet, a subaccount's rows are its wallet's
            // answer's, read and projected with the wallet below; its own
            // record holds only its binding.
            if by_wallet && self.subs.contains_key(&account.alias) {
                continue;
            }
            // A wallet's subaccounts: each is written under its own alias,
            // read or not this pass, as each snapshot always named them all.
            let subs: Vec<String> = self
                .subs
                .iter()
                .filter(|(_, (under, _))| *under == account.alias)
                .map(|(alias, _)| alias.to_string())
                .collect();
            self.configure_history(&account);
            let normaliser = self.venue.normaliser();
            let root = self.archive.root().to_path_buf();
            let history = self
                .histories
                .get_mut(&account.alias)
                .expect("configured above");
            // **Best effort, like the writes below.** One unreadable segment
            // under one account used to end the whole ledger, so a report
            // about the recording stopped the recording. The account is left
            // out of this report, by name, and asked again next pass; what
            // was read before the failure is kept, and the next pass resumes
            // after it.
            if let Err(error) = history.extend(
                &root,
                account.venue.as_str(),
                account.alias.as_str(),
                kinds,
                normaliser,
                &ours,
            ) {
                tracing::warn!(account = account.alias.as_str(), %error, "the ledger was not folded");
                report.unread.push(account.alias.to_string());
                continue;
            }
            for (kind, rows) in history.take_late() {
                tracing::warn!(
                    account = account.alias.as_str(),
                    %kind,
                    rows,
                    "rows arrived after the fold had passed their venue time; folded late"
                );
            }
            // When its events were last read whole: the oldest channel's
            // newest read, none while any channel was never read.
            let events_read = (!event_channels.is_empty())
                .then(|| {
                    event_channels
                        .iter()
                        .map(|c| history.read_at(c))
                        .collect::<Option<Vec<i64>>>()
                        .and_then(|reads| reads.into_iter().min())
                })
                .flatten();
            if by_wallet {
                read_times.extend(subs.iter().map(|s| (s.clone(), events_read)));
            } else {
                read_times.push((account.alias.to_string(), events_read));
            }
            // The projection. Best effort, as the report's own write is: a
            // projection that cannot be written must not stop the ledger
            // recording, which is what it projects.
            if let Some(root) = &projection {
                let orders_read = orders_answer.and_then(|channel| history.read_at(channel));
                let mut rows: Vec<Envelope> = history.rows().to_vec();
                if let Some(channel) = orders_answer {
                    rows.extend(history.orders(channel).iter().cloned());
                }
                let written = if by_wallet {
                    // Each subaccount under its own alias, with its own rows.
                    subs.iter().try_for_each(|sub| {
                        let own: Vec<Envelope> = rows
                            .iter()
                            .filter(|e| e.account().is_some_and(|a| a.as_str() == sub))
                            .cloned()
                            .collect();
                        crate::ledger::project::write_kinds(
                            root,
                            account.venue.as_str(),
                            sub,
                            &own,
                            &whole,
                            orders_read,
                        )
                        .map(|_| ())
                    })
                } else {
                    crate::ledger::project::write_kinds(
                        root,
                        account.venue.as_str(),
                        account.alias.as_str(),
                        &rows,
                        &whole,
                        orders_read,
                    )
                    .map(|_| ())
                };
                // A settlement can come after its subaccount is no longer
                // listed, which a start does not hold among its subaccounts.
                let written = written.and_then(|()| {
                    if !by_wallet || !whole.contains(&Kind::OptionSettlements) {
                        return Ok(());
                    }
                    for alias in self.bindings.aliases(&account.alias) {
                        if subs.iter().any(|s| s == alias.as_str()) {
                            continue;
                        }
                        let own: Vec<Envelope> = rows
                            .iter()
                            .filter(|e| {
                                e.kind() == Kind::OptionSettlements && e.account() == Some(&alias)
                            })
                            .cloned()
                            .collect();
                        crate::ledger::project::write_kinds(
                            root,
                            account.venue.as_str(),
                            alias.as_str(),
                            &own,
                            &[Kind::OptionSettlements],
                            None,
                        )?;
                    }
                    Ok(())
                });
                // The accounts these rows are written under: a wallet's
                // subaccounts, or the account itself.
                let accounts: BTreeSet<String> = if by_wallet {
                    subs.iter().cloned().collect()
                } else {
                    BTreeSet::from([account.alias.to_string()])
                };
                let state_kinds = kinds
                    .iter()
                    .copied()
                    .filter(|k| crate::ledger::project::is_state(*k));
                if let Err(error) = written
                    .and_then(|()| history.flush_state().map(|_| ()))
                    .and_then(|()| {
                        for kind in state_kinds {
                            for alias in &accounts {
                                crate::ledger::project::ensure_kind(
                                    root,
                                    account.venue.as_str(),
                                    alias,
                                    kind,
                                )?;
                            }
                        }
                        Ok(())
                    })
                    .and_then(|()| history.compact_state(&today))
                {
                    tracing::warn!(account = account.alias.as_str(), %error, "the ledger was not projected");
                }
            } else {
                let _ = history.flush_state();
            }
            // **Each fold as of what has settled** (`bound-ledger-memory`,
            // D3): a wallet's rows are its subaccounts', each folded on its
            // own, so no book holds two subaccounts' fills.
            let mut folds = history.folds();
            // **The value less net transfers** (design D7 of
            // `capture-liquidations-and-transfers`): the venue's newest
            // stated value, where the fold's own rows carried none (a
            // snapshot's, on a venue read by wallet), is the newest point of
            // its value history; and the transfers are incomplete unless
            // their reach is consistent.
            for (key, fold) in folds.iter_mut() {
                let alias = if by_wallet {
                    key.as_str()
                } else {
                    account.alias.as_str()
                };
                let value = history
                    .rows()
                    .iter()
                    .filter(|e| e.account().is_some_and(|a| a.as_str() == alias))
                    .filter_map(|e| match &e.event {
                        // A window of the perp account alone is not the
                        // account's value.
                        Event::PnlPoint(p) if !p.window.starts_with("perp") => {
                            Some(crate::ledger::fold::StatedValue {
                                at_micros: e.at_micros?,
                                value: p.account_value?,
                            })
                        }
                        _ => None,
                    })
                    .max_by_key(|v| v.at_micros);
                // Judged from the rows, not from the status surface, so a
                // report after a restart is the report before it.
                let earliest = |of: &[Kind]| {
                    history
                        .rows()
                        .iter()
                        .filter(|e| {
                            of.contains(&e.kind())
                                && e.account().is_some_and(|a| a.as_str() == alias)
                        })
                        .filter_map(|e| e.at_micros)
                        .min()
                };
                let reason = crate::ledger::fold::movements_incomplete(
                    crate::ledger::events::movements_reach(
                        earliest(&[Kind::LedgerUpdates]),
                        earliest(&[
                            Kind::Fills,
                            Kind::FundingPayments,
                            Kind::OrderUpdates,
                            Kind::Liquidations,
                        ]),
                    ),
                );
                fold.conclude(value, reason);
            }
            if by_wallet {
                report.accounts.extend(folds);
            } else {
                report.accounts.insert(
                    account.alias.to_string(),
                    folds
                        .get("")
                        .cloned()
                        .unwrap_or_else(|| crate::ledger::fold::Folder::new(tolerances).report()),
                );
            }
        }
        if let Ok(json) = serde_json::to_string_pretty(&report) {
            let _ = file.write(&json);
        }
        // Each account's read time, written beside its name and role.
        for (alias, at) in read_times {
            if let Ok(alias) = Account::new(&alias) {
                self.events_read.insert(alias, at);
            }
        }
        self.project_names();
        Ok(Some(report))
    }

    /// **Each bound sub-account's name, projected** (`show-venue-account-
    /// labels`, design D2): galata-markets reads the projection only, and a
    /// sub-account's own records hold its bindings, which are not projected.
    /// Written when it changed since last written. Best effort, as every
    /// projection write is.
    ///
    /// **Each account's role beside it** (`account-labels`): a bound
    /// sub-account is `sub_account`, on every venue; a declared master is
    /// `master` once the venue has said it is one ([`Self::check_role`]), on
    /// a venue that has roles. A master whose role could not be read keeps
    /// whatever was last written for it, and nothing new is written.
    fn project_names(&mut self) {
        let Some(root) = self.projection.clone() else {
            return;
        };
        let now = self.clock.now_micros();
        let read = |alias: &Account| self.events_read.get(alias).copied().flatten();
        let mut rows: Vec<(Account, String, Projected)> = self
            .subs
            .iter()
            .map(|(alias, (master, sub))| {
                (
                    alias.clone(),
                    sub.venue.as_str().to_string(),
                    (
                        self.bindings.name_of(master, &sub.fingerprint),
                        Some(ROLE_SUB_ACCOUNT),
                        read(alias),
                    ),
                )
            })
            .collect();
        for master in &self.masters {
            // A master's role, once the venue has said it; one not read
            // keeps what was last written for it.
            let role = if !self.venue.has_roles() {
                None
            } else if self.role_unverified.contains(&master.alias) {
                self.names_projected.get(&master.alias).and_then(|p| p.1)
            } else {
                Some(ROLE_MASTER)
            };
            let events = read(&master.alias);
            // A wallet read by its subaccounts is no account of its own.
            if role.is_none() && events.is_none() {
                continue;
            }
            rows.push((
                master.alias.clone(),
                master.venue.as_str().to_string(),
                (None, role, events),
            ));
        }
        for (alias, venue, projected) in rows {
            if self.names_projected.get(&alias) == Some(&projected) {
                continue;
            }
            match crate::ledger::project::write_name(
                &root,
                &venue,
                alias.as_str(),
                projected.0.as_deref(),
                projected.1,
                projected.2,
                now,
            ) {
                Ok(_) => {
                    self.names_projected.insert(alias.clone(), projected);
                }
                Err(error) => {
                    tracing::warn!(account = alias.as_str(), %error, "the account's name was not projected")
                }
            }
        }
    }

    /// Write the status surface here on every pass.
    pub fn with_status_file(mut self, file: StatusFile) -> LedgerRun<V, C> {
        self.status_file = Some(file);
        self
    }

    /// State how many account segments the start left stating no account
    /// ([`crate::ledger::check_and_restore`]). Zero is stated.
    pub fn with_unlabelled_segments(mut self, left: u64) -> LedgerRun<V, C> {
        self.status.unlabelled_segments = Some(left);
        self
    }

    /// The status as it stands.
    pub fn status(&self) -> &LedgerStatus {
        &self.status
    }

    /// The clock, for a test that moves it (the Derive venue's, over its
    /// local server).
    #[cfg(all(test, feature = "derive-xyz"))]
    pub(crate) fn clock(&self) -> &C {
        &self.clock
    }

    fn record(
        &mut self,
        address: &ResolvedAccount,
        ask: Ask,
        bytes: Vec<u8>,
    ) -> Result<(), RecordError> {
        let kind = match ask {
            Ask::Snapshot => self.venue.snapshot_series().kind(),
            Ask::Mode => Series::Margin.kind(),
            Ask::Listing | Ask::Role => galata_wire::Kind::Accounts,
            Ask::Balances => Series::Balances.kind(),
            Ask::BorrowLend => Series::BorrowLend.kind(),
            Ask::OpenOrders => Series::Orders.kind(),
            Ask::OrderHistory => Series::OrderUpdates.kind(),
            Ask::Portfolio | Ask::ValueHistory => Series::PnlHistory.kind(),
            Ask::TradeHistory => Series::Fills.kind(),
            Ask::FundingHistory => Series::FundingPayments.kind(),
            Ask::TransferHistory => Series::LedgerUpdates.kind(),
            Ask::LiquidationHistory => Series::Liquidations.kind(),
            Ask::SettlementHistory => Series::OptionSettlements.kind(),
        };
        let payload = Payload {
            seq: 0,
            recv_micros: self.clock.now_micros(),
            address: PayloadAddress::Account(address.record_address()),
            channel: self.venue.channel(ask).to_string(),
            kind: kind.as_str().to_string(),
            symbol: None,
            // An answer to a question about now: nothing will fetch it again,
            // so it is durable before the loop moves on — as the polled venue's
            // answers are.
            origin: Origin::Fetched,
            payload: bytes,
        };
        ingest(
            &mut self.archive,
            self.venue.normaliser(),
            self.sink.as_ref(),
            payload,
        )?;
        Ok(())
    }

    /// **Boot**: ask each declared master's role once, refusing one the venue
    /// calls a sub-account, then run discovery.
    ///
    /// A master whose role could not be asked is not refused — the venue did
    /// not say — and is asked again at each discovery run until it answers.
    pub async fn boot(&mut self) -> Result<(), LedgerError> {
        self.check_keys().await?;
        // A dex the venue does not know answers every snapshot with a failure,
        // which would read as an outage forever. Refused here, by name.
        for master in &self.masters {
            for dex in master.dexes.iter().filter(|d| !d.is_empty()) {
                match self.venue.dex_known(dex).await {
                    Ok(false) => {
                        return Err(LedgerError::UnknownDex {
                            alias: master.alias.to_string(),
                            dex: dex.clone(),
                        });
                    }
                    Ok(true) => {}
                    Err(_) => {
                        self.status.dex_unverified.insert(dex.clone());
                    }
                }
            }
        }
        if self.venue.has_roles() {
            for master in self.masters.clone() {
                self.check_role(&master).await?;
            }
        }
        self.discover_accounts().await?;
        Ok(())
    }

    /// Check each declared account's session key, where its venue signs reads
    /// (design D4 of `add-derive-account-ledger`). A refusal stops the ledger
    /// before it asks anything of the account; a standing is written to the
    /// status, with a warning once fewer than the declared days remain.
    async fn check_keys(&mut self) -> Result<(), LedgerError> {
        for master in self.masters.clone() {
            let now = self.clock.now_micros();
            let standing = match self.venue.check_key(&master, now).await {
                Ok(Some(standing)) => standing,
                Ok(None) => continue,
                Err(reason) => {
                    self.write_status();
                    return Err(LedgerError::KeyRefused {
                        alias: master.alias.to_string(),
                        reason,
                    });
                }
            };
            let warning = standing.expiry_micros.and_then(|expiry| {
                let days = (expiry - now).div_euclid(86_400 * 1_000_000);
                (days < i64::from(master.key_warn_days)).then(|| {
                    format!(
                        "the session key expires in {days} day{}, at {}",
                        if days == 1 { "" } else { "s" },
                        utc(expiry)
                    )
                })
            });
            if let Some(warning) = &warning {
                tracing::warn!(account = master.alias.as_str(), "{warning}");
            }
            let entry = self
                .status
                .accounts
                .entry(master.alias.to_string())
                .or_default();
            entry.key_expires_micros = standing.expiry_micros;
            entry.key_warning = warning;
        }
        Ok(())
    }

    async fn check_role(&mut self, master: &ResolvedAccount) -> Result<(), LedgerError> {
        match self.venue.role(master.address()).await {
            Ok(answer) => {
                let is_sub = self.venue.is_sub_account(&answer);
                self.record(master, Ask::Role, answer)
                    .map_err(record_error)?;
                self.role_unverified.remove(&master.alias);
                if is_sub.unwrap_or(false) {
                    return Err(LedgerError::NotAMaster {
                        alias: master.alias.to_string(),
                    });
                }
            }
            Err(_) => {
                self.role_unverified.insert(master.alias.clone());
            }
        }
        Ok(())
    }

    /// One discovery run over every master: check each declared account's
    /// session key again, then bind what is new, record a name that changed,
    /// stop polling what vanished, read every account's mode — and report the
    /// run whatever it found. A key refused now stops the ledger here, before
    /// anything more is asked with it.
    pub async fn discover(&mut self) -> Result<Vec<Discovery>, LedgerError> {
        self.check_keys().await?;
        self.discover_accounts().await
    }

    async fn discover_accounts(&mut self) -> Result<Vec<Discovery>, LedgerError> {
        for master in self.masters.clone() {
            if self.role_unverified.contains(&master.alias) {
                self.check_role(&master).await?;
            }
        }
        let mut runs = Vec::new();
        for master in self.masters.clone() {
            let at = self.clock.now_micros();
            let mut run = Discovery {
                master: master.alias.to_string(),
                at_micros: at,
                answered: false,
                seen: 0,
                new: Vec::new(),
                missing: Vec::new(),
            };
            let listing = if self.held(at) {
                None
            } else {
                match self.venue.list(&master, at).await {
                    Ok(answer) => Some(answer),
                    Err(refused) => {
                        self.hold(refused, at);
                        None
                    }
                }
            };
            if let Some(answer) = listing {
                let listed = self.venue.listed(&answer);
                self.record(&master, Ask::Listing, answer)
                    .map_err(record_error)?;
                if let Ok(listed) = listed {
                    run.answered = true;
                    run.seen = listed.len();
                    let mut present = BTreeSet::new();
                    for entry in listed {
                        let sub = ResolvedAccount::discovered(
                            master.alias.clone(),
                            master.venue.clone(),
                            master.dexes.clone(),
                            &self.key,
                            entry.address,
                        );
                        present.insert(sub.fingerprint.clone());
                        // A listing that states no names (Derive's) keeps the
                        // name a snapshot gave (`show-venue-account-labels`).
                        let name = if self.venue.lists_names() {
                            entry.name.clone()
                        } else {
                            self.bindings.name_of(&master.alias, &sub.fingerprint)
                        };
                        let seen = self.bindings.observe(
                            &master.alias,
                            &sub.fingerprint,
                            name.as_deref(),
                        )?;
                        let alias = match seen {
                            Seen::New { alias, seen } => {
                                run.new.push(alias.to_string());
                                self.record_binding(&alias, &sub, seen)?;
                                alias
                            }
                            Seen::Renamed { alias, seen } => {
                                self.record_binding(&alias, &sub, seen)?;
                                alias
                            }
                            Seen::Known { alias } => alias,
                        };
                        let sub = sub.with_alias(alias.clone());
                        self.polled_subs.insert(alias.clone());
                        let entry = self.status.accounts.entry(alias.to_string()).or_default();
                        entry.master = Some(master.alias.to_string());
                        entry.polled = true;
                        entry.not_seen_since_micros = None;
                        self.subs.insert(alias, (master.alias.clone(), sub));
                    }
                    for gone in self.bindings.missing(&master.alias, &present) {
                        run.missing.push(gone.to_string());
                        self.polled_subs.remove(&gone);
                        let entry = self.status.accounts.entry(gone.to_string()).or_default();
                        entry.master = Some(master.alias.to_string());
                        entry.polled = false;
                        entry.not_seen_since_micros.get_or_insert(at);
                    }
                }
            }
            self.status
                .discovery
                .insert(master.alias.to_string(), run.clone());
            runs.push(run);
        }
        let accounts = if self.venue.has_modes() {
            self.polled()
        } else {
            Vec::new()
        };
        for account in accounts {
            if let Ok(answer) = self.venue.mode(account.address()).await {
                let at = self.clock.now_micros();
                self.modes
                    .insert(account.alias.clone(), (answer.clone(), at));
                self.record(&account, Ask::Mode, answer)
                    .map_err(record_error)?;
            }
        }
        // What names the account-wide answers' tokens, once per run. A failed
        // read keeps the last one: names change rarely, and an absent name is
        // only absent.
        if !self.venue.account_wide_asks().is_empty()
            && let Ok(reference) = self.venue.reference().await
        {
            self.reference = Some(reference);
        }
        self.write_status();
        Ok(runs)
    }

    fn record_binding(
        &mut self,
        alias: &Account,
        sub: &ResolvedAccount,
        seen: galata_wire::AccountSeen,
    ) -> Result<(), LedgerError> {
        let mut address = sub.record_address();
        address.account = alias.to_string();
        let envelope = Envelope::for_account(
            sub.venue.clone(),
            alias.clone(),
            None,
            self.clock.now_micros(),
            Event::AccountSeen(seen),
        );
        record_generated_at(
            &mut self.archive,
            self.sink.as_ref(),
            PayloadAddress::Account(address),
            envelope,
        )
        .map_err(record_error)?;
        Ok(())
    }

    /// Every account polled now: the declared masters and the sub-accounts the
    /// latest discovery listed.
    fn polled(&self) -> Vec<ResolvedAccount> {
        let mut out = self.masters.clone();
        out.extend(
            self.subs
                .iter()
                .filter(|(alias, _)| self.polled_subs.contains(*alias))
                .map(|(_, (_, sub))| sub.clone()),
        );
        out
    }

    /// Snapshot every polled account on every dex once.
    pub async fn snapshot_all(&mut self) -> Result<Pass, LedgerError> {
        let mut pass = Pass::default();
        for account in self.polled() {
            for dex in account.dexes.clone() {
                let asked = self.clock.now_micros();
                let key = (account.alias.clone(), dex.clone());
                let interval = self.cadences.snapshot_micros;
                match self.venue.snapshot(account.address(), &dex).await {
                    Ok(state) => {
                        let mode = self.modes.get(&account.alias);
                        let bytes = self.venue.compose(
                            &dex,
                            mode.map(|(answer, at)| (answer.as_slice(), *at)),
                            &state,
                        );
                        self.record(&account, Ask::Snapshot, bytes)
                            .map_err(record_error)?;
                        self.polls
                            .entry(key)
                            .or_insert_with(|| Cadence::new(interval))
                            .answered(asked);
                        let entry = self
                            .status
                            .accounts
                            .entry(account.alias.to_string())
                            .or_default();
                        entry.polled = true;
                        entry.answered_micros.insert(dex.clone(), asked);
                        pass.answered += 1;
                    }
                    Err(refusal) => {
                        pass.missed += 1;
                        pass.throttled |= refusal == Refusal::Throttled;
                        self.status
                            .accounts
                            .entry(account.alias.to_string())
                            .or_default()
                            .missed += 1;
                        let missed = self
                            .polls
                            .entry(key)
                            .or_insert_with(|| Cadence::new(interval))
                            .missed(asked, refusal.cause());
                        if let Polled::Missed {
                            from_micros,
                            to_micros,
                            cause,
                        } = missed
                        {
                            self.record_gap(&account, &dex, from_micros, to_micros, cause)?;
                            pass.gaps += 1;
                        }
                    }
                }
            }
            self.account_wide(&account, &mut pass).await?;
        }
        if self.venue.reads_by_wallet() {
            for master in self.masters.clone() {
                self.wallet_read(&master, &mut pass).await?;
            }
        }
        // A throttle backs the loop off (`run`); anything else resets it.
        if !pass.throttled {
            self.backoff.reset();
        }
        self.write_status();
        Ok(pass)
    }

    /// One wallet's state in **one request**, whatever its subaccounts number
    /// (design D1 of `add-derive-account-ledger`): archived under the wallet,
    /// with the alias each polled subaccount is bound to, so its rows are
    /// addressed to the subaccount from the record alone.
    async fn wallet_read(
        &mut self,
        master: &ResolvedAccount,
        pass: &mut Pass,
    ) -> Result<(), LedgerError> {
        let asked = self.clock.now_micros();
        let interval = self.cadences.snapshot_micros;
        let subs: Vec<ResolvedAccount> = self
            .subs
            .iter()
            .filter(|(alias, (under, _))| {
                *under == master.alias && self.polled_subs.contains(*alias)
            })
            .map(|(_, (_, sub))| sub.clone())
            .collect();
        // Inside a wait the venue stated, the read is not asked, and is a miss
        // like any other: the snapshot was due and was not taken.
        let answer = if self.held(asked) {
            Err(Refused::from(Refusal::Throttled))
        } else {
            self.venue.wallet_snapshot(master, asked).await
        };
        match answer {
            Ok(answer) => {
                let aliases: BTreeMap<String, Account> = subs
                    .iter()
                    .map(|sub| (sub.fingerprint.clone(), sub.alias.clone()))
                    .collect();
                let bytes = self.venue.compose_wallet(&aliases, &answer);
                let liquidating = self.venue.wallet_states_liquidation(&bytes);
                self.record(master, Ask::Snapshot, bytes)
                    .map_err(record_error)?;
                // **A snapshot that says so is followed by the liquidation
                // history at once**, once a snapshot: the flag showed in one
                // read in three liquidations (2026-12-04/05), and the margin
                // read below zero a snapshot before the first.
                let asks_liquidations = self
                    .venue
                    .wallet_history_asks()
                    .iter()
                    .any(|(ask, _, _)| *ask == Ask::LiquidationHistory);
                if liquidating && asks_liquidations {
                    let mut read = EventsPass::default();
                    self.wallet_history_read(
                        master,
                        &subs,
                        &aliases,
                        (Ask::LiquidationHistory, Series::Liquidations),
                        asked - FIRST_REACH_MICROS,
                        &mut read,
                    )
                    .await?;
                    pass.liquidation_reads += 1;
                }
                // Each bound subaccount's name as the snapshot states it
                // (`show-venue-account-labels`, design D1): a changed one is
                // recorded as a rename, as discovery records one. A
                // subaccount not bound yet is discovery's to bind.
                for (fingerprint, name) in self.venue.wallet_names(&answer) {
                    let Some(sub) = subs.iter().find(|s| s.fingerprint == fingerprint) else {
                        continue;
                    };
                    if let Seen::Renamed { alias, seen } =
                        self.bindings
                            .observe(&master.alias, &fingerprint, name.as_deref())?
                    {
                        self.record_binding(&alias, sub, seen)?;
                    }
                }
                self.wallet_polls
                    .entry(master.alias.clone())
                    .or_insert_with(|| Cadence::new(interval))
                    .answered(asked);
                pass.answered += 1;
                for alias in std::iter::once(&master.alias).chain(aliases.values()) {
                    let entry = self.status.accounts.entry(alias.to_string()).or_default();
                    entry.polled = true;
                    entry.answered_micros.insert(String::new(), asked);
                }
            }
            Err(refused) => {
                self.hold(refused, asked);
                pass.missed += 1;
                pass.throttled |= refused.refusal == Refusal::Throttled;
                for alias in std::iter::once(&master.alias).chain(subs.iter().map(|s| &s.alias)) {
                    self.status
                        .accounts
                        .entry(alias.to_string())
                        .or_default()
                        .missed += 1;
                }
                let missed = self
                    .wallet_polls
                    .entry(master.alias.clone())
                    .or_insert_with(|| Cadence::new(interval))
                    .missed(asked, refused.refusal.cause());
                // A gap for each subaccount the read was for. Nothing earlier
                // is recorded again in the miss's place.
                if let Polled::Missed {
                    from_micros,
                    to_micros,
                    cause,
                } = missed
                {
                    let series = self.venue.snapshot_series();
                    for sub in &subs {
                        self.record_gap_for(sub, series, None, from_micros, to_micros, cause)?;
                        pass.gaps += 1;
                    }
                }
            }
        }
        Ok(())
    }

    /// Whether the venue is inside a wait it stated.
    fn held(&self, now_micros: i64) -> bool {
        self.held_until.is_some_and(|until| now_micros < until)
    }

    /// Hold the venue for the wait a refusal stated, if it stated one: at
    /// least that long, and never shortened by a later, shorter one.
    fn hold(&mut self, refused: Refused, now_micros: i64) {
        if let Some(wait) = refused.wait_micros {
            let until = now_micros.saturating_add(wait.max(0));
            self.held_until = Some(self.held_until.map_or(until, |held| held.max(until)));
        }
    }

    /// One account's account-wide reads, each on its own cadence: an answer is
    /// archived with what the reference names in it, and a miss is a gap in
    /// that read's own series — so a failed borrow and lend read costs its
    /// rows and keeps the spot rows of the same pass. Nothing earlier is
    /// recorded again in a miss's place.
    async fn account_wide(
        &mut self,
        account: &ResolvedAccount,
        pass: &mut Pass,
    ) -> Result<(), LedgerError> {
        for &(ask, series) in self.venue.account_wide_asks() {
            let asked = self.clock.now_micros();
            let key = (account.alias.clone(), series);
            let interval = self.cadences.snapshot_micros;
            match self
                .venue
                .account_wide(ask, account.address(), &account.dexes)
                .await
            {
                Ok(answer) => {
                    let bytes = self
                        .venue
                        .compose_wide(ask, self.reference.as_deref(), &answer);
                    self.record(account, ask, bytes).map_err(record_error)?;
                    self.wide_polls
                        .entry(key)
                        .or_insert_with(|| Cadence::new(interval))
                        .answered(asked);
                    self.status
                        .accounts
                        .entry(account.alias.to_string())
                        .or_default()
                        .account_wide_micros
                        .insert(series.to_string(), asked);
                    pass.wide_answered += 1;
                }
                Err(refusal) => {
                    pass.wide_missed += 1;
                    pass.throttled |= refusal == Refusal::Throttled;
                    let missed = self
                        .wide_polls
                        .entry(key)
                        .or_insert_with(|| Cadence::new(interval))
                        .missed(asked, refusal.cause());
                    if let Polled::Missed {
                        from_micros,
                        to_micros,
                        cause,
                    } = missed
                    {
                        self.record_gap_for(account, series, None, from_micros, to_micros, cause)?;
                        pass.gaps += 1;
                    }
                }
            }
        }
        Ok(())
    }

    /// What is archived of an answer that may be a
    /// [repeating list](AccountVenue::repeated_elements): see [`list_of`].
    fn without_repeats(&self, key: &(Account, Series), ask: Ask, answer: &[u8]) -> Unrepeated {
        let Some(stated) = self.venue.repeated_elements(ask, answer) else {
            return Unrepeated::NotAList;
        };
        let Some(before) = self
            .last_lists
            .get(key)
            .and_then(|last| self.venue.repeated_elements(ask, last))
        else {
            return Unrepeated::Whole;
        };
        let before: std::collections::HashSet<&[u8]> = before.into_iter().collect();
        let fresh: Vec<&[u8]> = stated
            .into_iter()
            .filter(|element| !before.contains(element))
            .collect();
        Unrepeated::Fresh(list_of(&fresh))
    }

    /// One account's whole reads, each on its own cadence: `asks` is the
    /// venue's [history asks](AccountVenue::history_asks) at the events
    /// cadence, and [those a change is answered by](AccountVenue::history_asks_on_change)
    /// where a streamed frame asked. A miss is a gap in that read's series,
    /// as an account-wide read's is.
    ///
    /// An answer is archived verbatim, **except a list that states its past
    /// again**, which is archived without the elements the last answer
    /// archived held ([`list_of`]). What an answer repeats of an earlier one
    /// is, either way, kept once by identity when it is read back.
    async fn history_reads(
        &mut self,
        account: &ResolvedAccount,
        asks: &'static [(Ask, Series)],
        pass: &mut EventsPass,
    ) -> Result<(), LedgerError> {
        for &(ask, series) in asks {
            let asked = self.clock.now_micros();
            let key = (account.alias.clone(), series);
            let interval = self.cadences.events_micros;
            match self
                .venue
                .account_wide(ask, account.address(), &account.dexes)
                .await
            {
                Ok(answer) => {
                    let bytes = self
                        .venue
                        .compose_wide(ask, self.reference.as_deref(), &answer);
                    // A list that states its past again is archived without
                    // what the last one archived stated, and remembered whole
                    // only once the record has taken it: a write that fails
                    // leaves the next answer compared with what was archived.
                    match self.without_repeats(&key, ask, &bytes) {
                        Unrepeated::NotAList => {
                            self.record(account, ask, bytes).map_err(record_error)?
                        }
                        Unrepeated::Whole => {
                            self.record(account, ask, bytes.clone())
                                .map_err(record_error)?;
                            self.last_lists.insert(key.clone(), bytes);
                        }
                        Unrepeated::Fresh(fresh) => {
                            self.record(account, ask, fresh).map_err(record_error)?;
                            self.last_lists.insert(key.clone(), bytes);
                        }
                    }
                    self.wide_polls
                        .entry(key)
                        .or_insert_with(|| Cadence::new(interval))
                        .answered(asked);
                    self.status
                        .accounts
                        .entry(account.alias.to_string())
                        .or_default()
                        .account_wide_micros
                        .insert(series.to_string(), asked);
                    pass.reads += 1;
                }
                Err(refusal) => {
                    pass.missed += 1;
                    pass.throttled |= refusal == Refusal::Throttled;
                    let missed = self
                        .wide_polls
                        .entry(key)
                        .or_insert_with(|| Cadence::new(interval))
                        .missed(asked, refusal.cause());
                    if let Polled::Missed {
                        from_micros,
                        to_micros,
                        cause,
                    } = missed
                    {
                        self.record_gap_for(account, series, None, from_micros, to_micros, cause)?;
                        pass.gaps += 1;
                    }
                }
            }
        }
        Ok(())
    }

    /// One wallet's history at the events cadence: each kind a whole window,
    /// from the newest the record holds of it (or [`FIRST_REACH_MICROS`] back,
    /// where it holds none, or for a kind whose rows change), archived under
    /// the wallet beside its subaccounts' aliases. A miss is a gap in that
    /// kind for each subaccount, and the next window starts where the record
    /// does, so it is caught up.
    async fn wallet_history_reads(
        &mut self,
        master: &ResolvedAccount,
        pass: &mut EventsPass,
    ) -> Result<(), LedgerError> {
        let ours = self.ours();
        let kinds = self.venue.projected_kinds();
        self.configure_history(master);
        let history = self
            .histories
            .get_mut(&master.alias)
            .expect("configured above");
        history.extend(
            self.archive.root(),
            master.venue.as_str(),
            master.alias.as_str(),
            kinds,
            self.venue.normaliser(),
            &ours,
        )?;
        let newest: BTreeMap<Kind, i64> = [
            Kind::OrderUpdates,
            Kind::Fills,
            Kind::FundingPayments,
            Kind::PnlHistory,
            Kind::LedgerUpdates,
        ]
        .into_iter()
        .filter_map(|k| crate::ledger::events::newest(history.rows(), k).map(|at| (k, at)))
        .collect();
        let now = self.clock.now_micros();
        let awaited = history.awaits_settlement(now - DAY_MICROS);
        let due: Vec<(Ask, Series, bool)> = self
            .venue
            .wallet_history_asks()
            .iter()
            .copied()
            .filter(|(ask, _, _)| {
                let last = history.read_at(self.venue.channel(*ask));
                self.venue.wallet_history_due(*ask, last, now, awaited)
            })
            .collect();
        let subs: Vec<ResolvedAccount> = self
            .subs
            .iter()
            .filter(|(alias, (under, _))| {
                *under == master.alias && self.polled_subs.contains(*alias)
            })
            .map(|(_, (_, sub))| sub.clone())
            .collect();
        let aliases: BTreeMap<String, Account> = subs
            .iter()
            .map(|sub| (sub.fingerprint.clone(), sub.alias.clone()))
            .collect();
        for (ask, series, from_cursor) in due {
            let asked = self.clock.now_micros();
            let reach = asked - FIRST_REACH_MICROS;
            let from = match newest.get(&series.kind()) {
                Some(&at) if from_cursor => at,
                None if from_cursor && self.venue.wallet_history_from_start(ask) => 0,
                _ => reach,
            };
            // **An option expires whether or not its subaccount is listed
            // still**, and the venue settles it in the same answer: every
            // subaccount ever bound is named, not only those polled now.
            let bound;
            let named = if ask == Ask::SettlementHistory {
                bound = self.bindings.bound(&master.alias);
                &bound
            } else {
                &aliases
            };
            self.wallet_history_read(master, &subs, named, (ask, series), from, pass)
                .await?;
        }
        if self
            .venue
            .wallet_history_asks()
            .iter()
            .any(|(_, series, _)| *series == Series::LedgerUpdates)
        {
            self.movements_reach(master, &subs)?;
        }
        Ok(())
    }

    /// One of a wallet's history reads, recorded under the wallet beside its
    /// subaccounts' aliases, or a gap in its series for each subaccount.
    async fn wallet_history_read(
        &mut self,
        master: &ResolvedAccount,
        subs: &[ResolvedAccount],
        aliases: &BTreeMap<String, Account>,
        (ask, series): (Ask, Series),
        from: i64,
        pass: &mut EventsPass,
    ) -> Result<(), LedgerError> {
        let asked = self.clock.now_micros();
        let key = (master.alias.clone(), series);
        let interval = self.cadences.events_micros;
        let answer = if self.held(asked) {
            Err(Refused::from(Refusal::Throttled))
        } else {
            self.venue
                .wallet_history(master, subs, ask, from, asked)
                .await
        };
        match answer {
            Ok(answer) => {
                let bytes = self.venue.compose_wallet(aliases, &answer);
                self.record(master, ask, bytes).map_err(record_error)?;
                self.wide_polls
                    .entry(key)
                    .or_insert_with(|| Cadence::new(interval))
                    .answered(asked);
                self.status
                    .accounts
                    .entry(master.alias.to_string())
                    .or_default()
                    .account_wide_micros
                    .insert(series.to_string(), asked);
                pass.reads += 1;
            }
            Err(refused) => {
                self.hold(refused, asked);
                pass.missed += 1;
                pass.throttled |= refused.refusal == Refusal::Throttled;
                let missed = self
                    .wide_polls
                    .entry(key)
                    .or_insert_with(|| Cadence::new(interval))
                    .missed(asked, refused.refusal.cause());
                if let Polled::Missed {
                    from_micros,
                    to_micros,
                    cause,
                } = missed
                {
                    for sub in subs {
                        self.record_gap_for(sub, series, None, from_micros, to_micros, cause)?;
                        pass.gaps += 1;
                    }
                }
            }
        }
        Ok(())
    }

    /// **How far each subaccount's movements reach, by evidence**
    /// (`capture-liquidations-and-transfers`): an account trades only what
    /// was moved into it, so a movement held before every other event is
    /// consistent, and an event before the earliest movement held (or with
    /// none held) proves one is missing. Recorded once it is known, as a
    /// fill history's is.
    fn movements_reach(
        &mut self,
        master: &ResolvedAccount,
        subs: &[ResolvedAccount],
    ) -> Result<(), LedgerError> {
        let ours = self.ours();
        let kinds = self.venue.projected_kinds();
        let Some(history) = self.histories.get_mut(&master.alias) else {
            return Ok(());
        };
        // What this pass recorded, too.
        self.archive.flush().map_err(record_error)?;
        history.extend(
            self.archive.root(),
            master.venue.as_str(),
            master.alias.as_str(),
            kinds,
            self.venue.normaliser(),
            &ours,
        )?;
        let mut found: Vec<(ResolvedAccount, Option<i64>, Option<i64>)> = Vec::new();
        for sub in subs {
            let earliest = |of: &[Kind]| {
                history
                    .rows()
                    .iter()
                    .filter(|e| e.account() == Some(&sub.alias) && of.contains(&e.kind()))
                    .filter_map(|e| e.at_micros)
                    .min()
            };
            found.push((
                sub.clone(),
                earliest(&[Kind::LedgerUpdates]),
                earliest(&[
                    Kind::Fills,
                    Kind::FundingPayments,
                    Kind::OrderUpdates,
                    Kind::Liquidations,
                ]),
            ));
        }
        for (sub, movement, other) in found {
            let reach = crate::ledger::events::movements_reach(movement, other);
            if reach == Reach::Unknown {
                self.events_status(&sub.alias, Kind::LedgerUpdates).reach = Some(reach);
                continue;
            }
            if let Some(at) = movement {
                self.earliest
                    .insert((sub.alias.clone(), Kind::LedgerUpdates), at);
            }
            let stated = self.events_status(&sub.alias, Kind::LedgerUpdates).reach;
            if stated != Some(reach) {
                self.record_reach(&sub, Kind::LedgerUpdates, reach)?;
            }
        }
        Ok(())
    }

    fn record_gap(
        &mut self,
        account: &ResolvedAccount,
        dex: &str,
        from_micros: i64,
        to_micros: i64,
        cause: GapCause,
    ) -> Result<(), LedgerError> {
        // Which of the account's snapshots went uncovered, spelled as its
        // margin rows spell it: `None` is the main dex.
        let dex = (!dex.is_empty()).then(|| dex.to_string());
        self.record_gap_for(account, Series::Margin, dex, from_micros, to_micros, cause)
    }

    fn record_gap_for(
        &mut self,
        account: &ResolvedAccount,
        series: Series,
        dex: Option<String>,
        from_micros: i64,
        to_micros: i64,
        cause: GapCause,
    ) -> Result<(), LedgerError> {
        let envelope = Envelope::for_account(
            account.venue.clone(),
            account.alias.clone(),
            None,
            self.clock.now_micros(),
            Event::Gap(Gap {
                series,
                from_micros,
                to_micros,
                cause,
                // Account state has no session calendar: the venue answers at
                // any hour, so nothing is clipped and the bound is exact.
                clipped: galata_wire::Clipped::Continuous,
                dex,
            }),
        );
        record_generated_at(
            &mut self.archive,
            self.sink.as_ref(),
            PayloadAddress::Account(account.record_address()),
            envelope,
        )
        .map_err(record_error)?;
        Ok(())
    }

    /// Every account this ledger knows, by address fingerprint: what turns a
    /// counterparty that is one of ours into its alias.
    pub fn ours(&self) -> BTreeMap<String, Account> {
        self.masters
            .iter()
            .map(|m| (m.fingerprint.clone(), m.alias.clone()))
            .chain(
                self.subs
                    .values()
                    .map(|(_, sub)| (sub.fingerprint.clone(), sub.alias.clone())),
            )
            .collect()
    }

    /// Read an account's history back from the record, once: where each
    /// kind resumes, how early the venue has answered, which reach rows exist.
    fn load(&mut self, account: &ResolvedAccount) -> Result<(), LedgerError> {
        if !self.loaded.insert(account.alias.clone()) {
            return Ok(());
        }
        let mut kinds = crate::ledger::events::EVENT_KINDS.to_vec();
        kinds.push(Kind::Accounts);
        let rows = crate::ledger::events::read(
            self.archive.root(),
            account.venue.as_str(),
            account.alias.as_str(),
            &kinds,
            self.venue.normaliser(),
            &BTreeMap::new(),
        )?;
        for kind in crate::ledger::events::EVENT_KINDS {
            let key = (account.alias.clone(), kind);
            if let Some(newest) = crate::ledger::events::newest(&rows, kind) {
                self.newest.insert(key.clone(), newest);
            }
            if let Some(first) = rows
                .iter()
                .filter(|e| e.kind() == kind)
                .filter_map(|e| e.at_micros)
                .min()
            {
                self.earliest.insert(key, first);
            }
        }
        for row in &rows {
            if let Event::EventsReach(r) = &row.event {
                self.reached.insert((account.alias.clone(), r.kind));
            }
            if let Event::LedgerUpdate(u) = &row.event
                && u.effect == Effect::Unknown
            {
                self.events_status(&account.alias, Kind::LedgerUpdates)
                    .unknown_types
                    .insert(u.kind.clone());
            }
        }
        Ok(())
    }

    fn events_status(&mut self, alias: &Account, kind: Kind) -> &mut EventsStatus {
        self.status
            .accounts
            .entry(alias.to_string())
            .or_default()
            .events
            .entry(kind.as_str().to_string())
            .or_default()
    }

    /// Record one page, and note any ledger update type whose effect is
    /// unknown. The page is archived before anything reads it.
    fn record_page(
        &mut self,
        account: &ResolvedAccount,
        kind: Kind,
        channel: &'static str,
        bytes: Vec<u8>,
    ) -> Result<(), LedgerError> {
        let payload = Payload {
            seq: 0,
            recv_micros: self.clock.now_micros(),
            address: PayloadAddress::Account(account.record_address()),
            channel: channel.to_string(),
            kind: kind.as_str().to_string(),
            symbol: None,
            origin: Origin::Fetched,
            payload: bytes,
        };
        // **Ledger updates only.** Only they carry an effect this build may
        // not know; normalising a fills or funding page here as well as in
        // `ingest` parsed every page of a catch-up twice for nothing.
        let normalised = if kind == Kind::LedgerUpdates {
            self.venue.normaliser().normalise(&payload)
        } else {
            Ok(Vec::new())
        };
        let unknown: Vec<String> = match normalised {
            Ok(rows) => rows
                .into_iter()
                .filter_map(|e| match e.event {
                    Event::LedgerUpdate(u) if u.effect == Effect::Unknown => Some(u.kind),
                    _ => None,
                })
                .collect(),
            Err(_) => Vec::new(),
        };
        ingest(
            &mut self.archive,
            self.venue.normaliser(),
            self.sink.as_ref(),
            payload,
        )
        .map_err(record_error)?;
        self.events_status(&account.alias, Kind::LedgerUpdates)
            .unknown_types
            .extend(unknown);
        Ok(())
    }

    /// Record how far this ledger holds one kind of an account's history, by
    /// evidence (`ledger::events::fills_reach`).
    fn record_reach(
        &mut self,
        account: &ResolvedAccount,
        kind: Kind,
        reach: Reach,
    ) -> Result<(), LedgerError> {
        let earliest = self.earliest.get(&(account.alias.clone(), kind)).copied();
        let envelope = Envelope::for_account(
            account.venue.clone(),
            account.alias.clone(),
            None,
            self.clock.now_micros(),
            Event::EventsReach(EventsReach {
                kind,
                reach,
                earliest_micros: earliest,
            }),
        );
        record_generated_at(
            &mut self.archive,
            self.sink.as_ref(),
            PayloadAddress::Account(account.record_address()),
            envelope,
        )
        .map_err(record_error)?;
        self.reached.insert((account.alias.clone(), kind));
        self.events_status(&account.alias, kind).reach = Some(reach);
        Ok(())
    }

    /// Walk one kind of one account's history forward from the newest event
    /// recorded, paging while a page comes back full.
    async fn walk(
        &mut self,
        account: &ResolvedAccount,
        kind: Kind,
        pass: &mut EventsPass,
    ) -> Result<(), LedgerError> {
        let Some(channel) = self.venue.events_channel(kind) else {
            return Ok(());
        };
        let key = (account.alias.clone(), kind);
        let recorded = self.newest.get(&key).copied();
        let full = self.venue.page_size(kind);
        let mut start = recorded.unwrap_or(0);
        let mut first_page = true;
        loop {
            let page = match self.venue.events_page(kind, account.address(), start).await {
                Ok(page) => page,
                Err(refusal) => {
                    pass.missed += 1;
                    pass.throttled |= refusal == Refusal::Throttled;
                    self.events_status(&account.alias, kind).missed += 1;
                    return Ok(());
                }
            };
            let span = self.venue.page_span(&page);
            self.record_page(account, kind, channel, page)?;
            pass.pages += 1;
            self.events_status(&account.alias, kind).pages += 1;
            let Some((first, last, rows)) = span else {
                break;
            };
            let page_full = rows >= full;
            if first_page
                && let Some(recorded) = recorded
                && crate::ledger::events::beyond_reach(recorded, first, page_full)
            {
                self.record_gap_for(
                    account,
                    kind_series(kind),
                    None,
                    recorded,
                    first,
                    GapCause::BeyondReach,
                )?;
                pass.gaps += 1;
                self.record_reach(account, kind, Reach::Lost)?;
            }
            first_page = false;
            self.earliest
                .entry(key.clone())
                .and_modify(|e| *e = (*e).min(first))
                .or_insert(first);
            let newest = self.newest.entry(key.clone()).or_insert(last);
            *newest = (*newest).max(last);
            self.events_status(&account.alias, kind).newest_micros = Some(*newest);
            if !page_full {
                break;
            }
            // A full page that does not move the start forward would be
            // asked again forever: more rows share one moment than a page
            // holds. Stopped by name, on the status surface.
            if last <= start {
                pass.stalled += 1;
                self.events_status(&account.alias, kind).stalled_at_micros = Some(start);
                break;
            }
            start = last;
            if self.cadences.page_pause_micros > 0 {
                tokio::time::sleep(Duration::from_micros(
                    self.cadences.page_pause_micros as u64,
                ))
                .await;
            }
        }
        Ok(())
    }

    /// One pass over every polled account's history: funding first, then
    /// fills, then ledger updates, and each kind's reach recorded once.
    pub async fn events_all(&mut self) -> Result<EventsPass, LedgerError> {
        let mut pass = EventsPass::default();
        // A venue whose history the ledger does not keep has nothing to walk,
        // and no reach to state: "unknown" would read as a question asked.
        if crate::ledger::events::EVENT_KINDS
            .iter()
            .all(|kind| self.venue.events_channel(*kind).is_none())
            && self.venue.history_asks().is_empty()
            && self.venue.wallet_history_asks().is_empty()
        {
            return Ok(pass);
        }
        if self.venue.reads_by_wallet() {
            for master in self.masters.clone() {
                self.wallet_history_reads(&master, &mut pass).await?;
            }
            if !pass.throttled {
                self.backoff.reset();
            }
            self.write_status();
            return Ok(pass);
        }
        for account in self.polled() {
            self.load(&account)?;
            for kind in crate::ledger::events::EVENT_KINDS {
                self.walk(&account, kind, &mut pass).await?;
            }
            self.history_reads(&account, self.venue.history_asks(), &mut pass)
                .await?;
            for kind in crate::ledger::events::EVENT_KINDS {
                if self.reached.contains(&(account.alias.clone(), kind)) {
                    continue;
                }
                let earliest = |k: Kind| self.earliest.get(&(account.alias.clone(), k)).copied();
                let reach = match kind {
                    Kind::Fills => crate::ledger::events::fills_reach(
                        earliest(Kind::Fills),
                        earliest(Kind::FundingPayments),
                    ),
                    other if earliest(other).is_some() => Reach::Consistent,
                    _ => Reach::Unknown,
                };
                // Unknown is not recorded: it is the absence of evidence, and
                // a later pass may find some. Every other state is a fact.
                if reach != Reach::Unknown {
                    self.record_reach(&account, kind, reach)?;
                } else {
                    self.events_status(&account.alias, kind).reach = Some(Reach::Unknown);
                }
            }
        }
        if !pass.throttled {
            self.backoff.reset();
        }
        self.write_status();
        Ok(pass)
    }

    fn write_status(&mut self) {
        self.status.at_micros = self.clock.now_micros();
        self.status.held_until_micros = self
            .held_until
            .filter(|until| *until > self.status.at_micros);
        self.status.role_unverified = self.role_unverified.iter().map(|a| a.to_string()).collect();
        if let Some(file) = &self.status_file
            && let Ok(json) = serde_json::to_string_pretty(&self.status)
        {
            // Best effort: a status file that cannot be written must not stop
            // the ledger recording, which is the thing the status describes.
            let _ = file.write(&json);
        }
    }

    /// Run until cancelled: boot, then a snapshot pass every cadence and a
    /// discovery run every discovery cadence. A run that stops on an error
    /// writes why to its status before it returns.
    pub async fn run(
        &mut self,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> Result<(), LedgerError> {
        let ran = self.run_until(shutdown).await;
        if let Err(error) = &ran {
            self.status.stopped = Some(error.to_string());
            self.write_status();
        }
        ran
    }

    async fn run_until(
        &mut self,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> Result<(), LedgerError> {
        self.boot().await?;
        while !shutdown.is_cancelled() {
            self.step().await?;
        }
        // What was read last is recorded and published before the stop.
        self.archive.flush().map_err(record_error)?;
        self.publish().await;
        self.write_status();
        Ok(())
    }

    /// **One turn of the loop**: read the stream for at most its poll window,
    /// then run whatever is due — the snapshot, the events and the fold,
    /// discovery, a history read a frame asked for, the stream's keepalive and
    /// reconnection, the record's flush and publication, its compaction.
    ///
    /// `run` turns it until cancelled; a test turns it by hand, its clock
    /// moved between turns.
    pub async fn step(&mut self) -> Result<(), LedgerError> {
        let now = self.clock.now_micros();
        let mut due = self.due.unwrap_or(Due {
            snapshot: now,
            events: now,
            discovery: now + self.cadences.discover_micros,
            connect: now,
            keepalive: now + STREAM_KEEPALIVE_MICROS,
            publish: now,
            compact: now + COMPACT_EVERY_MICROS,
            history: None,
            history_ran: i64::MIN / 2,
            snapshot_ran: i64::MIN / 2,
        });
        if self.stream.is_none()
            && let Some(endpoint) = self.venue.stream_endpoint()
        {
            self.stream = Some(StreamSource::new(endpoint));
        }

        // The stream: (re)connect when due, then read one window.
        match self.stream.as_ref().map(StreamSource::is_connected) {
            Some(false) if now >= due.connect => {
                if self.connect_stream().await {
                    // **The backstop** (design D5): on every connection, each
                    // account's state and its events since the cursor, read
                    // now, so nothing missed while disconnected is lost.
                    due.snapshot = now;
                    due.events = now;
                    due.keepalive = now + STREAM_KEEPALIVE_MICROS;
                } else {
                    self.stream_down();
                    let wait = self.reconnect.next_wait().as_micros() as i64;
                    due.connect = now + wait;
                }
            }
            _ => {}
        }
        let frame = match self.stream.as_mut() {
            Some(source) if source.is_connected() => Some(source.next_frame().await),
            _ => {
                tokio::time::sleep(Duration::from_millis(200)).await;
                None
            }
        };
        match frame {
            Some(Ok(Frame::Bytes(bytes))) => self.on_frame(&bytes, &mut due)?,
            Some(Ok(Frame::Closed)) | Some(Err(_)) => {
                self.stream_down();
                let wait = self.reconnect.next_wait().as_micros() as i64;
                due.connect = self.clock.now_micros() + wait;
            }
            _ => {}
        }

        let now = self.clock.now_micros();
        if now >= due.snapshot {
            let pass = self.snapshot_all().await?;
            due.snapshot_ran = now;
            due.snapshot = now
                + if pass.throttled {
                    self.backoff.next_wait().as_micros() as i64
                } else {
                    self.cadences.snapshot_micros
                };
        }
        if now >= due.events {
            self.archive.flush().map_err(record_error)?;
            self.events_all().await?;
            self.fold_all()?;
            due.events = self.clock.now_micros() + self.cadences.events_micros;
            due.history = None;
            due.history_ran = now;
        } else if due.history.is_some_and(|at| now >= at) {
            self.history_now().await?;
            due.history = None;
            due.history_ran = now;
        }
        if now >= due.discovery {
            self.discover().await?;
            due.discovery = self.clock.now_micros() + self.cadences.discover_micros;
            // A sub-account discovery bound is subscribed at once.
            if self.stream.as_ref().is_some_and(StreamSource::is_connected) {
                self.subscribe_all().await;
            }
        }
        if now >= due.keepalive {
            let keepalive = self.venue.stream_keepalive();
            if let Some(source) = self.stream.as_mut()
                && source.is_connected()
            {
                let _ = source.keepalive(&keepalive).await;
            }
            due.keepalive = now + STREAM_KEEPALIVE_MICROS;
        }
        if now >= due.publish {
            self.archive.flush().map_err(record_error)?;
            self.publish().await;
            due.publish = now + PUBLISH_EVERY_MICROS;
        }
        if now >= due.compact {
            let _ = self.compact_record(now);
            due.compact = now + COMPACT_EVERY_MICROS;
        }
        self.due = Some(due);
        Ok(())
    }

    /// Connect the stream and subscribe every polled account. Whether it
    /// connected.
    async fn connect_stream(&mut self) -> bool {
        let Some(source) = self.stream.as_mut() else {
            return false;
        };
        if let Err(error) = source.connect().await {
            tracing::warn!(%error, "the account stream did not connect; the reads go on, and it is asked again");
            return false;
        }
        // **The login, answered, before any subscription**: a private channel
        // asked of a connection not yet logged in is refused. One login a
        // connection, for its first master: Derive logs a connection in to
        // one wallet.
        let now = self.clock.now_micros();
        let hello = self
            .masters
            .iter()
            .find_map(|master| self.venue.stream_hello(master, now));
        if let Some(hello) = hello {
            if self.masters.len() > 1 {
                tracing::warn!(
                    "the account stream logs in to the first wallet only; the others are read by REST alone"
                );
            }
            let Some(source) = self.stream.as_mut() else {
                return false;
            };
            if source.subscribe(&[hello]).await.is_err() {
                source.close().await;
                return false;
            }
            let mut answered = None;
            for _ in 0..25 {
                match source.next_frame().await {
                    Ok(Frame::Bytes(bytes)) => {
                        if let Some(ok) = self.venue.stream_hello_answer(&bytes) {
                            answered = Some(ok);
                            break;
                        }
                    }
                    Ok(Frame::Closed) | Err(_) => break,
                    Ok(_) => {}
                }
            }
            if answered != Some(true) {
                tracing::warn!(
                    refused = answered == Some(false),
                    "the account stream's login was not accepted; the reads go on, and it is asked again"
                );
                source.close().await;
                return false;
            }
        }
        self.subscribe_all().await;
        self.reconnect.reset();
        let now = self.clock.now_micros();
        for account in self.polled() {
            let entry = self
                .status
                .accounts
                .entry(account.alias.to_string())
                .or_default();
            entry.stream_connected = Some(true);
            entry.stream_connected_micros = Some(now);
            entry.stream_down_micros = None;
        }
        tracing::info!("the account stream connected");
        self.write_status();
        true
    }

    /// Subscribe every polled account's streams.
    async fn subscribe_all(&mut self) {
        let frames: Vec<String> = self
            .polled()
            .iter()
            .flat_map(|account| self.venue.stream_subscriptions(account))
            .collect();
        if let Some(source) = self.stream.as_mut()
            && let Err(error) = source.subscribe(&frames).await
        {
            tracing::warn!(%error, "a subscription was not sent; it is sent again on reconnection");
        }
    }

    /// The stream closed: said, and asked again after the reconnection's wait.
    fn stream_down(&mut self) {
        let now = self.clock.now_micros();
        for account in self.polled() {
            let entry = self
                .status
                .accounts
                .entry(account.alias.to_string())
                .or_default();
            entry.stream_connected = Some(false);
            entry.stream_down_micros.get_or_insert(now);
        }
        tracing::warn!("the account stream is down; the reads go on, and it is asked again");
        self.write_status();
    }

    /// One frame: recorded under its account, verbatim with what its rows
    /// need, before anything is published from it.
    fn on_frame(&mut self, bytes: &[u8], due: &mut Due) -> Result<(), LedgerError> {
        let now = self.clock.now_micros();
        match self.venue.stream_frame(bytes) {
            StreamFrame::Account {
                channel,
                kind,
                address,
                then,
            } => {
                let fp = crate::ledger::accounts::fingerprint_secret(&self.key, &address);
                let Some(account) = self.polled().into_iter().find(|a| a.fingerprint == fp) else {
                    // Not an account this ledger polls: nothing of ours.
                    return Ok(());
                };
                let mode = self
                    .modes
                    .get(&account.alias)
                    .map(|(answer, at)| (answer.as_slice(), *at));
                let composed =
                    self.venue
                        .compose_stream(&account, mode, self.reference.as_deref(), bytes);
                // On a venue read by wallet, a subaccount's rows are its
                // wallet's record's, as its snapshot's are.
                let under = match self.subs.get(&account.alias) {
                    Some((master, _)) if self.venue.reads_by_wallet() => self
                        .masters
                        .iter()
                        .find(|m| &m.alias == master)
                        .cloned()
                        .unwrap_or_else(|| account.clone()),
                    _ => account.clone(),
                };
                self.record_streamed(&under, channel, kind, composed)
                    .map_err(record_error)?;
                self.status
                    .accounts
                    .entry(account.alias.to_string())
                    .or_default()
                    .stream_frame_micros = Some(now);
                match then {
                    Then::History => self.history_soon(due, now),
                    Then::Snapshot => {
                        due.snapshot = due
                            .snapshot
                            .min(now.max(due.snapshot_ran + HISTORY_SOONEST_MICROS));
                    }
                    Then::Nothing => {}
                }
            }
            StreamFrame::Changed { channel, kind } => {
                for master in self.masters.clone() {
                    self.record_streamed(&master, channel, kind, bytes.to_vec())
                        .map_err(record_error)?;
                }
                self.history_soon(due, now);
            }
            StreamFrame::Control | StreamFrame::Other => {}
        }
        Ok(())
    }

    /// Ask for a history read as soon as the last one allows.
    fn history_soon(&self, due: &mut Due, now: i64) {
        let at = now.max(due.history_ran + HISTORY_SOONEST_MICROS);
        due.history = Some(due.history.map_or(at, |held| held.min(at)));
    }

    /// The whole reads a streamed change is answered by, every account, now:
    /// what a frame that did not state the change whole asks for. **Not every
    /// read of the events cadence**: on Hyperliquid a change is answered by
    /// the order history, and the PnL history stays at its cadence
    /// ([`AccountVenue::history_asks_on_change`]).
    async fn history_now(&mut self) -> Result<(), LedgerError> {
        let mut pass = EventsPass::default();
        let asks = self.venue.history_asks_on_change();
        for account in self.polled() {
            self.history_reads(&account, asks, &mut pass).await?;
        }
        Ok(())
    }

    /// Record one streamed frame. **Buffered**, as capture's frames are, and
    /// flushed before anything reads the record.
    fn record_streamed(
        &mut self,
        account: &ResolvedAccount,
        channel: &str,
        kind: Kind,
        bytes: Vec<u8>,
    ) -> Result<(), RecordError> {
        let payload = Payload {
            seq: 0,
            recv_micros: self.clock.now_micros(),
            address: PayloadAddress::Account(account.record_address()),
            channel: channel.to_string(),
            kind: kind.as_str().to_string(),
            symbol: None,
            origin: Origin::Streamed,
            payload: bytes,
        };
        ingest(
            &mut self.archive,
            self.venue.normaliser(),
            self.sink.as_ref(),
            payload,
        )?;
        Ok(())
    }

    /// Fold the record's closed days and closed hours, as `galata-compact`
    /// folds the archive's: **nothing else can**, its root being the owner's
    /// alone (task 4.3). Best effort: a fold that fails leaves the segments as
    /// they were, every one still read.
    ///
    /// Returns the partitions left unmerged because their segments state
    /// different accounts, each of which it has warned of: a merge states the
    /// account its inputs state and merges no set that disagrees
    /// (`keep-segment-labels-through-compaction`). A start restores what a
    /// merge dropped before this build, so one named here is new.
    fn compact_record(&mut self, now: i64) -> Vec<std::path::PathBuf> {
        // **Its own venue's partitions, and no other's.** Every ledger records
        // under one root, `venue=<v>` beside `venue=<v>`, and ledgers started
        // together compact on the same minute. Two compacting one partition at
        // once each remove segments the other is merging: no row is lost (a
        // replacement is written before any original is removed), but each
        // run fails part-way. Measured 2026-11-28 07:01:54, the first hourly
        // run after the deploy, on both ledgers.
        let root = self
            .archive
            .root()
            .join(format!("venue={}", self.venue.venue().as_str()));
        let today = crate::calendar::date_of(now);
        let cutoff =
            (now - COMPACT_GRACE_MICROS).div_euclid(COMPACT_EVERY_MICROS) * COMPACT_EVERY_MICROS;
        let codec = galata_segments::Codec::Zstd;
        let days = galata_segments::compact_closed(&root, &today, codec);
        let hours = galata_segments::compact_closed_hours(&root, &today, cutoff, codec);
        match (days, hours) {
            (Ok(days), Ok(hours)) => {
                tracing::debug!(
                    before = days.segments_before + hours.segments_before,
                    after = days.segments_after + hours.segments_after,
                    "the record's closed hours compacted"
                );
                let mut left = days.left;
                for dir in hours.left {
                    if !left.contains(&dir) {
                        left.push(dir);
                    }
                }
                for dir in &left {
                    tracing::warn!(
                        partition = %dir.display(),
                        "left unmerged: its segments state different accounts, or some state \
                         none. Every row is still read; it is asked again in an hour"
                    );
                }
                left
            }
            (Err(error), _) | (_, Err(error)) => {
                tracing::warn!(%error, "the record was not compacted; it is asked again in an hour");
                Vec::new()
            }
        }
    }
}

const DAY_MICROS: i64 = 86_400_000_000;

/// How far back a wallet's history is read where the record holds none of
/// it, and how far back every window of a kind whose rows change reaches:
/// thirty days, the window measured on 2026-11-27.
pub const FIRST_REACH_MICROS: i64 = 30 * 86_400 * 1_000_000;

/// The series a gap in one kind of history is about.
fn kind_series(kind: Kind) -> Series {
    match kind {
        Kind::Fills => Series::Fills,
        Kind::FundingPayments => Series::FundingPayments,
        _ => Series::LedgerUpdates,
    }
}

fn record_error(e: RecordError) -> LedgerError {
    LedgerError::Record(e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::hyperliquid::ledger as hl;
    use crate::capture::TestClock;
    use crate::config::SecretSource;
    use crate::sink::NullSink;
    use std::sync::Mutex;

    const MAIN: &str = "0x3f9aa0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7";
    const SUB_A: &str = "0x00000000000000000000000000000000000000aa";
    const SUB_B: &str = "0x00000000000000000000000000000000000000bb";
    const FLAT: &[u8] = br#"{"marginSummary":{"accountValue":"0.0","totalNtlPos":"0.0","totalRawUsd":"0.0","totalMarginUsed":"0.0"},"crossMaintenanceMarginUsed":"0.0","withdrawable":"0.0","assetPositions":[],"time":1790332213000}"#;

    /// Pages scripted per (address, kind), answered in order.
    type Scripts = BTreeMap<(String, Kind), std::collections::VecDeque<Vec<u8>>>;

    /// A venue whose answers the test decides.
    struct Scripted {
        venue: Venue,
        normaliser: hl::LedgerNormaliser,
        snapshot: Mutex<Result<Vec<u8>, Refusal>>,
        listing: Mutex<Result<Vec<u8>, Refusal>>,
        /// An event kind the venue stops answering, for a stalled channel.
        stalled: Mutex<Option<Kind>>,
        role: Mutex<Result<Vec<u8>, Refusal>>,
        /// (address, kind) → the pages it will answer, in order; `[]` after.
        events: Mutex<Scripts>,
        /// Every events ask: (address, kind, start).
        asked: Mutex<Vec<(String, Kind, i64)>>,
        balances: Mutex<Result<Vec<u8>, Refusal>>,
        borrow_lend: Mutex<Result<Vec<u8>, Refusal>>,
        /// What each dex answers for open orders.
        open_orders: Mutex<Result<Vec<u8>, Refusal>>,
        /// What one dex answers instead, where the test says.
        open_orders_on: Mutex<BTreeMap<String, Result<Vec<u8>, Refusal>>>,
        /// What the order history answers.
        order_history: Mutex<Result<Vec<u8>, Refusal>>,
        /// Archive it whole every time, as the loop did before it archived
        /// a repeating list without its repeats: for comparing the two.
        lists_whole: Mutex<bool>,
        /// What the portfolio answers.
        portfolio: Mutex<Result<Vec<u8>, Refusal>>,
        /// Its account stream, where the test serves one.
        stream: Option<Endpoint>,
        /// Every account-wide ask: (address, ask).
        wide_asked: Mutex<Vec<(String, Ask)>>,
        /// What each key check answers, in order; `Ok(None)` after.
        keys: Mutex<std::collections::VecDeque<Result<Option<KeyStanding>, KeyRefusal>>>,
        /// Listings asked.
        listings: Mutex<u32>,
    }

    /// The public portfolio-margin account's answers of 2026-11-26.
    const SPOT: &[u8] =
        include_bytes!("../../tests/fixtures/hyperliquid/ledger-spot-portfolio-margin.json");
    const LEND: &[u8] = include_bytes!("../../tests/fixtures/hyperliquid/ledger-borrow-lend.json");
    const META: &[u8] = include_bytes!("../../tests/fixtures/hyperliquid/ledger-spot-meta.json");

    impl Scripted {
        fn new() -> Scripted {
            Scripted {
                venue: Venue::new("hyperliquid").unwrap(),
                normaliser: hl::LedgerNormaliser::new()
                    .unwrap()
                    .with_key(FingerprintKey::new(Secret::new("deployment-key"))),
                snapshot: Mutex::new(Ok(FLAT.to_vec())),
                listing: Mutex::new(Ok(b"null".to_vec())),
                stalled: Mutex::new(None),
                role: Mutex::new(Ok(br#"{"role":"user"}"#.to_vec())),
                events: Mutex::new(BTreeMap::new()),
                asked: Mutex::new(Vec::new()),
                balances: Mutex::new(Ok(SPOT.to_vec())),
                borrow_lend: Mutex::new(Ok(LEND.to_vec())),
                open_orders: Mutex::new(Ok(b"[]".to_vec())),
                open_orders_on: Mutex::new(BTreeMap::new()),
                order_history: Mutex::new(Ok(b"[]".to_vec())),
                lists_whole: Mutex::new(false),
                portfolio: Mutex::new(Ok(b"[]".to_vec())),
                stream: None,
                wide_asked: Mutex::new(Vec::new()),
                keys: Mutex::new(std::collections::VecDeque::new()),
                listings: Mutex::new(0),
            }
        }
        fn pages(&self, address: &str, kind: Kind, pages: &[&str]) {
            self.events.lock().unwrap().insert(
                (address.to_string(), kind),
                pages.iter().map(|p| p.as_bytes().to_vec()).collect(),
            );
        }
        fn starts(&self, address: &str, kind: Kind) -> Vec<i64> {
            self.asked
                .lock()
                .unwrap()
                .iter()
                .filter(|(a, k, _)| a == address && *k == kind)
                .map(|(_, _, s)| *s)
                .collect()
        }
        fn listing_of(addresses: &[(&str, &str)]) -> Vec<u8> {
            let entries: Vec<String> = addresses
                .iter()
                .map(|(a, n)| {
                    format!(
                        r#"{{"name":"{n}","master":"{MAIN}","subAccountUser":"{a}","clearinghouseState":{{}},"spotState":{{}}}}"#
                    )
                })
                .collect();
            format!("[{}]", entries.join(",")).into_bytes()
        }
    }

    impl AccountVenue for Scripted {
        fn venue(&self) -> &Venue {
            &self.venue
        }
        fn normaliser(&self) -> &dyn Normalise {
            &self.normaliser
        }
        fn channel(&self, ask: Ask) -> &'static str {
            match ask {
                Ask::Snapshot => hl::SNAPSHOT_CHANNEL,
                Ask::Listing => hl::LISTING_CHANNEL,
                Ask::Role => hl::ROLE_CHANNEL,
                Ask::Mode => hl::MODE_CHANNEL,
                Ask::Balances => hl::BALANCES_CHANNEL,
                Ask::BorrowLend => hl::BORROW_LEND_CHANNEL,
                Ask::OpenOrders => hl::OPEN_ORDERS_CHANNEL,
                Ask::OrderHistory => hl::ORDER_HISTORY_CHANNEL,
                Ask::Portfolio => hl::PORTFOLIO_CHANNEL,
                Ask::TradeHistory
                | Ask::FundingHistory
                | Ask::ValueHistory
                | Ask::TransferHistory
                | Ask::LiquidationHistory
                | Ask::SettlementHistory => "not-asked",
            }
        }
        fn account_wide_asks(&self) -> &'static [(Ask, Series)] {
            &[
                (Ask::Balances, Series::Balances),
                (Ask::BorrowLend, Series::BorrowLend),
                (Ask::OpenOrders, Series::Orders),
            ]
        }
        fn history_asks(&self) -> &'static [(Ask, Series)] {
            &[
                (Ask::OrderHistory, Series::OrderUpdates),
                (Ask::Portfolio, Series::PnlHistory),
            ]
        }
        fn history_asks_on_change(&self) -> &'static [(Ask, Series)] {
            &[(Ask::OrderHistory, Series::OrderUpdates)]
        }
        fn repeated_elements<'a>(&self, ask: Ask, answer: &'a [u8]) -> Option<Vec<&'a [u8]>> {
            match ask {
                Ask::OrderHistory if !*self.lists_whole.lock().unwrap() => {
                    hl::order_history_elements(answer)
                }
                _ => None,
            }
        }
        fn states(
            &self,
            payload: &Payload,
            rows: &[Envelope],
        ) -> Vec<crate::ledger::publish::Stated> {
            hl::states(payload, rows)
        }
        fn stream_endpoint(&self) -> Option<Endpoint> {
            self.stream.clone()
        }
        fn orders_answer(&self) -> Option<&'static str> {
            Some(hl::OPEN_ORDERS_CHANNEL)
        }
        fn stream_subscriptions(&self, account: &ResolvedAccount) -> Vec<String> {
            hl::subscriptions(account.address().expose(), &account.dexes)
        }
        fn stream_keepalive(&self) -> Keepalive {
            Keepalive::Frame(hl::KEEPALIVE.into())
        }
        fn stream_frame(&self, frame: &[u8]) -> StreamFrame {
            crate::adapters::hyperliquid::accounts::stream_frame(frame)
        }
        fn compose_stream(
            &self,
            _account: &ResolvedAccount,
            mode: Option<(&[u8], i64)>,
            reference: Option<&[u8]>,
            frame: &[u8],
        ) -> Vec<u8> {
            crate::adapters::hyperliquid::accounts::compose_stream(mode, reference, frame)
        }
        async fn account_wide(
            &self,
            ask: Ask,
            address: &Secret,
            dexes: &[String],
        ) -> Result<Vec<u8>, Refusal> {
            self.wide_asked
                .lock()
                .unwrap()
                .push((address.expose().to_string(), ask));
            match ask {
                Ask::Balances => self.balances.lock().unwrap().clone(),
                Ask::OrderHistory => self.order_history.lock().unwrap().clone(),
                Ask::Portfolio => self.portfolio.lock().unwrap().clone(),
                Ask::OpenOrders => {
                    let mut answers = Vec::new();
                    for dex in dexes {
                        let answer = match self.open_orders_on.lock().unwrap().get(dex) {
                            Some(answer) => answer.clone(),
                            None => self.open_orders.lock().unwrap().clone(),
                        };
                        answers.push((dex.as_str(), answer?));
                    }
                    Ok(hl::open_orders_bytes(&answers))
                }
                _ => self.borrow_lend.lock().unwrap().clone(),
            }
        }
        async fn reference(&self) -> Result<Vec<u8>, Refusal> {
            Ok(META.to_vec())
        }
        fn compose_wide(&self, ask: Ask, reference: Option<&[u8]>, answer: &[u8]) -> Vec<u8> {
            if !matches!(ask, Ask::Balances | Ask::BorrowLend) {
                return answer.to_vec();
            }
            hl::wide_bytes(
                self.channel(ask),
                hl::names_for(reference, answer).as_ref(),
                answer,
            )
        }
        async fn snapshot(&self, _: &Secret, _: &str) -> Result<Vec<u8>, Refusal> {
            self.snapshot.lock().unwrap().clone()
        }
        async fn listing(&self, _: &Secret) -> Result<Vec<u8>, Refusal> {
            *self.listings.lock().unwrap() += 1;
            self.listing.lock().unwrap().clone()
        }
        async fn role(&self, _: &Secret) -> Result<Vec<u8>, Refusal> {
            self.role.lock().unwrap().clone()
        }
        async fn mode(&self, _: &Secret) -> Result<Vec<u8>, Refusal> {
            Ok(br#""disabled""#.to_vec())
        }
        async fn dex_known(&self, dex: &str) -> Result<bool, Refusal> {
            Ok(dex != "nosuchdex")
        }
        fn compose(&self, dex: &str, mode: Option<(&[u8], i64)>, state: &[u8]) -> Vec<u8> {
            hl::snapshot_bytes(dex, mode, state)
        }
        fn listed(&self, answer: &[u8]) -> Result<Vec<Listed>, NormaliseError> {
            hl::listing_of(answer)
        }
        fn is_sub_account(&self, answer: &[u8]) -> Result<bool, NormaliseError> {
            Ok(hl::role_of(answer)? == hl::Role::SubAccount)
        }
        fn events_channel(&self, kind: Kind) -> Option<&'static str> {
            match kind {
                Kind::Fills => Some(ev::FILLS_CHANNEL),
                Kind::FundingPayments => Some(ev::FUNDING_CHANNEL),
                Kind::LedgerUpdates => Some(ev::UPDATES_CHANNEL),
                _ => None,
            }
        }
        async fn events_page(
            &self,
            kind: Kind,
            address: &Secret,
            start: i64,
        ) -> Result<Vec<u8>, Refusal> {
            let address = address.expose().to_string();
            self.asked
                .lock()
                .unwrap()
                .push((address.clone(), kind, start));
            if *self.stalled.lock().unwrap() == Some(kind) {
                return Err(Refusal::Unreachable);
            }
            Ok(self
                .events
                .lock()
                .unwrap()
                .get_mut(&(address, kind))
                .and_then(|q| q.pop_front())
                .unwrap_or_else(|| b"[]".to_vec()))
        }
        fn page_size(&self, _: Kind) -> usize {
            2
        }
        fn page_span(&self, page: &[u8]) -> Option<(i64, i64, usize)> {
            let (last, rows) = ev::page_end(page)?;
            Some((ev::page_start(page)?, last, rows))
        }
        async fn check_key(
            &self,
            _: &ResolvedAccount,
            _: i64,
        ) -> Result<Option<KeyStanding>, KeyRefusal> {
            self.keys.lock().unwrap().pop_front().unwrap_or(Ok(None))
        }
    }

    use crate::adapters::hyperliquid::events as ev;

    fn fill(tid: u64, oid: u64, ms: i64) -> String {
        format!(
            r#"{{"coin":"BTC","px":"100","sz":"1","side":"B","time":{ms},"startPosition":"0","dir":"Open Long","closedPnl":"0","hash":"0xh","oid":{oid},"crossed":true,"fee":"0.1","feeToken":"USDC","tid":{tid},"twapId":null}}"#
        )
    }
    fn page(rows: &[String]) -> String {
        format!("[{}]", rows.join(","))
    }
    fn funding(ms: i64) -> String {
        format!(
            r#"{{"time":{ms},"hash":"0xh","delta":{{"type":"funding","coin":"BTC","usdc":"-0.1","szi":"1","fundingRate":"0.0001","nSamples":null}}}}"#
        )
    }
    fn read_events(
        run: &LedgerRun<Scripted, TestClock>,
        root: &std::path::Path,
        kind: Kind,
    ) -> Vec<Envelope> {
        crate::ledger::events::read(
            root,
            "hyperliquid",
            "acct",
            &[kind],
            run.venue.normaliser(),
            &run.ours(),
        )
        .unwrap()
    }
    fn reach_rows(root: &std::path::Path) -> Vec<EventsReach> {
        payloads(root, "accounts")
            .iter()
            .filter_map(|p| crate::ingest::generated_envelope(&p.payload).ok())
            .filter_map(|e| match e.event {
                Event::EventsReach(r) => Some(r),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn a_fold_pass_projects_what_it_read() {
        let dir = tempfile::tempdir().unwrap();
        let (run, root) = ledger(dir.path());
        let tape = dir.path().join("ledger-tape");
        let file = StatusFile::named(&root.join("status"), "ledger-fold-hyperliquid");
        let mut run = run
            .with_fold(
                file,
                crate::ledger::fold::Tolerances {
                    position: "0".parse().unwrap(),
                    relative: "0.00002".parse().unwrap(),
                },
            )
            .with_projection(Some(tape.clone()));
        // One fill, archived twice: the record keeps both pages.
        run.venue.pages(
            MAIN,
            Kind::Fills,
            &[&page(&[fill(1, 1, 1000)]), &page(&[fill(1, 1, 1000)])],
        );
        run.events_all().await.unwrap();
        run.events_all().await.unwrap();
        run.fold_all().unwrap();

        let rows = |kind: Kind| -> usize {
            // Under the alias: an address never names a projected path.
            let path = crate::ledger::project::path_of(&tape, "hyperliquid", "acct", kind);
            galata_segments::read_segment(&path)
                .unwrap()
                .iter()
                .map(|b| b.num_rows())
                .sum()
        };
        assert_eq!(rows(Kind::Fills), 1, "one fill, however often archived");
        assert_eq!(rows(Kind::FundingPayments), 0, "none, and a file saying so");
        for kind in crate::ledger::project::PROJECTED {
            let path = crate::ledger::project::path_of(&tape, "hyperliquid", "acct", kind);
            // No snapshot pass ran, so nothing read the open orders: no file,
            // rather than one saying nothing rests.
            assert_eq!(
                path.exists(),
                kind != Kind::Orders,
                "every kind the fold reads is projected, the open orders once read: {kind}"
            );
        }
        let everything = projected_paths(&tape);
        assert!(
            everything.iter().all(|p| !p.contains(MAIN)),
            "no address in any projected path: {everything:?}"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&tape).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o700, "held as the ledger is");
        }
    }

    fn projected_paths(dir: &std::path::Path) -> Vec<String> {
        let mut out = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            out.push(path.display().to_string());
            if path.is_dir() {
                out.extend(projected_paths(&path));
            }
        }
        out
    }

    #[tokio::test]
    async fn without_a_projection_root_nothing_is_projected() {
        let dir = tempfile::tempdir().unwrap();
        let (run, root) = ledger(dir.path());
        let file = StatusFile::named(&root.join("status"), "ledger-fold-hyperliquid");
        let mut run = run.with_fold(
            file,
            crate::ledger::fold::Tolerances {
                position: "0".parse().unwrap(),
                relative: "0.00002".parse().unwrap(),
            },
        );
        run.venue
            .pages(MAIN, Kind::Fills, &[&page(&[fill(1, 1, 1000)])]);
        run.events_all().await.unwrap();
        run.fold_all().unwrap();
        assert!(!dir.path().join("ledger-tape").exists());
    }

    #[tokio::test]
    async fn a_pass_extends_the_history_and_folds_as_a_full_read_would() {
        let dir = tempfile::tempdir().unwrap();
        let (run, root) = ledger(dir.path());
        let file = StatusFile::named(&root.join("status"), "ledger-fold-hyperliquid");
        let tolerances = crate::ledger::fold::Tolerances {
            position: "0".parse().unwrap(),
            relative: "0.00002".parse().unwrap(),
        };
        let mut run = run.with_fold(file, tolerances);
        run.venue
            .pages(MAIN, Kind::Fills, &[&page(&[fill(1, 1, 1000)])]);
        run.events_all().await.unwrap();
        run.fold_all().unwrap();

        // A second pass with something new: only the new receipt is read,
        // and the fold is what reading everything again would have said.
        run.clock.advance_secs(60);
        run.venue.pages(
            MAIN,
            Kind::Fills,
            &[&page(&[fill(1, 1, 1000), fill(2, 2, 2000)])],
        );
        run.events_all().await.unwrap();
        let folded = run.fold_all().unwrap().unwrap();

        let everything = crate::ledger::events::read(
            &root,
            "hyperliquid",
            "acct",
            &crate::ledger::fold::FOLD_KINDS,
            run.venue.normaliser(),
            &run.ours(),
        )
        .unwrap();
        // Fills, and no movement that funded them: the report says the
        // movements held do not reach the account's start.
        let mut whole = crate::ledger::fold::fold(&everything, &tolerances);
        whole.conclude(None, crate::ledger::fold::movements_incomplete(Reach::Lost));
        assert_eq!(folded.accounts["acct"], whole);
        assert_eq!(
            run.histories[&Account::new("acct").unwrap()].rows().len(),
            everything.len()
        );
    }

    #[tokio::test]
    async fn an_unreadable_record_leaves_the_account_out_and_the_ledger_running() {
        let dir = tempfile::tempdir().unwrap();
        let (run, root) = ledger(dir.path());
        let file = StatusFile::named(&root.join("status"), "ledger-fold-hyperliquid");
        let mut run = run.with_fold(
            file,
            crate::ledger::fold::Tolerances {
                position: "0".parse().unwrap(),
                relative: "0.00002".parse().unwrap(),
            },
        );
        run.venue
            .pages(MAIN, Kind::Fills, &[&page(&[fill(1, 1, 1000)])]);
        run.events_all().await.unwrap();
        // Truncate every fills segment: a torn file on disk.
        for path in payload_paths(&root, "fills") {
            std::fs::write(&path, b"PAR1").unwrap();
        }
        let report = run
            .fold_all()
            .expect("a torn segment must not stop the ledger")
            .unwrap();
        assert_eq!(report.unread, vec!["acct".to_string()]);
        assert!(!report.accounts.contains_key("acct"));
    }

    #[tokio::test]
    async fn a_record_torn_after_a_good_pass_leaves_the_history_as_it_was() {
        // The record is read as a stream (`bound-ledger-memory`, D6): rows
        // already yielded when a later segment fails must not be merged.
        let dir = tempfile::tempdir().unwrap();
        let (run, root) = ledger(dir.path());
        let file = StatusFile::named(&root.join("status"), "ledger-fold-hyperliquid");
        let mut run = run.with_fold(
            file,
            crate::ledger::fold::Tolerances {
                position: "0".parse().unwrap(),
                relative: "0.00002".parse().unwrap(),
            },
        );
        run.venue
            .pages(MAIN, Kind::Fills, &[&page(&[fill(1, 1, 1000)])]);
        run.events_all().await.unwrap();
        run.fold_all().unwrap().unwrap();
        let main = Account::new("acct").unwrap();
        let before = run.histories[&main].rows().to_vec();
        let kept: std::collections::BTreeSet<_> =
            payload_paths(&root, "fills").into_iter().collect();

        // A second pass records two pages; the later one is torn on disk.
        run.clock.advance_secs(60);
        run.venue.pages(
            MAIN,
            Kind::Fills,
            &[&page(&[fill(2, 2, 2000)]), &page(&[fill(3, 3, 3000)])],
        );
        run.events_all().await.unwrap();
        let mut new: Vec<_> = payload_paths(&root, "fills")
            .into_iter()
            .filter(|p| !kept.contains(p))
            .collect();
        new.sort();
        assert!(!new.is_empty());
        std::fs::write(new.last().unwrap(), b"PAR1").unwrap();

        let report = run.fold_all().unwrap().unwrap();
        assert_eq!(report.unread, vec!["acct".to_string()]);
        assert_eq!(
            run.histories[&main].rows(),
            &before[..],
            "nothing the stream yielded before the tear is merged"
        );
    }

    #[tokio::test]
    async fn a_restart_folds_the_record_to_the_report_it_had_written() {
        // `bound-ledger-memory`, spec: *restart equivalence*. One ledger folds
        // the record pass by pass as it is recorded; a second starts on the
        // same record and folds it once. Settling is decided by the record's
        // own receipts, so both fold the same rows in the same batches.
        let dir = tempfile::tempdir().unwrap();
        let tolerances = crate::ledger::fold::Tolerances {
            position: "0".parse().unwrap(),
            relative: "0.00002".parse().unwrap(),
        };
        let (run, root) = ledger(dir.path());
        let file = StatusFile::named(&root.join("status"), "ledger-fold-hyperliquid");
        let mut run = run.with_fold(file, tolerances);
        run.boot().await.unwrap();
        let mut live = None;
        for pass in 1..=6u64 {
            run.snapshot_all().await.unwrap();
            // A fill a second before now, and one from the pass before:
            // the venue returns its whole window each read.
            let now_ms = run.clock.now_micros() / 1_000;
            run.venue.pages(
                MAIN,
                Kind::Fills,
                &[&page(&[
                    fill(pass, pass, now_ms - 1_000),
                    fill(pass + 100, pass + 100, now_ms - 301_000),
                ])],
            );
            run.events_all().await.unwrap();
            live = run.fold_all().unwrap();
            run.clock.advance_secs(300);
        }
        let live = live.unwrap();
        let main = &live.accounts["acct"];
        assert!(!main.books.is_empty(), "the passes folded fills: {live:?}");
        assert!(
            main.snapshot_agreements as usize + main.snapshot_differences.len() > 0,
            "and checked snapshots against them: {live:?}"
        );

        let (restarted, _) = ledger_from(dir.path(), 1_000_000);
        let file = StatusFile::named(&root.join("status"), "ledger-fold-restarted");
        let mut restarted = restarted.with_fold(file, tolerances);
        restarted.clock.set(run.clock.now_micros());
        let again = restarted.fold_all().unwrap().unwrap();
        assert_eq!(again.accounts, live.accounts);
        assert_eq!(again.unread, live.unread);
    }

    #[tokio::test]
    async fn what_the_ledger_holds_does_not_grow_with_its_records_age() {
        // `bound-ledger-memory`, spec: *memory does not grow with the record's
        // age*. A snapshot every half hour and an events read every pass,
        // for three days: what the history holds after the third day is what
        // it held after the first, while the record has tripled.
        let dir = tempfile::tempdir().unwrap();
        let (run, root) = ledger(dir.path());
        let tape = dir.path().join("ledger-tape");
        let file = StatusFile::named(&root.join("status"), "ledger-fold-hyperliquid");
        let mut run = run
            .with_fold(
                file,
                crate::ledger::fold::Tolerances {
                    position: "0".parse().unwrap(),
                    relative: "0.00002".parse().unwrap(),
                },
            )
            .with_projection(Some(tape.clone()));
        run.boot().await.unwrap();
        let main = Account::new("acct").unwrap();
        let mut held_after = Vec::new();
        for day in 1..=3 {
            for _ in 0..48 {
                run.snapshot_all().await.unwrap();
                run.events_all().await.unwrap();
                run.fold_all().unwrap();
                run.clock.advance_secs(1_800);
            }
            held_after.push((day, run.histories[&main].held()));
        }
        let projected = crate::ledger::project::read(&tape, "hyperliquid", "acct", Kind::Balances)
            .unwrap()
            .unwrap()
            .num_rows();
        assert!(projected >= 3 * 48, "every snapshot projected: {projected}");
        assert!(
            held_after[2].1 <= held_after[0].1 + held_after[0].1 / 10,
            "held after one day and after three: {held_after:?}"
        );
    }

    #[tokio::test]
    async fn two_passes_over_one_record_write_one_report() {
        let dir = tempfile::tempdir().unwrap();
        let (run, root) = ledger(dir.path());
        let file = StatusFile::named(&root.join("status"), "ledger-fold-hyperliquid");
        let mut run = run.with_fold(
            file.clone(),
            crate::ledger::fold::Tolerances {
                position: "0".parse().unwrap(),
                relative: "0.00002".parse().unwrap(),
            },
        );
        run.venue.pages(
            MAIN,
            Kind::Fills,
            &[&page(&[fill(1, 1, 1000)]), &page(&[fill(1, 1, 1000)])],
        );
        run.events_all().await.unwrap();
        let first = run.fold_all().unwrap().unwrap();
        run.events_all().await.unwrap();
        let second = run.fold_all().unwrap().unwrap();
        assert_eq!(
            first.accounts, second.accounts,
            "the same record folds the same"
        );
        let written: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(file.path()).unwrap()).unwrap();
        assert_eq!(written["accounts"]["acct"]["books"][0]["position"], "1");
    }

    #[tokio::test]
    async fn a_full_page_asks_for_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.venue.pages(
            MAIN,
            Kind::Fills,
            &[
                &page(&[fill(1, 1, 1000), fill(2, 2, 2000)]),
                &page(&[fill(2, 2, 2000), fill(3, 3, 3000)]),
                &page(&[fill(3, 3, 3000)]),
            ],
        );
        let pass = run.events_all().await.unwrap();
        assert_eq!(
            run.venue.starts(MAIN, Kind::Fills),
            vec![0, 2_000_000, 3_000_000],
            "each next page from the last one's newest, inclusive"
        );
        assert!(pass.pages >= 3);
        // And the two overlaps are archived twice and read once.
        let fills = read_events(&run, &root, Kind::Fills);
        assert_eq!(fills.len(), 3, "a fill heard twice is one fill");
    }

    #[tokio::test]
    async fn a_fill_heard_twice_is_one_fill() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.venue.pages(
            MAIN,
            Kind::Fills,
            &[&page(&[fill(7, 7, 1000)]), &page(&[fill(7, 7, 1000)])],
        );
        run.events_all().await.unwrap();
        run.events_all().await.unwrap();
        let archived = payloads(&root, "fills").len();
        assert!(archived >= 2, "both pages archived");
        assert_eq!(read_events(&run, &root, Kind::Fills).len(), 1);
    }

    #[tokio::test]
    async fn a_self_trade_is_two_fills() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.venue.pages(
            MAIN,
            Kind::Fills,
            &[&page(&[fill(9, 1, 1000), fill(9, 2, 1000)])],
        );
        run.events_all().await.unwrap();
        assert_eq!(
            read_events(&run, &root, Kind::Fills).len(),
            2,
            "one trade id, two orders"
        );
    }

    #[tokio::test]
    async fn a_restart_resumes_from_the_record() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (mut run, _) = ledger(dir.path());
            run.venue
                .pages(MAIN, Kind::Fills, &[&page(&[fill(1, 1, 1000)])]);
            run.events_all().await.unwrap();
        }
        let (mut run, _) = ledger(dir.path());
        run.events_all().await.unwrap();
        assert_eq!(
            run.venue.starts(MAIN, Kind::Fills),
            vec![1_000_000],
            "from the newest recorded, with no state but the record"
        );
    }

    #[tokio::test]
    async fn a_page_that_does_not_advance_stops_by_name() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _) = ledger(dir.path());
        let stuck = page(&[fill(1, 1, 1000), fill(2, 2, 1000)]);
        run.venue
            .pages(MAIN, Kind::Fills, &[&stuck, &stuck, &stuck]);
        let pass = run.events_all().await.unwrap();
        assert_eq!(pass.stalled, 1);
        assert_eq!(run.venue.starts(MAIN, Kind::Fills), vec![0, 1_000_000]);
        let status = &run.status().accounts["acct"].events["fills"];
        assert_eq!(status.stalled_at_micros, Some(1_000_000));
    }

    #[tokio::test]
    async fn fills_that_left_the_window_are_a_gap() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.venue.pages(
            MAIN,
            Kind::Fills,
            &[
                &page(&[fill(1, 1, 1000)]),
                // After a break: a full page that starts after our newest.
                &page(&[fill(5, 5, 5000), fill(6, 6, 6000)]),
            ],
        );
        run.events_all().await.unwrap();
        let pass = run.events_all().await.unwrap();
        assert_eq!(pass.gaps, 1);
        let gap = gaps(&root)
            .into_iter()
            .find(|g| g.cause == GapCause::BeyondReach)
            .unwrap();
        assert_eq!(gap.series, Series::Fills);
        assert_eq!((gap.from_micros, gap.to_micros), (1_000_000, 5_000_000));
        assert!(
            reach_rows(&root)
                .iter()
                .any(|r| r.kind == Kind::Fills && r.reach == Reach::Lost)
        );
    }

    #[tokio::test]
    async fn a_quiet_account_is_not_a_gap() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.venue
            .pages(MAIN, Kind::Fills, &[&page(&[fill(1, 1, 1000)])]);
        run.events_all().await.unwrap();
        run.events_all().await.unwrap();
        assert!(gaps(&root).is_empty());
    }

    #[tokio::test]
    async fn fills_that_start_after_a_funding_payment_are_recorded_lost() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.venue
            .pages(MAIN, Kind::FundingPayments, &[&page(&[funding(500)])]);
        run.venue
            .pages(MAIN, Kind::Fills, &[&page(&[fill(1, 1, 1000)])]);
        run.events_all().await.unwrap();
        let fills = reach_rows(&root)
            .into_iter()
            .find(|r| r.kind == Kind::Fills)
            .unwrap();
        assert_eq!(fills.reach, Reach::Lost);
        assert_eq!(fills.earliest_micros, Some(1_000_000));
        // Recorded once: a second pass adds no reach row.
        run.events_all().await.unwrap();
        assert_eq!(
            reach_rows(&root)
                .iter()
                .filter(|r| r.kind == Kind::Fills)
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn a_history_with_nothing_against_it_is_recorded_consistent() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.venue
            .pages(MAIN, Kind::FundingPayments, &[&page(&[funding(2000)])]);
        run.venue
            .pages(MAIN, Kind::Fills, &[&page(&[fill(1, 1, 1000)])]);
        run.events_all().await.unwrap();
        let fills = reach_rows(&root)
            .into_iter()
            .find(|r| r.kind == Kind::Fills)
            .unwrap();
        assert_eq!(fills.reach, Reach::Consistent);
    }

    #[tokio::test]
    async fn a_transfer_to_a_bound_sub_account_names_its_alias() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        *run.venue.listing.lock().unwrap() = Ok(Scripted::listing_of(&[(SUB_A, "arb")]));
        run.boot().await.unwrap();
        let transfer = format!(
            r#"[{{"time":1000,"hash":"0xh","delta":{{"type":"subAccountTransfer","usdc":"5.0","user":"{MAIN}","destination":"{SUB_A}"}}}}]"#
        );
        run.venue.pages(MAIN, Kind::LedgerUpdates, &[&transfer]);
        run.events_all().await.unwrap();
        let rows = read_events(&run, &root, Kind::LedgerUpdates);
        let Event::LedgerUpdate(u) = &rows[0].event else {
            panic!()
        };
        assert_eq!(
            u.counterparty,
            Some(galata_wire::Counterparty::Account(
                Account::new("acct_s1").unwrap()
            ))
        );
        assert_eq!(
            u.effect,
            Effect::Known(vec![galata_wire::DexEffect {
                dex: None,
                usdc: "-5.0".parse().unwrap(),
            }])
        );
    }

    #[tokio::test]
    async fn an_unknown_ledger_update_type_is_named_on_the_status_surface() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _) = ledger(dir.path());
        run.venue.pages(
            MAIN,
            Kind::LedgerUpdates,
            &[r#"[{"time":1000,"hash":"0xh","delta":{"type":"somethingNew","usdc":"1.0"}}]"#],
        );
        run.events_all().await.unwrap();
        let status = &run.status().accounts["acct"].events["ledger_updates"];
        assert!(status.unknown_types.contains("somethingNew"));
    }

    struct Env;
    impl SecretSource for Env {
        fn secret(&self, name: &str) -> Result<Secret, crate::config::ConfigError> {
            Ok(Secret::new(match name {
                "KEY" => "deployment-key",
                _ => MAIN,
            }))
        }
    }

    const SECOND: i64 = 1_000_000;
    const T0: i64 = 1_790_332_213 * SECOND;

    fn ledger(root: &std::path::Path) -> (LedgerRun<Scripted, TestClock>, std::path::PathBuf) {
        ledger_from(root, 0)
    }

    /// As [`ledger`], its record numbered from `first`: what a restart over
    /// the same record is, since production seeds the number from the clock.
    fn ledger_from(
        root: &std::path::Path,
        first: u64,
    ) -> (LedgerRun<Scripted, TestClock>, std::path::PathBuf) {
        let config = crate::config::Ledger {
            root: root.to_path_buf(),
            tape: None,
            snapshot_secs: 10,
            discover_secs: 600,
            events_secs: Some(300),
            fold_position_tolerance: Some(0.0),
            fold_relative_tolerance: Some(0.00002),
            settle_secs: None,
            ledger_share: 0.25,
            fingerprint_key_var: "KEY".into(),
            account: [(
                "acct".to_string(),
                crate::config::LedgerAccount {
                    venue: "hyperliquid".into(),
                    address_var: "MAIN".into(),
                    dexes: vec![String::new(), "xyz".into()],
                    address: None,
                    session_key_var: None,
                    session_key_warn_days: None,
                    market: None,
                },
            )]
            .into(),
        };
        let (key, masters) = crate::ledger::resolve(&config, "hyperliquid", &Env).unwrap();
        let bindings = Bindings::read(root, "hyperliquid").unwrap();
        let run = LedgerRun::new(
            Scripted::new(),
            TestClock::at(T0),
            Archive::open(root).from_seq(first),
            Box::new(NullSink),
            key,
            Cadences {
                snapshot_micros: 10 * SECOND,
                discover_micros: 600 * SECOND,
                events_micros: 300 * SECOND,
                page_pause_micros: 0,
            },
            masters,
            bindings,
        );
        (run, root.to_path_buf())
    }

    fn payloads(root: &std::path::Path, kind: &str) -> Vec<Payload> {
        crate::replay::read_all(root)
            .unwrap()
            .into_iter()
            .map(|r| r.payload().clone())
            .filter(|p| p.kind == kind)
            .collect()
    }

    fn payload_paths(root: &std::path::Path, kind: &str) -> Vec<std::path::PathBuf> {
        fn walk(
            dir: &std::path::Path,
            inside: bool,
            kind: &str,
            out: &mut Vec<std::path::PathBuf>,
        ) {
            for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                let path = entry.path();
                let name = entry.file_name().to_string_lossy().to_string();
                if path.is_dir() {
                    walk(&path, inside || name == format!("kind={kind}"), kind, out);
                } else if inside && name.ends_with(".parquet") {
                    out.push(path);
                }
            }
        }
        let mut out = Vec::new();
        walk(root, false, kind, &mut out);
        assert!(
            !out.is_empty(),
            "no {kind} segments under {}",
            root.display()
        );
        out
    }

    fn gaps(root: &std::path::Path) -> Vec<Gap> {
        payloads(root, "gaps")
            .iter()
            .filter_map(|p| crate::ingest::generated_envelope(&p.payload).ok())
            .filter_map(|e| match e.event {
                Event::Gap(g) => Some(g),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn two_declared_dexes_give_two_margin_rows_per_cadence() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        let pass = run.snapshot_all().await.unwrap();
        assert_eq!(pass.answered, 2);
        let snapshots: Vec<Payload> = payloads(&root, "margin")
            .into_iter()
            .filter(|p| p.channel == hl::SNAPSHOT_CHANNEL)
            .collect();
        assert_eq!(snapshots.len(), 2);
        let dexes: BTreeSet<String> = snapshots
            .iter()
            .flat_map(|p| {
                hl::snapshot_rows(
                    &run.venue.venue,
                    &Account::new("acct").unwrap(),
                    0,
                    &p.payload,
                )
                .unwrap()
            })
            .filter_map(|e| match e.event {
                Event::Margin(m) => Some(m.dex.unwrap_or_default()),
                _ => None,
            })
            .collect();
        assert_eq!(dexes, ["".to_string(), "xyz".to_string()].into());
    }

    #[tokio::test]
    async fn ten_identical_answers_are_ten_archived_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        for _ in 0..10 {
            run.snapshot_all().await.unwrap();
            run.clock.advance_secs(10);
        }
        let snapshots = payloads(&root, "margin")
            .into_iter()
            .filter(|p| p.channel == hl::SNAPSHOT_CHANNEL)
            .count();
        assert_eq!(
            snapshots, 20,
            "ten passes over two dexes, every one archived"
        );
    }

    #[tokio::test]
    async fn an_unreachable_venue_gaps_every_polled_account_one_cadence_wide() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        run.snapshot_all().await.unwrap();
        run.clock.advance_secs(10);
        *run.venue.snapshot.lock().unwrap() = Err(Refusal::Unreachable);
        let pass = run.snapshot_all().await.unwrap();
        assert_eq!(pass.gaps, 2, "one per (account, dex)");
        let gaps = gaps(&root);
        assert_eq!(gaps.len(), 2);
        for gap in gaps {
            assert_eq!(gap.series, Series::Margin);
            assert_eq!(gap.cause, GapCause::PollFailed);
            assert_eq!(
                gap.to_micros - gap.from_micros,
                10 * SECOND,
                "the first miss is one cadence wide"
            );
        }
    }

    #[tokio::test]
    async fn a_gap_names_its_dex() {
        // Found by the outage test (measured.md, 2026-09-25): the two gaps of
        // one missed pass were the main dex's and xyz's, and nothing in the
        // record told them apart.
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        run.snapshot_all().await.unwrap();
        run.clock.advance_secs(10);
        *run.venue.snapshot.lock().unwrap() = Err(Refusal::Unreachable);
        run.snapshot_all().await.unwrap();
        let dexes: BTreeSet<Option<String>> = gaps(&root).into_iter().map(|g| g.dex).collect();
        assert_eq!(
            dexes,
            [None, Some("xyz".to_string())].into(),
            "one gap per dex, each named"
        );
    }

    #[tokio::test]
    async fn consecutive_misses_nest_from_the_last_answer() {
        // The poll lane's specified behaviour (`poll-source`): each missed
        // pass records a gap from the last answer to now, so consecutive
        // misses NEST, and a reader must take their union, never their sum.
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        run.snapshot_all().await.unwrap();
        *run.venue.snapshot.lock().unwrap() = Err(Refusal::Unreachable);
        for _ in 0..3 {
            run.clock.advance_secs(10);
            run.snapshot_all().await.unwrap();
        }
        let main: Vec<Gap> = gaps(&root)
            .into_iter()
            .filter(|g| g.dex.is_none())
            .collect();
        let widths: Vec<i64> = main
            .iter()
            .map(|g| (g.to_micros - g.from_micros) / SECOND)
            .collect();
        assert_eq!(widths, vec![10, 20, 30]);
        assert!(
            main.iter().all(|g| g.from_micros == T0),
            "every one from the last answer"
        );
    }

    /// The rows a recorded account-wide payload normalises to.
    fn wide_rows(run: &LedgerRun<Scripted, TestClock>, payload: &Payload) -> Vec<Envelope> {
        run.venue.normaliser().normalise(payload).unwrap()
    }

    #[tokio::test]
    async fn two_accounts_give_two_balance_and_two_borrow_lend_answers_per_cadence() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        *run.venue.listing.lock().unwrap() = Ok(Scripted::listing_of(&[(SUB_A, "a")]));
        run.boot().await.unwrap();
        let pass = run.snapshot_all().await.unwrap();
        assert_eq!(pass.answered, 4, "two accounts on two dexes");
        assert_eq!(
            pass.wide_answered, 6,
            "three reads for each of two accounts"
        );

        // Account-wide: each account asked once per read, never per dex.
        let asked = run.venue.wide_asked.lock().unwrap().clone();
        for address in [MAIN, SUB_A] {
            for ask in [Ask::Balances, Ask::BorrowLend] {
                let n = asked
                    .iter()
                    .filter(|(a, k)| a == address && *k == ask)
                    .count();
                assert_eq!(n, 1, "{ask:?} once for one account");
            }
        }
        let balances = payloads(&root, "balances");
        let lends = payloads(&root, "borrow_lend");
        assert_eq!(balances.len(), 2);
        assert_eq!(lends.len(), 2);
        let accounts: BTreeSet<String> = balances
            .iter()
            .map(|p| match &p.address {
                PayloadAddress::Account(a) => a.account.clone(),
                _ => panic!("not addressed to an account"),
            })
            .collect();
        assert_eq!(accounts.len(), 2, "one each, under each account's alias");

        // Archived with the names the reference gave, and read back into rows.
        let rows = wide_rows(&run, &balances[0]);
        let coins = rows
            .iter()
            .filter(|e| matches!(e.event, Event::Balance(_)))
            .count();
        assert_eq!(coins, 8, "a row per coin held");
        assert!(rows.iter().any(|e| matches!(
            &e.event,
            Event::TokenMargin(t) if t.token_index == 150 && t.token.as_deref() == Some("HYPE")
        )));
        let rows = wide_rows(&run, &lends[0]);
        assert!(rows.iter().any(|e| matches!(
            &e.event,
            Event::BorrowLend(b) if b.token.as_deref() == Some("USDT0")
        )));

        // Ten seconds on, a second pass: the same again.
        run.clock.advance_secs(10);
        let pass = run.snapshot_all().await.unwrap();
        assert_eq!(pass.wide_answered, 6);
        assert_eq!(payloads(&root, "balances").len(), 4);
        assert_eq!(payloads(&root, "borrow_lend").len(), 4);
    }

    #[tokio::test]
    async fn a_failed_borrow_lend_read_is_its_own_gap_and_keeps_the_spot_rows() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        run.snapshot_all().await.unwrap();
        run.clock.advance_secs(10);
        *run.venue.borrow_lend.lock().unwrap() = Err(Refusal::Unreachable);
        let pass = run.snapshot_all().await.unwrap();
        assert_eq!(pass.wide_answered, 2, "the spot and open-orders reads");
        assert_eq!(pass.wide_missed, 1, "the borrow and lend read");
        assert_eq!(pass.gaps, 1);

        let gaps = gaps(&root);
        assert_eq!(gaps.len(), 1);
        assert_eq!(
            gaps[0].series,
            Series::BorrowLend,
            "named for what was not read"
        );
        assert_eq!(gaps[0].dex, None, "account-wide: no dex");
        assert_eq!(gaps[0].cause, GapCause::PollFailed);
        assert_eq!(gaps[0].to_micros - gaps[0].from_micros, 10 * SECOND);

        // The spot rows of the failed pass are recorded; no borrow and lend
        // answer stands in for the missed one.
        assert_eq!(payloads(&root, "balances").len(), 2);
        assert_eq!(payloads(&root, "borrow_lend").len(), 1);
        // And the snapshots of the pass are untouched by it.
        let snapshots = payloads(&root, "margin")
            .into_iter()
            .filter(|p| p.channel == hl::SNAPSHOT_CHANNEL)
            .count();
        assert_eq!(snapshots, 4);
    }

    #[tokio::test]
    async fn a_reader_takes_an_accounts_newest_balances_and_their_time() {
        let dir = tempfile::tempdir().unwrap();
        let (run, _root) = ledger(dir.path());
        let tape = dir.path().join("ledger-tape");
        std::fs::create_dir(&tape).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tape, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let file = StatusFile::named(&dir.path().join("status"), "ledger-fold-hyperliquid");
        let mut run = run
            .with_fold(
                file,
                crate::ledger::fold::Tolerances {
                    position: "0".parse().unwrap(),
                    relative: "0.00002".parse().unwrap(),
                },
            )
            .with_projection(Some(tape.clone()));
        run.boot().await.unwrap();
        // Two reads, ten seconds apart, the venue saying the same both times:
        // two statements, not one.
        run.snapshot_all().await.unwrap();
        let first = run.clock.now_micros();
        run.clock.advance_secs(10);
        run.snapshot_all().await.unwrap();
        let second = run.clock.now_micros();
        run.fold_all().unwrap();

        // State is appended as segments (`bound-ledger-memory`): read
        // through the projection's reader, not one file.
        let all = crate::ledger::project::read(&tape, "hyperliquid", "acct", Kind::Balances)
            .unwrap()
            .unwrap()
            .num_rows();
        assert_eq!(all, 16, "eight coins, read twice, both kept");

        let newest = |kind| {
            crate::ledger::project::newest(&tape, "hyperliquid", "acct", kind)
                .unwrap()
                .unwrap()
        };
        let (at, rows) = newest(Kind::Balances);
        assert_eq!(at, second, "the second read's time");
        assert_ne!(at, first);
        assert_eq!(
            rows.num_rows(),
            8,
            "the second read's coins, none of the first's"
        );
        let (at, rows) = newest(Kind::PortfolioMargin);
        assert_eq!((at, rows.num_rows()), (second, 1));
        let (at, rows) = newest(Kind::LendHealth);
        assert_eq!((at, rows.num_rows()), (second, 1));
        let (_, rows) = newest(Kind::TokenMargin);
        assert_eq!(rows.num_rows(), 5);
        // A kind with no rows has no newest.
        assert!(
            crate::ledger::project::newest(&tape, "hyperliquid", "acct", Kind::Fills)
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_missed_spot_read_records_no_earlier_balance_again() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        run.snapshot_all().await.unwrap();
        *run.venue.balances.lock().unwrap() = Err(Refusal::Unreachable);
        for _ in 0..2 {
            run.clock.advance_secs(10);
            run.snapshot_all().await.unwrap();
        }
        assert_eq!(payloads(&root, "balances").len(), 1, "only the one answer");
        let widths: Vec<i64> = gaps(&root)
            .into_iter()
            .filter(|g| g.series == Series::Balances)
            .map(|g| (g.to_micros - g.from_micros) / SECOND)
            .collect();
        assert_eq!(
            widths,
            vec![10, 20],
            "nested from the last answer, as snapshots are"
        );
    }

    /// One resting order with `frontendOpenOrders`' row shape: the scrubbed
    /// history's first open order (measured 2026-11-27).
    fn resting_orders() -> Vec<u8> {
        let rows: Vec<serde_json::Value> = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/hyperliquid/ledger-historical-orders.json"
        ))
        .unwrap();
        let open = rows.iter().find(|r| r["status"] == "open").unwrap();
        serde_json::to_vec(&[open["order"].clone()]).unwrap()
    }

    #[tokio::test]
    async fn a_missed_open_orders_read_is_a_gap_and_no_empty_set() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        run.snapshot_all().await.unwrap();
        run.clock.advance_secs(10);
        *run.venue.open_orders.lock().unwrap() = Err(Refusal::Unreachable);
        let pass = run.snapshot_all().await.unwrap();
        assert_eq!(pass.wide_missed, 1, "the open-orders read");

        // Only the first pass's set: nothing stands in for the missed one.
        let sets = payloads(&root, "orders");
        assert_eq!(sets.len(), 1);
        assert_eq!(sets[0].channel, hl::OPEN_ORDERS_CHANNEL);
        let gaps: Vec<Gap> = gaps(&root)
            .into_iter()
            .filter(|g| g.series == Series::Orders)
            .collect();
        assert_eq!(gaps.len(), 1);
        assert_eq!(gaps[0].dex, None, "the account's set, every dex in it");
        assert_eq!(gaps[0].cause, GapCause::PollFailed);
        assert_eq!(gaps[0].to_micros - gaps[0].from_micros, 10 * SECOND);
    }

    #[tokio::test]
    async fn one_dex_that_does_not_answer_leaves_no_set() {
        // The set is every declared dex's, or none: the account in this
        // ledger is declared on the main dex and `xyz`, and `xyz` refuses
        // while the main dex states a resting order.
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        *run.venue.open_orders.lock().unwrap() = Ok(resting_orders());
        run.venue
            .open_orders_on
            .lock()
            .unwrap()
            .insert("xyz".into(), Err(Refusal::Throttled));
        run.snapshot_all().await.unwrap();
        assert!(
            payloads(&root, "orders").is_empty(),
            "no set holding the main dex's order alone"
        );
    }

    /// A ledger that folds and projects, and where it projects to.
    fn projecting(
        dir: &std::path::Path,
    ) -> (
        LedgerRun<Scripted, TestClock>,
        std::path::PathBuf,
        std::path::PathBuf,
    ) {
        let (run, root) = ledger(dir);
        let tape = dir.join("ledger-tape");
        std::fs::create_dir(&tape).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tape, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let file = StatusFile::named(&dir.join("status"), "ledger-fold-hyperliquid");
        let run = run
            .with_fold(
                file,
                crate::ledger::fold::Tolerances {
                    position: "0".parse().unwrap(),
                    relative: "0.00002".parse().unwrap(),
                },
            )
            .with_projection(Some(tape.clone()));
        (run, root, tape)
    }

    /// How many rows the main account's projection holds of a kind.
    fn projected_rows(tape: &std::path::Path, kind: Kind) -> usize {
        let path = crate::ledger::project::path_of(tape, "hyperliquid", "acct", kind);
        galata_segments::read_segment(&path)
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum()
    }

    const HISTORICAL_ORDERS: &[u8] =
        include_bytes!("../../tests/fixtures/hyperliquid/ledger-historical-orders.json");
    const PORTFOLIO: &[u8] =
        include_bytes!("../../tests/fixtures/hyperliquid/ledger-portfolio.json");

    #[tokio::test]
    async fn a_second_read_of_the_same_order_history_adds_no_row() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root, tape) = projecting(dir.path());
        *run.venue.order_history.lock().unwrap() = Ok(HISTORICAL_ORDERS.to_vec());
        run.boot().await.unwrap();
        let first = run.events_all().await.unwrap();
        assert_eq!(first.reads, 2, "the history and the portfolio");
        run.clock.advance_secs(300);
        run.events_all().await.unwrap();
        run.fold_all().unwrap();

        // Both reads are in the record: the first answer verbatim, the second
        // as the empty list, since it stated nothing the first had not. Each
        // update is one row.
        let main_history = order_histories(&root);
        assert_eq!(main_history.len(), 2);
        assert_eq!(main_history[0].1, HISTORICAL_ORDERS);
        assert_eq!(main_history[1].1, b"[]");
        let stated: Vec<serde_json::Value> = serde_json::from_slice(HISTORICAL_ORDERS).unwrap();
        assert_eq!(projected_rows(&tape, Kind::OrderUpdates), stated.len());
    }

    /// The main account's archived order-history answers, oldest first, each
    /// with when it was received.
    fn order_histories(root: &std::path::Path) -> Vec<(i64, Vec<u8>)> {
        payloads(root, "order_updates")
            .into_iter()
            .filter(|p| p.channel == hl::ORDER_HISTORY_CHANNEL)
            .filter(|p| matches!(&p.address, PayloadAddress::Account(a) if a.account == "acct"))
            .map(|p| (p.recv_micros, p.payload))
            .collect()
    }

    /// One order as the venue states it in its history, as compact as the
    /// venue writes it: `size` is the part of it that changes while its
    /// number, status and time do not.
    fn stated(oid: u64, status: &str, size: &str) -> String {
        let at = 1_790_370_000_000 + oid as i64;
        format!(
            r#"{{"order":{{"children":[],"cloid":null,"coin":"TKNA","isPositionTpsl":false,"isTrigger":false,"limitPx":"343.024","oid":{oid},"orderType":"Limit","origSz":"2.0","reduceOnly":false,"side":"A","sz":"{size}","tif":"Gtc","timestamp":{},"triggerCondition":"N/A","triggerPx":"0.0"}},"status":"{status}","statusTimestamp":{at}}}"#,
            at - 5
        )
    }

    fn history_of(orders: &[String]) -> Vec<u8> {
        format!("[{}]", orders.join(",")).into_bytes()
    }

    /// The main account, as the loop polls it.
    fn main_account(run: &LedgerRun<Scripted, TestClock>) -> ResolvedAccount {
        run.polled()
            .into_iter()
            .find(|a| a.alias.as_str() == "acct")
            .unwrap()
    }

    #[tokio::test]
    async fn of_two_thousand_orders_stated_again_only_the_three_new_are_archived() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        // Newest first and capped at two thousand, as the venue answers.
        let orders: Vec<String> = (0..2_003).rev().map(|o| stated(o, "open", "2.0")).collect();
        let first = history_of(&orders[3..]);
        let second = history_of(&orders[..2_000]);
        *run.venue.order_history.lock().unwrap() = Ok(first.clone());
        run.boot().await.unwrap();
        run.events_all().await.unwrap();
        run.clock.advance_secs(300);
        *run.venue.order_history.lock().unwrap() = Ok(second.clone());
        run.events_all().await.unwrap();

        let archived = order_histories(&root);
        assert_eq!(archived.len(), 2);
        assert!(archived[0].1 == first, "the first answer of a run, whole");
        assert_eq!(
            String::from_utf8(archived[1].1.clone()).unwrap(),
            String::from_utf8(history_of(&orders[..3])).unwrap(),
            "the three it had not stated, as the venue wrote them"
        );
        assert!(archived[1].1.len() * 500 < second.len());
    }

    #[tokio::test]
    async fn an_order_stated_again_with_a_change_is_archived_again() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        let before = [stated(2, "open", "2.0"), stated(1, "open", "2.0")];
        // The same order, status and time; what is left of it differs.
        let after = [stated(2, "open", "0.5"), stated(1, "open", "2.0")];
        *run.venue.order_history.lock().unwrap() = Ok(history_of(&before));
        run.boot().await.unwrap();
        run.events_all().await.unwrap();
        run.clock.advance_secs(300);
        *run.venue.order_history.lock().unwrap() = Ok(history_of(&after));
        run.events_all().await.unwrap();

        let archived = order_histories(&root);
        assert_eq!(archived[1].1, history_of(&after[..1]));
        // And what is read back of it is still the row first archived.
        run.fold_all().unwrap();
        let rows = crate::ledger::events::read(
            &root,
            "hyperliquid",
            "acct",
            &[Kind::OrderUpdates],
            run.venue.normaliser(),
            &run.ours(),
        )
        .unwrap();
        assert_eq!(rows.len(), 2, "one row an identity");
    }

    #[tokio::test]
    async fn the_first_answer_after_a_start_is_archived_whole() {
        let dir = tempfile::tempdir().unwrap();
        let orders = [stated(2, "open", "2.0"), stated(1, "open", "2.0")];
        {
            let (mut run, _) = ledger(dir.path());
            *run.venue.order_history.lock().unwrap() = Ok(history_of(&orders));
            run.boot().await.unwrap();
            run.events_all().await.unwrap();
        }
        // A restart over the same record holds nothing to compare with.
        let (mut run, root) = ledger_from(dir.path(), 1_000);
        run.clock.advance_secs(600);
        *run.venue.order_history.lock().unwrap() = Ok(history_of(&orders));
        run.boot().await.unwrap();
        run.events_all().await.unwrap();
        run.clock.advance_secs(300);
        run.events_all().await.unwrap();

        let archived: Vec<Vec<u8>> = order_histories(&root).into_iter().map(|a| a.1).collect();
        assert_eq!(
            archived,
            [history_of(&orders), history_of(&orders), b"[]".to_vec()]
        );
    }

    #[tokio::test]
    async fn an_answer_the_record_did_not_take_is_not_what_the_next_is_compared_with() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        let orders: Vec<String> = (0..5).rev().map(|o| stated(o, "open", "2.0")).collect();
        *run.venue.order_history.lock().unwrap() = Ok(history_of(&orders[2..]));
        run.boot().await.unwrap();
        run.events_all().await.unwrap();
        let asks = run.venue.history_asks_on_change();
        let account = main_account(&run);

        // The record cannot be written to: a file stands where the day's
        // partition of order updates would be made.
        let day = payload_paths(&root, "order_updates")[0]
            .parent()
            .unwrap()
            .to_path_buf();
        let aside = day.with_file_name("aside");
        run.clock.advance_secs(86_400);
        let tomorrow = day.with_file_name(format!(
            "date={}",
            crate::calendar::date_of(run.clock.now_micros())
        ));
        std::fs::write(&tomorrow, b"in the way").unwrap();
        *run.venue.order_history.lock().unwrap() = Ok(history_of(&orders[1..]));
        let refused = run
            .history_reads(&account, asks, &mut EventsPass::default())
            .await;
        assert!(refused.is_err(), "the record refused the answer");
        std::fs::remove_file(&tomorrow).unwrap();
        let _ = aside;

        // The next answer states one order more. It is compared with the
        // last answer the record took, so both it had not taken are archived.
        run.clock.advance_secs(300);
        *run.venue.order_history.lock().unwrap() = Ok(history_of(&orders));
        run.history_reads(&account, asks, &mut EventsPass::default())
            .await
            .unwrap();
        let archived = order_histories(&root);
        assert_eq!(
            archived.last().unwrap().1,
            history_of(&orders[..2]),
            "compared with the answer archived, not the one refused"
        );
    }

    #[tokio::test]
    async fn an_answer_that_adds_nothing_still_counts_as_a_read_and_a_refused_one_is_a_gap() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root, _tape) = projecting(dir.path());
        let orders = [stated(2, "open", "2.0"), stated(1, "open", "2.0")];
        *run.venue.order_history.lock().unwrap() = Ok(history_of(&orders));
        run.boot().await.unwrap();
        run.events_all().await.unwrap();
        let first = run.clock.now_micros();

        // The same answer five minutes on: archived as the empty list.
        run.clock.advance_secs(300);
        let second = run.clock.now_micros();
        let pass = run.events_all().await.unwrap();
        assert_eq!(pass.reads, 2, "the history and the portfolio, both read");
        assert_eq!(order_histories(&root)[1], (second, b"[]".to_vec()));
        // The status says when it was read.
        assert_eq!(
            run.status.accounts["acct"].account_wide_micros["order_updates"],
            second
        );
        // The channel's read time, as the record gives it back, has moved.
        run.fold_all().unwrap();
        let history = run.histories.get(&main_account(&run).alias).unwrap();
        assert!(first < second);
        assert_eq!(history.read_at(hl::ORDER_HISTORY_CHANNEL), Some(second));
        // And the read's cadence has not missed: no gap is recorded.
        assert!(gaps(&root).iter().all(|g| g.series != Series::OrderUpdates));

        // A read the venue refuses archives nothing and, once it has been
        // missing for its cadence, is a gap. The answer after it is still
        // compared with the last one archived.
        run.clock.advance_secs(300);
        *run.venue.order_history.lock().unwrap() = Err(Refusal::Unreachable);
        run.events_all().await.unwrap();
        assert_eq!(order_histories(&root).len(), 2);
        assert_eq!(
            gaps(&root)
                .iter()
                .filter(|g| g.series == Series::OrderUpdates)
                .count(),
            1
        );
        run.clock.advance_secs(300);
        *run.venue.order_history.lock().unwrap() = Ok(history_of(&orders));
        run.events_all().await.unwrap();
        assert_eq!(order_histories(&root)[2].1, b"[]");
    }

    #[tokio::test]
    async fn a_streamed_change_asks_for_the_order_history_alone() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        run.events_all().await.unwrap();
        let histories = |run: &LedgerRun<Scripted, TestClock>| -> (usize, usize) {
            let asked = run.venue.wide_asked.lock().unwrap();
            (
                asked.iter().filter(|a| a.1 == Ask::OrderHistory).count(),
                asked.iter().filter(|a| a.1 == Ask::Portfolio).count(),
            )
        };
        let accounts = run.polled().len();
        assert_eq!(
            histories(&run),
            (accounts, accounts),
            "an events pass asks both of every account"
        );

        let now = run.clock.now_micros();
        let waiting = || Due {
            snapshot: i64::MAX,
            events: i64::MAX,
            discovery: i64::MAX,
            connect: i64::MAX,
            keepalive: i64::MAX,
            publish: i64::MAX,
            compact: i64::MAX,
            history: None,
            history_ran: i64::MIN / 2,
            snapshot_ran: i64::MIN / 2,
        };
        let fill = format!(
            r#"{{"channel":"userFills","data":{{"user":"{MAIN}","fills":[{}]}}}}"#,
            fill_row(1)
        );
        let change = br#"{"channel":"orderUpdates","data":[]}"#.to_vec();
        for frame in [fill.into_bytes(), change] {
            let mut due = waiting();
            run.on_frame(&frame, &mut due).unwrap();
            assert_eq!(due.history, Some(now), "the frame asks for a history read");
            let before = histories(&run);
            run.history_now().await.unwrap();
            assert_eq!(
                histories(&run),
                (before.0 + accounts, before.1),
                "the order history of every account, and no portfolio"
            );
        }

        // The events pass still asks both.
        run.clock.advance_secs(300);
        let before = histories(&run);
        run.events_all().await.unwrap();
        assert_eq!(histories(&run), (before.0 + accounts, before.1 + accounts));
        let _ = root;
    }

    #[tokio::test]
    async fn a_record_without_repeats_reads_back_and_publishes_what_a_whole_one_does() {
        // The fixture's orders arriving, changing and leaving a window capped
        // at five, read every five minutes and three times in a burst: one
        // ledger archives each answer whole, as before, the other without
        // what the last answer stated.
        let fixture = hl::order_history_elements(HISTORICAL_ORDERS).unwrap();
        let orders: Vec<String> = fixture
            .iter()
            .rev()
            .map(|e| String::from_utf8(e.to_vec()).unwrap())
            .collect();
        assert!(orders.len() >= 8, "{} orders in the fixture", orders.len());
        let mut answers: Vec<Vec<u8>> = Vec::new();
        for newest in 1..=orders.len() {
            let oldest = newest.saturating_sub(5);
            let window: Vec<String> = orders[oldest..newest].iter().rev().cloned().collect();
            // Stated three times over, and once with an order's text changed
            // under the same number, status and time.
            answers.push(history_of(&window));
            answers.push(history_of(&window));
            let mut changed = window.clone();
            changed[0] = changed[0].replacen("\"sz\":", "\"sz\" :", 1);
            answers.push(history_of(&changed));
        }

        let mut rows = Vec::new();
        let mut published = Vec::new();
        let mut sizes = Vec::new();
        for whole in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let bus = Recorded::default();
            let (run, root, tape) = projecting(dir.path());
            let mut run = run.with_publication(Box::new(bus.clone()));
            *run.venue.lists_whole.lock().unwrap() = whole;
            run.publish().await.unwrap();
            run.boot().await.unwrap();
            for answer in &answers {
                *run.venue.order_history.lock().unwrap() = Ok(answer.clone());
                run.events_all().await.unwrap();
                run.fold_all().unwrap();
                run.publish().await.unwrap();
                run.clock.advance_secs(300);
            }
            let read = crate::ledger::events::read(
                &root,
                "hyperliquid",
                "acct",
                &[Kind::OrderUpdates],
                run.venue.normaliser(),
                &run.ours(),
            )
            .unwrap();
            assert!(!read.is_empty());
            rows.push((
                read,
                galata_segments::read_segment(&crate::ledger::project::path_of(
                    &tape,
                    "hyperliquid",
                    "acct",
                    Kind::OrderUpdates,
                ))
                .unwrap(),
            ));
            let ids: Vec<String> = bus
                .ids()
                .into_iter()
                .filter(|i| i.contains(":order_updates:"))
                .collect();
            assert!(!ids.is_empty());
            published.push(ids);
            sizes.push(
                order_histories(&root)
                    .iter()
                    .map(|a| a.1.len())
                    .sum::<usize>(),
            );
        }
        assert!(rows[0].0 == rows[1].0, "the same order updates read back");
        assert!(rows[0].1 == rows[1].1, "the same rows projected");
        assert_eq!(published[0], published[1], "the same events published");
        assert!(
            sizes[1] * 3 < sizes[0],
            "{} bytes without repeats, {} whole",
            sizes[1],
            sizes[0]
        );
    }

    #[tokio::test]
    async fn a_new_pnl_point_is_the_only_one_added() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _root, tape) = projecting(dir.path());
        *run.venue.portfolio.lock().unwrap() = Ok(PORTFOLIO.to_vec());
        run.boot().await.unwrap();
        run.events_all().await.unwrap();
        run.fold_all().unwrap();
        let before = projected_rows(&tape, Kind::PnlHistory);
        let windows: Vec<(String, serde_json::Value)> = serde_json::from_slice(PORTFOLIO).unwrap();
        let stated: usize = windows
            .iter()
            .map(|(_, w)| w["accountValueHistory"].as_array().unwrap().len())
            .sum();
        assert_eq!(before, stated, "every point of every window");

        // The next read states the same again, and the day one point further.
        let mut next = windows.clone();
        let day = &mut next[0].1;
        let last = day["accountValueHistory"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()[0]
            .as_i64()
            .unwrap();
        for series in ["accountValueHistory", "pnlHistory"] {
            day[series]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!([last + 60_000, "1.5"]));
        }
        *run.venue.portfolio.lock().unwrap() = Ok(serde_json::to_vec(&next).unwrap());
        run.clock.advance_secs(300);
        run.events_all().await.unwrap();
        run.fold_all().unwrap();
        assert_eq!(projected_rows(&tape, Kind::PnlHistory), before + 1);
    }

    #[tokio::test]
    async fn a_missed_history_read_is_a_gap_in_its_own_series() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        run.events_all().await.unwrap();
        run.clock.advance_secs(300);
        *run.venue.order_history.lock().unwrap() = Err(Refusal::Unreachable);
        let pass = run.events_all().await.unwrap();
        assert_eq!(pass.reads, 1, "the portfolio still read");
        let all = gaps(&root);
        let missed: Vec<&Gap> = all
            .iter()
            .filter(|g| g.series == Series::OrderUpdates)
            .collect();
        assert_eq!(missed.len(), 1);
        assert!(missed.iter().all(|g| g.dex.is_none()));
        assert!(missed.iter().all(
            |g| g.cause == GapCause::PollFailed && g.to_micros - g.from_micros == 300 * SECOND
        ));
        assert!(all.iter().all(|g| g.series != Series::PnlHistory));
    }

    #[tokio::test]
    async fn a_read_that_finds_nothing_resting_supersedes_the_last_set() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _root, tape) = projecting(dir.path());
        let resting = |tape: &std::path::Path| projected_rows(tape, Kind::Orders);
        run.boot().await.unwrap();

        // An order rests, on each of the account's two dexes' answers.
        *run.venue.open_orders.lock().unwrap() = Ok(resting_orders());
        run.snapshot_all().await.unwrap();
        run.fold_all().unwrap();
        assert!(resting(&tape) > 0);

        // Then the venue states none: the newest set is empty, and the last
        // one no longer reads as resting.
        run.clock.advance_secs(10);
        *run.venue.open_orders.lock().unwrap() = Ok(b"[]".to_vec());
        run.snapshot_all().await.unwrap();
        run.fold_all().unwrap();
        assert_eq!(resting(&tape), 0);

        // A read that fails changes nothing: the newest read stands.
        run.clock.advance_secs(10);
        *run.venue.open_orders.lock().unwrap() = Err(Refusal::Unreachable);
        run.snapshot_all().await.unwrap();
        run.fold_all().unwrap();
        assert_eq!(resting(&tape), 0);
    }

    /// A bus that keeps what it acknowledged, in order, and refuses while
    /// told to: the account stream as the publication sees it.
    #[derive(Clone, Default)]
    struct Recorded {
        sent: std::sync::Arc<Mutex<Vec<(String, Envelope)>>>,
        refusing: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl crate::ledger::publish::AccountBus for Recorded {
        fn publish_acked<'a>(
            &'a self,
            id: &'a str,
            envelope: &'a Envelope,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
            Box::pin(async move {
                if self.refusing.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err("the broker is not there".into());
                }
                self.sent
                    .lock()
                    .unwrap()
                    .push((id.to_string(), envelope.clone()));
                Ok(())
            })
        }
    }

    impl Recorded {
        fn ids(&self) -> Vec<String> {
            self.sent
                .lock()
                .unwrap()
                .iter()
                .map(|(id, _)| id.clone())
                .collect()
        }
        fn sets_of(&self, kind: Kind) -> Vec<Vec<Event>> {
            self.sent
                .lock()
                .unwrap()
                .iter()
                .filter_map(|(_, e)| match &e.event {
                    Event::StateSet(s) if s.kind == kind => Some(s.rows.clone()),
                    _ => None,
                })
                .collect()
        }
        fn refuse(&self, refusing: bool) {
            self.refusing
                .store(refusing, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// A ledger publishing to a recorder, its stream begun before anything
    /// was recorded, so everything recorded is published.
    async fn publishing(
        root: &std::path::Path,
        first: u64,
    ) -> (LedgerRun<Scripted, TestClock>, Recorded) {
        let bus = Recorded::default();
        let (run, _) = ledger_from(root, first);
        let mut run = run.with_publication(Box::new(bus.clone()));
        run.publish().await.unwrap();
        (run, bus)
    }

    fn fills_page(n: u64) -> String {
        let fills: Vec<String> = (0..n)
            .map(|i| format!(r#"{{"coin":"BTC","px":"81213.5","sz":"0.01","side":"B","time":{},"startPosition":"0.0","dir":"Open Long","closedPnl":"0.0","hash":"0x0","oid":{},"crossed":true,"fee":"0.3","builderFee":"0.0","tid":{},"feeToken":"USDC","twapId":null}}"#, 1790332213000 + i, 100 + i, 200 + i))
            .collect();
        format!("[{}]", fills.join(","))
    }

    #[tokio::test]
    async fn a_set_and_an_event_are_published_each_with_its_id() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, bus) = publishing(dir.path(), 0).await;
        run.boot().await.unwrap();
        run.snapshot_all().await.unwrap();
        run.venue.pages(MAIN, Kind::Fills, &[&fills_page(1)]);
        run.events_all().await.unwrap();
        let published = run.publish().await.unwrap();
        assert!(!published.stopped);
        assert_eq!(published.events, 1, "the one fill");

        let ids = bus.ids();
        assert!(
            ids.contains(&"hyperliquid:acct:fill:200:100".to_string()),
            "{ids:?}"
        );
        // The margin of both dexes, read in one pass, is one set of two rows:
        // the account's, whole.
        let margins = bus.sets_of(Kind::Margin);
        assert_eq!(margins.len(), 1, "{ids:?}");
        assert_eq!(margins[0].len(), 2);
        // No position, no open order: each a set with no rows, said once.
        assert_eq!(bus.sets_of(Kind::Positions), vec![Vec::<Event>::new()]);
        assert_eq!(bus.sets_of(Kind::Orders), vec![Vec::<Event>::new()]);
        assert_eq!(bus.sets_of(Kind::Balances).len(), 1);
        let set_ids: Vec<&String> = ids.iter().filter(|i| i.contains(":set:")).collect();
        assert!(
            set_ids.iter().all(|i| i.starts_with("hyperliquid:acct:")),
            "{set_ids:?}"
        );
        // Every message names the account by its alias, never an address.
        for (_, envelope) in bus.sent.lock().unwrap().iter() {
            assert_eq!(envelope.account().map(|a| a.as_str()), Some("acct"));
        }
    }

    /// **A ledger reads only its own venue's record** (`scope-replay-to-its-
    /// subtree`). Every ledger records under one root, and the derive-xyz
    /// ledger, publishing every second, listed Hyperliquid's record each time:
    /// over a shared folder the host held 80,233 of its files open on
    /// 2026-12-09, 78,446 already removed. Here the other venue's record lies
    /// beside this ledger's, and a start, a snapshot, an events pass and a
    /// publication list nothing of it.
    #[tokio::test]
    async fn a_ledger_lists_nothing_of_another_venue_beside_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut other = crate::record::Archive::open(dir.path());
        let mut seq = 0;
        for day in 0..3 {
            for kind in ["accounts", "fills", "positions"] {
                seq += 1;
                other
                    .append(crate::record::Payload {
                        seq,
                        recv_micros: 1_790_000_000_000_000 + day * 86_400_000_000 + seq as i64,
                        address: crate::record::PayloadAddress::Account(
                            crate::record::AccountAddress {
                                venue: "derive-xyz".into(),
                                account: "beside".into(),
                                fingerprint: "0123456789abcdef".into(),
                            },
                        ),
                        channel: "private/get_subaccount".into(),
                        kind: kind.into(),
                        symbol: None,
                        origin: galata_wire::Origin::Fetched,
                        payload: br#"{"result":{}}"#.to_vec(),
                    })
                    .unwrap();
            }
            other.flush().unwrap();
        }
        let beside = dir.path().join("venue=derive-xyz");
        assert!(beside.is_dir());

        let (mut run, bus) = publishing(dir.path(), 0).await;
        run.boot().await.unwrap();
        run.snapshot_all().await.unwrap();
        run.venue.pages(MAIN, Kind::Fills, &[&fills_page(1)]);
        run.events_all().await.unwrap();
        let published = run.publish().await.unwrap();
        assert_eq!(published.events, 1, "the one fill");

        let listed = crate::replay::listing::under(dir.path());
        let own = dir.path().join("venue=hyperliquid");
        assert!(
            listed.iter().any(|p| p.starts_with(&own)),
            "its own record is read: {listed:?}"
        );
        assert!(
            listed.iter().all(|p| !p.starts_with(&beside)),
            "listed under venue=derive-xyz: {listed:?}"
        );
        assert!(
            bus.ids().iter().all(|i| i.starts_with("hyperliquid:")),
            "{:?}",
            bus.ids()
        );
    }

    #[tokio::test]
    async fn nothing_is_lost_or_published_twice_across_an_outage_and_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, bus) = publishing(dir.path(), 0).await;
        *run.venue.order_history.lock().unwrap() = Ok(HISTORICAL_ORDERS.to_vec());
        run.boot().await.unwrap();
        run.events_all().await.unwrap();
        run.publish().await.unwrap();
        let first = bus.ids().len();

        // The broker goes away while two more passes are read.
        bus.refuse(true);
        run.venue.pages(MAIN, Kind::Fills, &[&fills_page(3)]);
        for _ in 0..2 {
            run.clock.advance_secs(300);
            run.events_all().await.unwrap();
            let out = run.publish().await.unwrap();
            assert!(out.stopped && out.events == 0);
        }
        // It comes back: everything read meanwhile, in the order read, once.
        bus.refuse(false);
        run.clock.advance_secs(300);
        run.publish().await.unwrap();
        let ids = bus.ids();
        let fills: Vec<&String> = ids.iter().filter(|i| i.contains(":fill:")).collect();
        assert_eq!(fills.len(), 3, "{fills:?}");
        let unique: BTreeSet<&String> = ids.iter().filter(|i| !i.contains(":set:")).collect();
        assert_eq!(
            unique.len(),
            ids.iter().filter(|i| !i.contains(":set:")).count(),
            "an event published twice"
        );
        let updates = ids.iter().filter(|i| i.contains(":order_updates:")).count();
        let stated: Vec<serde_json::Value> = serde_json::from_slice(HISTORICAL_ORDERS).unwrap();
        assert_eq!(
            updates,
            stated.len(),
            "each update once, however often the venue repeats them"
        );
        assert!(ids.len() > first);

        // A restart over the same record: nothing already acknowledged goes
        // again, but the accounts' current sets, once.
        drop(run);
        let (mut again, bus) = publishing(dir.path(), 1 << 40).await;
        again.boot().await.unwrap();
        again.publish().await.unwrap();
        assert!(
            bus.ids().iter().all(|i| i.contains(":set:")),
            "only sets after a restart: {:?}",
            bus.ids()
        );
    }

    #[tokio::test]
    async fn ten_pushes_in_a_second_publish_one_set_and_ten_fills_ten() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, bus) = publishing(dir.path(), 0).await;
        run.boot().await.unwrap();
        run.snapshot_all().await.unwrap();
        run.publish().await.unwrap();
        let before = bus.sets_of(Kind::Margin).len();

        // Ten reads a tenth of a second apart, each stating a new value.
        for i in 1..=10 {
            run.clock.advance(SECOND / 10);
            let state = String::from_utf8(FLAT.to_vec()).unwrap().replacen(
                r#""accountValue":"0.0""#,
                &format!(r#""accountValue":"{i}.5""#),
                1,
            );
            *run.venue.snapshot.lock().unwrap() = Ok(state.into_bytes());
            run.snapshot_all().await.unwrap();
            run.publish().await.unwrap();
        }
        let margins = bus.sets_of(Kind::Margin);
        assert_eq!(margins.len(), before + 1, "one set for the ten");
        let Event::Margin(m) = &margins.last().unwrap()[0] else {
            panic!("not a margin row")
        };
        assert_eq!(
            m.account_value.map(|v| v.to_string()).as_deref(),
            Some("10.5"),
            "the newest"
        );

        // A read stating nothing new publishes nothing.
        run.clock.advance_secs(2);
        run.snapshot_all().await.unwrap();
        run.publish().await.unwrap();
        assert_eq!(bus.sets_of(Kind::Margin).len(), before + 1);

        // Events are never coalesced.
        run.venue.pages(MAIN, Kind::Fills, &[&fills_page(10)]);
        run.events_all().await.unwrap();
        let out = run.publish().await.unwrap();
        assert_eq!(out.events, 10);
    }

    /// One fill row as Hyperliquid states it, streamed or walked alike.
    fn fill_row(tid: u64) -> String {
        format!(
            r#"{{"coin":"BTC","px":"81213.5","sz":"0.01","side":"B","time":{},"startPosition":"0.0","dir":"Open Long","closedPnl":"0.0","hash":"0x0","oid":{},"crossed":true,"fee":"0.3","builderFee":"0.0","tid":{tid},"feeToken":"USDC","twapId":null}}"#,
            1790332213000 + tid,
            100 + tid
        )
    }

    /// A websocket server standing in for the venue's stream: each connection
    /// is sent the fills snapshot of the fills made so far, and the first is
    /// closed by the venue once it has been sent.
    async fn venue_stream(
        made: std::sync::Arc<Mutex<Vec<u64>>>,
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let connections = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = connections.clone();
        tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    return;
                };
                let Ok(mut ws) = tokio_tungstenite::accept_async(tcp).await else {
                    continue;
                };
                let n = counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                let made = made.clone();
                tokio::spawn(async move {
                    // The subscriptions arrive first; then the snapshot.
                    let _ = tokio::time::timeout(Duration::from_millis(300), ws.next()).await;
                    let fills: Vec<String> =
                        made.lock().unwrap().iter().map(|t| fill_row(*t)).collect();
                    let frame = format!(
                        r#"{{"channel":"userFills","data":{{"isSnapshot":true,"user":"{MAIN}","fills":[{}]}}}}"#,
                        fills.join(",")
                    );
                    let _ = ws.send(Message::Text(frame.into())).await;
                    if n == 1 {
                        let _ = ws.close(None).await;
                        return;
                    }
                    while let Some(Ok(_)) = ws.next().await {}
                });
            }
        });
        (url, connections)
    }

    #[tokio::test]
    async fn a_fill_made_while_disconnected_is_published_once_after_reconnecting() {
        let dir = tempfile::tempdir().unwrap();
        let made = std::sync::Arc::new(Mutex::new(vec![1u64]));
        let (url, connections) = venue_stream(made.clone()).await;
        let (mut run, bus) = publishing(dir.path(), 0).await;
        run.venue.stream = Some(Endpoint::held("STREAM", Secret::new(url)));
        // Fill 1 is in the walk as well as the stream.
        run.venue
            .pages(MAIN, Kind::Fills, &[&format!("[{}]", fill_row(1))]);
        run.boot().await.unwrap();

        let fills = |bus: &Recorded| -> Vec<String> {
            bus.ids()
                .into_iter()
                .filter(|i| i.contains(":fill:"))
                .collect()
        };
        // Connect, read, publish: fill 1, once, whichever way it came first.
        for _ in 0..20 {
            run.step().await.unwrap();
            run.clock.advance(SECOND / 2);
            if fills(&bus).len() == 1 && connections.load(std::sync::atomic::Ordering::SeqCst) == 1
            {
                break;
            }
        }
        assert_eq!(fills(&bus), ["hyperliquid:acct:fill:1:101"]);

        // The venue closes the stream. While disconnected, fill 2 is made: in
        // the next snapshot the stream sends, and in the walk's next page.
        made.lock().unwrap().push(2);
        run.venue.pages(
            MAIN,
            Kind::Fills,
            &[&format!("[{},{}]", fill_row(1), fill_row(2))],
        );
        let mut reconnected_at = None;
        for _ in 0..40 {
            run.step().await.unwrap();
            if reconnected_at.is_none()
                && connections.load(std::sync::atomic::Ordering::SeqCst) == 2
            {
                reconnected_at = Some(run.clock.now_micros());
            }
            run.clock.advance(SECOND / 2);
            if fills(&bus).len() == 2 {
                break;
            }
        }
        assert_eq!(
            fills(&bus),
            ["hyperliquid:acct:fill:1:101", "hyperliquid:acct:fill:2:102"],
            "each fill once, the one made while disconnected after reconnecting"
        );
        // The status says it reconnected, and when (design D7).
        let main = &run.status().accounts["acct"];
        assert_eq!(main.stream_connected, Some(true));
        assert_eq!(main.stream_down_micros, None, "cleared on reconnecting");
        assert!(main.stream_connected_micros >= reconnected_at.map(|at| at - SECOND));
        assert!(main.stream_frame_micros.is_some());
    }

    #[tokio::test]
    async fn an_hour_of_streamed_frames_compacts_to_one_segment_read_back_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, bus) = publishing(dir.path(), 0).await;
        run.boot().await.unwrap();
        let main = run.polled().remove(0);
        // An hour of state frames, one every 2 s, each flushed as it would be.
        let hour = 3_600 * SECOND;
        let start = (T0 / hour + 1) * hour;
        run.clock.set(start);
        for i in 0..1_800 {
            let frame = format!(
                r#"{{"channel":"clearinghouseState","data":{{"dex":"","user":"{MAIN}","clearinghouseState":{}}}}}"#,
                String::from_utf8(FLAT.to_vec()).unwrap().replacen(
                    r#""accountValue":"0.0""#,
                    &format!(r#""accountValue":"{i}.5""#),
                    1
                )
            );
            let bytes = crate::adapters::hyperliquid::accounts::compose_stream(
                None,
                None,
                frame.as_bytes(),
            );
            run.record_streamed(&main, hl::WS_CLEARINGHOUSE, Kind::Margin, bytes)
                .unwrap();
            run.archive.flush().unwrap();
            run.clock.advance(2 * SECOND);
        }
        run.publish().await.unwrap();
        let cursor = run.publication.as_ref().unwrap().0.cursor();
        let day = format!("date={}", crate::calendar::date_of(start));
        let partition = |root: &std::path::Path| -> Vec<std::path::PathBuf> {
            root.join("venue=hyperliquid/account=acct/kind=margin")
                .join(&day)
                .read_dir()
                .unwrap()
                .flatten()
                .map(|e| e.path())
                .filter(|p| {
                    galata_segments::Cursor::parse(p.file_name().unwrap().to_str().unwrap())
                        .is_some()
                })
                .collect()
        };
        let before = partition(dir.path()).len();
        assert!(before >= 1_800, "a segment a flush: {before}");
        let read = |root: &std::path::Path| -> Vec<u64> {
            crate::replay::read_all(root)
                .unwrap()
                .into_iter()
                .filter(|r| r.payload().channel == hl::WS_CLEARINGHOUSE)
                .map(|r| r.seq())
                .collect()
        };
        let seqs = read(dir.path());

        // An hour later and its grace, the ledger folds it.
        run.clock.set(start + hour + COMPACT_GRACE_MICROS + SECOND);
        run.compact_record(run.clock.now_micros());
        let after = partition(dir.path()).len();
        assert!(
            after <= 2,
            "the closed hour is one segment: {after} from {before}"
        );
        let mut again = read(dir.path());
        again.sort_unstable();
        let mut held = seqs.clone();
        held.sort_unstable();
        assert_eq!(again, held, "every payload still read back");

        // The cursor stands, and nothing is published again.
        let sent = bus.ids().len();
        run.publish().await.unwrap();
        assert_eq!(run.publication.as_ref().unwrap().0.cursor(), cursor);
        assert_eq!(bus.ids().len(), sent);
    }

    /// **A ledger compacts its own venue's partitions, and no other's**: every
    /// ledger records under one root, and two compacting one partition at
    /// once remove what the other is merging (measured 2026-11-28 07:01:54).
    #[tokio::test]
    async fn a_ledger_compacts_its_own_venue_and_leaves_another_venues_partitions_alone() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _bus) = publishing(dir.path(), 0).await;
        run.boot().await.unwrap();
        // Another venue's closed day — long before the run's clock — in three
        // segments, beside this ledger's.
        let other = dir
            .path()
            .join("venue=derive-xyz/account=purse/kind=fills/date=2020-01-01");
        std::fs::create_dir_all(&other).unwrap();
        let batch = {
            use arrow::array::Int64Array;
            use arrow::datatypes::{DataType, Field, Schema};
            let schema = std::sync::Arc::new(Schema::new(vec![Field::new(
                "recv_micros",
                DataType::Int64,
                false,
            )]));
            arrow::record_batch::RecordBatch::try_new(
                schema,
                vec![std::sync::Arc::new(Int64Array::from(vec![1_i64]))],
            )
            .unwrap()
        };
        for i in 0..3_i64 {
            galata_segments::write_file(
                &other.join(format!("t-{}_{}_1_0.parquet", 1_000 + i, 1_000 + i)),
                &batch,
                galata_segments::Codec::Zstd,
            )
            .unwrap();
        }
        let count = || {
            other
                .read_dir()
                .unwrap()
                .flatten()
                .filter(|e| {
                    galata_segments::Cursor::parse(e.file_name().to_str().unwrap()).is_some()
                })
                .count()
        };
        assert_eq!(count(), 3);
        run.compact_record(run.clock.now_micros());
        assert_eq!(
            count(),
            3,
            "another venue's partitions are its own ledger's to compact"
        );
    }

    /// A transfer of 5 from the main account to its sub-account, as the
    /// venue states it to either of them, at a venue time in milliseconds.
    fn transfer_at(ms: i64) -> String {
        format!(
            r#"[{{"time":{ms},"hash":"0xh","delta":{{"type":"subAccountTransfer","usdc":"5.0","user":"{MAIN}","destination":"{SUB_A}"}}}}]"#
        )
    }

    /// One account's ledger updates, read from the record as the ledger
    /// reads them at a start.
    fn ledger_updates(
        run: &LedgerRun<Scripted, TestClock>,
        root: &std::path::Path,
        alias: &str,
    ) -> Vec<Envelope> {
        crate::ledger::events::read(
            root,
            "hyperliquid",
            alias,
            &[Kind::LedgerUpdates],
            run.venue.normaliser(),
            &run.ours(),
        )
        .unwrap()
    }

    /// Every segment under one account's directory.
    fn segments_of(root: &std::path::Path, alias: &str) -> Vec<std::path::PathBuf> {
        walk(&root.join(format!("venue=hyperliquid/account={alias}")))
            .into_iter()
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| galata_segments::Cursor::parse(n).is_some())
            })
            .collect()
    }

    /// The first moment the ledger's compaction folds the hour `now` is in.
    fn once_its_hour_has_closed(now: i64) -> i64 {
        (now.div_euclid(COMPACT_EVERY_MICROS) + 1) * COMPACT_EVERY_MICROS
            + COMPACT_GRACE_MICROS
            + SECOND
    }

    /// **A payload read back from the record is addressed as it was
    /// recorded, whatever compaction has done since**
    /// (`keep-segment-labels-through-compaction`). A merge wrote its segment
    /// without the account its inputs stated, so a transfer read back from it
    /// had no side and no effect on cash: the first fold report after the
    /// restart of 2026-12-05 was short by a day's transfers.
    #[tokio::test]
    async fn a_transfer_read_back_after_compaction_is_the_row_it_was() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        *run.venue.listing.lock().unwrap() = Ok(Scripted::listing_of(&[(SUB_A, "arb")]));
        run.boot().await.unwrap();
        // Two reads in one hour, the venue stating the transfer to both
        // accounts in each: two segments an account, for a merge to fold.
        let transfer = transfer_at(run.clock.now_micros() / 1_000 - 1_000);
        for _ in 0..2 {
            run.venue.pages(MAIN, Kind::LedgerUpdates, &[&transfer]);
            run.venue.pages(SUB_A, Kind::LedgerUpdates, &[&transfer]);
            run.events_all().await.unwrap();
            run.clock.advance_secs(300);
        }
        let before = (
            ledger_updates(&run, &root, "acct"),
            ledger_updates(&run, &root, "acct_s1"),
        );
        // One row each: the account's side of it, and its effect on cash.
        let effect = |rows: &[Envelope]| -> Vec<Effect> {
            rows.iter()
                .filter_map(|row| match &row.event {
                    Event::LedgerUpdate(u) => Some(u.effect.clone()),
                    _ => None,
                })
                .collect()
        };
        let known = |usdc: &str| {
            Effect::Known(vec![galata_wire::DexEffect {
                dex: None,
                usdc: usdc.parse().unwrap(),
            }])
        };
        assert_eq!(effect(&before.0), vec![known("-5.0")]);
        assert_eq!(effect(&before.1), vec![known("5.0")]);

        let segments = (
            segments_of(&root, "acct").len(),
            segments_of(&root, "acct_s1").len(),
        );
        run.compact_record(once_its_hour_has_closed(run.clock.now_micros()));
        assert!(
            segments_of(&root, "acct").len() < segments.0
                && segments_of(&root, "acct_s1").len() < segments.1,
            "the hour was merged"
        );

        let after = (
            ledger_updates(&run, &root, "acct"),
            ledger_updates(&run, &root, "acct_s1"),
        );
        assert_eq!(
            after.0, before.0,
            "the main account's rows are the rows made on arrival"
        );
        assert_eq!(after.1, before.1, "and the sub-account's");
    }

    /// A fill whose answer names the main account as the user liquidated,
    /// shaped as the venue's (`capture-liquidations-and-transfers`, measured
    /// 2026-12-05: the projection held nine such fills as not liquidating).
    fn liquidating_fill_at(ms: i64) -> String {
        format!(
            r#"[{{"coin":"ETH","px":"100.0","sz":"1.0","side":"A","time":{ms},"startPosition":"1.0","dir":"Close Long","closedPnl":"-1.0","hash":"0xh","oid":7,"crossed":true,"fee":"0.01","tid":70,"liquidation":{{"liquidatedUser":"{MAIN}","markPx":"100.1","method":"market"}},"feeToken":"USDC","twapId":null}}]"#
        )
    }

    /// One account's fills' liquidation marks, read from the record as the
    /// ledger reads them at a start.
    fn liquidated_marks(
        run: &LedgerRun<Scripted, TestClock>,
        root: &std::path::Path,
        alias: &str,
    ) -> Vec<Option<bool>> {
        crate::ledger::events::read(
            root,
            "hyperliquid",
            alias,
            &[Kind::Fills],
            run.venue.normaliser(),
            &run.ours(),
        )
        .unwrap()
        .iter()
        .filter_map(|row| match &row.event {
            Event::Fill(f) => Some(f.liquidated),
            _ => None,
        })
        .collect()
    }

    /// The `account-trades` requirement that a fill's liquidation marker
    /// agrees with the archived answer, across a merge of its segments: the
    /// mark is told by the account's fingerprint, which a merged segment
    /// must still state.
    #[tokio::test]
    async fn a_liquidating_fill_read_back_after_compaction_still_liquidated_the_account() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        *run.venue.listing.lock().unwrap() = Ok(Scripted::listing_of(&[(SUB_A, "arb")]));
        run.boot().await.unwrap();
        // The fill on the stream, then two reads in one hour each stating it
        // again: segments for a merge to fold, and one fill by identity.
        let fill = liquidating_fill_at(run.clock.now_micros() / 1_000 - 1_000);
        let frame =
            format!(r#"{{"channel":"userFills","data":{{"user":"{MAIN}","fills":{fill}}}}}"#);
        let mut due = Due {
            snapshot: i64::MAX,
            events: i64::MAX,
            discovery: i64::MAX,
            connect: i64::MAX,
            keepalive: i64::MAX,
            publish: i64::MAX,
            compact: i64::MAX,
            history: None,
            history_ran: i64::MIN / 2,
            snapshot_ran: i64::MIN / 2,
        };
        // Buffered, and flushed with the reads that follow.
        run.on_frame(frame.as_bytes(), &mut due).unwrap();
        for _ in 0..2 {
            run.venue.pages(MAIN, Kind::Fills, &[&fill]);
            run.events_all().await.unwrap();
            run.clock.advance_secs(300);
        }
        let before = liquidated_marks(&run, &root, "acct");
        assert_eq!(
            before,
            vec![Some(true)],
            "from the stream and from history it is one fill, liquidating the account"
        );

        let segments = segments_of(&root, "acct").len();
        run.compact_record(once_its_hour_has_closed(run.clock.now_micros()));
        assert!(
            segments_of(&root, "acct").len() < segments,
            "the hour was merged"
        );

        assert_eq!(
            liquidated_marks(&run, &root, "acct"),
            before,
            "read back from the merged segment, it still liquidated the account"
        );
    }

    /// `account-liquidations`: the fills that liquidated an account make one
    /// recorded liquidation, however often the venue states them, and it is
    /// projected.
    #[tokio::test]
    async fn the_fills_that_liquidated_an_account_project_one_liquidation() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root, tape) = projecting(dir.path());
        run.boot().await.unwrap();
        let fill = liquidating_fill_at(run.clock.now_micros() / 1_000 - 1_000);
        for _ in 0..2 {
            run.venue.pages(MAIN, Kind::Fills, &[&fill]);
            run.events_all().await.unwrap();
            run.clock.advance_secs(300);
        }
        let rows = crate::ledger::events::read(
            &root,
            "hyperliquid",
            "acct",
            &[Kind::Fills, Kind::Liquidations],
            run.venue.normaliser(),
            &run.ours(),
        )
        .unwrap();
        let stated: Vec<&galata_wire::Liquidation> = rows
            .iter()
            .filter_map(|row| match &row.event {
                Event::Liquidation(l) => Some(l),
                _ => None,
            })
            .collect();
        assert_eq!(stated.len(), 1, "stated twice, one liquidation");
        assert!(!stated[0].trade_ids.is_empty(), "it names its fills");
        run.fold_all().unwrap();
        assert_eq!(projected_rows(&tape, Kind::Liquidations), 1);
    }

    /// `account-liquidations`: a newly recorded liquidation is published
    /// once, however often the venue states its fills, and a ledger started
    /// again over the record publishes it no second time.
    #[tokio::test]
    async fn a_recorded_liquidation_is_published_once_and_not_again_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let liquidations = |bus: &Recorded| {
            bus.sent
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, e)| matches!(e.event, Event::Liquidation(_)))
                .count()
        };
        let (mut run, bus) = publishing(dir.path(), 0).await;
        run.boot().await.unwrap();
        let now = run.clock.now_micros();
        let fill = liquidating_fill_at(now / 1_000 - 1_000);
        for _ in 0..2 {
            run.venue.pages(MAIN, Kind::Fills, &[&fill]);
            run.events_all().await.unwrap();
            run.publish().await.unwrap();
            run.clock.advance_secs(300);
        }
        assert_eq!(liquidations(&bus), 1, "stated twice, published once");
        let later = run.clock.now_micros();
        drop(run);

        let again_bus = Recorded::default();
        let (again, _) = ledger_from(dir.path(), 1 << 40);
        let mut again = again.with_publication(Box::new(again_bus.clone()));
        again.clock.set(later);
        again.boot().await.unwrap();
        again.publish().await.unwrap();
        again.venue.pages(MAIN, Kind::Fills, &[&fill]);
        again.events_all().await.unwrap();
        again.publish().await.unwrap();
        assert_eq!(liquidations(&again_bus), 0, "published before the restart");
    }

    /// The ledger's own compaction says which partitions it left for their
    /// mixed statements, and merges them once a start has restored them.
    #[tokio::test]
    async fn a_partition_whose_segments_state_different_accounts_is_named_and_left() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        for _ in 0..2 {
            run.snapshot_all().await.unwrap();
            run.clock.advance_secs(10);
        }
        let partition = root
            .join("venue=hyperliquid/account=acct/kind=margin")
            .join(format!("date={}", crate::calendar::date_of(T0)));
        let listed = galata_segments::list_segments(&partition);
        assert!(listed.len() >= 2, "a segment a pass: {}", listed.len());
        // One of them states no account, as a merge by an earlier build left it.
        galata_segments::relabel(&listed[0].1, &[], galata_segments::Codec::Zstd).unwrap();
        let read = |root: &std::path::Path| payloads(root, "margin").len();
        let held = read(&root);

        let closed = once_its_hour_has_closed(run.clock.now_micros());
        assert_eq!(run.compact_record(closed), vec![partition.clone()]);
        assert_eq!(
            galata_segments::list_segments(&partition).len(),
            listed.len(),
            "every segment is still there"
        );
        assert_eq!(read(&root), held, "and every payload");

        // A start restores it, and the next run merges the partition.
        let restored =
            crate::ledger::check_and_restore(&root, "hyperliquid", &run.masters).unwrap();
        assert_eq!((restored.restored, restored.left), (1, 0));
        assert!(run.compact_record(closed).is_empty());
        let merged = galata_segments::list_segments(&partition);
        assert_eq!(merged.len(), 1);
        assert_eq!(
            galata_segments::label(&merged[0].1, crate::record::ACCOUNT_LABEL)
                .unwrap()
                .as_deref(),
            Some("acct")
        );
        assert_eq!(read(&root), held);
    }

    /// **A start over a record compacted before labels were kept**
    /// (`keep-segment-labels-through-compaction`): the segments stating no
    /// account are restored before the record is read, so the first fold
    /// report equals the last one written before the restart, the transfer is
    /// one row in the projection once the venue states it again, and it is
    /// not published a second time.
    #[tokio::test]
    async fn a_start_over_a_record_compacted_without_labels_reports_what_it_reported() {
        let dir = tempfile::tempdir().unwrap();
        let tolerances = crate::ledger::fold::Tolerances {
            position: "0".parse().unwrap(),
            relative: "0.00002".parse().unwrap(),
        };
        let listing = Scripted::listing_of(&[(SUB_A, "arb")]);
        let bus = Recorded::default();
        let (run, root, tape) = projecting(dir.path());
        let mut run = run.with_publication(Box::new(bus.clone()));
        *run.venue.listing.lock().unwrap() = Ok(listing.clone());
        run.boot().await.unwrap();
        run.publish().await.unwrap();

        // Six passes in one hour, the venue stating the transfer in each, as
        // it states its whole window on every read.
        let transfer = transfer_at(run.clock.now_micros() / 1_000 - 1_000);
        let state = |run: &LedgerRun<Scripted, TestClock>| {
            run.venue.pages(MAIN, Kind::LedgerUpdates, &[&transfer]);
            run.venue.pages(SUB_A, Kind::LedgerUpdates, &[&transfer]);
        };
        for _ in 0..6 {
            run.snapshot_all().await.unwrap();
            state(&run);
            run.events_all().await.unwrap();
            run.fold_all().unwrap();
            run.publish().await.unwrap();
            run.clock.advance_secs(290);
        }
        let published = |bus: &Recorded| -> Vec<String> {
            bus.ids()
                .into_iter()
                .filter(|id| id.contains(":ledger_updates:"))
                .collect()
        };
        assert_eq!(published(&bus).len(), 2, "once an account: {:?}", bus.ids());

        // The hour closes and is merged, and a pass in the next hour finds
        // nothing new: its segments are the newest, as on the live record.
        run.clock
            .set(once_its_hour_has_closed(run.clock.now_micros()));
        assert!(run.compact_record(run.clock.now_micros()).is_empty());
        let merged: Vec<std::path::PathBuf> = ["acct", "acct_s1"]
            .iter()
            .flat_map(|alias| segments_of(&root, alias))
            .collect();
        run.snapshot_all().await.unwrap();
        run.events_all().await.unwrap();
        let live = run.fold_all().unwrap().unwrap();
        run.publish().await.unwrap();
        run.clock.advance_secs(300);
        let cash = |report: &crate::ledger::fold::FoldReport, alias: &str| {
            report.accounts[alias].cash.clone()
        };
        assert_eq!(cash(&live, "acct")[""].usdc, "-5.0".parse().unwrap());
        assert_eq!(cash(&live, "acct_s1")[""].usdc, "5.0".parse().unwrap());
        assert_eq!(projected_rows(&tape, Kind::LedgerUpdates), 1);
        assert_eq!(published(&bus).len(), 2);
        let now = run.clock.now_micros();
        let masters = run.masters.clone();
        drop(run);

        // The ledger stopped, each merged segment is made to state no
        // account: what a merge left before it kept its inputs' labels.
        for segment in &merged {
            galata_segments::relabel(segment, &[], galata_segments::Codec::Zstd).unwrap();
        }

        let restart = |first: u64, name: &str| {
            let (again, _) = ledger_from(dir.path(), first);
            let file = StatusFile::named(&dir.path().join("status"), name);
            let again = again.with_fold(file, tolerances);
            *again.venue.listing.lock().unwrap() = Ok(listing.clone());
            again.clock.set(now);
            again
        };

        // Started on the record as it stands, the transfer is read back as
        // nobody's: the sender's 5 out is read as 5 in. What every restart
        // did while merged segments stated no account.
        let mut unrestored = restart(1 << 40, "ledger-fold-unrestored");
        unrestored.boot().await.unwrap();
        let wrong = unrestored.fold_all().unwrap().unwrap();
        assert_eq!(cash(&wrong, "acct")[""].usdc, "5.0".parse().unwrap());
        drop(unrestored);

        // The start restores them, before anything is read.
        let restored = crate::ledger::check_and_restore(&root, "hyperliquid", &masters).unwrap();
        assert!(restored.restored > 0, "{restored:?}");
        assert_eq!(restored.left, 0, "{restored:?}");
        let again_bus = Recorded::default();
        let mut again = restart(1 << 41, "ledger-fold-restarted")
            .with_projection(Some(tape.clone()))
            .with_publication(Box::new(again_bus.clone()))
            .with_unlabelled_segments(restored.left as u64);
        again.boot().await.unwrap();
        again.publish().await.unwrap();
        let first = again.fold_all().unwrap().unwrap();
        for alias in ["acct", "acct_s1"] {
            assert_eq!(
                cash(&first, alias),
                cash(&live, alias),
                "{alias}'s cash in the first report after the restart"
            );
        }
        assert_eq!(first.accounts, live.accounts);
        assert_eq!(first.unread, live.unread);

        // The venue states the transfer again: one row still, and nothing
        // published a second time.
        again.clock.advance_secs(300);
        again.snapshot_all().await.unwrap();
        state(&again);
        again.events_all().await.unwrap();
        let later = again.fold_all().unwrap().unwrap();
        again.publish().await.unwrap();
        assert_eq!(cash(&later, "acct"), cash(&live, "acct"));
        assert_eq!(projected_rows(&tape, Kind::LedgerUpdates), 1);
        assert_eq!(
            published(&again_bus),
            Vec::<String>::new(),
            "the transfer was published before the restart"
        );
        assert_eq!(again.status().unlabelled_segments, Some(0));
    }

    /// The `accounts` dataset's row for `alias`: its name and role.
    fn projected_name_and_role(
        tape: &std::path::Path,
        alias: &str,
    ) -> Option<(Option<String>, Option<String>)> {
        use arrow::array::{Array, StringArray};
        let path = crate::ledger::project::path_of(tape, "hyperliquid", alias, Kind::Accounts);
        let batches = galata_segments::read_segment(&path).ok()?;
        let batch = batches.first()?;
        let text = |column: &str| {
            let a = batch.column_by_name(column)?;
            let a = a.as_any().downcast_ref::<StringArray>()?;
            a.is_valid(0).then(|| a.value(0).to_string())
        };
        Some((text("name"), text("role")))
    }

    #[tokio::test]
    async fn a_master_and_its_bound_sub_account_are_projected_with_their_roles() {
        // account-labels: "A Hyperliquid master and sub-account".
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _root, tape) = projecting(dir.path());
        *run.venue.listing.lock().unwrap() = Ok(Scripted::listing_of(&[(SUB_A, "arb")]));
        run.boot().await.unwrap();
        run.fold_all().unwrap();
        assert_eq!(
            projected_name_and_role(&tape, "acct"),
            Some((None, Some("master".into())))
        );
        assert_eq!(
            projected_name_and_role(&tape, "acct_s1"),
            Some((Some("arb".into()), Some("sub_account".into())))
        );
        // No address of either, nor the master's, is projected.
        for alias in ["acct", "acct_s1"] {
            let path = crate::ledger::project::path_of(&tape, "hyperliquid", alias, Kind::Accounts);
            let bytes = std::fs::read(path).unwrap();
            for address in [MAIN, SUB_A] {
                let hex = address.trim_start_matches("0x");
                assert!(
                    !bytes.windows(hex.len()).any(|w| w == hex.as_bytes()),
                    "{alias} carries an address"
                );
            }
        }
    }

    /// The `accounts` dataset's `events_read_micros` for `alias`.
    fn projected_read(tape: &std::path::Path, alias: &str) -> Option<i64> {
        use arrow::array::{Array, Int64Array};
        let path = crate::ledger::project::path_of(tape, "hyperliquid", alias, Kind::Accounts);
        let batches = galata_segments::read_segment(&path).ok()?;
        let column = batches
            .first()?
            .column_by_name("events_read_micros")?
            .clone();
        let values = column.as_any().downcast_ref::<Int64Array>()?;
        values.is_valid(0).then(|| values.value(0))
    }

    #[tokio::test]
    async fn the_read_time_advances_with_no_new_row_is_null_before_any_and_shows_a_stalled_channel()
    {
        // account-data-access: "Each account says when its ledger last read it".
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _root, tape) = projecting(dir.path());
        run.boot().await.unwrap();
        run.fold_all().unwrap();
        assert_eq!(projected_read(&tape, "acct"), None, "never read: null");

        // A read with a fill: every event channel read at this time.
        run.venue
            .pages(MAIN, Kind::Fills, &[&page(&[fill(1, 1, 1000)])]);
        run.events_all().await.unwrap();
        run.fold_all().unwrap();
        let first = projected_read(&tape, "acct").expect("read");
        let fills = projected_rows(&tape, Kind::Fills);

        // A quiet read later: the read time moves, the fills do not.
        run.clock.advance_secs(60);
        run.events_all().await.unwrap();
        run.fold_all().unwrap();
        let second = projected_read(&tape, "acct").expect("read");
        assert!(second > first, "{first} then {second}");
        assert_eq!(projected_rows(&tape, Kind::Fills), fills);

        // One channel stalls: the older read shows.
        *run.venue.stalled.lock().unwrap() = Some(Kind::FundingPayments);
        run.clock.advance_secs(60);
        let _ = run.events_all().await;
        run.fold_all().unwrap();
        assert_eq!(
            projected_read(&tape, "acct"),
            Some(second),
            "the stalled channel's read"
        );
    }

    #[tokio::test]
    async fn a_master_whose_role_was_not_read_is_not_written_a_role() {
        // account-labels: "The venue does not answer".
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _root, tape) = projecting(dir.path());
        *run.venue.role.lock().unwrap() = Err(Refusal::Unreachable);
        run.boot().await.unwrap();
        run.fold_all().unwrap();
        assert_eq!(
            projected_name_and_role(&tape, "acct"),
            None,
            "nothing new recorded"
        );

        // Answered later: the master's role is written then.
        *run.venue.role.lock().unwrap() = Ok(br#"{"role":"user"}"#.to_vec());
        run.discover().await.unwrap();
        run.fold_all().unwrap();
        assert_eq!(
            projected_name_and_role(&tape, "acct"),
            Some((None, Some("master".into())))
        );
    }

    #[tokio::test]
    async fn a_streamed_frame_of_one_dex_does_not_stand_for_every_dex_in_the_projection() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _root, tape) = projecting(dir.path());
        run.boot().await.unwrap();
        // The REST read of both dexes: an order resting on each.
        *run.venue.open_orders.lock().unwrap() = Ok(resting_orders());
        run.snapshot_all().await.unwrap();
        run.fold_all().unwrap();
        let both = projected_rows(&tape, Kind::Orders);
        assert!(both > 0);
        // Then a streamed frame of the main dex alone, holding none.
        run.clock.advance_secs(1);
        let main = run.polled().remove(0);
        let frame = format!(
            r#"{{"channel":"openOrders","data":{{"dex":"","user":"{MAIN}","orders":[]}}}}"#
        );
        let bytes =
            crate::adapters::hyperliquid::accounts::compose_stream(None, None, frame.as_bytes());
        run.record_streamed(&main, hl::WS_OPEN_ORDERS, Kind::Orders, bytes)
            .unwrap();
        run.archive.flush().unwrap();
        run.fold_all().unwrap();
        assert_eq!(
            projected_rows(&tape, Kind::Orders),
            both,
            "the projection's set is the newest whole read, not one dex's frame"
        );
    }

    #[tokio::test]
    async fn a_throttled_snapshot_gaps_with_its_own_cause() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.boot().await.unwrap();
        run.snapshot_all().await.unwrap();
        run.clock.advance_secs(10);
        *run.venue.snapshot.lock().unwrap() = Err(Refusal::Throttled);
        let pass = run.snapshot_all().await.unwrap();
        assert!(pass.throttled);
        assert!(gaps(&root).iter().all(|g| g.cause == GapCause::Throttled));
    }

    /// The ledger's status as written, read back.
    fn written_status(file: &StatusFile) -> serde_json::Value {
        serde_json::from_str(&std::fs::read_to_string(file.path()).unwrap()).unwrap()
    }

    /// The status states how many account segments the start left stating
    /// no account, zero included (`keep-segment-labels-through-compaction`).
    #[tokio::test]
    async fn the_status_states_the_segments_a_start_left_stating_no_account() {
        let started = |root: std::path::PathBuf| async move {
            let (run, _) = ledger(&root);
            let restored =
                crate::ledger::check_and_restore(&root, "hyperliquid", &run.masters).unwrap();
            let file = StatusFile::named(&root.join("status"), "ledger-hyperliquid");
            let mut run = run
                .with_status_file(file.clone())
                .with_unlabelled_segments(restored.left as u64);
            run.boot().await.unwrap();
            run.snapshot_all().await.unwrap();
            written_status(&file)
        };

        // A retired account's directory, none of whose segments states an
        // account: nothing to restore it from.
        let dir = tempfile::tempdir().unwrap();
        {
            let (mut run, root) = ledger(dir.path());
            run.boot().await.unwrap();
            for _ in 0..3 {
                run.snapshot_all().await.unwrap();
                run.clock.advance_secs(10);
            }
            let retired = root.join("venue=hyperliquid/account=old");
            std::fs::rename(root.join("venue=hyperliquid/account=acct"), &retired).unwrap();
        }
        let retired = segments_of(dir.path(), "old");
        assert!(!retired.is_empty());
        for segment in &retired {
            galata_segments::relabel(segment, &[], galata_segments::Codec::Zstd).unwrap();
        }
        let status = started(dir.path().to_path_buf()).await;
        assert_eq!(status["unlabelled_segments"], retired.len());

        // Nothing left: zero is stated, not left out.
        let clean = tempfile::tempdir().unwrap();
        let status = started(clean.path().to_path_buf()).await;
        assert_eq!(status["unlabelled_segments"], 0);

        // A run that was not told states nothing, as a build that did not
        // look states nothing.
        let untold = tempfile::tempdir().unwrap();
        let (run, _) = ledger(untold.path());
        let file = StatusFile::named(&untold.path().join("status"), "ledger-hyperliquid");
        let mut run = run.with_status_file(file.clone());
        run.snapshot_all().await.unwrap();
        assert!(written_status(&file).get("unlabelled_segments").is_none());
    }

    #[tokio::test]
    async fn a_ledger_that_refuses_to_run_says_why_in_its_status() {
        // What the refusal names, and how the test brings it about.
        type Refuse = fn(&mut LedgerRun<Scripted, TestClock>);
        let refusals: [(&str, Refuse); 3] = [
            ("`withdraw`", |run| {
                run.venue
                    .keys
                    .lock()
                    .unwrap()
                    .push_back(Err(KeyRefusal::Scopes {
                        scopes: vec!["withdraw".into()],
                    }));
            }),
            ("nosuchdex", |run| {
                run.masters[0].dexes = vec![String::new(), "nosuchdex".into()];
            }),
            ("sub-account", |run| {
                *run.venue.role.lock().unwrap() =
                    Ok(br#"{"role":"subAccount","data":{"master":"0x01"}}"#.to_vec());
            }),
        ];
        for (reason, refuse) in refusals {
            let dir = tempfile::tempdir().unwrap();
            let (run, _) = ledger(dir.path());
            let file = StatusFile::named(&dir.path().join("status"), "ledger-hyperliquid");
            let mut run = run.with_status_file(file.clone());
            refuse(&mut run);
            let err = run
                .run(tokio_util::sync::CancellationToken::new())
                .await
                .unwrap_err();
            let status = written_status(&file);
            let stopped = status["stopped"].as_str().unwrap_or_default();
            assert!(stopped.contains(reason), "{stopped}");
            assert_eq!(stopped, err.to_string(), "as the refusal names it");
        }
    }

    #[tokio::test]
    async fn a_running_ledgers_status_states_no_stop() {
        let dir = tempfile::tempdir().unwrap();
        let (run, _) = ledger(dir.path());
        let file = StatusFile::named(&dir.path().join("status"), "ledger-hyperliquid");
        let mut run = run.with_status_file(file.clone());
        run.boot().await.unwrap();
        let status = written_status(&file);
        assert!(status.get("stopped").is_none(), "{status}");
    }

    #[test]
    fn a_stop_before_any_run_starts_a_status_and_one_after_keeps_what_it_said() {
        let dir = tempfile::tempdir().unwrap();
        let file = StatusFile::named(dir.path(), "ledger-derive-xyz");
        // Refused before any run wrote the file: the root, say.
        record_stop(&file, "derive-xyz", "the ledger root has mode 750", T0);
        let status = written_status(&file);
        assert_eq!(status["venue"], "derive-xyz");
        assert_eq!(status["stopped"], "the ledger root has mode 750");
        assert_eq!(status["at_micros"], T0);

        // After a run wrote its accounts: they are kept, the stop is added.
        file.write(r#"{"venue":"derive-xyz","at_micros":1,"accounts":{"purse":{"missed":0}}}"#)
            .unwrap();
        record_stop(&file, "derive-xyz", "the session key expired", T0 + 1);
        let status = written_status(&file);
        assert_eq!(status["accounts"]["purse"]["missed"], 0);
        assert_eq!(status["stopped"], "the session key expired");
        assert_eq!(status["at_micros"], T0 + 1);
    }

    #[tokio::test]
    async fn an_undeclared_dex_is_refused_at_load() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.masters[0].dexes = vec![String::new(), "nosuchdex".into()];
        let err = run.boot().await.unwrap_err();
        assert!(matches!(err, LedgerError::UnknownDex { .. }), "{err}");
        assert!(err.to_string().contains("nosuchdex"), "{err}");
        assert!(
            payloads(&root, "margin").is_empty(),
            "refused before anything was asked"
        );
    }

    #[tokio::test]
    async fn a_sub_account_declared_as_a_master_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _) = ledger(dir.path());
        *run.venue.role.lock().unwrap() =
            Ok(br#"{"role":"subAccount","data":{"master":"0x01"}}"#.to_vec());
        let err = run.boot().await.unwrap_err();
        assert!(matches!(err, LedgerError::NotAMaster { .. }), "{err}");
        assert!(err.to_string().contains("`acct`"), "{err}");
    }

    #[tokio::test]
    async fn a_refused_key_stops_the_ledger_before_any_account_request() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        run.venue
            .keys
            .lock()
            .unwrap()
            .push_back(Err(KeyRefusal::Scopes {
                scopes: vec!["withdraw".into()],
            }));
        let err = run.boot().await.unwrap_err();
        assert!(matches!(err, LedgerError::KeyRefused { .. }), "{err}");
        let said = err.to_string();
        assert!(
            said.contains("`acct`") && said.contains("`withdraw`"),
            "{said}"
        );
        assert_eq!(*run.venue.listings.lock().unwrap(), 0);
        assert!(run.venue.wide_asked.lock().unwrap().is_empty());
        assert!(
            crate::replay::read_all(&root)
                .unwrap_or_default()
                .is_empty(),
            "nothing was asked, so nothing was recorded"
        );
    }

    #[tokio::test]
    async fn a_key_that_gains_a_scope_stops_the_ledger_at_the_next_discovery() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _) = ledger(dir.path());
        {
            let mut keys = run.venue.keys.lock().unwrap();
            keys.push_back(Ok(Some(KeyStanding {
                expiry_micros: Some(T0 + 90 * 86_400 * SECOND),
            })));
            keys.push_back(Err(KeyRefusal::Scopes {
                scopes: vec!["transfer:existing_subaccount".into()],
            }));
        }
        run.boot().await.unwrap();
        run.snapshot_all().await.unwrap();
        let (listings, wide) = (
            *run.venue.listings.lock().unwrap(),
            run.venue.wide_asked.lock().unwrap().len(),
        );

        let err = run.discover().await.unwrap_err();
        assert!(
            err.to_string().contains("`transfer:existing_subaccount`"),
            "{err}"
        );
        assert_eq!(
            *run.venue.listings.lock().unwrap(),
            listings,
            "no listing after the refusal"
        );
        assert_eq!(run.venue.wide_asked.lock().unwrap().len(), wide);
    }

    #[tokio::test]
    async fn the_status_states_the_keys_expiry_and_warns_inside_the_declared_days() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _) = ledger(dir.path());
        let far = T0 + 90 * 86_400 * SECOND;
        let near = T0 + 5 * 86_400 * SECOND;
        {
            let mut keys = run.venue.keys.lock().unwrap();
            keys.push_back(Ok(Some(KeyStanding {
                expiry_micros: Some(far),
            })));
            keys.push_back(Ok(Some(KeyStanding {
                expiry_micros: Some(near),
            })));
        }
        run.boot().await.unwrap();
        let main = &run.status().accounts["acct"];
        assert_eq!(main.key_expires_micros, Some(far));
        assert_eq!(main.key_warning, None, "90 days is outside the 14 declared");

        run.discover().await.unwrap();
        let main = &run.status().accounts["acct"];
        assert_eq!(main.key_expires_micros, Some(near));
        let warning = main.key_warning.as_deref().unwrap();
        assert!(warning.contains("expires in 5 days"), "{warning}");
        assert!(warning.contains(&utc(near)), "{warning}");
    }

    #[tokio::test]
    async fn a_venue_without_keys_writes_no_key_fields() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _) = ledger(dir.path());
        run.boot().await.unwrap();
        let json = serde_json::to_string(run.status()).unwrap();
        assert!(
            !json.contains("key_expires") && !json.contains("key_warning"),
            "{json}"
        );
    }

    #[tokio::test]
    async fn an_unanswered_role_is_asked_again_and_not_refused() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _) = ledger(dir.path());
        *run.venue.role.lock().unwrap() = Err(Refusal::Unreachable);
        run.boot()
            .await
            .expect("the venue did not say, so nothing is refused");
        assert_eq!(run.status().role_unverified, vec!["acct".to_string()]);
        *run.venue.role.lock().unwrap() = Ok(br#"{"role":"user"}"#.to_vec());
        run.discover().await.unwrap();
        assert!(run.status().role_unverified.is_empty());
    }

    #[tokio::test]
    async fn a_null_listing_is_a_run_that_found_none() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _) = ledger(dir.path());
        run.boot().await.unwrap();
        let report = &run.status().discovery["acct"];
        assert!(report.answered, "null is an answer");
        assert_eq!(
            (report.seen, report.new.len(), report.missing.len()),
            (0, 0, 0)
        );
    }

    #[tokio::test]
    async fn a_discovery_that_finds_nothing_is_still_reported() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, _) = ledger(dir.path());
        *run.venue.listing.lock().unwrap() = Ok(Scripted::listing_of(&[(SUB_A, "arb")]));
        run.boot().await.unwrap();
        run.clock.advance_secs(600);
        let runs = run.discover().await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].seen, 1);
        assert!(runs[0].new.is_empty() && runs[0].missing.is_empty());
        assert_eq!(run.status().discovery["acct"].at_micros, T0 + 600 * SECOND);
    }

    #[tokio::test]
    async fn a_discovered_sub_account_is_snapshotted_under_its_ordinal() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        *run.venue.listing.lock().unwrap() =
            Ok(Scripted::listing_of(&[(SUB_A, "arb"), (SUB_B, "hedge")]));
        run.boot().await.unwrap();
        assert_eq!(
            run.status().discovery["acct"].new,
            vec!["acct_s1", "acct_s2"]
        );
        run.snapshot_all().await.unwrap();
        assert!(root.join("venue=hyperliquid/account=acct_s1").is_dir());
        assert!(root.join("venue=hyperliquid/account=acct_s2").is_dir());
        // No address reached a path.
        for entry in walk(&root) {
            let path = entry.to_string_lossy().to_lowercase();
            for address in [MAIN, SUB_A, SUB_B] {
                assert!(!path.contains(&address[2..]), "{path}");
            }
        }
    }

    #[tokio::test]
    async fn a_vanished_sub_account_keeps_its_history_and_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let (mut run, root) = ledger(dir.path());
        *run.venue.listing.lock().unwrap() =
            Ok(Scripted::listing_of(&[(SUB_A, "arb"), (SUB_B, "hedge")]));
        run.boot().await.unwrap();
        run.snapshot_all().await.unwrap();

        run.clock.advance_secs(600);
        *run.venue.listing.lock().unwrap() = Ok(Scripted::listing_of(&[(SUB_B, "hedge")]));
        let runs = run.discover().await.unwrap();
        assert_eq!(runs[0].missing, vec!["acct_s1"]);
        let status = &run.status().accounts["acct_s1"];
        assert!(!status.polled);
        assert_eq!(status.not_seen_since_micros, Some(T0 + 600 * SECOND));
        assert!(
            root.join("venue=hyperliquid/account=acct_s1").is_dir(),
            "history kept"
        );

        let pass = run.snapshot_all().await.unwrap();
        assert_eq!(
            pass.answered, 4,
            "main and acct_s2, two dexes each: s1 is not polled"
        );
    }

    #[tokio::test]
    async fn ordinals_survive_a_restart_of_the_whole_loop() {
        let dir = tempfile::tempdir().unwrap();
        {
            let (mut run, _) = ledger(dir.path());
            *run.venue.listing.lock().unwrap() =
                Ok(Scripted::listing_of(&[(SUB_A, "arb"), (SUB_B, "hedge")]));
            run.boot().await.unwrap();
        }
        let (mut run, _) = ledger(dir.path());
        // The listing now comes back in the other order.
        *run.venue.listing.lock().unwrap() =
            Ok(Scripted::listing_of(&[(SUB_B, "hedge"), (SUB_A, "arb")]));
        run.boot().await.unwrap();
        assert!(
            run.status().discovery["acct"].new.is_empty(),
            "nothing is new after a restart"
        );
        assert_eq!(
            run.status().accounts["acct_s1"].master.as_deref(),
            Some("acct")
        );
    }

    fn walk(root: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut out = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap().filter_map(|e| e.ok()) {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path.clone());
                }
                out.push(path);
            }
        }
        out
    }
}
