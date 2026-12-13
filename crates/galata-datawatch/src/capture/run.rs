//! The capture process: the loop that owns the clock, and everything it
//! drives.
//!
//! It holds the pieces and sequences them. **It contains no rule of its own** —
//! the rules live in the modules below it — and every timestamp anything
//! downstream sees originates here.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use galata_wire::{Clipped, Envelope, Event, Gap, GapCause, Series, Ticker, Venue};

use crate::capture::clock::Clock;
use crate::capture::coverage::Coverage;
use crate::capture::session::{Act, Session};
use crate::capture::status::WalkedWidth;
use crate::capture::status::{Connection, PairState, PairStatus, Status, StatusFile, WalkStatus};
use crate::capture::subscriptions::{Held, Outcome};
use crate::capture::walk::{Walk, WalkInterval, WalkOutcome};
use crate::ingest::{ingest, record_generated};
use crate::record::{Archive, Payload, RecordError};
use crate::sink::Sink;
use crate::source::{Frame, SourceError, StreamSource};
use crate::venue::{Adapter, PageDirection, PageEnd, Subscription};

/// What this build is, for the status surface.
const BUILD: &str = concat!("galata-datawatch ", env!("CARGO_PKG_VERSION"));

/// What `count_1m` counts over.
const COUNT_WINDOW_MICROS: i64 = 60_000_000;

/// Why the loop stopped.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CaptureError {
    /// The record refused.
    #[error(transparent)]
    Record(#[from] RecordError),
    /// The transport refused.
    #[error(transparent)]
    Source(#[from] SourceError),
    /// The venue does not push, and this loop reads a socket.
    #[error(
        "{endpoint} is not a streaming endpoint. This loop connects and subscribes; a venue read \
         by position needs the cursor loop, and opening a socket to send it nothing is the \
         failure the transport declaration exists to prevent"
    )]
    NotAStream {
        /// What it declared.
        endpoint: String,
    },
    /// The venue pushes, and this loop asks.
    #[error(
        "{endpoint} is not a cursor endpoint. This loop asks by position; a venue that pushes \
         needs the streaming loop"
    )]
    NotACursor {
        /// What it declared.
        endpoint: String,
    },
    /// The provider would not answer, or answered wrongly.
    ///
    /// **Build it with [`CaptureError::provider`]**, which flattens the cause
    /// chain into the string. A bare `to_string()` keeps only the top line,
    /// and since redaction took the URL out of that line it no longer
    /// distinguishes DNS from TLS from refused.
    #[error("the provider refused: {0}")]
    Provider(String),
    /// The venue is not polled.
    #[error(
        "{endpoint} is not a polled endpoint. This loop asks on a timer; a venue that pushes \
         needs the streaming loop, and one read by position needs the cursor loop"
    )]
    NotAPoll {
        /// What it declared.
        endpoint: String,
    },
    /// A polled venue that signs every request, with nothing to sign with.
    ///
    /// Refused before any request, because the alternative is an unsigned ask
    /// answered by a refusal that looks exactly like a revoked key.
    #[error(
        "{endpoint} authenticates every request and this process has no signer for it. The \
         venue's block names the variables that supply one; set them, or run a replay, which \
         never asks"
    )]
    Unsigned {
        /// What it declared.
        endpoint: String,
    },
}

/// Everything the loop is given.
///
/// Assembled by the binary; **the loop constructs nothing for itself**, so what
/// it runs against is what a test can supply.
pub struct Wiring {
    /// What the venue's bytes mean.
    pub adapter: Box<dyn Adapter>,
    /// Where normalised events go.
    pub sink: Arc<dyn Sink>,
    /// The one clock in the process.
    pub clock: Arc<dyn Clock>,
    /// Where the record lives.
    pub archive_root: PathBuf,
    /// Where the local status file lives.
    pub status_dir: PathBuf,
    /// Seconds between commits.
    pub flush_secs: u64,
    /// Seconds between status snapshots.
    pub status_secs: u64,
    /// What to subscribe.
    pub declared: Vec<Subscription>,
    /// What gaps are clipped against.
    pub clipped: Clipped,
    /// What this process was told.
    pub config_hash: String,
    /// Where each commit is made durable first, or none
    /// (`stage-capture-segments-in-its-volume`).
    pub staging: Option<Staging>,
}

/// **Staging**: each flush durable in a volume of capture's own, the archive
/// receiving one merged segment per partition each `promote_secs`.
///
/// Where each container is a VM sharing the archive with the host, every
/// archive file capture has seen holds one of the host's vnodes once another
/// VM's compaction removes it; at a two-second flush the host ran out
/// (measured 2026-12-09). Staging keeps the two-second crash window and sends
/// the archive about twelve segments an hour per partition.
#[derive(Debug, Clone)]
pub struct Staging {
    /// The staging root: a volume of this container's, never a host folder.
    pub root: PathBuf,
    /// Seconds between promotions.
    pub promote_secs: u64,
    /// The span the broker missed, as the publish task notes it. While one is
    /// pending, and for [`PROMPT_AFTER_MICROS`] after its end, capture
    /// promotes at every flush, so the record reaches past a declared span
    /// within markets' fill wait. `None` where nothing publishes.
    pub unpublished: Option<crate::sink::Unpublished>,
}

/// How long after a missed span's last event capture keeps promoting at every
/// flush: covering the lag between its last look at the span and the publish
/// task declaring it (a flush at most), and markets' 10-second fill wait.
pub const PROMPT_AFTER_MICROS: i64 = 30_000_000;

/// The capture process.
pub struct Capture {
    wiring: Wiring,
    archive: Archive,
    coverage: Coverage,
    held: Held,
    session: Option<Session>,
    started_at_micros: i64,
    last_flush_micros: Option<i64>,
    last_status_micros: i64,
    /// The venue's last event time per pair, for the latency the status
    /// reports.
    last_event: std::collections::BTreeMap<(Ticker, Series), i64>,
    /// The venue request weight spent, and its refusals for pace
    /// (`capture-request-weight`).
    spend: crate::capture::spend::Spend,
    /// Events the one path emitted for the last payload taken: the rows a
    /// fetched page carried, read where its weight is counted.
    last_emitted: usize,
    /// What the declared history asked at boot, per instrument and width
    /// (`capture-history-walk`).
    walked: Vec<WalkedWidth>,
    /// Whether the last status emit reached the sink, so the log says so **on
    /// the edge** rather than on every tick.
    sink_reachable: bool,
    /// A walk, while one is running. Cleared when it ends, so the surface never
    /// claims a backfill that finished.
    walking: Option<WalkStatus>,
    /// The gaps this process published while running, still to be asked of
    /// the venue — `None` until [`Capture::fill_with`] gives it a fetch.
    filler: Option<Filler>,
    /// When each instrument expires, where the venue's reference data said.
    ///
    /// Kept so the loop can stop expecting an instrument **at** its expiry,
    /// on its own clock, rather than up to one reference interval after it. A
    /// reconnect in that interval would otherwise subscribe to something that
    /// no longer exists.
    expiries: BTreeMap<Ticker, i64>,
    /// The reference refresh, where the venue has reference data it will only
    /// answer when asked and the binary supplied a way to ask.
    referencer: Option<Referencer>,
    /// The symbols the last reference read asked about, the boot's at first:
    /// a symbol not among them (a dex a watchlist entry has just named) makes
    /// a refresh due at once rather than at the next interval.
    reference_asked: Vec<String>,
    /// Whether the last reference refresh failed, so a run of failures is said
    /// once and its end once, as the sink's refusals are.
    reference_failing: bool,
    /// The listing refresh (`venue-listings`), where the venue's whole listing
    /// is read apart from its reference data.
    lister: Option<Lister>,
    /// The venue's latest listing of each part, as this process last
    /// published it: what a watchlist entry is checked against.
    listed: BTreeMap<String, galata_wire::watchlist::Listing>,
    /// The shared watchlist, where this capture follows one.
    watching: Option<Watching>,
    /// **The restart window, kept for the watched pairs**
    /// (record-restart-gaps-for-watched-pairs, D1): `(from, to, cause)` as
    /// [`Archive::restart_window`] gave it at the start. The declared pairs'
    /// gaps are published at once; a watched pair joins the set only when the
    /// watchlist is read, so its gap waits until then. Taken by the first
    /// [`Capture::apply_set`]; `None` on a first-ever start.
    pending_restart: Option<(i64, i64, GapCause)>,
    /// When a promotion was last attempted, where capture stages.
    last_promote_micros: Option<i64>,
    /// Until when capture promotes at every flush, after a missed span.
    prompt_until: Option<i64>,
}

/// Build the adapter and its subscriptions for a set of instruments: the
/// binary's construction, handed to the loop so it can follow the watchlist
/// without knowing a venue (`venue-instrument-set`, design D3).
pub type Rebuild = Box<
    dyn Fn(
            &[crate::config::InstrumentDecl],
        ) -> Result<(Box<dyn Adapter>, Vec<Subscription>), String>
        + Send,
>;

/// This capture's following of the shared watchlist.
struct Watching {
    follow: crate::capture::watchlist::Follow,
    changes: tokio::sync::mpsc::UnboundedReceiver<galata_wire::watchlist::Change>,
    rebuild: Rebuild,
    /// The declared set, which the watchlist cannot remove.
    pinned: Vec<crate::config::InstrumentDecl>,
    /// The entries followed beside it now.
    followed: Vec<crate::config::InstrumentDecl>,
    /// Each entry not followed, by key, and why.
    not_followed: BTreeMap<String, String>,
}

/// A historical fetch the live loop can start without waiting for it.
///
/// Boxed and `Send`, because it runs as its own task: the loop never awaits a
/// fill, so a slow venue cannot hold a live frame behind a backfill.
pub type FillFetch = Arc<
    dyn Fn(Fetch) -> std::pin::Pin<Box<dyn std::future::Future<Output = FetchResult> + Send>>
        + Send
        + Sync,
>;

/// What a fetch came back with.
pub type FetchResult = Result<Payload, FetchFailure>;

/// How long to wait after a refusal to pace that names no wait: the venue's
/// limit is stated per minute (Hyperliquid: *"1200 per minute"*), so one
/// minute empties any window of that length.
const THROTTLE_WAIT_SECS: u64 = 60;
/// The longest `Retry-After` the boot walk waits out. Five minutes of the
/// socket held shut is worse than a page the next boot or a fill asks again.
const THROTTLE_WAIT_MAX_SECS: u64 = 300;
/// How many times the boot walk asks a throttled page again. Three waits of a
/// minute bound the restart hole; the one width left at boot is a few pages,
/// so a refusal there means another process on the IP is spending.
const THROTTLE_RETRIES: u32 = 3;
/// Longest a fill's fetch may run before it counts as a failed attempt. The
/// HTTP client's own bound plus the slack a pause-aware fetch may add.
const FILL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(90);

/// Why a historical fetch came back without a page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchFailure {
    /// The venue's own words, or ours.
    pub message: String,
    /// The venue refused to pace (HTTP 429): **a wait, not a skipped range**.
    pub throttled: bool,
    /// The venue's `Retry-After`, in seconds, where it sent one. Not seen in
    /// any Hyperliquid response so far (`design/measured.md`, 2026-09-29).
    pub retry_after_secs: Option<u64>,
}

impl FetchFailure {
    /// A refusal to pace, with the wait the venue asked for if it named one.
    pub fn throttled(message: impl Into<String>, retry_after_secs: Option<u64>) -> FetchFailure {
        FetchFailure {
            message: message.into(),
            throttled: true,
            retry_after_secs,
        }
    }

    /// How long to wait before asking again: the venue's word, else a minute.
    pub fn wait_secs(&self) -> u64 {
        self.retry_after_secs.unwrap_or(THROTTLE_WAIT_SECS)
    }
}

impl std::fmt::Display for FetchFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl From<String> for FetchFailure {
    fn from(message: String) -> FetchFailure {
        FetchFailure {
            message,
            throttled: false,
            retry_after_secs: None,
        }
    }
}

impl From<&str> for FetchFailure {
    fn from(message: &str) -> FetchFailure {
        FetchFailure::from(message.to_string())
    }
}

/// One gap still to be asked for.
#[derive(Debug, Clone, PartialEq)]
struct Fill {
    ticker: Ticker,
    series: Series,
    interval_micros: i64,
    /// Where the request starts — the gap's start less the walk's overlap,
    /// or where the previous page of a longer fill ended.
    from_micros: i64,
    /// Not asked for before this: one bar after the loss was noticed, so the
    /// minute of the reconnect is history rather than a forming bar.
    due_micros: i64,
    /// Failed requests so far. At the walk's cap the fill is dropped by name.
    attempts: u32,
    /// Set where this fill asks a declared width's reach or the funding depth
    /// (a **history fill**), rather than a gap or a settle.
    history: Option<HistoryFill>,
    /// Whether the settle queued this, for the purpose its weight is counted
    /// under. A gap merged into it makes it a gap's fill.
    settle: bool,
}

/// What a history fill's chain has done, carried from page to page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HistoryFill {
    /// Where the chain asked from, for the report.
    asked_from_micros: i64,
    /// Pages started across the chain. At the walk's cap it stops by name.
    pages: u32,
    /// Whether the page in flight is the last of a most-recent plan.
    last_step: bool,
}

/// The live loop's fill queue. See [`Capture::fill_step`].
struct Filler {
    request: WalkRequest,
    fetch: FillFetch,
    queue: Vec<Fill>,
    /// The fill whose request is out. One at a time, like the walk.
    in_flight: Option<Fill>,
    sender: tokio::sync::mpsc::UnboundedSender<(Fetch, FetchResult)>,
    results: tokio::sync::mpsc::UnboundedReceiver<(Fetch, FetchResult)>,
    /// No fill starts before this: the previous request's weighted pause, or
    /// the wait a refusal to pace asked for.
    next_start_micros: Option<i64>,
    /// The settle of bars closed while running, where one was asked for.
    settle: Option<Settle>,
}

/// The fetch behind a reference refresh: the venue's symbols in, one answer
/// each out, or the reason there was none.
pub type ReferenceFetch = Arc<
    dyn Fn(
            Vec<String>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<FetchResult>> + Send>>
        + Send
        + Sync,
>;

/// The fetch behind a listing refresh: every part's pages, grouped by part, or
/// the reason a page was not had.
pub type ListingFetch = Arc<
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<Vec<FetchResult>>> + Send>>
        + Send
        + Sync,
>;

/// A listing refresh in progress or waiting for its next turn: the shape of
/// [`Referencer`], with answers grouped by part.
struct Lister {
    every_micros: i64,
    next_micros: i64,
    fetch: ListingFetch,
    in_flight: bool,
    sender: tokio::sync::mpsc::UnboundedSender<Vec<Vec<FetchResult>>>,
    results: tokio::sync::mpsc::UnboundedReceiver<Vec<Vec<FetchResult>>>,
}

/// A reference refresh in progress or waiting for its next turn.
///
/// The same shape as [`Filler`]: the request is its own task, its answers come
/// back over a channel, and the read loop is never made to wait for either.
struct Referencer {
    every_micros: i64,
    next_micros: i64,
    fetch: ReferenceFetch,
    in_flight: bool,
    sender: tokio::sync::mpsc::UnboundedSender<Vec<FetchResult>>,
    results: tokio::sync::mpsc::UnboundedReceiver<Vec<FetchResult>>,
}

/// When to settle, and how far each pair has been.
///
/// See [`Capture::settle_step`].
struct Settle {
    every_micros: i64,
    /// The next tick. The first is one cadence after boot.
    next_micros: i64,
    /// The moment the walk covered to: where every pair's first settle starts.
    boot_micros: i64,
    /// Per (ticker, width), the last bar close a settle asked through.
    settled: BTreeMap<(Ticker, i64), i64>,
}

impl CaptureError {
    /// A provider failure, **with its causes**.
    ///
    /// An error that crosses into a `String` loses its source chain, and the
    /// chain is where the diagnosis is: `error sending request` on its own
    /// says nothing, `… : client error (Connect) : dns error` says everything.
    pub fn provider(error: &dyn std::error::Error) -> CaptureError {
        let mut said = error.to_string();
        let mut source = error.source();
        while let Some(cause) = source {
            let text = cause.to_string();
            // **A cause already stated is not stated twice.** An error whose
            // own message interpolates `{source}` — which is most of them, and
            // rightly, because a single-line log needs it — would otherwise
            // repeat its first cause verbatim.
            if !said.ends_with(&text) {
                said.push_str(&format!(": {text}"));
            }
            source = cause.source();
        }
        CaptureError::Provider(said)
    }
}

impl Capture {
    /// Assemble. Nothing has happened yet, and no clock has been read but the
    /// one this takes.
    pub fn new(wiring: Wiring) -> Capture {
        let now = wiring.clock.now_micros();
        // Scoped to this process's venue: one process per venue, one record
        // root between them, and neither reading the other's watermark.
        // **Numbered from the clock this loop already read.** Without it the
        // archive restarts at zero on every boot, two payloads share a
        // sequence, and the tape's documented road back from a row to its bytes
        // forks. The seed is handed down rather than read here, because nothing
        // below the loop reads a clock.
        let mut archive = Archive::open(wiring.archive_root.clone())
            .from_seq(now.max(0) as u64)
            .scoped_to(wiring.adapter.venue().as_str());
        // **What a previous process staged goes into the archive first**,
        // before anything reads it: the restart gap, the walk's resume and
        // the gap fills all read the archive. A promotion that fails here is
        // on the status surface, and what is staged still counts as durable
        // when the restart gap is dated.
        if let Some(staging) = &wiring.staging {
            archive = archive.with_staging(staging.root.clone());
            match archive.promote(now) {
                Ok(done) if done.segments + done.already_there > 0 => tracing::info!(
                    segments = done.segments,
                    rows = done.rows,
                    already_there = done.already_there,
                    "promoted what a previous process staged"
                ),
                Ok(_) => {}
                Err(error) => tracing::warn!(
                    %error,
                    "could not promote what a previous process staged; it stays staged"
                ),
            }
        }
        let mut held = Held::new();
        held.declare(wiring.declared.clone());
        let coverage = Coverage::new(wiring.clipped);
        Capture {
            wiring,
            archive,
            coverage,
            held,
            session: None,
            started_at_micros: now,
            last_flush_micros: None,
            last_status_micros: now,
            last_event: std::collections::BTreeMap::new(),
            spend: crate::capture::spend::Spend::default(),
            last_emitted: 0,
            walked: Vec::new(),
            sink_reachable: true,
            walking: None,
            filler: None,
            expiries: BTreeMap::new(),
            referencer: None,
            reference_asked: Vec::new(),
            reference_failing: false,
            lister: None,
            listed: BTreeMap::new(),
            watching: None,
            pending_restart: None,
            last_promote_micros: Some(now),
            prompt_until: None,
        }
    }

    /// What was not covered while this process was not running.
    ///
    /// **Published before anything else**, so the record never claims coverage
    /// it does not have.
    pub fn report_restart_gap(&mut self) -> usize {
        let now = self.wiring.clock.now_micros();
        let Some((from, to, cause)) = self.archive.restart_window(now) else {
            // A first-ever start has no covered moment to date a gap from, and
            // a gap back to the beginning of time is not a fact.
            self.establish_coverage(now);
            self.archive.clear_clean_shutdown();
            return 0;
        };

        // Coverage begins at the last durable moment, so each pair's gap is
        // dated from something the record actually holds.
        self.establish_coverage(from);
        let pairs: Vec<(Ticker, Series)> = self
            .wiring
            .declared
            .iter()
            .map(|s| (s.ticker.clone(), s.series))
            .collect();
        let gaps = self.coverage.gaps_for(&pairs, to, cause);
        let published = gaps.len();
        for (ticker, gap) in gaps {
            self.emit_gap(&ticker, gap);
        }
        self.pending_restart = Some((from, to, cause));
        self.archive.clear_clean_shutdown();
        published
    }

    /// **The restart's gap for the watched pairs**, on the first read of the
    /// watchlist after a start (record-restart-gaps-for-watched-pairs).
    ///
    /// Each pair the watchlist added that the record held in the day before
    /// the restart window's start is marked covered to there, and gapped to
    /// the start with the window's cause — exactly as a declared pair was at
    /// the start — and left open, so its subscription closes it with the tail.
    /// A pair the record did not hold (added while capture was down) starts at
    /// its add, with no gap. Later reads publish nothing: the window is taken.
    fn report_watched_restart_gap(&mut self, declared: &[Subscription], added: &[Ticker]) {
        let Some((from, to, cause)) = self.pending_restart.take() else {
            return;
        };
        let mut held: BTreeMap<Series, std::collections::BTreeSet<String>> = BTreeMap::new();
        let mut pairs: Vec<(Ticker, Series)> = Vec::new();
        for subscription in declared.iter().filter(|s| added.contains(&s.ticker)) {
            let Some(symbol) = self.wiring.adapter.venue_symbol(&subscription.ticker) else {
                continue;
            };
            let symbols = held.entry(subscription.series).or_insert_with(|| {
                self.archive
                    .held_symbols(subscription.series.as_str(), from)
            });
            if symbols.contains(&symbol) {
                pairs.push((subscription.ticker.clone(), subscription.series));
            }
        }
        for (ticker, series) in &pairs {
            self.coverage.known(ticker, *series, from);
        }
        let gaps = self.coverage.gaps_for(&pairs, to, cause);
        if !gaps.is_empty() {
            tracing::info!(
                gaps = gaps.len(),
                "published the window this process was not covering for the watched instruments"
            );
        }
        for (ticker, gap) in gaps {
            self.emit_gap(&ticker, gap);
        }
    }

    fn establish_coverage(&mut self, at_micros: i64) {
        for subscription in &self.wiring.declared {
            self.coverage
                .known(&subscription.ticker, subscription.series, at_micros);
        }
    }

    /// Record a gap, then emit it.
    ///
    /// **Through the one path, and durable first.** A gap emitted straight to
    /// the sink exists only if the sink was up — and a gap is precisely what a
    /// consumer needs after an outage.
    fn emit_gap(&mut self, ticker: &Ticker, gap: Gap) {
        let venue = self.wiring.adapter.venue().clone();
        let envelope = Envelope::new(
            venue.clone(),
            ticker.clone(),
            Some(gap.from_micros),
            gap.to_micros,
            Event::Gap(gap),
        );
        if let Err(error) = record_generated(
            &mut self.archive,
            self.wiring.sink.as_ref(),
            venue.as_str(),
            envelope,
        ) {
            tracing::warn!(error = %error, "a gap could not be recorded; it is still a fact");
        }
    }

    /// One payload, through the one path.
    pub fn take(&mut self, payload: Payload) -> Result<(), CaptureError> {
        let recv_micros = payload.recv_micros;
        let channel = payload.channel.clone();
        let covered = match self.wiring.adapter.series_of_channel(&channel) {
            Some(series) => self.covered_by(&payload, series),
            None => Vec::new(),
        };
        // Read before the one path takes the bytes; published after it, so
        // the record holds the answer a listing was made from.
        let listing = self.wiring.adapter.listing(&payload);
        let spot = self.wiring.adapter.spot_listing(&payload);

        let result = ingest(
            &mut self.archive,
            self.wiring.adapter.as_ref(),
            self.wiring.sink.as_ref(),
            payload,
        )?;
        self.last_emitted = result.emitted;

        if let Some(listing) = listing {
            self.publish_listing(listing, recv_micros);
        }
        if let Some(spot) = spot {
            self.publish_spot_listing(&spot);
        }

        // A sink that is down is ONE log line on the edge, not one per
        // payload. A warning per frame is what buries a log, and the answer to
        // "how is this reported" is the status surface, which carries it once
        // per tick.
        self.note_sink(!result.emit_failed);

        // Coverage is recorded from **receipt**, and only for a frame that
        // carried an observation: a control frame is not coverage of anything.
        //
        // Deliberately not conditioned on the emit succeeding. Coverage is a
        // statement about what we heard, and the record does not depend on the
        // sink — tying the two would make an outage read as a market that
        // stopped trading.
        if !result.unparsed
            && let Some(series) = self.wiring.adapter.series_of_channel(&channel)
        {
            for ticker in covered {
                // A venue may keep sending for an instrument this loop has
                // stopped expecting. It is archived above, as everything is;
                // it is not coverage of anything in the set.
                if self.held.is_retired(&ticker) {
                    continue;
                }
                self.coverage.received(&ticker, series, recv_micros);
                // **Held means DELIVERING**, which is what the word means and
                // what `subs_held` claims. Marking it on SEND made the surface
                // read 24/24 whether or not the venue answered — and a field
                // that is right by luck is the worst way for one to be right.
                self.held.mark_held(&crate::venue::Subscription {
                    ticker: ticker.clone(),
                    series,
                });
            }
            // The venue's own clock, for the latency the status reports — ours
            // is `recv_micros`, and the difference between the two is the
            // number that matters. Taken from what ingest already normalised,
            // rather than parsing a second time.
            for (ticker, at) in result.venue_times {
                if self.held.is_retired(&ticker) {
                    continue;
                }
                self.last_event.insert((ticker, series), at);
            }
        }
        self.heed_listings(result.listings, recv_micros);
        Ok(())
    }

    /// Act on what the venue's reference data said of its instruments.
    ///
    /// **A subscribing venue only.** A cursor venue addresses by contract and
    /// holds no subscription to stop asking for, and its reference data reads
    /// `active = false` when a contract did not answer — which is a finding
    /// about one read, not an instrument that ceased to exist.
    fn heed_listings(&mut self, listings: Vec<crate::ingest::Listing>, at_micros: i64) {
        if listings.is_empty() || !self.wiring.adapter.transport().is_stream() {
            return;
        }
        for listing in listings {
            if !listing.active {
                let reason = match listing.expiry_micros {
                    Some(expiry) if expiry <= at_micros => "expired",
                    _ => "no longer listed",
                };
                self.retire(&listing.ticker, reason, at_micros);
            } else if let Some(expiry) = listing.expiry_micros {
                self.expiries.insert(listing.ticker, expiry);
            }
        }
    }

    /// An instrument left the set: stop expecting it, and say why.
    ///
    /// Its subscriptions are no longer declared, so a reconnect does not ask
    /// for them and a handover does not carry them. Its coverage is forgotten,
    /// so a lost connection records no gap for it: **nothing was lost.** The
    /// reason and the time stay on the status surface until the operator
    /// declares a set without it.
    ///
    /// Venue-agnostic on purpose: it reads the vocabulary, never a venue's
    /// name, so any venue whose reference data states an expiry or an inactive
    /// instrument gets the same behaviour.
    pub fn retire(&mut self, ticker: &Ticker, reason: &str, at_micros: i64) -> bool {
        if !self.held.retire(ticker, reason, at_micros) {
            return false;
        }
        self.wiring.declared.retain(|s| &s.ticker != ticker);
        self.coverage.forget(ticker);
        self.expiries.remove(ticker);
        self.last_event.retain(|(t, _), _| t != ticker);
        tracing::info!(
            ticker = ticker.as_str(),
            reason,
            remaining = self.wiring.declared.len(),
            "an instrument left the set; the others are unaffected"
        );
        true
    }

    /// Retire every instrument whose stated expiry has passed.
    ///
    /// On the loop's clock, so an expiry is acted on when it happens rather
    /// than at the next reference refresh.
    pub fn retire_step(&mut self, now_micros: i64) {
        let due: Vec<Ticker> = self
            .expiries
            .iter()
            .filter(|(_, expiry)| **expiry <= now_micros)
            .map(|(ticker, _)| ticker.clone())
            .collect();
        for ticker in due {
            if !self.retire(&ticker, "expired", now_micros) {
                // Known to expire, and not in the set: nothing to stop asking
                // for, and nothing to ask about again.
                self.expiries.remove(&ticker);
            }
        }
    }

    /// Ask the venue for its reference data again, every `every_micros`.
    ///
    /// The first answers are the boot's, taken before the subscription; this
    /// is the refresh after them. Without it a running capture learns of a
    /// delisting only from its own restart.
    pub fn refresh_reference_with<F, Fut>(&mut self, every_micros: i64, fetch: F)
    where
        F: Fn(Vec<String>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Vec<FetchResult>> + Send + 'static,
    {
        let (sender, results) = tokio::sync::mpsc::unbounded_channel();
        let now = self.wiring.clock.now_micros();
        // The boot read what the venue asked for then.
        self.reference_asked = self.reference_symbols();
        self.referencer = Some(Referencer {
            every_micros,
            next_micros: now.saturating_add(every_micros),
            fetch: Arc::new(move |symbols| Box::pin(fetch(symbols))),
            in_flight: false,
            sender,
            results,
        });
    }

    /// Read the venue's whole listing every `every_micros`, **the first at
    /// once** (`venue-listings`): a listing is what an add to the watchlist is
    /// checked against, so a start should not leave it unknown for an
    /// interval.
    pub fn refresh_listings_with<F, Fut>(&mut self, every_micros: i64, fetch: F)
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Vec<Vec<FetchResult>>> + Send + 'static,
    {
        let (sender, results) = tokio::sync::mpsc::unbounded_channel();
        self.lister = Some(Lister {
            every_micros,
            next_micros: self.wiring.clock.now_micros(),
            fetch: Arc::new(move || Box::pin(fetch())),
            in_flight: false,
            sender,
            results,
        });
    }

    /// Take a finished listing refresh, and start one that is due.
    ///
    /// **Never awaits**, as [`Capture::reference_step`] does not. Every page
    /// crosses the one path, archived before it is believed; a part read in
    /// one page is published by that path, and one spanning pages is published
    /// here once every page of it has been taken. A part with a failed page
    /// publishes nothing, so the broker keeps its last listing.
    pub fn listing_step(&mut self, now_micros: i64) -> Result<(), CaptureError> {
        let mut groups = Vec::new();
        if let Some(lister) = &mut self.lister {
            while let Ok(batch) = lister.results.try_recv() {
                lister.in_flight = false;
                groups.extend(batch);
            }
        }
        for group in groups {
            let whole = group.iter().all(Result::is_ok) && group.len() > 1;
            let pages: Vec<Payload> = group.into_iter().filter_map(Result::ok).collect();
            let listing = if whole {
                self.wiring.adapter.listing_of_pages(&pages)
            } else {
                None
            };
            for page in pages {
                let weight = self.wiring.adapter.read_weight(&page.channel);
                self.take(page)?;
                self.spend.answered(
                    crate::capture::spend::Purpose::Reference,
                    u64::from(weight),
                    now_micros,
                );
            }
            if let Some(listing) = listing {
                self.publish_listing(listing, now_micros);
            }
        }
        if let Some(lister) = &mut self.lister
            && !lister.in_flight
            && now_micros >= lister.next_micros
        {
            lister.next_micros = now_micros.saturating_add(lister.every_micros);
            lister.in_flight = true;
            let pending = (lister.fetch)();
            let sender = lister.sender.clone();
            tokio::spawn(async move {
                let _ = sender.send(pending.await);
            });
        }
        Ok(())
    }

    /// Publish the venue's spot pairs (`summary-algo-windows-usd-trades`):
    /// apart from its listings, as no watchlist entry is checked against
    /// them. A refusal is counted by the sink; the next refresh publishes
    /// them again, and the broker keeps the last until then.
    fn publish_spot_listing(&mut self, spot: &galata_wire::watchlist::SpotListing) {
        if let Ok(json) = serde_json::to_vec(spot) {
            let venue = self.wiring.adapter.venue().clone();
            let _ = self.wiring.sink.emit_listing(
                &venue,
                galata_wire::watchlist::SPOT_PAIRS_PART,
                &json,
            );
        }
    }

    /// Publish a listing, and keep it as what watchlist entries are checked
    /// against. One that changes what is listed, or whether it is active,
    /// makes the watchlist's decision due: an entry not listed may be now.
    fn publish_listing(&mut self, listing: galata_wire::watchlist::Listing, now_micros: i64) {
        if let Ok(json) = serde_json::to_vec(&listing) {
            let venue = self.wiring.adapter.venue().clone();
            // A refusal is counted by the sink as any is; the next refresh
            // publishes the listing again.
            let _ = self.wiring.sink.emit_listing(&venue, &listing.part, &json);
        }
        let terms = |l: &galata_wire::watchlist::Listing| -> Vec<(String, bool)> {
            l.instruments
                .iter()
                .map(|i| (i.ticker.clone(), i.active))
                .collect()
        };
        let changed = self
            .listed
            .get(&listing.part)
            .is_none_or(|before| terms(before) != terms(&listing));
        self.listed.insert(listing.part.clone(), listing);
        if changed && let Some(watching) = &mut self.watching {
            watching.follow.listing_changed(now_micros);
        }
    }

    /// **Follow the shared watchlist** (`venue-instrument-set`, design D3):
    /// `changes` from the bucket's watch, `rebuild` to build an adapter for a
    /// set, and `pinned` the declared set, which the watchlist cannot remove.
    /// Until the watch's first snapshot only the declared set is captured, and
    /// status says the watchlist is unread.
    pub fn follow_watchlist(
        &mut self,
        changes: tokio::sync::mpsc::UnboundedReceiver<galata_wire::watchlist::Change>,
        rebuild: Rebuild,
        pinned: Vec<crate::config::InstrumentDecl>,
    ) {
        self.watching = Some(Watching {
            follow: crate::capture::watchlist::Follow::default(),
            changes,
            rebuild,
            pinned,
            followed: Vec::new(),
            not_followed: BTreeMap::new(),
        });
    }

    /// Take the change a start waited for — the watch's first snapshot — and
    /// decide at once, so the first subscription is already the whole set and
    /// no handover follows the start.
    pub fn watchlist_at_start(&mut self, change: galata_wire::watchlist::Change) {
        let now = self.wiring.clock.now_micros();
        if let Some(watching) = &mut self.watching {
            watching.follow.apply_now(change, now);
        }
        self.watchlist_step(now);
    }

    /// Take the watchlist's changes, and once they have settled, follow what
    /// it now says. **Never awaits.**
    ///
    /// A change of what is followed rebuilds the adapter for the new set,
    /// retires what left it with the reason `removed` — no gap, as an expiry
    /// is not one — and hands over to a fresh connection subscribed with the
    /// whole new set, so the instruments that stay see no gap either.
    pub fn watchlist_step(&mut self, now_micros: i64) {
        let Some(watching) = &mut self.watching else {
            return;
        };
        while let Ok(change) = watching.changes.try_recv() {
            if let galata_wire::watchlist::Change::Lost(why) = &change
                && watching.follow.lost().is_none()
            {
                tracing::warn!(
                    reason = why.as_str(),
                    "the watchlist's watch was lost; what is followed stays, and it is watched \
                     again"
                );
            }
            watching.follow.apply(change, now_micros);
        }
        if !watching.follow.take_due(now_micros) {
            return;
        }
        let limit = self
            .wiring
            .adapter
            .subscription_limit()
            .map(|subscriptions| crate::capture::watchlist::Limit {
                subscriptions,
                per_instrument: self.wiring.adapter.subscriptions_per_instrument(),
            });
        let decision = crate::capture::watchlist::decide(
            &watching.pinned,
            &watching.follow,
            &self.listed,
            limit,
        );
        watching.not_followed = decision.not_followed;
        if decision.followed == watching.followed {
            return;
        }
        let mut set = watching.pinned.clone();
        set.extend(decision.followed.iter().cloned());
        let (adapter, declared) = match (watching.rebuild)(&set) {
            Ok(built) => built,
            Err(why) => {
                // **The current adapter stays.** Every entry that would have
                // joined is named with why, and nothing is subscribed.
                tracing::warn!(
                    reason = why.as_str(),
                    "the watchlist's set could not be built; capture goes on with the current one"
                );
                for decl in &decision.followed {
                    if !watching.followed.contains(decl) {
                        let key = galata_wire::watchlist::key(
                            self.wiring.adapter.venue().as_str(),
                            decl.dex.as_deref(),
                            &decl.ticker,
                        );
                        watching
                            .not_followed
                            .insert(key, format!("could not be built: {why}"));
                    }
                }
                return;
            }
        };
        watching.followed = decision.followed;
        self.apply_set(adapter, declared, now_micros);
    }

    /// Swap in an adapter built for a new set, and hand over to it.
    fn apply_set(
        &mut self,
        adapter: Box<dyn Adapter>,
        declared: Vec<Subscription>,
        now_micros: i64,
    ) {
        let before: std::collections::BTreeSet<Ticker> = self
            .wiring
            .declared
            .iter()
            .map(|s| s.ticker.clone())
            .collect();
        let after: std::collections::BTreeSet<Ticker> =
            declared.iter().map(|s| s.ticker.clone()).collect();
        for gone in before.difference(&after) {
            self.retire(gone, "removed", now_micros);
        }
        let added: Vec<Ticker> = after.difference(&before).cloned().collect();
        self.wiring.adapter = adapter;
        self.wiring.declared = declared.clone();
        self.held.redeclare(declared.clone());
        self.report_watched_restart_gap(&declared, &added);
        tracing::info!(
            added = added.len(),
            removed = before.difference(&after).count(),
            following = after.len(),
            "the watchlist changed what is captured; handing over to a connection subscribed \
             with the new set"
        );
        if let Some(session) = &mut self.session {
            session.rotate_now();
        }
        // Their reference data at once, rather than an interval from now.
        if let Some(referencer) = &mut self.referencer {
            referencer.next_micros = now_micros;
        }
        self.walk_added(&added, now_micros);
    }

    /// **Walk an added instrument's history as a start would**
    /// (`venue-instrument-set`): a history fill per walked width, from the
    /// cold start's depth, in the one fill queue — so a burst of adds is
    /// walked one request at a time at the walk's share of the venue's budget,
    /// and the live stream never waits for it.
    fn walk_added(&mut self, added: &[Ticker], now_micros: i64) {
        let Some(filler) = self.filler.as_ref() else {
            return;
        };
        let request = filler.request.clone();
        let declaration = self.wiring.adapter.declaration().clone();
        let cold_start = now_micros - i64::from(request.cold_start_days) * 86_400 * 1_000_000;
        for ticker in added {
            for (series, interval) in &request.items {
                if !declaration.serves_historically(*series) {
                    continue;
                }
                // **A walked bar width is asked whole.** Boots resume such a
                // width from the record, so the cold start's depth taken here
                // would be all this instrument ever held of it.
                let whole = (*series == Series::Candles)
                    .then_some(interval.need_micros)
                    .flatten()
                    .map(|need| {
                        let reach = declaration
                            .reach_micros(*series, interval.interval_micros)
                            .unwrap_or(need);
                        now_micros - need.min(reach)
                    });
                let from_micros = whole.unwrap_or(cold_start);
                if whole.is_some() {
                    self.walked_from(ticker, interval.interval_micros, false, from_micros, None);
                }
                self.enqueue(Fill {
                    ticker: ticker.clone(),
                    series: *series,
                    interval_micros: interval.interval_micros,
                    from_micros,
                    due_micros: now_micros,
                    attempts: 0,
                    history: Some(HistoryFill {
                        asked_from_micros: from_micros,
                        pages: 0,
                        last_step: false,
                    }),
                    settle: false,
                });
            }
        }
    }

    /// The venue symbols a reference refresh asks about: what the venue says
    /// it must be asked for, less whatever has left the set, and **the part of
    /// every watchlist entry**, so an entry on a part nothing pinned covers is
    /// listed and can be followed. Without it, a dex with no pinned market was
    /// never read, and no entry on it was ever followed (measured 2026-11-29:
    /// ten `xyz` markets on the bus, none followed, once `xyz` had no pin).
    fn reference_symbols(&self) -> Vec<String> {
        let Some(reference) = self.wiring.adapter.reference() else {
            return Vec::new();
        };
        let mut symbols: Vec<String> = reference
            .symbols
            .into_iter()
            .filter(|symbol| {
                self.wiring
                    .adapter
                    .venue_ticker(crate::venue::REFERENCE_CHANNEL, symbol)
                    .is_none_or(|ticker| !self.held.is_retired(&ticker))
            })
            .collect();
        if let Some(watching) = &self.watching {
            for entry in watching.follow.entries() {
                let part = crate::capture::watchlist::part_of(entry);
                if let Some(symbol) = self.wiring.adapter.reference_symbol_of_part(&part)
                    && !symbols.contains(&symbol)
                {
                    symbols.push(symbol);
                }
            }
        }
        symbols
    }

    /// Take a finished reference refresh, and start one that is due.
    ///
    /// **Never awaits**, for the reason [`Capture::fill_step`] does not: the
    /// read is never cancelled for a request. Every answer crosses the one
    /// path, so reference data is archived verbatim before it is believed.
    pub fn reference_step(&mut self, now_micros: i64) -> Result<(), CaptureError> {
        let mut answers = Vec::new();
        if let Some(referencer) = &mut self.referencer {
            while let Ok(batch) = referencer.results.try_recv() {
                referencer.in_flight = false;
                answers.extend(batch);
            }
        }
        let answered = !answers.is_empty();
        let mut failed = 0usize;
        for answer in answers {
            match answer {
                Ok(payload) => {
                    let weight = self.wiring.adapter.read_weight(&payload.channel);
                    self.take(payload)?;
                    self.spend.answered(
                        crate::capture::spend::Purpose::Reference,
                        u64::from(weight),
                        now_micros,
                    );
                }
                Err(_) => failed += 1,
            }
        }
        // **On the edge, not per refresh.** A venue that stays unreadable for
        // an hour is one line, and its return another.
        if failed > 0 && !self.reference_failing {
            tracing::warn!(
                failed,
                "reference data could not be read; capture goes on, and asks again each refresh"
            );
            self.reference_failing = true;
        } else if answered && failed == 0 && self.reference_failing {
            tracing::info!("reference data read again");
            self.reference_failing = false;
        }
        let symbols = self.reference_symbols();
        // **A part not yet asked about is asked about now**: a watchlist entry
        // on a dex nothing pinned waits for no interval, or a capture restart
        // would leave it uncaptured for up to one (measured 2026-11-29: five
        // minutes). Each symbol is asked once this way; one still unlisted
        // after that waits for the interval, so nothing is asked in a loop.
        let unasked = symbols.iter().any(|s| !self.reference_asked.contains(s));
        if let Some(referencer) = &mut self.referencer
            && !referencer.in_flight
            && (now_micros >= referencer.next_micros || unasked)
        {
            referencer.next_micros = now_micros.saturating_add(referencer.every_micros);
            if !symbols.is_empty() {
                referencer.in_flight = true;
                self.reference_asked = symbols.clone();
                let pending = (referencer.fetch)(symbols);
                let sender = referencer.sender.clone();
                tokio::spawn(async move {
                    let _ = sender.send(pending.await);
                });
            }
        }
        Ok(())
    }

    /// Record whether the sink took what it was given, logging only when the
    /// answer changes.
    fn note_sink(&mut self, reachable: bool) {
        if reachable == self.sink_reachable {
            return;
        }
        if reachable {
            tracing::info!("the sink is taking events again");
        } else {
            tracing::warn!(
                "the sink is refusing events; payloads are still recorded and the local status \
                 file still answers"
            );
        }
        self.sink_reachable = reachable;
    }

    /// Which pairs a payload is coverage of.
    ///
    /// The payload's own symbol where it names one — coverage is per
    /// `(ticker, series)`, and crediting every declared ticker for one ticker's
    /// frame would claim coverage we do not have. A payload naming no symbol
    /// covers many, as a universe fetch does, so it credits them all.
    fn covered_by(&self, payload: &Payload, series: Series) -> Vec<Ticker> {
        match payload
            .symbol
            .as_ref()
            .and_then(|s| self.wiring.adapter.venue_ticker(&payload.channel, s))
        {
            Some(ticker) => vec![ticker],
            None => self
                .wiring
                .declared
                .iter()
                .filter(|s| s.series == series)
                .map(|s| s.ticker.clone())
                .collect(),
        }
    }

    /// A live frame the venue sent.
    pub fn take_frame(&mut self, bytes: &[u8]) -> Result<(), CaptureError> {
        let now = self.wiring.clock.now_micros();
        let payload = self.wiring.adapter.classify(bytes, now);
        self.take(payload)
    }

    /// Commit what is buffered, on the flush timer.
    pub fn flush_if_due(&mut self, now_micros: i64) -> Result<bool, CaptureError> {
        let due = match self.last_flush_micros {
            None => true,
            Some(last) => now_micros - last >= (self.wiring.flush_secs as i64) * 1_000_000,
        };
        if !due {
            return Ok(false);
        }
        self.archive.flush()?;
        self.last_flush_micros = Some(now_micros);
        self.promote_if_due(now_micros);
        Ok(true)
    }

    /// Promote what is staged, at the promotion interval, or at every flush
    /// while the broker is missing events and for [`PROMPT_AFTER_MICROS`]
    /// after (`stage-capture-segments-in-its-volume`, design D5).
    ///
    /// **A promotion that fails does not stop capture.** Its payloads are
    /// durable where they are, the failure is on the status surface, and the
    /// next interval tries again: the archive refusing writes is a reason to
    /// keep recording, not to stop.
    fn promote_if_due(&mut self, now_micros: i64) {
        let Some(staging) = &self.wiring.staging else {
            return;
        };
        if let Some((_, to)) = staging.unpublished.as_ref().and_then(|u| u.peek()) {
            let until = to.saturating_add(PROMPT_AFTER_MICROS);
            self.prompt_until = Some(self.prompt_until.map_or(until, |u| u.max(until)));
        }
        let prompt = self.prompt_until.is_some_and(|until| now_micros <= until);
        let interval = (staging.promote_secs as i64).saturating_mul(1_000_000);
        let due = self
            .last_promote_micros
            .is_none_or(|last| now_micros - last >= interval);
        if !(prompt || due) {
            return;
        }
        self.last_promote_micros = Some(now_micros);
        if let Err(error) = self.archive.promote(now_micros) {
            tracing::warn!(%error, "could not promote what is staged; it stays staged and is tried again");
        }
    }

    /// The full snapshot, on its timer.
    ///
    /// **The local file first**, because that is the surface that works when
    /// the sink does not.
    pub fn publish_status_if_due(&mut self, now_micros: i64) -> bool {
        if now_micros - self.last_status_micros < (self.wiring.status_secs as i64) * 1_000_000 {
            return false;
        }
        self.last_status_micros = now_micros;
        let status = self.status(now_micros);

        let json = status.to_json();

        // **The file first, always.** Reversing this would put the report of a
        // broker outage behind the broker — and the local file exists precisely
        // because a surface that only lives on a bus cannot say the bus is
        // unreachable. The same shape as archive-before-normalise: the thing
        // that survives goes first.
        let file = StatusFile::new(&self.wiring.status_dir, self.wiring.adapter.venue());
        if let Err(error) = file.write(&json) {
            tracing::warn!(error = %error, "the local status file could not be written");
        }

        // Then the copy for a reader that is not on this box. A refusal here
        // costs nothing the file does not already hold.
        let _ = self
            .wiring
            .sink
            .emit_status(self.wiring.adapter.venue(), json.as_bytes());

        // The counters roll once the minute they are named for has elapsed —
        // not once per snapshot, which would report a pair as quiet between
        // one message and the next.
        self.coverage.roll_counts(now_micros, COUNT_WINDOW_MICROS);
        true
    }

    /// Everything this process holds, at one moment.
    pub fn status(&self, now_micros: i64) -> Status {
        let declared_pairs: Vec<(Ticker, Series)> = self
            .wiring
            .declared
            .iter()
            .map(|s| (s.ticker.clone(), s.series))
            .collect();

        // Every pair the process knows about — declared or merely seen —
        // appears, so a consumer can tell "not subscribed" from "monitoring is
        // broken".
        let mut pairs: Vec<(Ticker, Series)> = declared_pairs.clone();
        for pair in self.coverage.pairs() {
            if !pairs.contains(&pair) {
                pairs.push(pair);
            }
        }

        let pairs = pairs
            .into_iter()
            .map(|(ticker, series)| {
                let subscription = Subscription {
                    ticker: ticker.clone(),
                    series,
                };
                let declared = self.wiring.declared.contains(&subscription);
                let outcome = self.held.outcome(&subscription);

                // A state for every case, including the ones that mean nothing
                // should be arriving. Which of `live` and `stale` applies is a
                // statement about whether anything arrived in the last window —
                // **not a threshold, and not a verdict**.
                let state = match (declared, outcome) {
                    (_, Some(Outcome::Refused { .. })) => PairState::Refused,
                    (false, _) | (true, None) | (true, Some(Outcome::Pending)) => {
                        PairState::NotSubscribed
                    }
                    (true, Some(Outcome::Held)) => match self.wiring.clipped {
                        Clipped::Continuous | Clipped::Assumed24h => {
                            // **How long since anything arrived**, not whether
                            // a counter is above zero.
                            //
                            // The count is a TUMBLING window: it resets, and
                            // every pair that has not spoken since the reset
                            // reads as stale for no reason but the reset.
                            // Observed live with the window shared across
                            // pairs: five of twenty-four flipped to stale at
                            // the roll and took EIGHT SECONDS to come back,
                            // all healthy throughout.
                            //
                            // Staleness is a TRAILING window — *nothing has
                            // arrived in the last minute* — which is what the
                            // state has always been documented to mean and
                            // does not reset.
                            match self.coverage.last_recv(&ticker, series) {
                                Some(last) if now_micros - last <= COUNT_WINDOW_MICROS => {
                                    PairState::Live
                                }
                                _ => PairState::Stale,
                            }
                        }
                        // Staleness has to respect a calendar, or it fires
                        // every night for every instrument — the same false
                        // positive gap clipping exists to prevent, arriving
                        // through a different door.
                        Clipped::Sessions => PairState::Closed,
                    },
                };

                PairStatus {
                    ticker: ticker.clone(),
                    series,
                    state,
                    last_recv_micros: self.coverage.last_recv(&ticker, series),
                    last_event_micros: self.last_event.get(&(ticker, series)).copied(),
                    count: self.coverage.count(&subscription.ticker, series),
                    reason: match outcome {
                        Some(Outcome::Refused { reason }) => Some(reason.clone()),
                        _ => None,
                    },
                }
            })
            .collect();

        Status {
            venue: self.wiring.adapter.venue().clone(),
            observed_at_micros: now_micros,
            build: BUILD.to_string(),
            started_at_micros: self.started_at_micros,
            config_hash: self.wiring.config_hash.clone(),
            connection: match &self.session {
                None => Connection::Down,
                Some(s) if s.rotating() => Connection::Rotating,
                Some(_) => Connection::Connected,
            },
            session_age_secs: self.session.as_ref().map(|s| s.age_secs(now_micros)),
            next_handover_in_secs: self
                .session
                .as_ref()
                .and_then(|s| s.next_handover_in_secs(now_micros)),
            subs_held: self.held.count_held(),
            subs_declared: self.wiring.declared.len(),
            subs_refused: self.held.count_refused(),
            subscription_limit: self.wiring.adapter.subscription_limit(),
            subscriptions_per_instrument: self.wiring.adapter.subscriptions_per_instrument(),
            count_window_secs: (self.coverage.window_age_micros(now_micros) / 1_000_000) as u64,
            last_flush_micros: self.last_flush_micros,
            staging: self.archive.is_staging().then(|| {
                let staged = self.archive.staged();
                crate::capture::status::StagingStatus {
                    staged_payloads: staged.rows,
                    staged_bytes: staged.bytes,
                    oldest_staged_micros: staged.oldest_micros,
                    last_promoted_micros: self.archive.last_promoted_micros(),
                    promote_error: self.archive.promote_error().map(str::to_string),
                    set_aside: self.archive.set_aside(),
                }
            }),
            buffered: self.archive.buffered(),
            sink_dropped: self.wiring.sink.dropped(),
            walking: self.walking.clone(),
            requests: crate::capture::status::RequestStatus {
                weight_last_minute: self.spend.last_full_minute(now_micros),
                weight_since_start: self.spend.by_purpose().total(),
                by_purpose: self.spend.by_purpose(),
                allowance_per_minute: self.filler.as_ref().map(|filler| {
                    (self.wiring.adapter.declaration().budget.weight_per_minute
                        * filler.request.share)
                        .round() as u64
                }),
                refusals: self.spend.refusals(),
                last_refusal_micros: self.spend.last_refusal_micros(),
            },
            walked: self.walked.clone(),
            pairs,
            left: self
                .held
                .retired()
                .map(|(ticker, why)| crate::capture::status::LeftStatus {
                    ticker: ticker.clone(),
                    reason: why.reason.clone(),
                    at_micros: why.at_micros,
                })
                .collect(),
            watchlist: self
                .watching
                .as_ref()
                .map(|w| crate::capture::status::WatchlistStatus {
                    read: w.follow.is_read(),
                    lost: w.follow.lost().map(str::to_string),
                    followed: w.followed.len(),
                    not_followed: w
                        .not_followed
                        .iter()
                        .map(|(key, reason)| crate::capture::status::NotFollowed {
                            key: key.clone(),
                            reason: reason.clone(),
                        })
                        .collect(),
                }),
        }
    }

    /// Re-read the declaration. **Only an explicit operator act reaches this.**
    ///
    /// Configuration is never re-read on a file change: an edit should not
    /// silently change a running system, and the moment that matters most is
    /// the one where somebody is editing to understand rather than to change.
    pub fn operator_redeclared(&mut self, declared: Vec<Subscription>) {
        self.wiring.declared = declared.clone();
        self.held.declare(declared);
    }

    /// Subscriptions were just sent on a fresh session: close the tail of any
    /// gap still open for them, up to now.
    ///
    /// A restart's gap is published before the walk, and the walk runs before
    /// this. A lost session's gap ends when the loss is noticed, and the
    /// reconnect runs after it. Until now the stream was not asked, so neither
    /// span was covered, and a first frame cannot say so without inferring
    /// from silence.
    pub fn asked_again(&mut self, subscriptions: &[crate::venue::Subscription], now_micros: i64) {
        let pairs: Vec<(Ticker, Series)> = subscriptions
            .iter()
            .map(|s| (s.ticker.clone(), s.series))
            .collect();
        let tails = self.coverage.asked_again(&pairs, now_micros);
        if !tails.is_empty() {
            tracing::info!(
                gaps = tails.len(),
                "published the time the stream was not yet asked again"
            );
        }
        for (ticker, gap) in tails {
            self.emit_gap(&ticker, gap);
        }
    }

    /// A handover from a connection that showed it was alive after its
    /// replacement was subscribed. Coverage was continuous, so **no gap is
    /// published, because none occurred**, and the replacement is the session.
    fn handed_over(&mut self, subscribed_at_micros: i64, now_micros: i64) {
        // **A pair the replacement was the first to ask closes its gap here**
        // (record-restart-gaps-for-watched-pairs): a watched pair after a
        // restart joins the set through this handover, its restart gap still
        // open, and the replacement's subscription is where the stream was
        // asked for it again. Before the takeover stamps every pair covered,
        // or the time from the start to the subscription would read as covered.
        // A pair the replaced connection carried has no open gap: nothing.
        let declared = self.wiring.declared.clone();
        self.asked_again(&declared, subscribed_at_micros);
        self.coverage.handover_completed(now_micros);
        self.replacement_took_over(now_micros);
    }

    /// A handover from a connection that showed **nothing** within the venue's
    /// reply time after its replacement was subscribed: it was dead.
    ///
    /// Each pair's time from its own last receipt to the replacement's
    /// subscription is a `session_lost` gap, closed there, because the
    /// replacement covers from there. Until 2026-11-25 every handover claimed
    /// continuity, and a dead connection handed over left a silent hole:
    /// 16:41:58 to 16:44:16 that day, nine instruments recorded as watched.
    fn handed_over_from_dead(&mut self, subscribed_at_micros: i64, now_micros: i64) {
        let gaps = self
            .coverage
            .gaps_for_all(subscribed_at_micros, GapCause::SessionLost);
        for (ticker, gap) in gaps {
            self.queue_fill(&ticker, &gap, now_micros);
            self.emit_gap(&ticker, gap);
        }
        // Asked again at the subscription: the gaps end there, with no tail.
        let declared = self.wiring.declared.clone();
        self.asked_again(&declared, subscribed_at_micros);
        self.replacement_took_over(now_micros);
    }

    /// The replacement is the session now. Its subscriptions were sent before
    /// it took over, so they are sent and awaiting delivery, and `subs_held`
    /// climbs again from zero as they deliver.
    fn replacement_took_over(&mut self, now_micros: i64) {
        self.open_session(now_micros);
        let declared = self.wiring.declared.clone();
        for subscription in &declared {
            self.held.mark_sent(subscription);
        }
    }

    /// The session stopped delivering. Each pair's gap begins at **its own**
    /// last covered moment, not at the moment the loss was observed.
    pub fn session_lost(&mut self, now_micros: i64) {
        let gaps = self
            .coverage
            .gaps_for_all(now_micros, GapCause::SessionLost);
        for (ticker, gap) in gaps {
            self.queue_fill(&ticker, &gap, now_micros);
            self.emit_gap(&ticker, gap);
        }
        self.session = None;
    }

    /// Stop, having flushed. The marker this writes is what makes the next
    /// start report `downtime` rather than `crash_unflushed`.
    ///
    /// **Where capture stages, having promoted too**: a clean stop leaves
    /// staging empty, so the archive holds everything and an image that knows
    /// nothing of staging can follow. A promotion that fails leaves the stop
    /// unmarked; the next start promotes what is staged and reports the
    /// interval as a crash would, which overstates rather than hides.
    pub fn shutdown(&mut self) -> Result<(), CaptureError> {
        let now = self.wiring.clock.now_micros();
        self.archive.flush()?;
        if self.archive.is_staging() {
            self.archive.promote(now)?;
        }
        self.archive.mark_clean_shutdown(now);
        Ok(())
    }

    // ---- accessors for the driver and for tests ---------------------------

    /// Roll the counting window, for a test that needs one to have elapsed.
    #[cfg(any(test, feature = "testing"))]
    pub fn roll_for_test(&mut self, now_micros: i64) {
        self.coverage.roll_counts(now_micros, COUNT_WINDOW_MICROS);
    }

    /// The subscription ledger.
    pub fn held_mut(&mut self) -> &mut Held {
        &mut self.held
    }

    /// The coverage ledger.
    pub fn coverage_mut(&mut self) -> &mut Coverage {
        &mut self.coverage
    }

    /// What carries this venue's bytes.
    pub fn venue_transport(&self) -> crate::venue::Transport {
        self.wiring.adapter.transport()
    }

    /// The reference data this venue will only answer when asked.
    pub fn venue_reference(&self) -> Option<crate::venue::Reference> {
        self.wiring.adapter.reference()
    }

    /// The venue's stated request budget, for pacing.
    pub fn budget(&self) -> crate::venue::Budget {
        self.wiring.adapter.declaration().budget
    }

    /// Record an event this process generated, then emit it — **through the one
    /// path**, durable before it is emitted.
    pub fn record_generated_event(
        &mut self,
        venue: &str,
        envelope: Envelope,
    ) -> Result<(), CaptureError> {
        record_generated(
            &mut self.archive,
            self.wiring.sink.as_ref(),
            venue,
            envelope,
        )?;
        Ok(())
    }

    /// The sequence the record would next hand out — for asserting that the
    /// loop seeded it.
    pub fn archive_next_seq(&self) -> u64 {
        self.archive.peek_seq()
    }

    /// The venue.
    pub fn venue(&self) -> &Venue {
        self.wiring.adapter.venue()
    }

    /// Bytes that arrived, as this venue's adapter files them.
    ///
    /// For the loops that fetch outside the adapter — a poll's answer — and
    /// hand the bytes back to be classified by the one thing that knows how.
    pub fn classify(&self, bytes: &[u8], recv_micros: i64) -> crate::record::Payload {
        self.wiring.adapter.classify(bytes, recv_micros)
    }

    /// The clock the loop owns.
    pub fn now(&self) -> i64 {
        self.wiring.clock.now_micros()
    }

    fn open_session(&mut self, at_micros: i64) {
        self.session = Some(Session::opened(
            self.wiring.adapter.declaration().connection,
            at_micros,
        ));
        self.held.connection_lost();
    }

    /// The frames that subscribe a set, or none where the adapter does not
    /// stream.
    ///
    /// Unreachable in the second case: the transport said `Stream`. Named
    /// rather than unwrapped, because an adapter declaring a stream and
    /// offering no subscriber is a defect worth reading about.
    fn subscribe_frames_for(&self, subscriptions: &[crate::venue::Subscription]) -> Vec<String> {
        match self.wiring.adapter.streaming() {
            Some(streaming) => streaming.subscribe_frames(subscriptions),
            None => Vec::new(),
        }
    }

    /// Open a second socket and subscribe it, leaving the current one alone.
    ///
    /// Returns only once the venue has been asked, so the caller may close the
    /// connection this replaces. **It does not wait for delivery** — the
    /// overlap that would need is unbounded, and the frames already in flight
    /// on the old socket are what cover the difference.
    async fn open_replacement(
        endpoint: crate::venue::Endpoint,
        frames: &[String],
    ) -> Result<StreamSource, crate::source::SourceError> {
        let mut replacement = StreamSource::new(endpoint);
        replacement.connect().await?;
        replacement.subscribe(frames).await?;
        Ok(replacement)
    }

    /// Connect, subscribe, and deliver frames until the token is cancelled.
    ///
    /// The handover is the part worth reading: a replacement is opened **and
    /// subscribed** before the connection it replaces is closed, so coverage is
    /// continuous and no gap is published — because none occurred.
    ///
    /// **That claim was false until 2026-09-21.** The loop collapsed both
    /// handover acts into one and reconnected the single socket it held, which
    /// closes before it opens — then reported the handover as covered. Three
    /// rotations in a 24-minute soak lost 935 ms, 765 ms and 1,292 ms, each at
    /// an exact eight-minute boundary, and the run reported **zero gaps**.
    pub async fn run(
        &mut self,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> Result<(), CaptureError> {
        // **Dispatch on what the venue IS**, rather than assuming a socket.
        let (endpoint, keepalive) = match self.wiring.adapter.transport() {
            crate::venue::Transport::Stream { ws_url, keepalive } => (ws_url, keepalive),
            // A cursor venue has no socket to open. Refusing here is the point
            // of the transport declaration: the alternative is opening one and
            // sending it nothing.
            other => {
                return Err(CaptureError::NotAStream {
                    endpoint: other.endpoint().to_string(),
                });
            }
        };
        let mut backoff = crate::source::Backoff::default();
        // **`%endpoint` below, never the URL.** `Endpoint`'s only rendering is
        // the safe one, so a log line cannot reach for the other.
        let label = endpoint.to_string();
        let mut source = StreamSource::new(endpoint.clone());
        // **The second socket, held open across a handover.** `None` except
        // between `OpenReplacement` and `CloseReplaced`, which is one loop
        // iteration in the ordinary case.
        let mut replacement: Option<StreamSource> = None;

        while !shutdown.is_cancelled() {
            if let Err(error) = source.connect().await {
                tracing::warn!(endpoint = label, error = %error, "connect failed");
                let wait = backoff.next_wait();
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(wait) => {}
                }
                continue;
            }
            // **Not reset here.** A venue that accepts the connection and then
            // closes it straight away — too many subscriptions, a per-IP limit
            // — would otherwise be reconnected to with no wait at all, which
            // spends exactly the new-connection budget the backoff protects.
            // The backoff resets once the session has delivered something.
            let mut delivered = false;
            self.open_session(self.wiring.clock.now_micros());

            // Level-triggered: converge toward the declared set rather than
            // remembering what was sent last time.
            let convergence = self.held.converge();
            let frames = self.subscribe_frames_for(&convergence.to_subscribe);
            if let Err(error) = source.subscribe(&frames).await {
                tracing::warn!(error = %error, "subscribe failed");
            }
            for subscription in &convergence.to_subscribe {
                // **Sent, and nothing more.** It becomes held when a payload
                // arrives for it — see `take`. The comment that used to sit
                // here said this venue "confirms by delivering rather than by
                // acknowledging per subscription", and marked held straight
                // away on the strength of it. The venue does acknowledge: a
                // soak archived ninety-six `subscriptionResponse` frames, each
                // echoing one subscription. Either way, neither sending nor
                // being acknowledged is delivering.
                self.held.mark_sent(subscription);
            }
            self.asked_again(&convergence.to_subscribe, self.wiring.clock.now_micros());

            loop {
                if shutdown.is_cancelled() {
                    break;
                }
                let now = self.wiring.clock.now_micros();

                // **The act is decided first, then taken.** Holding a
                // mutable borrow of the session across the handover would
                // forbid reading the adapter for its subscribe frames, which
                // is the one thing the handover needs.
                match self.session.as_ref().map(|session| session.act(now)) {
                    // **Dead though it never closed.** A keepalive went
                    // unanswered for the venue's reply time. Measured on
                    // 2026-11-25: a change in the host's network killed a
                    // container's connection, and this loop said "connected"
                    // for minutes. Its silence is a gap for every pair, from
                    // each one's own last receipt; then connect again.
                    Some(Act::Dead) => {
                        let silent_secs = self
                            .session
                            .as_ref()
                            .map_or(0, |session| session.silent_secs(now));
                        tracing::warn!(
                            endpoint = label,
                            silent_secs,
                            "the connection answered no keepalive within the venue's reply time: \
                             dead though it never closed; its silence is a gap, connecting again"
                        );
                        self.session_lost(now);
                        break;
                    }
                    Some(Act::Keepalive) => {
                        if source.keepalive(&keepalive).await.is_err() {
                            // A keepalive that cannot be sent is a connection
                            // that has gone: its time is a gap, not a silence.
                            self.session_lost(now);
                            break;
                        }
                        if let Some(session) = &mut self.session {
                            session.keepalive_sent(now);
                        }
                    }
                    // **Open the replacement and keep reading this one.**
                    //
                    // Reconnecting from the top of the loop instead — which is
                    // what this did — closes the socket before the new one
                    // exists, because a `StreamSource` replaces any connection
                    // it held. It then called `handover_completed`, claiming
                    // coverage across a window with a hole in it.
                    //
                    // **Measured in a 24-minute soak**, three rotations and
                    // three holes: 935 ms, 765 ms and 1,292 ms at 8.01, 16.01
                    // and 24.03 minutes — with zero gaps reported.
                    Some(Act::OpenReplacement) => {
                        let declared = self.wiring.declared.clone();
                        let frames = self.subscribe_frames_for(&declared);
                        match Self::open_replacement(endpoint.clone(), &frames).await {
                            Ok(opened) => {
                                replacement = Some(opened);
                                // The moment it was subscribed, not the moment
                                // it was asked for: opening took time, and the
                                // replacement covers from here.
                                let subscribed = self.wiring.clock.now_micros();
                                if let Some(session) = &mut self.session {
                                    session.replacement_subscribed(subscribed);
                                }
                            }
                            Err(error) => {
                                // **The current connection is untouched.** A
                                // replacement that will not open is a reason
                                // to keep the one that works, and the venue's
                                // own lifetime bounds how long that can last.
                                tracing::warn!(
                                    endpoint = label,
                                    %error,
                                    "the replacement would not open; keeping the current connection"
                                );
                                if let Some(session) = &mut self.session {
                                    session.replacement_abandoned();
                                }
                            }
                        }
                    }
                    // **Now** the handover is free: the replacement is
                    // subscribed, and the one it replaces showed it was alive
                    // after that — or its venue does not answer keepalives,
                    // and nothing more can be asked.
                    Some(Act::CloseReplaced) => {
                        let subscribed = self
                            .session
                            .as_ref()
                            .and_then(|session| session.replacement_subscribed_at())
                            .unwrap_or(now);
                        if let Some(opened) = replacement.take() {
                            source = opened;
                            self.handed_over(subscribed, now);
                            tracing::info!(endpoint = label, "handed over");
                        }
                    }
                    // **The one it replaces was dead.** Asked to show it was
                    // alive, it showed nothing within the reply time, so its
                    // silence is a gap up to the replacement's subscription —
                    // not the coverage a handover would otherwise claim.
                    Some(Act::CloseDead) => {
                        let (subscribed, silent_secs) =
                            self.session.as_ref().map_or((now, 0), |session| {
                                (
                                    session.replacement_subscribed_at().unwrap_or(now),
                                    session.silent_secs(now),
                                )
                            });
                        if let Some(opened) = replacement.take() {
                            source = opened;
                            self.handed_over_from_dead(subscribed, now);
                            tracing::warn!(
                                endpoint = label,
                                silent_secs,
                                "handed over from a connection that showed nothing after its \
                                 replacement was subscribed: it was dead, and its silence is a gap"
                            );
                        }
                    }
                    Some(Act::Wait) | None => {}
                }

                self.flush_if_due(now)?;
                self.publish_status_if_due(now);
                // Never awaits: a finished page is taken, a due fill is
                // started as its own task, and the read below is never
                // cancelled for either.
                self.settle_step(now);
                self.fill_step(now)?;
                // An expiry is acted on here, on this loop's clock, and a
                // finished reference refresh is taken. Neither awaits.
                self.retire_step(now);
                self.reference_step(now)?;
                self.listing_step(now)?;
                self.watchlist_step(now);

                match source.next_frame().await {
                    Ok(Frame::Bytes(bytes)) => {
                        if !delivered {
                            delivered = true;
                            backoff.reset();
                        }
                        let at = self.wiring.clock.now_micros();
                        if let Some(session) = &mut self.session {
                            session.frame_received(at);
                        }
                        self.take_frame(&bytes)?
                    }
                    // Nothing to archive, and the connection is alive.
                    Ok(Frame::Control) => {
                        let at = self.wiring.clock.now_micros();
                        if let Some(session) = &mut self.session {
                            session.frame_received(at);
                        }
                    }
                    // **Not a gap by itself.** One quiet window says nothing:
                    // a quiet market and a dead connection deliver the same
                    // nothing. Whether the connection is dead is the session's
                    // to say, by its keepalive going unanswered (`Act::Dead`).
                    Ok(Frame::Idle) => {}
                    Ok(Frame::Closed) => {
                        self.session_lost(self.wiring.clock.now_micros());
                        break;
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "the session failed");
                        self.session_lost(self.wiring.clock.now_micros());
                        break;
                    }
                }
            }
            source.close().await;
            // A replacement held while the handover waited on the old
            // connection goes too: the next connect opens its own.
            if let Some(mut unused) = replacement.take() {
                unused.close().await;
            }
            // A session that delivered nothing waits before the next connect,
            // as a failed connect does. One that delivered reconnects at once:
            // every millisecond here is a millisecond of gap.
            if !delivered && !shutdown.is_cancelled() {
                let wait = backoff.next_wait();
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(wait) => {}
                }
            }
        }

        self.shutdown()
    }
}

/// One request the walk asks the caller to make.
///
/// Owned rather than borrowed so the caller may hand it straight to an async
/// client without threading a lifetime through the future it returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetch {
    /// Which series.
    pub series: Series,
    /// Our name for the instrument.
    pub ticker: Ticker,
    /// **The venue's** name for it, resolved at the seam.
    pub symbol: String,
    /// The bar width, in microseconds.
    pub interval_micros: i64,
    /// The venue's own label for that width, where the request carries one.
    pub interval_label: Option<String>,
    /// The range's start.
    pub from_micros: i64,
    /// The range's end.
    pub to_micros: i64,
}

/// What a walk was asked to cover.
#[derive(Debug, Clone, PartialEq)]
pub struct WalkRequest {
    /// Which series at which bar widths.
    ///
    /// The caller states the widths because *which* history is wanted is a
    /// configuration, not a venue fact. Whether a width may resume from the
    /// record is a venue fact, and [`WalkInterval`] carries that.
    pub items: Vec<(Series, WalkInterval)>,
    /// The share of the venue's stated budget this walk may take.
    pub share: f64,
    /// How far back a cold start goes.
    pub cold_start_days: u32,
    /// The most requests one series will make.
    pub cap: u32,
}

impl Capture {
    /// Walk the history, through the **one path**.
    ///
    /// Takes the fetch as a closure, so the loop can be driven with no network
    /// at all — which is what lets the ordering below be asserted in a test
    /// rather than asserted about.
    ///
    /// Every page it gets is [`Capture::take`]n: archived verbatim, then
    /// normalised, then emitted, exactly as a live frame is. There is no second
    /// route into the record for history, because a second route is a second
    /// chance to get the ordering wrong.
    ///
    /// The status file is published on its own timer **while this runs**. A
    /// backfill of several hundred requests is minutes of work, and a process
    /// that went silent for it would be indistinguishable from a stuck one.
    pub async fn walk<F, Fut>(
        &mut self,
        request: &WalkRequest,
        fetch: F,
    ) -> Result<Vec<WalkOutcome>, CaptureError>
    where
        F: Fn(Fetch) -> Fut,
        Fut: std::future::Future<Output = FetchResult>,
    {
        let now = self.wiring.clock.now_micros();
        let venue = self.wiring.adapter.venue().as_str().to_string();
        // Owned: the planner borrows it, and `self` is borrowed mutably below.
        let declaration = self.wiring.adapter.declaration().clone();
        let planner = Walk::new(
            &declaration,
            request.share,
            request.cold_start_days,
            request.cap,
        );

        let mut outcomes = Vec::new();
        for (series, interval) in &request.items {
            let (series, interval) = (*series, *interval);
            if !declaration.serves_historically(series) {
                // Not an error and not a silence: the venue does not hand this
                // back, so the interval stays a gap and is published as one.
                tracing::info!(
                    venue,
                    series = series.as_str(),
                    "not served historically; it stays a gap rather than a claim of coverage"
                );
                continue;
            }
            let instruments = self.instruments_for(series);
            if instruments.is_empty() {
                continue;
            }

            let ask = planner.ask(&self.archive, &venue, series, interval, now);
            let label = self.wiring.adapter.interval_label(interval.interval_micros);
            let outcome = match planner.direction(series) {
                PageDirection::MostRecent => {
                    let steps =
                        planner.plan(series, ask.from_micros, now, interval.interval_micros);
                    let failed = self
                        .walk_steps(&planner, &steps, &instruments, &label, &ask, now, &fetch)
                        .await?;
                    planner
                        .outcome(series, &steps, &ask, now, instruments.len())
                        .with_failures(failed)
                }
                PageDirection::ForwardFromStart => {
                    self.walk_forward(
                        &planner,
                        series,
                        &instruments,
                        &label,
                        &ask,
                        now,
                        request.cap,
                        &fetch,
                    )
                    .await?
                }
            };
            // **A walk that came back short is an error to read**, though not a
            // failed unit: the venue refused it, and a restart would ask again
            // into the same refusal.
            if outcome.came_back_short() {
                tracing::error!(venue, "{}", outcome.report());
            } else {
                tracing::info!(venue, "{}", outcome.report());
            }
            outcomes.push(outcome);
        }

        // Cleared before returning: a walk that is over must not be visible as
        // one running.
        self.walking = None;
        self.archive.flush()?;
        Ok(outcomes)
    }

    /// Which instruments a series is declared for, with the venue's own name
    /// for each.
    ///
    /// An instrument the seam cannot name is **skipped loudly**. Composing a
    /// symbol here would be the venue boundary leaking into the loop, and
    /// asking for one the venue does not know would spend the budget on a
    /// refusal.
    fn instruments_for(&self, series: Series) -> Vec<(Ticker, String)> {
        let mut out: Vec<(Ticker, String)> = Vec::new();
        for subscription in &self.wiring.declared {
            if subscription.series != series {
                continue;
            }
            if out.iter().any(|(t, _)| *t == subscription.ticker) {
                continue;
            }
            match self.wiring.adapter.venue_symbol(&subscription.ticker) {
                Some(symbol) => out.push((subscription.ticker.clone(), symbol)),
                None => tracing::warn!(
                    ticker = subscription.ticker.as_str(),
                    "the seam has no venue symbol for it, so its history is not walked"
                ),
            }
        }
        out
    }

    /// The backward shape: spans of the most recent rows, every instrument at
    /// every step.
    #[allow(clippy::too_many_arguments)]
    async fn walk_steps<F, Fut>(
        &mut self,
        planner: &Walk<'_>,
        steps: &[crate::capture::walk::Step],
        instruments: &[(Ticker, String)],
        label: &Option<String>,
        ask: &crate::capture::walk::Ask,
        to_micros: i64,
        fetch: &F,
    ) -> Result<Vec<crate::capture::FailedFetch>, CaptureError>
    where
        F: Fn(Fetch) -> Fut,
        Fut: std::future::Future<Output = FetchResult>,
    {
        let mut made = 0u32;
        let mut failed = Vec::new();
        for step in steps {
            for (ticker, symbol) in instruments {
                if let Err(error) = self
                    .one_fetch(
                        fetch,
                        Fetch {
                            series: step.series,
                            ticker: ticker.clone(),
                            symbol: symbol.clone(),
                            interval_micros: step.interval_micros,
                            interval_label: label.clone(),
                            from_micros: step.from_micros,
                            to_micros: step.to_micros,
                        },
                        false,
                    )
                    .await?
                {
                    failed.push(crate::capture::FailedFetch {
                        ticker: ticker.clone(),
                        from_micros: step.from_micros,
                        to_micros: step.to_micros,
                        error: error.message,
                    });
                }
                made += 1;
                self.walking = Some(WalkStatus {
                    series: step.series,
                    interval_micros: step.interval_micros,
                    from_micros: ask.from_micros,
                    to_micros,
                    reached_micros: step.to_micros,
                    requests_made: made,
                });
                let pause = planner.pause_ms(
                    step.series,
                    step.interval_micros,
                    step.from_micros,
                    step.to_micros,
                );
                self.tick_while_walking(std::time::Duration::from_millis(pause))
                    .await?;
            }
        }
        Ok(failed)
    }

    /// The forward shape: page from the start, advancing past the last row's
    /// time, stopping on a short page.
    ///
    /// Per instrument, because each one's history begins when it was listed and
    /// a shared cursor would page one of them past its own rows.
    #[allow(clippy::too_many_arguments)]
    async fn walk_forward<F, Fut>(
        &mut self,
        planner: &Walk<'_>,
        series: Series,
        instruments: &[(Ticker, String)],
        label: &Option<String>,
        ask: &crate::capture::walk::Ask,
        to_micros: i64,
        cap: u32,
        fetch: &F,
    ) -> Result<WalkOutcome, CaptureError>
    where
        F: Fn(Fetch) -> Fut,
        Fut: std::future::Future<Output = FetchResult>,
    {
        let page_rows = planner.page_rows(series);
        let mut made = 0u32;
        let mut capped = false;
        let mut failed = Vec::new();
        // The point EVERY instrument reached: the minimum. A maximum would
        // claim coverage the slowest of them does not have.
        let mut reached: Option<i64> = None;

        for (ticker, symbol) in instruments {
            let mut from = ask.from_micros;
            let mut pages = 0u32;
            let mut here = ask.from_micros;
            loop {
                if pages >= cap {
                    capped = true;
                    break;
                }
                let payload = self
                    .one_fetch(
                        fetch,
                        Fetch {
                            series,
                            ticker: ticker.clone(),
                            symbol: symbol.clone(),
                            interval_micros: ask.interval_micros,
                            interval_label: label.clone(),
                            from_micros: from,
                            to_micros,
                        },
                        true,
                    )
                    .await?;
                pages += 1;
                made += 1;

                // **A page that never came is not coverage**, and there is no
                // paging past it: where the next page starts is read from this
                // one. The instrument stops here, at where it asked from.
                let end = match payload {
                    Ok(end) => end,
                    Err(error) => {
                        failed.push(crate::capture::FailedFetch {
                            ticker: ticker.clone(),
                            from_micros: from,
                            to_micros,
                            error: error.message,
                        });
                        here = from;
                        break;
                    }
                };
                // Where the page ended is the ADAPTER's reading: the loop does
                // not parse a venue's payload. `None` stops the walk rather
                // than paging forever from a time it invented.
                let Some(end) = end else {
                    here = to_micros;
                    break;
                };
                here = end.last_micros;
                if end.rows < page_rows {
                    // A short page is the last page.
                    here = to_micros;
                    break;
                }
                let pause = planner.pause_ms(series, ask.interval_micros, from, to_micros);
                // Past the last row, so the venue does not hand back the same
                // page forever.
                from = end.last_micros + 1;

                self.walking = Some(WalkStatus {
                    series,
                    interval_micros: ask.interval_micros,
                    from_micros: ask.from_micros,
                    to_micros,
                    reached_micros: here,
                    requests_made: made,
                });
                self.tick_while_walking(std::time::Duration::from_millis(pause))
                    .await?;
            }
            reached = Some(match reached {
                None => here,
                Some(current) => current.min(here),
            });
        }

        Ok(WalkOutcome {
            series,
            interval_micros: ask.interval_micros,
            asked_from_micros: ask.asked_from_micros,
            venue_reach_micros: ask.venue_reach_micros,
            requested_from_micros: ask.from_micros,
            requested_to_micros: to_micros,
            reached_micros: reached.unwrap_or(ask.from_micros),
            capped,
            requests_made: made,
            forward: true,
            failed: Vec::new(),
        }
        .with_failures(failed))
    }

    /// One fetch, through the one path.
    ///
    /// A fetch that **fails** is logged and handed back rather than fatal: a
    /// venue refusing one range is not a reason to abandon the rest. The outer
    /// error is ours (the archive); the inner one is the venue's, and the
    /// caller records its range as not covered.
    ///
    /// **A refusal to pace is a wait first.** The same page is asked again
    /// after the venue's `Retry-After`, or a minute, at most
    /// [`THROTTLE_RETRIES`] times; a wait over [`THROTTLE_WAIT_MAX_SECS`] fails
    /// the page at once. Asking again at once spends the allowance on
    /// refusals, which is what a venue that bans (Binance's 418) punishes.
    async fn one_fetch<F, Fut>(
        &mut self,
        fetch: &F,
        request: Fetch,
        read_end: bool,
    ) -> Result<Result<Option<PageEnd>, FetchFailure>, CaptureError>
    where
        F: Fn(Fetch) -> Fut,
        Fut: std::future::Future<Output = FetchResult>,
    {
        let mut retries = 0u32;
        loop {
            match fetch(request.clone()).await {
                Ok(payload) => {
                    // **Where it ended, read before the page is taken**, not a
                    // copy of the whole page kept to read it from afterwards —
                    // up to 5,000 candles copied per walked page to answer two
                    // numbers, and dropped unread by a caller that wanted none.
                    let end = if read_end {
                        self.wiring.adapter.page_end(&payload)
                    } else {
                        None
                    };
                    self.take(payload)?;
                    self.spent(
                        crate::capture::spend::Purpose::Walk,
                        request.series,
                        self.wiring.clock.now_micros(),
                    );
                    return Ok(Ok(end));
                }
                Err(failure)
                    if failure.throttled
                        && retries < THROTTLE_RETRIES
                        && failure.wait_secs() <= THROTTLE_WAIT_MAX_SECS =>
                {
                    retries += 1;
                    self.spend.refused(self.wiring.clock.now_micros());
                    tracing::warn!(
                        error = %failure,
                        ticker = request.ticker.as_str(),
                        from = request.from_micros,
                        wait_secs = failure.wait_secs(),
                        retry = retries,
                        "the venue refused to pace; the same page is asked again after the wait"
                    );
                    self.tick_while_walking(std::time::Duration::from_secs(failure.wait_secs()))
                        .await?;
                }
                Err(failure) => {
                    if failure.throttled {
                        self.spend.refused(self.wiring.clock.now_micros());
                    }
                    tracing::warn!(
                        error = %failure,
                        ticker = request.ticker.as_str(),
                        from = request.from_micros,
                        to = request.to_micros,
                        "a historical fetch failed; the rest of the walk continues"
                    );
                    return Ok(Err(failure));
                }
            }
        }
    }

    /// Between requests: pay the venue's pace, and keep the surfaces alive.
    async fn tick_while_walking(&mut self, pace: std::time::Duration) -> Result<(), CaptureError> {
        let now = self.wiring.clock.now_micros();
        self.flush_if_due(now)?;
        self.publish_status_if_due(now);
        if !pace.is_zero() {
            tokio::time::sleep(pace).await;
        }
        Ok(())
    }
}

/// Queue a fill, **one per pair**: a fill for a (ticker, series, width)
/// already queued widens that one rather than standing beside it.
///
/// Every queueing goes through here. A multi-page fill queued its next step
/// straight onto the queue, and a failed first step was queued again the same
/// way and re-planned from its start — so each failure added another copy of
/// the next step, each a full page of the venue's weight.
fn merge_into(queue: &mut Vec<Fill>, fill: Fill) {
    match queue.iter_mut().find(|queued| {
        queued.ticker == fill.ticker
            && queued.series == fill.series
            && queued.interval_micros == fill.interval_micros
    }) {
        Some(queued) => {
            queued.from_micros = queued.from_micros.min(fill.from_micros);
            queued.due_micros = queued.due_micros.max(fill.due_micros);
            // Failures carried by either still count toward the cap, or a
            // merge would reset a failing fill's attempts and ask forever.
            queued.attempts = queued.attempts.max(fill.attempts);
            // A history fill's report survives a gap or a settle merged
            // into it: the chain still asks from the earlier start.
            if queued.history.is_none() {
                queued.history = fill.history;
            }
            queued.settle = queued.settle && fill.settle;
        }
        None => queue.push(fill),
    }
}

/// Filling the gaps this process publishes while running.
///
/// The boot walk resumes from the record's latest receipt, so it never looks
/// behind it: a session lost mid-run left candles and funding the venue would
/// have handed back missing until somebody noticed. The fill asks for them —
/// **inside the live loop and never in its way**. The walk sleeps between
/// requests, which is right before the subscription and wrong during it, so a
/// fill runs as its own task, one at a time, paced from the walk's share of
/// the budget, and its page is taken between frames through the one path.
impl Capture {
    /// Give the live loop a fetch, and the walk request it paces and caps by.
    ///
    /// Until this is called a lost session publishes its gaps and asks for
    /// nothing, which is what every loop did before.
    pub fn fill_with<F, Fut>(&mut self, request: WalkRequest, fetch: F)
    where
        F: Fn(Fetch) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = FetchResult> + Send + 'static,
    {
        let fetch: FillFetch = Arc::new(move |request| Box::pin(fetch(request)));
        let (sender, results) = tokio::sync::mpsc::unbounded_channel();
        self.filler = Some(Filler {
            request,
            fetch,
            queue: Vec::new(),
            in_flight: None,
            sender,
            results,
            next_start_micros: None,
            settle: None,
        });
    }

    /// The newest bar the record's fetched pages hold, per instrument, of each
    /// candle width in `items` that the stream does not push. Logged with how
    /// long the read took: it runs once a boot, before the stream connects,
    /// so it delays the subscription by that long and stalls no stream.
    fn held_bars(
        &self,
        items: &[(Series, WalkInterval)],
        cold_start_days: u32,
        now_micros: i64,
    ) -> std::collections::BTreeMap<(Ticker, i64), i64> {
        let mut wanted = std::collections::BTreeSet::new();
        for (series, interval) in items {
            if *series != Series::Candles || interval.need_micros.is_none() {
                continue;
            }
            for (ticker, _) in self.instruments_for(*series) {
                wanted.insert((ticker, interval.interval_micros));
            }
        }
        if wanted.is_empty() {
            return std::collections::BTreeMap::new();
        }
        let started = self.wiring.clock.now_micros();
        let mut roots = vec![self.archive.root()];
        roots.extend(self.archive.staging_root());
        let adapter = self.wiring.adapter.as_ref();
        let held = crate::capture::walk::newest_held_bars(
            &roots,
            adapter.venue().as_str(),
            adapter,
            &|label| adapter.interval_micros(label),
            &wanted,
            now_micros - i64::from(cold_start_days) * 86_400 * 1_000_000,
            now_micros,
        );
        tracing::info!(
            wanted = wanted.len(),
            found = held.len(),
            took_ms = (self.wiring.clock.now_micros() - started) / 1_000,
            "read the record for the newest held bar of each walked width"
        );
        held
    }

    /// Note what the declared history asks for one instrument at one walked
    /// width, replacing what an earlier ask of the pair noted.
    fn walked_from(
        &mut self,
        ticker: &Ticker,
        interval_micros: i64,
        resumed: bool,
        from_micros: i64,
        unrecoverable: Option<(i64, i64)>,
    ) {
        self.walked
            .retain(|w| !(w.ticker == *ticker && w.interval_micros == interval_micros));
        self.walked.push(WalkedWidth {
            ticker: ticker.clone(),
            interval_micros,
            resumed,
            from_micros,
            bars: 0,
            unrecoverable_from_micros: unrecoverable.map(|(from, _)| from),
            unrecoverable_to_micros: unrecoverable.map(|(_, to)| to),
        });
    }

    /// Count the bars a history fill's page returned against its pair.
    fn note_walked(&mut self, fill: &Fill, rows: usize) {
        if fill.history.is_none() || fill.series != Series::Candles {
            return;
        }
        if let Some(walked) = self
            .walked
            .iter_mut()
            .find(|w| w.ticker == fill.ticker && w.interval_micros == fill.interval_micros)
        {
            walked.bars += rows as u64;
        }
    }

    /// Count the weight of the page the one path just took, by the venue's
    /// own rule and the rows the page carried.
    fn spent(&mut self, purpose: crate::capture::spend::Purpose, series: Series, now_micros: i64) {
        let rows = u32::try_from(self.last_emitted).unwrap_or(u32::MAX);
        let weight = self
            .wiring
            .adapter
            .declaration()
            .paging(series)
            .map_or(1, |paging| paging.weight(rows));
        self.spend.answered(purpose, u64::from(weight), now_micros);
    }

    /// Queue the widths that ask for a stated need, rather than resuming from
    /// the record, as **history fills**: one per instrument per item, from
    /// where the walk would have asked (the venue's reach, or the declared
    /// funding depth), paced, retried and dropped like any fill.
    ///
    /// Why here and not in the boot walk: the walk runs before the live
    /// subscription, and at the venue's weight a deep walk is 6 to 36 minutes
    /// of no quotes and no trades after every restart
    /// (`planning/pace-by-the-venue-weight.md`). A width that never resumed
    /// from the record cannot be mistaken for coverage the record had, so
    /// nothing requires it to precede the stream.
    ///
    /// Needs [`Capture::fill_with`] first; without a fill, nothing is asked.
    pub fn fill_history(&mut self, items: &[(Series, WalkInterval)]) {
        let now = self.wiring.clock.now_micros();
        let venue = self.wiring.adapter.venue().as_str().to_string();
        let declaration = self.wiring.adapter.declaration().clone();
        let Some(request) = self.filler.as_ref().map(|f| f.request.clone()) else {
            tracing::warn!("no fill was given a fetch, so declared history is not asked");
            return;
        };
        let planner = Walk::new(
            &declaration,
            request.share,
            request.cold_start_days,
            request.cap,
        );
        let held = self.held_bars(items, request.cold_start_days, now);
        for (series, interval) in items {
            let (series, interval) = (*series, *interval);
            if !declaration.serves_historically(series) {
                continue;
            }
            let ask = planner.ask(&self.archive, &venue, series, interval, now);
            let walked_width = series == Series::Candles && interval.need_micros.is_some();
            let instruments = self.instruments_for(series);
            let mut resumed = 0usize;
            for (ticker, _) in &instruments {
                // **A walked bar width resumes from the record, per
                // instrument** (`capture-history-walk`): from the newest bar
                // of it a fetched page holds, less the overlap, and never
                // before the venue's reach. Whole where none is held.
                let newest = held.get(&(ticker.clone(), interval.interval_micros));
                let (from_micros, asked_from_micros) = match newest {
                    Some(newest) => {
                        let wanted = newest - planner.overlap_micros();
                        (wanted.max(ask.from_micros), wanted)
                    }
                    None => (ask.from_micros, ask.asked_from_micros),
                };
                if walked_width {
                    // The next bar after the newest held opens before the
                    // venue's oldest: what lies between is gone from the venue.
                    let lost = newest
                        .map(|newest| newest + interval.interval_micros)
                        .filter(|next| *next < ask.from_micros)
                        .map(|next| (next, ask.from_micros));
                    if let Some((lost_from, lost_to)) = lost {
                        tracing::error!(
                            venue,
                            ticker = ticker.as_str(),
                            interval_micros = interval.interval_micros,
                            from = lost_from,
                            to = lost_to,
                            "bars between the newest the record holds and the oldest the venue \
                             serves cannot be recovered from the venue"
                        );
                    }
                    resumed += usize::from(newest.is_some());
                    self.walked_from(
                        ticker,
                        interval.interval_micros,
                        newest.is_some(),
                        from_micros,
                        lost,
                    );
                }
                self.enqueue(Fill {
                    ticker: ticker.clone(),
                    series,
                    interval_micros: interval.interval_micros,
                    from_micros,
                    due_micros: now,
                    attempts: 0,
                    history: Some(HistoryFill {
                        asked_from_micros,
                        pages: 0,
                        last_step: false,
                    }),
                    settle: false,
                });
            }
            tracing::info!(
                venue,
                series = series.as_str(),
                interval_micros = interval.interval_micros,
                whole_from = ask.from_micros,
                instruments = instruments.len(),
                resumed,
                "queued declared history as fills, paced inside the live loop"
            );
        }
    }

    /// Settle the candle bars closed while running, every `secs`, through the
    /// fill this was given by [`Capture::fill_with`]. Without a fill, nothing.
    pub fn settle_every(&mut self, secs: u64) {
        let now = self.wiring.clock.now_micros();
        let every_micros = secs as i64 * 1_000_000;
        if let Some(filler) = self.filler.as_mut() {
            filler.settle = Some(Settle {
                every_micros,
                next_micros: now + every_micros,
                boot_micros: now,
                settled: BTreeMap::new(),
            });
        }
    }

    /// **Settle the bars closed while running.** Never awaits: it only queues.
    ///
    /// The stream never sends a bar final — Hyperliquid's candle carries no
    /// closed flag and falls silent on a bar once the next opens — and the walk
    /// runs at boot, so a running capture held forming rows and no closes.
    /// Measured 2026-09-25: BTC's 1m bars held 11 finals in 15 live hours.
    ///
    /// At each tick, for each instrument and each candle width the walk was
    /// asked for, a fill is queued where a bar of that width has closed since
    /// that pair's last settle, from one width before it, so the bar open at
    /// the previous tick is asked again, closed. A 1m width is settled every
    /// tick, 1h once an hour. It is a fill like any other: paced, retried,
    /// dropped by name, and taken through the one path.
    pub fn settle_step(&mut self, now_micros: i64) {
        let Some(filler) = self.filler.as_ref() else {
            return;
        };
        let Some(settle) = filler.settle.as_ref() else {
            return;
        };
        if now_micros < settle.next_micros
            || !self
                .wiring
                .adapter
                .declaration()
                .serves_historically(Series::Candles)
        {
            return;
        }
        let widths: Vec<i64> = filler
            .request
            .items
            .iter()
            .filter(|(series, _)| *series == Series::Candles)
            .map(|(_, interval)| interval.interval_micros)
            .filter(|width| *width > 0)
            .collect();
        let instruments = self.instruments_for(Series::Candles);
        let mut due = Vec::new();
        for (ticker, _) in &instruments {
            for &width in &widths {
                let closed = now_micros.div_euclid(width) * width;
                let last = settle
                    .settled
                    .get(&(ticker.clone(), width))
                    .copied()
                    .unwrap_or(settle.boot_micros.div_euclid(width) * width);
                if closed > last {
                    due.push((ticker.clone(), width, last, closed));
                }
            }
        }
        for (ticker, width, last, closed) in due {
            self.enqueue(Fill {
                ticker: ticker.clone(),
                series: Series::Candles,
                interval_micros: width,
                from_micros: last - width,
                due_micros: now_micros,
                attempts: 0,
                history: None,
                settle: true,
            });
            if let Some(settle) = self.filler.as_mut().and_then(|f| f.settle.as_mut()) {
                settle.settled.insert((ticker, width), closed);
            }
        }
        if let Some(settle) = self.filler.as_mut().and_then(|f| f.settle.as_mut()) {
            settle.next_micros = now_micros + settle.every_micros;
        }
    }

    /// Queue a fill, **one per ticker, series and width**: a second for the
    /// same widens the first rather than spending the budget twice. The width
    /// is part of it because a settle queues several widths of one series.
    fn enqueue(&mut self, fill: Fill) {
        let Some(filler) = self.filler.as_mut() else {
            return;
        };
        merge_into(&mut filler.queue, fill);
    }

    /// Queue a gap published while running, if its series is one the venue
    /// hands back and the walk was asked for.
    ///
    /// A second loss on a pair before its fill starts **widens** that fill
    /// rather than adding another: one request covers both, and the budget is
    /// spent once.
    fn queue_fill(&mut self, ticker: &Ticker, gap: &Gap, noticed_micros: i64) {
        let Some(filler) = self.filler.as_mut() else {
            return;
        };
        if !self
            .wiring
            .adapter
            .declaration()
            .serves_historically(gap.series)
        {
            return;
        }
        let Some((_, interval)) = filler
            .request
            .items
            .iter()
            .find(|(series, _)| *series == gap.series)
        else {
            return;
        };
        let declaration = self.wiring.adapter.declaration();
        let overlap = Walk::new(
            declaration,
            filler.request.share,
            filler.request.cold_start_days,
            filler.request.cap,
        )
        .overlap_micros();
        let fill = Fill {
            ticker: ticker.clone(),
            series: gap.series,
            interval_micros: interval.interval_micros,
            from_micros: gap.from_micros - overlap,
            due_micros: noticed_micros + interval.interval_micros,
            attempts: 0,
            history: None,
            settle: false,
        };
        self.enqueue(fill);
    }

    /// One turn of the fill, **never awaiting**: take the pages that came
    /// back, then start the next due fill if none is out and the pace allows.
    ///
    /// Called by the live loop between frames. A page waits at most one poll
    /// window to be taken, and its receipt time was set when it arrived, not
    /// when it is taken.
    pub fn fill_step(&mut self, now_micros: i64) -> Result<(), CaptureError> {
        let Some(filler) = self.filler.as_mut() else {
            return Ok(());
        };
        let mut returned = Vec::new();
        while let Ok(result) = filler.results.try_recv() {
            returned.push((filler.in_flight.take(), result));
        }
        for (fill, (request, result)) in returned {
            self.fill_returned(fill, request, result, now_micros)?;
        }
        self.start_due_fill(now_micros);
        Ok(())
    }

    /// A fill's page came back, or its request failed.
    fn fill_returned(
        &mut self,
        fill: Option<Fill>,
        request: Fetch,
        result: FetchResult,
        now_micros: i64,
    ) -> Result<(), CaptureError> {
        let Some(mut fill) = fill else {
            return Ok(());
        };
        match result {
            Ok(page) => {
                // **A full forward page is not the last one**: continue from
                // past its last row, as the walk does. The adapter reads where
                // it ended — before the page is taken, rather than from a copy
                // of the whole page kept for it; the loop parses no venue
                // payload.
                let forward_rows = self
                    .wiring
                    .adapter
                    .declaration()
                    .paging(fill.series)
                    .filter(|p| p.direction == PageDirection::ForwardFromStart)
                    .map(|p| p.max_rows_per_call);
                let next_from = forward_rows.and_then(|full| {
                    self.wiring
                        .adapter
                        .page_end(&page)
                        .filter(|end| end.rows >= full)
                        .map(|end| end.last_micros + 1)
                });
                self.take(page)?;
                let purpose = if fill.history.is_some() {
                    crate::capture::spend::Purpose::History
                } else if fill.settle {
                    crate::capture::spend::Purpose::Settle
                } else {
                    crate::capture::spend::Purpose::Gap
                };
                self.spent(purpose, fill.series, now_micros);
                self.note_walked(&fill, self.last_emitted);
                if fill.history.is_some() {
                    tracing::info!(
                        ticker = request.ticker.as_str(),
                        series = request.series.as_str(),
                        interval_micros = request.interval_micros,
                        from = request.from_micros,
                        to = request.to_micros,
                        "took a page of declared history"
                    );
                } else {
                    tracing::info!(
                        ticker = request.ticker.as_str(),
                        series = request.series.as_str(),
                        from = request.from_micros,
                        to = request.to_micros,
                        "filled a gap published while running"
                    );
                }
                let cap = self.filler.as_ref().map_or(0, |f| f.request.cap);
                match (next_from, fill.history) {
                    (Some(_), Some(history)) if history.pages >= cap => {
                        tracing::error!(
                            ticker = fill.ticker.as_str(),
                            series = fill.series.as_str(),
                            interval_micros = fill.interval_micros,
                            asked_from = history.asked_from_micros,
                            reached = request.to_micros.min(next_from.unwrap_or(i64::MAX)),
                            pages = history.pages,
                            cap,
                            "a history fill reached capture.walk_cap and stops; raise it or \
                             accept the shorter history explicitly. Capture continues"
                        );
                    }
                    (Some(from), _) => {
                        if let Some(filler) = self.filler.as_mut() {
                            merge_into(
                                &mut filler.queue,
                                Fill {
                                    from_micros: from,
                                    due_micros: now_micros,
                                    attempts: 0,
                                    ..fill
                                },
                            );
                        }
                    }
                    (None, Some(history)) if forward_rows.is_some() || history.last_step => {
                        tracing::info!(
                            ticker = fill.ticker.as_str(),
                            series = fill.series.as_str(),
                            interval_micros = fill.interval_micros,
                            asked_from = history.asked_from_micros,
                            reached = request.to_micros,
                            pages = history.pages,
                            "declared history taken: covered from where it asked to the \
                             moment of the last request"
                        );
                    }
                    (None, _) => {}
                }
            }
            Err(failure) => {
                fill.attempts += 1;
                if failure.throttled {
                    self.spend.refused(now_micros);
                }
                let Some(filler) = self.filler.as_mut() else {
                    return Ok(());
                };
                if failure.throttled {
                    // **The limit is per IP**: every fill holds off, not only
                    // this one, or the next asks into the same refusal.
                    let until = now_micros + failure.wait_secs() as i64 * 1_000_000;
                    filler.next_start_micros =
                        Some(filler.next_start_micros.map_or(until, |n| n.max(until)));
                }
                if fill.attempts >= filler.request.cap {
                    tracing::error!(
                        ticker = fill.ticker.as_str(),
                        series = fill.series.as_str(),
                        interval_micros = fill.interval_micros,
                        from = fill.from_micros,
                        attempts = fill.attempts,
                        history = fill.history.is_some(),
                        error = %failure,
                        "a fill could not be taken and is dropped: a gap's row stays in the \
                         record, and declared history covers only to `from`"
                    );
                } else {
                    tracing::warn!(
                        ticker = fill.ticker.as_str(),
                        series = fill.series.as_str(),
                        attempts = fill.attempts,
                        throttled = failure.throttled,
                        error = %failure,
                        "a fill's request failed; it is asked again"
                    );
                    fill.due_micros = if failure.throttled {
                        now_micros + failure.wait_secs() as i64 * 1_000_000
                    } else {
                        now_micros
                    };
                    // A page that never came is not a page the chain took:
                    // only `attempts` counts it, against the cap it is for.
                    if let Some(history) = &mut fill.history {
                        history.pages = history.pages.saturating_sub(1);
                    }
                    merge_into(&mut filler.queue, fill);
                }
            }
        }
        Ok(())
    }

    /// Start the earliest due fill, as its own task, if none is out and the
    /// walk's pace allows.
    fn start_due_fill(&mut self, now_micros: i64) {
        let declaration = self.wiring.adapter.declaration();
        let Some(filler) = self.filler.as_mut() else {
            return;
        };
        if filler.in_flight.is_some() {
            return;
        }
        let planner = Walk::new(
            declaration,
            filler.request.share,
            filler.request.cold_start_days,
            filler.request.cap,
        );
        if filler
            .next_start_micros
            .is_some_and(|next| now_micros < next)
        {
            return;
        }
        let Some(index) = filler
            .queue
            .iter()
            .enumerate()
            .filter(|(_, fill)| fill.due_micros <= now_micros)
            .min_by_key(|(_, fill)| fill.due_micros)
            .map(|(index, _)| index)
        else {
            return;
        };
        let mut fill = filler.queue.remove(index);
        let cap = filler.request.cap;
        // **The reach moves with the clock.** A history fill started a minute
        // after it was queued would otherwise plan a second step for the
        // minute, one more full page for a sliver the first already returns.
        if fill.history.is_some()
            && let Some(reach) = declaration.reach_micros(fill.series, fill.interval_micros)
        {
            fill.from_micros = fill.from_micros.max(now_micros - reach);
        }

        // The first step of the plan now; the rest queued behind it, so a long
        // outage is paged at the walk's pace rather than all at once.
        let steps = planner.plan(
            fill.series,
            fill.from_micros,
            now_micros,
            fill.interval_micros,
        );
        let Some(first) = steps.first() else {
            return;
        };
        if let Some(history) = fill.history.as_mut() {
            // Counted as each page starts, so a most-recent chain's queued
            // next step carries the count too.
            if history.pages >= cap {
                tracing::error!(
                    ticker = fill.ticker.as_str(),
                    series = fill.series.as_str(),
                    interval_micros = fill.interval_micros,
                    asked_from = history.asked_from_micros,
                    reached = fill.from_micros,
                    pages = history.pages,
                    cap,
                    "a history fill reached capture.walk_cap and stops; raise it or accept the \
                     shorter history explicitly. Capture continues"
                );
                return;
            }
            history.pages += 1;
            history.last_step = steps.len() == 1;
        }
        if let Some(next) = steps.get(1) {
            merge_into(
                &mut filler.queue,
                Fill {
                    from_micros: next.from_micros,
                    due_micros: now_micros,
                    attempts: 0,
                    ..fill.clone()
                },
            );
        }
        let pause_micros = planner.pause_ms(
            fill.series,
            fill.interval_micros,
            first.from_micros,
            first.to_micros,
        ) as i64
            * 1_000;
        let Some(symbol) = self.wiring.adapter.venue_symbol(&fill.ticker) else {
            tracing::warn!(
                ticker = fill.ticker.as_str(),
                "the seam has no venue symbol for it, so its gap is not filled"
            );
            return;
        };
        let request = Fetch {
            series: fill.series,
            ticker: fill.ticker.clone(),
            symbol,
            interval_micros: fill.interval_micros,
            interval_label: self.wiring.adapter.interval_label(fill.interval_micros),
            from_micros: first.from_micros,
            to_micros: first.to_micros,
        };
        let Some(filler) = self.filler.as_mut() else {
            return;
        };
        let future = (filler.fetch)(request.clone());
        let sender = filler.sender.clone();
        tokio::spawn(async move {
            // **Bounded here as well as in the client.** `in_flight` clears
            // only when an answer comes back, so a fetch that never returns
            // would stop every later fill for the life of the process.
            let result = tokio::time::timeout(FILL_TIMEOUT, future)
                .await
                .unwrap_or_else(|_| {
                    Err(FetchFailure::from(format!(
                        "no answer within {}s",
                        FILL_TIMEOUT.as_secs()
                    )))
                });
            // A loop that has stopped is not listening, and that is fine: the
            // gap row is already in the record.
            let _ = sender.send((request, result));
        });
        filler.in_flight = Some(fill);
        filler.next_start_micros = Some(now_micros + pause_micros);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_first_step_merges_with_its_queued_next_step() {
        // Step 2 was queued when step 1 started; step 1 failed and is queued
        // again. One fill for the pair, from step 1, still counting the
        // failure — not two, each asking a page.
        let fill = |from, attempts| Fill {
            ticker: Ticker::new("BTC").unwrap(),
            series: Series::Candles,
            interval_micros: 60_000_000,
            from_micros: from,
            due_micros: 0,
            attempts,
            history: None,
            settle: false,
        };
        let mut queue = Vec::new();
        merge_into(&mut queue, fill(2_000, 0));
        merge_into(&mut queue, fill(1_000, 1));
        assert_eq!(queue.len(), 1);
        assert_eq!(queue[0].from_micros, 1_000);
        assert_eq!(queue[0].attempts, 1, "a merge does not forgive a failure");
        // Another width of the same pair is its own fill.
        merge_into(
            &mut queue,
            Fill {
                interval_micros: 3_600_000_000,
                ..fill(1_000, 0)
            },
        );
        assert_eq!(queue.len(), 2);
    }
    use crate::adapters::hyperliquid::{Config as HlConfig, Hyperliquid, Instrument, Market};
    use crate::capture::clock::TestClock;
    use crate::sink::testing::RecordingSink;
    use crate::venue::Construct;
    use galata_wire::Origin;

    const SEC: i64 = 1_000_000;

    fn adapter() -> Box<dyn Adapter> {
        Box::new(
            Hyperliquid::new(
                HlConfig {
                    market: Market::Mainnet,
                    instruments: vec![Instrument::main("BTC"), Instrument::main("ETH")],
                    candle_interval: "1m".into(),
                },
                None,
            )
            .unwrap(),
        )
    }

    fn declared() -> Vec<Subscription> {
        ["BTC", "ETH"]
            .into_iter()
            .map(|t| Subscription {
                ticker: Ticker::new(t).unwrap(),
                series: Series::Quotes,
            })
            .collect()
    }

    struct Fixture {
        capture: Capture,
        clock: Arc<TestClock>,
        sink: Arc<RecordingSink>,
        _root: tempfile::TempDir,
    }

    fn fixture(start: i64) -> Fixture {
        let root = tempfile::tempdir().unwrap();
        let clock = Arc::new(TestClock::at(start));
        let sink = Arc::new(RecordingSink::default());
        let capture = Capture::new(Wiring {
            adapter: adapter(),
            sink: sink.clone(),
            clock: clock.clone(),
            archive_root: root.path().join("archive"),
            status_dir: root.path().join("status"),
            flush_secs: 2,
            status_secs: 1,
            declared: declared(),
            clipped: Clipped::Continuous,
            config_hash: "test".into(),
            staging: None,
        });
        Fixture {
            capture,
            clock,
            sink,
            _root: root,
        }
    }

    #[test]
    fn a_window_roll_does_not_make_a_live_pair_stale() {
        // **The count tumbles; staleness trails.** Deciding staleness from the
        // counter made every pair that had not spoken since the reset read as
        // stale because of the reset — five of twenty-four, for eight seconds,
        // once a minute, all healthy.
        let mut f = fixture(1_000);
        f.capture.take_frame(&bbo("BTC", 1)).unwrap();

        let live = |f: &mut Fixture, at: i64| {
            f.capture
                .status(at)
                .pairs
                .iter()
                .filter(|p| p.state == crate::capture::status::PairState::Live)
                .count()
        };

        // A second later it is live, as it should be.
        assert_eq!(live(&mut f, 1_000 + 1_000_000), 1);

        // Roll the counting window. Nothing about the venue changed.
        f.capture.roll_for_test(1_000 + COUNT_WINDOW_MICROS);
        assert_eq!(
            live(&mut f, 1_000 + COUNT_WINDOW_MICROS),
            1,
            "a roll is not a venue going quiet"
        );

        // A full window after the last message, it really is stale.
        assert_eq!(live(&mut f, 1_000 + 2 * COUNT_WINDOW_MICROS + 1_000_000), 0);
    }

    #[test]
    fn held_follows_delivery_and_not_sending() {
        // **`subs_held` is documented as "how many subscriptions the venue is
        // delivering".** Marking held on send made it read 2 of 2 before the
        // venue had said anything — and it would have read 2 of 2 if the
        // venue had ignored both.
        let mut f = fixture(1_000);

        // Sending is not delivering.
        for subscription in &declared() {
            f.capture.held_mut().mark_sent(subscription);
        }
        assert_eq!(f.capture.held_mut().count_held(), 0, "sent is not held");

        // One frame arrives, for BTC only.
        f.capture.take_frame(&bbo("BTC", 1)).unwrap();
        assert_eq!(f.capture.held_mut().count_held(), 1);

        // **The one the venue ignored is still visible.** Held below declared
        // is what says so, and it is the whole point of the distinction.
        assert_eq!(
            f.capture.status(2_000).subs_held,
            1,
            "the surface must not claim the quiet one"
        );
        assert_eq!(f.capture.status(2_000).subs_declared, 2);
        // `watchlist-api`: what is in use against the venue's own limit.
        let status = serde_json::to_value(f.capture.status(2_000)).unwrap();
        assert_eq!(status["subscription_limit"], 500);
        assert!(status["subscriptions_per_instrument"].as_u64().unwrap() >= 1);

        f.capture.take_frame(&bbo("ETH", 2)).unwrap();
        assert_eq!(f.capture.held_mut().count_held(), 2);
    }

    /// A `bbo` frame **in the shape the venue actually sends**, captured from a
    /// live run on 2026-09-20. The documented shape — `l2Book`'s
    /// `levels: [[bids],[asks]]` — is not what arrives.
    fn bbo(coin: &str, time_millis: i64) -> Vec<u8> {
        format!(
            r#"{{"channel":"bbo","data":{{"coin":"{coin}","time":{time_millis},"bbo":[{{"px":"81213.0","sz":"15.8","n":44}},{{"px":"81214.0","sz":"2.4","n":7}}]}}}}"#
        )
        .into_bytes()
    }

    #[test]
    fn the_loop_owns_every_clock_reading() {
        // No wall-clock time passes in this test, and every timestamp the
        // process produced came from the clock it was handed.
        let f = fixture(5_000 * SEC);
        assert_eq!(f.capture.now(), 5_000 * SEC);
        f.clock.advance_secs(10);
        assert_eq!(f.capture.now(), 5_010 * SEC);
    }

    /// What the loop does with the session's acts, second by second, on a
    /// connection that delivers no data. `answers_until`: the venue answers
    /// each keepalive 300 ms later while the second is before this, and
    /// nothing after it. Returns the act that stopped it, if one did.
    fn drive(f: &mut Fixture, seconds: i64, answers_until: i64) -> Option<Act> {
        for _ in 0..seconds {
            f.clock.advance_secs(1);
            let now = f.clock.now_micros();
            let answering = now < answers_until;
            let act = f.capture.session.as_ref().map(|s| s.act(now));
            match act {
                Some(Act::Keepalive) => {
                    let session = f.capture.session.as_mut().unwrap();
                    session.keepalive_sent(now);
                    if answering {
                        session.frame_received(now + 300_000);
                    }
                }
                Some(Act::OpenReplacement) => {
                    f.capture
                        .session
                        .as_mut()
                        .unwrap()
                        .replacement_subscribed(now);
                }
                Some(Act::CloseReplaced) => f.capture.handed_over(now, now),
                Some(Act::Wait) => {}
                other => return other,
            }
            f.capture.publish_status_if_due(now);
        }
        None
    }

    #[test]
    fn an_idle_poll_window_publishes_no_gap() {
        // The one place this rule is easy to break by accident. A quiet market
        // and a silently dead connection deliver the same nothing; what tells
        // them apart is the keepalive's answer, and this one is answered.
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();
        f.capture.open_session(f.clock.now_micros());
        f.capture.take_frame(&bbo("BTC", 1_000_000)).unwrap();

        // An hour of no data, every keepalive answered, seven handovers.
        let stopped = drive(&mut f, 3_600, i64::MAX);
        assert_eq!(stopped, None, "a live connection was found dead");

        let gaps = f
            .sink
            .emitted()
            .into_iter()
            .filter(|e| matches!(e.event, Event::Gap(_)))
            .count();
        assert_eq!(gaps, 0, "silence is never a gap");
    }

    #[test]
    fn a_lost_session_publishes_a_gap_per_pair_from_its_own_coverage() {
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();

        f.capture.take_frame(&bbo("BTC", 1_000_000)).unwrap();
        f.clock.advance_secs(30);
        f.capture.take_frame(&bbo("ETH", 1_030_000)).unwrap();

        f.clock.advance_secs(10);
        f.capture.session_lost(f.clock.now_micros());

        let gaps: Vec<Gap> = f
            .sink
            .emitted()
            .into_iter()
            .filter_map(|e| match e.event {
                Event::Gap(g) => Some(g),
                _ => None,
            })
            .collect();
        assert_eq!(gaps.len(), 2);
        let froms: std::collections::BTreeSet<i64> = gaps.iter().map(|g| g.from_micros).collect();
        assert_eq!(
            froms.len(),
            2,
            "each pair's gap begins at its own last coverage, not at one shared instant"
        );
        assert!(gaps.iter().all(|g| g.cause == GapCause::SessionLost));
    }

    /// The same record, clock and sink, as a process started again.
    fn restarted(f: &Fixture) -> Capture {
        Capture::new(Wiring {
            adapter: adapter(),
            sink: f.sink.clone(),
            clock: f.clock.clone(),
            archive_root: f._root.path().join("archive"),
            status_dir: f._root.path().join("status"),
            flush_secs: 2,
            status_secs: 1,
            declared: declared(),
            clipped: Clipped::Continuous,
            config_hash: "test".into(),
            staging: None,
        })
    }

    // ---- stage-capture-segments-in-its-volume ------------------------------

    /// A capture that stages, over `f`'s record, clock and sink: started
    /// fresh or again, as a process would be.
    fn staged(f: &Fixture, unpublished: Option<crate::sink::Unpublished>) -> Capture {
        Capture::new(Wiring {
            adapter: adapter(),
            sink: f.sink.clone(),
            clock: f.clock.clone(),
            archive_root: f._root.path().join("archive"),
            status_dir: f._root.path().join("status"),
            flush_secs: 2,
            status_secs: 1,
            declared: declared(),
            clipped: Clipped::Continuous,
            config_hash: "test".into(),
            staging: Some(Staging {
                root: f._root.path().join("staging"),
                promote_secs: 300,
                unpublished,
            }),
        })
    }

    fn segment_count(root: &std::path::Path) -> usize {
        galata_segments::partitions(root)
            .iter()
            .map(|d| galata_segments::list_segments(d).len())
            .sum()
    }

    fn quotes_archived(f: &Fixture) -> usize {
        crate::replay::read_all(&f._root.path().join("archive"))
            .unwrap()
            .iter()
            .filter(|r| r.payload().kind == "quotes")
            .count()
    }

    /// Two quotes a second for `secs`, flushing on the timer.
    fn quotes_for(f: &mut Fixture, secs: i64) {
        for _ in 0..secs {
            f.capture
                .take_frame(&bbo("BTC", f.clock.now_micros() / 1_000))
                .unwrap();
            f.capture
                .take_frame(&bbo("ETH", f.clock.now_micros() / 1_000))
                .unwrap();
            f.clock.advance_secs(1);
            f.capture.flush_if_due(f.clock.now_micros()).unwrap();
        }
    }

    #[test]
    fn a_staged_capture_sends_the_archive_nothing_until_its_interval() {
        let mut f = fixture(1_000 * SEC);
        f.capture = staged(&f, None);
        f.capture.report_restart_gap();
        quotes_for(&mut f, 60);
        let archive = f._root.path().join("archive");
        let staging = f._root.path().join("staging");
        assert_eq!(segment_count(&archive), 0, "a minute in, nothing promoted");
        assert!(segment_count(&staging) > 0);
        let status = f.capture.status(f.clock.now_micros()).staging.unwrap();
        // Flushed on odd seconds: the frames of the last second are buffered.
        assert_eq!(status.staged_payloads, 118);
        assert_eq!(status.oldest_staged_micros, Some(1_000 * SEC));
        assert_eq!(status.promote_error, None);

        // To 1,301 s: the first flush at least 300 s after the start.
        quotes_for(&mut f, 241);
        assert_eq!(segment_count(&staging), 0, "promoted at 300 s");
        assert_eq!(quotes_archived(&f), 2 * 301);
        let status = f.capture.status(f.clock.now_micros()).staging.unwrap();
        assert!(status.last_promoted_micros.is_some());
    }

    #[test]
    fn a_kill_leaves_what_is_staged_for_the_next_start_to_promote_first() {
        let mut f = fixture(1_000 * SEC);
        f.capture = staged(&f, None);
        f.capture.report_restart_gap();
        quotes_for(&mut f, 20);
        let last_flushed = f.clock.now_micros();
        assert_eq!(quotes_archived(&f), 0);
        // Killed: no shutdown.
        f.clock.advance_secs(10);
        f.capture = staged(&f, None);
        // The last second's frames were buffered, not flushed: a crash's loss.
        assert_eq!(
            quotes_archived(&f),
            38,
            "promoted before anything read the archive"
        );
        f.capture.report_restart_gap();
        let gaps = gaps_emitted(&f);
        assert!(!gaps.is_empty());
        for gap in &gaps {
            assert_eq!(gap.cause, GapCause::CrashUnflushed);
            assert!(
                gap.from_micros >= last_flushed - 2 * SEC,
                "dated from the newest staged receipt: {gap:?}"
            );
        }
    }

    #[test]
    fn a_clean_stop_promotes_everything_before_marking_it_clean() {
        let mut f = fixture(1_000 * SEC);
        f.capture = staged(&f, None);
        f.capture.report_restart_gap();
        quotes_for(&mut f, 20);
        f.capture
            .take_frame(&bbo("BTC", f.clock.now_micros() / 1_000))
            .unwrap();
        f.capture.shutdown().unwrap();
        assert_eq!(segment_count(&f._root.path().join("staging")), 0);
        assert_eq!(quotes_archived(&f), 41, "the unflushed one too");

        f.clock.advance_secs(5);
        f.capture = staged(&f, None);
        f.capture.report_restart_gap();
        assert!(
            gaps_emitted(&f)
                .iter()
                .all(|g| g.cause == GapCause::Downtime)
        );
    }

    #[test]
    fn a_stop_whose_promotion_fails_is_reported_as_a_crash_and_loses_nothing() {
        let mut f = fixture(1_000 * SEC);
        f.capture = staged(&f, None);
        f.capture.report_restart_gap();
        quotes_for(&mut f, 20);
        // The archive stops taking writes.
        let archive = f._root.path().join("archive");
        std::fs::create_dir_all(&archive).unwrap();
        let aside = f._root.path().join("archive-aside");
        std::fs::rename(&archive, &aside).unwrap();
        std::fs::write(&archive, b"not a directory").unwrap();
        assert!(f.capture.shutdown().is_err());

        std::fs::remove_file(&archive).unwrap();
        std::fs::rename(&aside, &archive).unwrap();
        f.clock.advance_secs(5);
        f.capture = staged(&f, None);
        f.capture.report_restart_gap();
        assert_eq!(quotes_archived(&f), 40);
        assert!(
            gaps_emitted(&f)
                .iter()
                .all(|g| g.cause == GapCause::CrashUnflushed),
            "an unmarked stop"
        );
    }

    #[test]
    fn a_missed_span_is_promoted_at_every_flush_and_for_thirty_seconds_after() {
        let unpublished = crate::sink::Unpublished::default();
        let mut f = fixture(1_000 * SEC);
        f.capture = staged(&f, Some(unpublished.clone()));
        f.capture.report_restart_gap();
        quotes_for(&mut f, 10);
        assert_eq!(quotes_archived(&f), 0, "no span: the interval");

        // The broker misses a minute.
        let hole_from = f.clock.now_micros();
        for _ in 0..60 {
            unpublished.note(f.clock.now_micros());
            quotes_for(&mut f, 1);
        }
        let hole_to = f.clock.now_micros() - SEC;
        assert!(quotes_archived(&f) >= 2 * 60, "promoted while pending");

        // The publish task declares it: the span is taken.
        assert_eq!(unpublished.take().map(|(from, _)| from), Some(hole_from));
        let first_after = f.clock.now_micros();
        quotes_for(&mut f, 4);
        let back = crate::replay::read_all(&f._root.path().join("archive")).unwrap();
        assert!(
            back.iter().any(
                |r| r.payload().recv_micros > hole_to && r.payload().recv_micros >= first_after
            ),
            "within two flushes the record reaches past the span"
        );

        // Thirty seconds on, back to the interval.
        quotes_for(&mut f, 40);
        let before = segment_count(&f._root.path().join("archive"));
        quotes_for(&mut f, 20);
        assert_eq!(
            segment_count(&f._root.path().join("archive")),
            before,
            "no promotion between intervals once the span is old"
        );
    }

    #[test]
    fn a_failing_promotion_is_on_the_status_surface_and_capture_goes_on() {
        let mut f = fixture(1_000 * SEC);
        f.capture = staged(&f, None);
        f.capture.report_restart_gap();
        let archive = f._root.path().join("archive");
        std::fs::remove_dir_all(&archive).ok();
        std::fs::write(&archive, b"not a directory").unwrap();
        quotes_for(&mut f, 900);
        let status = f.capture.status(f.clock.now_micros()).staging.unwrap();
        assert_eq!(status.staged_payloads, 1_798, "growing, not lost");
        assert_eq!(status.oldest_staged_micros, Some(1_000 * SEC));
        assert!(status.promote_error.is_some());
        assert_eq!(
            status.last_promoted_micros,
            Some(1_000 * SEC),
            "the promotion at the start, and none since"
        );

        std::fs::remove_file(&archive).unwrap();
        quotes_for(&mut f, 300);
        let status = f.capture.status(f.clock.now_micros()).staging.unwrap();
        assert_eq!(status.promote_error, None);
        assert!(status.last_promoted_micros.is_some());
        f.capture.shutdown().unwrap();
        assert_eq!(quotes_archived(&f), 2 * 1_200, "nothing lost");
    }

    #[test]
    fn an_unstaged_capture_says_nothing_of_staging() {
        let f = fixture(1_000 * SEC);
        let status = f.capture.status(1_000 * SEC);
        assert!(status.staging.is_none());
        assert!(!status.to_json().contains("staged"));
    }

    fn gaps_emitted(f: &Fixture) -> Vec<Gap> {
        f.sink
            .emitted()
            .into_iter()
            .filter_map(|e| match e.event {
                Event::Gap(g) => Some(g),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn the_walks_minute_before_the_subscription_is_a_gap() {
        // Measured 2026-09-28: 2.7 s of downtime published, then a minute of
        // walk before the subscription, with no quotes and no gap row.
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();
        f.capture.take_frame(&bbo("BTC", 1_000_000)).unwrap();
        f.capture.take_frame(&bbo("ETH", 1_000_000)).unwrap();
        f.capture.shutdown().unwrap();

        f.clock.advance_secs(3);
        f.capture = restarted(&f);
        f.capture.report_restart_gap();
        let restart_end = f.clock.now_micros();
        let first: Vec<Gap> = gaps_emitted(&f);
        assert_eq!(first.len(), 2, "the restart gap, one per pair");
        assert!(first.iter().all(|g| g.to_micros == restart_end));

        // The walk: a minute, and nothing asked of the stream.
        f.clock.advance_secs(60);
        let sent = f.clock.now_micros();
        f.capture.asked_again(&declared(), sent);

        let all = gaps_emitted(&f);
        let tails: Vec<&Gap> = all
            .iter()
            .filter(|g| g.from_micros == restart_end)
            .collect();
        assert_eq!(tails.len(), 2, "each pair's minute: {all:?}");
        for tail in tails {
            assert_eq!(tail.to_micros, sent);
            assert_eq!(tail.cause, GapCause::Downtime, "the restart's own cause");
        }

        // Asked again once is asked again: a second send adds nothing.
        f.capture.asked_again(&declared(), sent + SEC);
        assert_eq!(gaps_emitted(&f).len(), 4);
    }

    /// Every gap published for one ticker, in order.
    fn gaps_of(f: &Fixture, ticker: &str) -> Vec<Gap> {
        f.sink
            .emitted()
            .into_iter()
            .filter_map(|e| match e.event {
                Event::Gap(g) if e.ticker().is_some_and(|t| t.as_str() == ticker) => Some(g),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_dead_connection_gaps_each_pair_from_its_own_last_receipt() {
        // Measured on 2026-11-25: a connection killed by a change in the
        // host's network said "connected" for minutes. Now its first
        // unanswered keepalive says otherwise.
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();
        f.capture.open_session(f.clock.now_micros());
        f.capture.take_frame(&bbo("ETH", 1_000_000)).unwrap();
        f.clock.advance_secs(2);
        f.capture.take_frame(&bbo("BTC", 1_002_000)).unwrap();
        let btc_last = f.clock.now_micros();
        f.capture.session.as_mut().unwrap().frame_received(btc_last);

        // Nothing more arrives, and the keepalive due at 1,020 s goes
        // unanswered.
        let stopped = drive(&mut f, 60, 0);
        assert_eq!(stopped, Some(Act::Dead));
        let dead = f.clock.now_micros();
        assert_eq!(
            dead,
            1_030 * SEC,
            "found within the keepalive interval plus the reply time"
        );
        f.capture.session_lost(dead);
        assert_eq!(
            f.capture.status(dead).connection,
            Connection::Down,
            "down until it connects again"
        );

        // Connected and asked again a second later.
        f.clock.advance_secs(1);
        let asked = f.clock.now_micros();
        f.capture.asked_again(&declared(), asked);

        for (ticker, last) in [("BTC", btc_last), ("ETH", 1_000 * SEC)] {
            let gaps = gaps_of(&f, ticker);
            assert_eq!(gaps.len(), 2, "{ticker}: {gaps:?}");
            assert_eq!(
                gaps[0].from_micros, last,
                "{ticker}: from its own last receipt"
            );
            assert_eq!(gaps[0].to_micros, dead);
            assert_eq!(
                gaps[1].from_micros, dead,
                "{ticker}: the tail starts where the loss ended"
            );
            assert_eq!(gaps[1].to_micros, asked);
            assert!(gaps.iter().all(|g| g.cause == GapCause::SessionLost));
        }
    }

    #[test]
    fn a_handover_between_live_connections_publishes_no_gap() {
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();
        f.capture.open_session(f.clock.now_micros());
        f.capture.take_frame(&bbo("BTC", 1_000_000)).unwrap();
        f.capture.take_frame(&bbo("ETH", 1_000_000)).unwrap();

        // Through the handover due at 1,480 s, every keepalive answered.
        assert_eq!(drive(&mut f, 500, i64::MAX), None);
        let now = f.clock.now_micros();
        assert!(
            f.capture.session.as_ref().unwrap().age_secs(now) < 30,
            "the replacement took over"
        );
        assert!(gaps_of(&f, "BTC").is_empty() && gaps_of(&f, "ETH").is_empty());
    }

    #[test]
    fn a_handover_from_a_dead_connection_gaps_up_to_the_replacements_subscription() {
        // The silent hole of 2026-11-25: a dead connection handed over, and
        // its dead minutes claimed as covered.
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();
        f.capture.open_session(f.clock.now_micros());
        f.capture.take_frame(&bbo("ETH", 1_000_000)).unwrap();

        // Alive, its keepalives answered, until BTC's last quote at 1,465 s;
        // then it dies, before the handover due at 1,480 s.
        assert_eq!(drive(&mut f, 465, i64::MAX), None);
        f.capture.take_frame(&bbo("BTC", 1_465_000)).unwrap();
        let btc_last = f.clock.now_micros();
        f.capture.session.as_mut().unwrap().frame_received(btc_last);

        let stopped = drive(&mut f, 60, 0);
        assert_eq!(stopped, Some(Act::CloseDead));
        let now = f.clock.now_micros();
        let subscribed = f
            .capture
            .session
            .as_ref()
            .unwrap()
            .replacement_subscribed_at()
            .unwrap();
        assert_eq!(subscribed, 1_480 * SEC);
        assert_eq!(now, 1_490 * SEC, "the reply time after the subscription");
        f.capture.handed_over_from_dead(subscribed, now);

        // The replacement is alive, and covers from its subscription.
        assert_eq!(drive(&mut f, 60, i64::MAX), None);
        f.capture.asked_again(&declared(), f.clock.now_micros());

        for (ticker, last) in [("BTC", btc_last), ("ETH", 1_000 * SEC)] {
            let gaps = gaps_of(&f, ticker);
            assert_eq!(
                gaps.len(),
                1,
                "{ticker}: one gap, and none after it: {gaps:?}"
            );
            assert_eq!(
                gaps[0].from_micros, last,
                "{ticker}: from its own last receipt"
            );
            assert_eq!(
                gaps[0].to_micros, subscribed,
                "{ticker}: to the replacement's subscription"
            );
            assert_eq!(gaps[0].cause, GapCause::SessionLost);
        }
    }

    #[test]
    fn a_reconnects_wait_is_a_gap_and_the_two_do_not_overlap() {
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();
        f.capture.take_frame(&bbo("BTC", 1_000_000)).unwrap();
        f.clock.advance_secs(10);
        let lost = f.clock.now_micros();
        f.capture.session_lost(lost);

        // Backoff and reconnect.
        f.clock.advance_secs(30);
        let sent = f.clock.now_micros();
        f.capture.asked_again(&declared(), sent);

        let btc: Vec<Gap> = f
            .sink
            .emitted()
            .into_iter()
            .filter_map(|e| match e.event {
                Event::Gap(g) if e.ticker().is_some_and(|t| t.as_str() == "BTC") => Some(g),
                _ => None,
            })
            .collect();
        assert_eq!(btc.len(), 2, "{btc:?}");
        assert_eq!(btc[0].to_micros, lost);
        assert_eq!(
            btc[1].from_micros, lost,
            "the tail starts where the loss ended"
        );
        assert_eq!(btc[1].to_micros, sent);
        assert!(btc.iter().all(|g| g.cause == GapCause::SessionLost));
    }

    #[test]
    fn a_pair_that_delivered_since_its_gap_has_no_tail() {
        // A handover or a frame after the gap is coverage, and coverage is
        // where the gap ended.
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();
        f.capture.take_frame(&bbo("BTC", 1_000_000)).unwrap();
        f.capture.take_frame(&bbo("ETH", 1_000_000)).unwrap();
        f.clock.advance_secs(10);
        f.capture.session_lost(f.clock.now_micros());
        f.clock.advance_secs(1);
        f.capture.take_frame(&bbo("BTC", 1_011_000)).unwrap();

        let before = gaps_emitted(&f).len();
        f.capture
            .asked_again(&declared(), f.clock.now_micros() + SEC);
        let after = gaps_emitted(&f);
        assert_eq!(after.len(), before + 1, "ETH only: {after:?}");
    }

    #[test]
    fn a_first_ever_start_publishes_no_restart_gap() {
        let mut f = fixture(1_000 * SEC);
        assert_eq!(f.capture.report_restart_gap(), 0);
        assert!(f.sink.emitted().is_empty());
    }

    #[test]
    fn shutdown_flushes_before_marking() {
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();
        f.capture.take_frame(&bbo("BTC", 1_000_000)).unwrap();
        assert!(f.capture.status(f.clock.now_micros()).buffered > 0);

        f.capture.shutdown().unwrap();
        assert_eq!(
            f.capture.status(f.clock.now_micros()).buffered,
            0,
            "everything held is committed before the marker is written"
        );
    }

    #[test]
    fn the_flush_timer_commits_on_its_cadence() {
        let mut f = fixture(1_000 * SEC);
        assert!(
            f.capture.flush_if_due(f.clock.now_micros()).unwrap(),
            "the first is due"
        );
        f.capture.take_frame(&bbo("BTC", 1_000_000)).unwrap();

        f.clock.advance_secs(1);
        assert!(
            !f.capture.flush_if_due(f.clock.now_micros()).unwrap(),
            "not yet"
        );
        assert_eq!(f.capture.status(f.clock.now_micros()).buffered, 1);

        f.clock.advance_secs(1);
        assert!(f.capture.flush_if_due(f.clock.now_micros()).unwrap());
        assert_eq!(f.capture.status(f.clock.now_micros()).buffered, 0);
    }

    #[test]
    fn status_is_a_full_snapshot_on_a_timer() {
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();

        assert!(
            !f.capture.publish_status_if_due(f.clock.now_micros()),
            "not due"
        );
        f.clock.advance_secs(1);
        assert!(f.capture.publish_status_if_due(f.clock.now_micros()));

        // Every declared pair, whatever changed.
        let status = f.capture.status(f.clock.now_micros());
        assert_eq!(status.pairs.len(), 2);
        assert_eq!(status.subs_declared, 2);
    }

    #[test]
    fn a_seen_but_undeclared_pair_still_appears() {
        // So a consumer can tell "not subscribed" from "monitoring is broken".
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();
        f.capture.coverage_mut().received(
            &Ticker::new("ETH").unwrap(),
            Series::Trades,
            1_000 * SEC,
        );

        let status = f.capture.status(f.clock.now_micros());
        let undeclared = status
            .pairs
            .iter()
            .find(|p| p.series == Series::Trades)
            .expect("the seen pair must appear");
        assert_eq!(undeclared.state, PairState::NotSubscribed);
    }

    #[test]
    fn a_file_edit_does_not_change_a_running_system() {
        // Only an explicit operator act redeclares. The moment that matters
        // most is the one where somebody is editing to understand rather than
        // to change.
        let mut f = fixture(1_000 * SEC);
        assert_eq!(f.capture.status(f.clock.now_micros()).subs_declared, 2);

        // Nothing here reads a file, and that is the point: there is no path
        // by which a file change reaches the loop.
        f.capture.operator_redeclared(vec![Subscription {
            ticker: Ticker::new("BTC").unwrap(),
            series: Series::Quotes,
        }]);
        assert_eq!(f.capture.status(f.clock.now_micros()).subs_declared, 1);
    }

    #[test]
    fn the_record_holds_the_bytes_whatever_the_sink_does() {
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();
        let frame = bbo("BTC", 1_000_000);
        f.capture.take_frame(&frame).unwrap();
        f.capture
            .flush_if_due(f.clock.now_micros() + 10 * SEC)
            .unwrap();

        // One quote emitted, and the bytes recorded.
        let quotes = f
            .sink
            .emitted()
            .into_iter()
            .filter(|e| matches!(e.event, Event::Quote(_)))
            .count();
        assert_eq!(quotes, 1);
    }

    #[test]
    fn a_control_frame_credits_no_coverage() {
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();
        let before = f
            .capture
            .coverage_mut()
            .count(&Ticker::new("BTC").unwrap(), Series::Quotes);

        f.capture
            .take_frame(br#"{"channel":"subscriptionResponse","data":{}}"#)
            .unwrap();

        assert_eq!(
            f.capture
                .coverage_mut()
                .count(&Ticker::new("BTC").unwrap(), Series::Quotes),
            before,
            "a control frame is not coverage of anything"
        );
    }

    #[test]
    fn a_fetched_payload_is_durable_without_waiting_for_the_flush() {
        let mut f = fixture(1_000 * SEC);
        let mut payload = f
            .capture
            .wiring
            .adapter
            .classify(&bbo("BTC", 1_000_000), 1_000 * SEC);
        payload.origin = Origin::Fetched;
        f.capture.take(payload).unwrap();
        assert_eq!(f.capture.status(f.clock.now_micros()).buffered, 0);
    }

    /// A capture whose declared set is candles and funding, for the walk.
    fn walk_fixture(start: i64) -> Fixture {
        walk_fixture_staging(start, false)
    }

    /// The same, staging each commit in a volume of its own where asked.
    fn walk_fixture_staging(start: i64, staged: bool) -> Fixture {
        let root = tempfile::tempdir().unwrap();
        let clock = Arc::new(TestClock::at(start));
        let sink = Arc::new(RecordingSink::default());
        let declared: Vec<Subscription> = ["BTC", "ETH"]
            .into_iter()
            .flat_map(|t| {
                [Series::Candles, Series::Funding].map(|series| Subscription {
                    ticker: Ticker::new(t).unwrap(),
                    series,
                })
            })
            .collect();
        let capture = Capture::new(Wiring {
            adapter: adapter(),
            sink: sink.clone(),
            clock: clock.clone(),
            archive_root: root.path().join("archive"),
            status_dir: root.path().join("status"),
            flush_secs: 2,
            status_secs: 1,
            declared,
            clipped: Clipped::Continuous,
            config_hash: "test".into(),
            staging: staged.then(|| Staging {
                root: root.path().join("staging"),
                promote_secs: 3_600,
                unpublished: None,
            }),
        });
        Fixture {
            capture,
            clock,
            sink,
            _root: root,
        }
    }

    /// A fetched page of `width`-wide bars opening at each of `opens`,
    /// received at `recv_micros`: a bar closed by then is final.
    fn bars_page(coin: &str, label: &str, width: i64, opens: &[i64], recv_micros: i64) -> Payload {
        let rows: Vec<String> = opens
            .iter()
            .map(|open| {
                format!(
                    r#"{{"t":{},"T":{},"s":"{coin}","i":"{label}","o":"1","c":"2","h":"3","l":"0","v":"5","n":7}}"#,
                    open / 1_000,
                    (open + width) / 1_000
                )
            })
            .collect();
        Payload {
            recv_micros,
            payload: format!("[{}]", rows.join(",")).into_bytes(),
            ..candle_page(coin, 0)
        }
    }

    /// A candle page in the venue's shape, for one coin.
    fn candle_page(coin: &str, time_millis: i64) -> Payload {
        Payload {
            seq: 0,
            recv_micros: 0,
            address: crate::record::PayloadAddress::Venue("hyperliquid".into()),
            channel: "candleSnapshot".into(),
            kind: "candles".into(),
            symbol: Some(coin.to_string()),
            origin: Origin::Fetched,
            payload: format!(
                r#"[{{"t":{time_millis},"T":{},"s":"{coin}","i":"1m","o":"1","c":"2","h":"3","l":"0","v":"5","n":7}}]"#,
                time_millis + 60_000
            )
            .into_bytes(),
        }
    }

    /// A funding page of `rows` entries ending at `last_millis`.
    fn funding_page(coin: &str, last_millis: i64, rows: usize) -> Payload {
        let entries: Vec<String> = (0..rows)
            .map(|i| {
                let t = last_millis - ((rows - 1 - i) as i64) * 3_600_000;
                format!(
                    r#"{{"coin":"{coin}","fundingRate":"0.0000125","premium":"0.0","time":{t}}}"#
                )
            })
            .collect();
        Payload {
            seq: 0,
            recv_micros: 0,
            address: crate::record::PayloadAddress::Venue("hyperliquid".into()),
            channel: "fundingHistory".into(),
            kind: "funding".into(),
            symbol: Some(coin.to_string()),
            origin: Origin::Fetched,
            payload: format!("[{}]", entries.join(",")).into_bytes(),
        }
    }

    const MINUTE: i64 = 60 * SEC;
    const HOUR: i64 = 60 * MINUTE;
    const DAY: i64 = 24 * HOUR;

    fn candles_only(cap: u32) -> WalkRequest {
        WalkRequest {
            items: vec![(Series::Candles, WalkInterval::live(MINUTE))],
            share: 1.0,
            cold_start_days: 7,
            cap,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_walked_page_crosses_the_one_path() {
        // Archived, normalised, emitted — exactly as a live frame is. A second
        // route into the record for history is a second chance to get the
        // ordering wrong.
        let mut f = walk_fixture(100 * DAY);
        let asked: std::sync::Mutex<Vec<Fetch>> = std::sync::Mutex::new(Vec::new());

        let outcomes = f
            .capture
            .walk(&candles_only(500), |request: Fetch| {
                let page = candle_page(&request.symbol, request.from_micros / 1_000);
                asked.lock().unwrap().push(request);
                async move { Ok(page) }
            })
            .await
            .unwrap();

        assert_eq!(outcomes.len(), 1);
        let asked = asked.into_inner().unwrap();
        assert!(!asked.is_empty());
        // The venue's own units, resolved at the seam — the loop composed
        // neither.
        assert_eq!(asked[0].interval_label.as_deref(), Some("1m"));
        assert!(asked.iter().any(|a| a.symbol == "BTC"));
        assert!(asked.iter().any(|a| a.symbol == "ETH"));

        // Emitted.
        let events = f.sink.emitted();
        assert!(
            events.iter().any(|e| matches!(e.event, Event::Candle(_))),
            "a walked page must reach the sink"
        );
        // And durable, under the same partition a live candle would take.
        let candles = f
            .capture
            .wiring
            .archive_root
            .join("venue=hyperliquid")
            .join("kind=candles");
        assert!(candles.is_dir(), "a walked page must be archived");
    }

    #[tokio::test(start_paused = true)]
    async fn a_forward_walk_stops_on_a_short_page() {
        // The venue pages funding forward: the oldest 500 at or after the
        // start. A short page is the last one, and a walk that kept asking
        // would spend the budget forever on the same rows.
        let mut f = walk_fixture(100 * DAY);
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let request = WalkRequest {
            items: vec![(Series::Funding, WalkInterval::live(HOUR))],
            share: 1.0,
            cold_start_days: 7,
            cap: 50,
        };

        let outcomes = f
            .capture
            .walk(&request, |req: Fetch| {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                // Two full pages, then a short one, per instrument.
                let rows = if n % 3 == 2 { 4 } else { 500 };
                let page = funding_page(&req.symbol, req.from_micros / 1_000 + 3_600_000, rows);
                async move { Ok(page) }
            })
            .await
            .unwrap();

        assert_eq!(outcomes.len(), 1);
        assert!(outcomes[0].forward);
        assert!(!outcomes[0].capped, "it stopped because the page was short");
        assert_eq!(
            calls.into_inner(),
            6,
            "three pages each for two instruments, and not one more"
        );
    }

    /// Walk funding once at `interval`, answering one short page, and return
    /// where the first request started.
    async fn first_funding_start(f: &mut Fixture, interval: WalkInterval) -> i64 {
        let starts: std::sync::Mutex<Vec<i64>> = std::sync::Mutex::new(Vec::new());
        let request = WalkRequest {
            items: vec![(Series::Funding, interval)],
            share: 1.0,
            cold_start_days: 7,
            cap: 50,
        };
        f.capture
            .walk(&request, |req: Fetch| {
                starts.lock().unwrap().push(req.from_micros);
                let page = funding_page(&req.symbol, req.from_micros / 1_000 + 3_600_000, 1);
                async move { Ok(page) }
            })
            .await
            .unwrap();
        starts.into_inner().unwrap()[0]
    }

    #[tokio::test(start_paused = true)]
    async fn a_declared_funding_depth_is_asked_past_where_a_resume_reaches() {
        // A resuming walk reaches back at most to the cold start (and, once
        // the record holds funding, to its last receipt): the record is dated
        // by receipt. A declared depth asks for the depth, whatever it holds.
        let mut f = walk_fixture(100 * DAY);
        let resumed = first_funding_start(&mut f, WalkInterval::live(HOUR)).await;
        let now = f.capture.wiring.clock.now_micros();
        assert_eq!(
            resumed,
            now - 7 * DAY,
            "a resuming walk stops at the cold start"
        );

        let deep = first_funding_start(&mut f, WalkInterval::needed(HOUR, 30 * DAY)).await;
        let now = f.capture.wiring.clock.now_micros();
        assert_eq!(deep, now - 30 * DAY, "the declared depth");
    }

    #[tokio::test(start_paused = true)]
    async fn a_forward_walk_advances_past_the_last_row() {
        // Otherwise the venue hands back the same page forever.
        let mut f = walk_fixture(100 * DAY);
        let starts: std::sync::Mutex<Vec<i64>> = std::sync::Mutex::new(Vec::new());
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let request = WalkRequest {
            items: vec![(Series::Funding, WalkInterval::live(HOUR))],
            share: 1.0,
            cold_start_days: 7,
            cap: 50,
        };

        f.capture
            .walk(&request, |req: Fetch| {
                starts.lock().unwrap().push(req.from_micros);
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let rows = if n % 2 == 1 { 1 } else { 500 };
                let page = funding_page(&req.symbol, req.from_micros / 1_000 + 3_600_000, rows);
                async move { Ok(page) }
            })
            .await
            .unwrap();

        let starts = starts.into_inner().unwrap();
        assert!(starts[1] > starts[0], "{starts:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_backward_walk_here_is_one_step_because_the_reach_is_one_page() {
        // Measured: this venue holds 5,000 bars per (coin, interval) and
        // returns 5,000 per call. The reach is therefore exactly one page, and
        // no cap can bind on the backward walk — so the test that a cap binds
        // uses the forward one, which is where it genuinely can.
        let mut f = walk_fixture(100 * DAY);
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let outcomes = f
            .capture
            .walk(&candles_only(1), |req: Fetch| {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let page = candle_page(&req.symbol, req.from_micros / 1_000);
                async move { Ok(page) }
            })
            .await
            .unwrap();

        assert_eq!(calls.into_inner(), 2, "one step, both instruments");
        assert!(!outcomes[0].capped);
        assert!(outcomes[0].clipped_by_reach(), "7 days asked, 3.5 held");
        assert_eq!(
            outcomes[0].exit_code(),
            0,
            "the venue's own bound is a fact, not our truncation"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_capped_walk_says_what_it_reached_and_exits_non_zero() {
        // Our own cap is ours to raise, so it is a failed unit rather than a
        // green one that quietly covered less than it was asked for. Funding is
        // the case that can hit it: the venue's whole history, 500 rows a page.
        let mut f = walk_fixture(100 * DAY);
        let request = WalkRequest {
            items: vec![(Series::Funding, WalkInterval::live(HOUR))],
            share: 1.0,
            cold_start_days: 7,
            cap: 3,
        };
        let outcomes = f
            .capture
            .walk(&request, |req: Fetch| {
                // Every page full: the history never ends inside the cap.
                let page = funding_page(&req.symbol, req.from_micros / 1_000 + 3_600_000, 500);
                async move { Ok(page) }
            })
            .await
            .unwrap();

        assert!(outcomes[0].capped);
        assert_eq!(outcomes[0].exit_code(), 1);
        assert_eq!(outcomes[0].requests_made, 6, "the cap, per instrument");
        assert!(
            outcomes[0].report().contains("truncated by its cap"),
            "{}",
            outcomes[0].report()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_walk_is_visible_while_it_runs_and_absent_after() {
        // A backfill of several hundred requests is minutes of work, and a
        // process that went silent for it is indistinguishable from a stuck
        // one.
        let mut f = walk_fixture(100 * DAY);
        let clock = f.clock.clone();

        f.capture
            .walk(&candles_only(500), |req: Fetch| {
                // A request takes time, and the status timer is what makes the
                // walk visible while it runs.
                clock.advance_secs(2);
                let page = candle_page(&req.symbol, req.from_micros / 1_000);
                async move { Ok(page) }
            })
            .await
            .unwrap();

        // The status file was written during the walk, and it named one.
        let status = f
            .capture
            .wiring
            .status_dir
            .join("datawatch-hyperliquid.json");
        let written = std::fs::read_to_string(&status).unwrap();
        assert!(written.contains("\"walking\""), "{written}");
        assert!(written.contains("\"reached_micros\""), "{written}");

        // And nothing claims a walk once it is over.
        assert!(f.capture.walking.is_none());
        assert!(
            !f.capture
                .status(f.clock.now_micros())
                .to_json()
                .contains("walking")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_fetch_does_not_abandon_the_rest() {
        // A venue refusing one range is not a reason to stop asking for the
        // others, and the outcome reports what was reached either way.
        let mut f = walk_fixture(100 * DAY);
        let calls = std::sync::atomic::AtomicUsize::new(0);

        let outcomes = f
            .capture
            .walk(&candles_only(500), |req: Fetch| {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let page = candle_page(&req.symbol, req.from_micros / 1_000);
                async move {
                    if n == 0 {
                        Err("the venue answered 500".into())
                    } else {
                        Ok(page)
                    }
                }
            })
            .await
            .unwrap();

        assert!(
            calls.into_inner() > 1,
            "the walk continued past the refusal"
        );
        assert_eq!(outcomes.len(), 1);
        // **And the refused range is not claimed.** The test's name said this
        // before it was true: until 2026-09-28 the outcome counted the refused
        // step as covered.
        let outcome = &outcomes[0];
        assert!(outcome.came_back_short(), "{}", outcome.report());
        assert_eq!(outcome.failed.len(), 1);
        assert_eq!(outcome.reached_micros, outcome.failed[0].from_micros);
        assert!(outcome.reached_micros < outcome.requested_to_micros);
        assert_eq!(outcome.exit_code(), 0, "the venue refused it; not our cap");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_forward_page_stops_that_instrument_and_the_coverage() {
        // The next page's start is read from this one, so there is no paging
        // past a page that never came. The other instrument walks on.
        let mut f = walk_fixture(100 * DAY);
        let asked: std::sync::Mutex<Vec<(String, i64)>> = std::sync::Mutex::new(Vec::new());
        let request = WalkRequest {
            items: vec![(Series::Funding, WalkInterval::live(HOUR))],
            share: 1.0,
            cold_start_days: 7,
            cap: 50,
        };

        let outcomes = f
            .capture
            .walk(&request, |req: Fetch| {
                let mut asked = asked.lock().unwrap();
                let nth_for_symbol = asked.iter().filter(|(s, _)| *s == req.symbol).count();
                asked.push((req.symbol.clone(), req.from_micros));
                // ETH's second page is refused; everything else is two full
                // pages and a short one.
                let refuse = req.symbol == "ETH" && nth_for_symbol == 1;
                let rows = if nth_for_symbol == 2 { 4 } else { 500 };
                let page = funding_page(&req.symbol, req.from_micros / 1_000 + 3_600_000, rows);
                async move {
                    if refuse {
                        Err("hyperliquid /info: the venue answered 429".into())
                    } else {
                        Ok(page)
                    }
                }
            })
            .await
            .unwrap();

        let asked = asked.into_inner().unwrap();
        let eth: Vec<i64> = asked
            .iter()
            .filter(|(s, _)| s == "ETH")
            .map(|(_, from)| *from)
            .collect();
        assert_eq!(
            eth.len(),
            2,
            "no third ETH page after the refusal: {asked:?}"
        );
        assert_eq!(asked.iter().filter(|(s, _)| s == "BTC").count(), 3);

        let outcome = &outcomes[0];
        assert!(outcome.came_back_short(), "{}", outcome.report());
        assert_eq!(outcome.failed.len(), 1);
        assert_eq!(outcome.failed[0].ticker.as_str(), "ETH");
        assert_eq!(
            outcome.reached_micros, eth[1],
            "where the refused page asked from"
        );
        assert!(outcome.report().contains("429"), "{}", outcome.report());
    }

    #[tokio::test(start_paused = true)]
    async fn a_series_the_venue_does_not_serve_historically_is_not_walked() {
        // It stays a gap, published as one, rather than a claim of coverage.
        let mut f = walk_fixture(100 * DAY);
        let request = WalkRequest {
            items: vec![(Series::Quotes, WalkInterval::live(MINUTE))],
            share: 1.0,
            cold_start_days: 7,
            cap: 500,
        };
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let outcomes = f
            .capture
            .walk(&request, |req: Fetch| {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let page = candle_page(&req.symbol, 0);
                async move { Ok(page) }
            })
            .await
            .unwrap();
        assert!(outcomes.is_empty());
        assert_eq!(calls.into_inner(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_walk_width_asks_for_the_venues_reach() {
        // A width the stream does not push cannot resume from the record, so
        // it asks for everything the venue holds: at 1h on this venue, 5,000
        // bars, one request per instrument.
        let mut f = walk_fixture(100 * DAY);
        let reach = f
            .capture
            .wiring
            .adapter
            .declaration()
            .reach_micros(Series::Candles, HOUR)
            .expect("the venue states its candle reach");
        let request = WalkRequest {
            items: vec![(Series::Candles, WalkInterval::needed(HOUR, reach))],
            share: 1.0,
            cold_start_days: 7,
            cap: 500,
        };
        let asked: std::sync::Mutex<Vec<Fetch>> = std::sync::Mutex::new(Vec::new());
        f.capture
            .walk(&request, |fetch: Fetch| {
                let page = candle_page(&fetch.symbol, fetch.from_micros / 1_000);
                asked.lock().unwrap().push(fetch);
                async move { Ok(page) }
            })
            .await
            .unwrap();

        let asked = asked.into_inner().unwrap();
        assert_eq!(
            asked.len(),
            2,
            "one request per instrument: the reach is one page"
        );
        for fetch in &asked {
            assert_eq!(fetch.interval_label.as_deref(), Some("1h"));
            assert_eq!(
                fetch.from_micros,
                100 * DAY - reach,
                "the whole reach, not a resume"
            );
        }
        assert!(
            f.capture
                .wiring
                .archive_root
                .join("venue=hyperliquid/kind=candles")
                .is_dir(),
            "a walked page must be archived"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_verified_rescue_is_taken_through_the_one_path() {
        // Saved outside the record because the venue was about to stop serving
        // it; taken in through the same constructor the walk's fetch uses, and
        // the same `take` a live frame crosses.
        use sha2::Digest;
        let mut f = walk_fixture(100 * DAY);
        let rescue = tempfile::tempdir().unwrap();
        let bytes = br#"[{"t":8640000000,"T":8643599999,"s":"BTC","i":"1h","o":"1","c":"2","h":"3","l":"0","v":"5","n":7}]"#;
        std::fs::write(rescue.path().join("BTC-1h.json"), bytes).unwrap();
        let sha: String = sha2::Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        std::fs::write(
            rescue.path().join("manifest.json"),
            serde_json::json!({"venue": "hyperliquid", "pages": [{
                "file": "BTC-1h.json", "sha256": sha,
                "request": {"type": "candleSnapshot", "req": {"coin": "BTC", "interval": "1h"}}
            }]})
            .to_string(),
        )
        .unwrap();

        let pages = crate::capture::verified_pages(rescue.path(), "hyperliquid").unwrap();
        for page in pages {
            let at = f.clock.now_micros();
            f.capture
                .take(crate::adapters::hyperliquid::client::candle_page(
                    &page.symbol,
                    page.bytes,
                    at,
                ))
                .unwrap();
        }

        let candle = f
            .sink
            .emitted()
            .into_iter()
            .find_map(|e| match e.event {
                Event::Candle(c) => Some(c),
                _ => None,
            })
            .expect("a rescued page must reach the sink as a candle");
        assert_eq!(candle.interval, "1h");
        assert_eq!(candle.trade_count, Some(7));
        f.capture.shutdown().unwrap();
        assert!(
            f.capture
                .wiring
                .archive_root
                .join("venue=hyperliquid/kind=candles")
                .is_dir(),
            "a rescued page must be archived"
        );
    }

    // ---- filling gaps published while running ------------------------------

    type Asked = Arc<std::sync::Mutex<Vec<Fetch>>>;

    /// A capture of candles and funding for BTC and ETH, covered from its
    /// start, with a fill fetch that records every request and answers with a
    /// candle page from the requested start.
    fn filling(request: WalkRequest) -> (Fixture, Asked) {
        let mut f = walk_fixture(100 * DAY);
        f.capture.report_restart_gap();
        let asked: Asked = Arc::default();
        let log = asked.clone();
        f.capture.fill_with(request, move |fetch: Fetch| {
            let page = candle_page(&fetch.symbol, fetch.from_micros / 1_000);
            log.lock().unwrap().push(fetch);
            async move { Ok(page) }
        });
        (f, asked)
    }

    /// Let spawned fetches return, and take what they brought.
    async fn settle(f: &mut Fixture) {
        for _ in 0..20 {
            tokio::task::yield_now().await;
            f.capture.fill_step(f.clock.now_micros()).unwrap();
        }
    }

    /// The pause after a gap fill's page: its span is under 60 bars here, so
    /// it weighs the venue's base plus one, 21, whatever its exact length.
    fn the_walks_pace(request: &WalkRequest, capture: &Capture) -> i64 {
        let declaration = capture.wiring.adapter.declaration().clone();
        Walk::new(
            &declaration,
            request.share,
            request.cold_start_days,
            request.cap,
        )
        .pause_ms(Series::Candles, MINUTE, 0, MINUTE) as i64
            * 1_000
    }

    #[tokio::test(start_paused = true)]
    async fn a_lost_sessions_candles_are_fetched_after_the_bar_closes() {
        // Until this change the walk ran once, at boot, from the record's
        // latest receipt: a session lost mid-run left candles the venue would
        // hand back missing, and nothing asked for them.
        let (mut f, asked) = filling(candles_only(500));
        f.clock.advance_secs(30);
        f.capture.session_lost(f.clock.now_micros());

        f.clock.advance_secs(59);
        settle(&mut f).await;
        assert!(
            asked.lock().unwrap().is_empty(),
            "a fill was asked for before the bar of the loss had closed"
        );

        f.clock.advance_secs(2);
        settle(&mut f).await;
        let first = asked.lock().unwrap()[0].clone();
        assert_eq!(first.series, Series::Candles);
        assert_eq!(
            first.from_micros,
            100 * DAY - MINUTE,
            "the fill starts at the gap's start, less the walk's overlap"
        );
        assert_eq!(asked.lock().unwrap().len(), 1, "one at a time");

        // Through the one path: archived and emitted, as a live frame is.
        assert!(
            f.sink
                .emitted()
                .iter()
                .any(|e| matches!(e.event, Event::Candle(_))),
            "a filled page must reach the sink"
        );
        assert!(
            f.capture
                .wiring
                .archive_root
                .join("venue=hyperliquid/kind=candles")
                .is_dir(),
            "a filled page must be archived"
        );

        // And the other pair, once the walk's pace has passed.
        f.clock
            .advance(the_walks_pace(&candles_only(500), &f.capture));
        settle(&mut f).await;
        let tickers: std::collections::BTreeSet<String> = asked
            .lock()
            .unwrap()
            .iter()
            .map(|a| a.symbol.clone())
            .collect();
        assert_eq!(tickers, ["BTC".to_string(), "ETH".to_string()].into());
    }

    // ---- settling the bars closed while running -----------------------------

    /// The queue as (ticker, width, from), sorted.
    fn queued(f: &Fixture) -> Vec<(String, i64, i64)> {
        let mut out: Vec<(String, i64, i64)> = f
            .capture
            .filler
            .as_ref()
            .unwrap()
            .queue
            .iter()
            .map(|q| {
                (
                    q.ticker.as_str().to_string(),
                    q.interval_micros,
                    q.from_micros,
                )
            })
            .collect();
        out.sort();
        out
    }

    #[tokio::test(start_paused = true)]
    async fn the_live_width_is_settled_each_tick_from_one_bar_back() {
        // Measured 2026-09-25: 11 finals in 15 live hours, because nothing
        // but a boot or a gap asked the venue for a closed bar.
        let (mut f, _asked) = filling(candles_only(500));
        f.capture.settle_every(300);
        f.clock.advance_secs(299);
        f.capture.settle_step(f.clock.now_micros());
        assert!(queued(&f).is_empty(), "settled before the cadence");

        f.clock.advance_secs(1);
        f.capture.settle_step(f.clock.now_micros());
        let from = 100 * DAY - MINUTE;
        assert_eq!(
            queued(&f),
            vec![("BTC".into(), MINUTE, from), ("ETH".into(), MINUTE, from)],
            "from one bar before the boot's own"
        );

        f.capture.filler.as_mut().unwrap().queue.clear();
        f.clock.advance_secs(300);
        f.capture.settle_step(f.clock.now_micros());
        let from = 100 * DAY + 300 * SEC - MINUTE;
        assert_eq!(
            queued(&f),
            vec![("BTC".into(), MINUTE, from), ("ETH".into(), MINUTE, from)],
            "from one bar before the previous settle's last close"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_coarse_width_is_settled_once_its_bar_has_closed_and_stays_its_own_fill() {
        let mut f = walk_fixture(100 * DAY + 10 * MINUTE);
        f.capture.report_restart_gap();
        f.capture.fill_with(
            WalkRequest {
                items: vec![
                    (Series::Candles, WalkInterval::live(MINUTE)),
                    (
                        Series::Candles,
                        WalkInterval {
                            interval_micros: HOUR,
                            need_micros: Some(DAY),
                        },
                    ),
                ],
                share: 0.25,
                cold_start_days: 7,
                cap: 500,
            },
            |_fetch: Fetch| async { Err::<Payload, FetchFailure>("not asked".into()) },
        );
        f.capture.settle_every(300);
        let widths = |f: &Fixture, ticker: &str| -> Vec<i64> {
            queued(f)
                .into_iter()
                .filter(|(t, _, _)| t == ticker)
                .map(|(_, w, _)| w)
                .collect()
        };

        // Ticks inside the hour the boot fell in: 1m only.
        for _ in 0..9 {
            f.clock.advance_secs(300);
            f.capture.settle_step(f.clock.now_micros());
        }
        assert_eq!(
            widths(&f, "BTC"),
            vec![MINUTE],
            "an open hour is not settled"
        );

        // The tick at the top of the hour: the hour closed, and it is its own
        // fill beside the minute's, not a widening of it.
        f.clock.advance_secs(300);
        f.capture.settle_step(f.clock.now_micros());
        assert_eq!(widths(&f, "BTC"), vec![MINUTE, HOUR]);
        assert!(queued(&f).contains(&("BTC".into(), HOUR, 100 * DAY - HOUR)));
    }

    #[tokio::test(start_paused = true)]
    async fn without_a_cadence_nothing_is_settled() {
        let (mut f, _asked) = filling(candles_only(500));
        f.clock.advance_secs(3_600);
        f.capture.settle_step(f.clock.now_micros());
        assert!(queued(&f).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_series_without_history_is_not_filled() {
        // Quotes are pushed and never served back: their gap stays a gap.
        let mut f = fixture(100 * DAY);
        f.capture.report_restart_gap();
        f.capture.fill_with(
            WalkRequest {
                items: vec![(Series::Quotes, WalkInterval::live(MINUTE))],
                share: 1.0,
                cold_start_days: 7,
                cap: 500,
            },
            |_fetch: Fetch| async { Err::<Payload, FetchFailure>("not asked".into()) },
        );
        f.clock.advance_secs(30);
        f.capture.session_lost(f.clock.now_micros());
        assert!(f.capture.filler.as_ref().unwrap().queue.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn two_losses_before_a_fill_widen_one_fill() {
        let (mut f, _asked) = filling(candles_only(500));
        f.clock.advance_secs(30);
        f.capture.session_lost(f.clock.now_micros());
        f.clock.advance_secs(20);
        f.capture.session_lost(f.clock.now_micros());

        let queue = &f.capture.filler.as_ref().unwrap().queue;
        assert_eq!(queue.len(), 2, "one fill per pair, not one per loss");
        assert!(
            queue
                .iter()
                .all(|fill| fill.from_micros == 100 * DAY - MINUTE)
        );
        assert!(
            queue
                .iter()
                .all(|fill| fill.due_micros == 100 * DAY + 50 * SEC + MINUTE),
            "the widened fill waits for the later loss's bar"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn frames_are_taken_while_a_fill_is_in_flight() {
        // A venue that never answers must not hold a live frame back.
        let mut f = walk_fixture(100 * DAY);
        f.capture.report_restart_gap();
        f.capture.fill_with(candles_only(500), |_fetch: Fetch| {
            std::future::pending::<FetchResult>()
        });
        f.clock.advance_secs(30);
        f.capture.session_lost(f.clock.now_micros());
        f.clock.advance_secs(61);
        settle(&mut f).await;
        assert!(f.capture.filler.as_ref().unwrap().in_flight.is_some());

        for i in 0..5 {
            f.capture.take_frame(&bbo("BTC", 1_000 + i)).unwrap();
            f.capture.fill_step(f.clock.now_micros()).unwrap();
        }
        assert!(
            f.sink
                .emitted()
                .iter()
                .any(|e| matches!(e.event, Event::Quote(_))),
            "live frames stopped behind a fill"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn fills_are_paced_like_the_walk_and_one_at_a_time() {
        let (mut f, asked) = filling(candles_only(500));
        let pace = the_walks_pace(&candles_only(500), &f.capture);
        assert!(
            pace > 0,
            "the declaration states a budget, so there is a pace"
        );
        f.clock.advance_secs(30);
        f.capture.session_lost(f.clock.now_micros());
        f.clock.advance_secs(61);

        settle(&mut f).await;
        assert_eq!(asked.lock().unwrap().len(), 1);
        // Returned and taken, but the pace has not passed: still one.
        f.clock.advance(pace - 1);
        settle(&mut f).await;
        assert_eq!(
            asked.lock().unwrap().len(),
            1,
            "the second started inside the pace"
        );
        f.clock.advance(1);
        settle(&mut f).await;
        assert_eq!(asked.lock().unwrap().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failing_fill_is_dropped_by_name_after_the_cap() {
        let cap = 3;
        let mut f = walk_fixture(100 * DAY);
        f.capture.report_restart_gap();
        let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let counted = calls.clone();
        f.capture
            .fill_with(candles_only(cap), move |_fetch: Fetch| {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async { Err::<Payload, FetchFailure>("the venue refused".into()) }
            });
        let pace = the_walks_pace(&candles_only(cap), &f.capture);
        f.clock.advance_secs(30);
        f.capture.session_lost(f.clock.now_micros());
        f.clock.advance_secs(61);

        for _ in 0..20 {
            settle(&mut f).await;
            f.clock.advance(pace);
        }
        let filler = f.capture.filler.as_ref().unwrap();
        assert!(filler.queue.is_empty() && filler.in_flight.is_none());
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            2 * cap,
            "each pair asked exactly the cap's number of times, then dropped"
        );
    }

    // ---- pacing by the venue's weight ---------------------------------------

    /// A walk whose fetch answers from `respond(n)`, `n` counting the calls.
    async fn walk_answering(
        f: &mut Fixture,
        request: &WalkRequest,
        respond: impl Fn(u32, &Fetch) -> FetchResult,
    ) -> (Vec<WalkOutcome>, Vec<Fetch>) {
        let asked: std::sync::Mutex<Vec<Fetch>> = std::sync::Mutex::new(Vec::new());
        let calls = std::sync::atomic::AtomicU32::new(0);
        let outcomes = f
            .capture
            .walk(request, |req: Fetch| {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let answer = respond(n, &req);
                asked.lock().unwrap().push(req);
                async move { answer }
            })
            .await
            .unwrap();
        (outcomes, asked.into_inner().unwrap())
    }

    fn one_minute_back() -> WalkRequest {
        WalkRequest {
            items: vec![(Series::Candles, WalkInterval::live(MINUTE))],
            share: 0.25,
            cold_start_days: 1,
            cap: 500,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn two_refusals_then_a_page_cover_the_range() {
        let mut f = walk_fixture(100 * DAY);
        let started = tokio::time::Instant::now();
        let (outcomes, asked) = walk_answering(&mut f, &one_minute_back(), |n, req| {
            if n < 2 {
                Err(FetchFailure::throttled("the venue answered 429", None))
            } else {
                Ok(candle_page(&req.symbol, req.from_micros / 1_000))
            }
        })
        .await;
        let btc: Vec<i64> = asked
            .iter()
            .filter(|a| a.symbol == "BTC")
            .map(|a| a.from_micros)
            .collect();
        assert_eq!(btc.len(), 3, "the same page, asked three times");
        assert!(btc.iter().all(|from| *from == btc[0]));
        assert!(outcomes[0].failed.is_empty(), "{}", outcomes[0].report());
        assert!(
            started.elapsed() >= std::time::Duration::from_secs(120),
            "two waits of a minute, not two immediate retries"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_that_persists_fails_the_page_by_name() {
        let mut f = walk_fixture(100 * DAY);
        let (outcomes, asked) = walk_answering(&mut f, &one_minute_back(), |_, _| {
            Err(FetchFailure::throttled("the venue answered 429", None))
        })
        .await;
        let btc = asked.iter().filter(|a| a.symbol == "BTC").count();
        assert_eq!(btc, 1 + THROTTLE_RETRIES as usize);
        assert!(outcomes[0].came_back_short());
        assert!(
            outcomes[0].report().contains("429"),
            "{}",
            outcomes[0].report()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_long_retry_after_fails_the_page_at_once() {
        let mut f = walk_fixture(100 * DAY);
        let (outcomes, asked) = walk_answering(&mut f, &one_minute_back(), |_, _| {
            Err(FetchFailure::throttled(
                "the venue answered 429",
                Some(3_600),
            ))
        })
        .await;
        assert_eq!(asked.iter().filter(|a| a.symbol == "BTC").count(), 1);
        assert!(outcomes[0].came_back_short());
    }

    #[tokio::test(start_paused = true)]
    async fn each_walk_call_pauses_for_its_own_weight() {
        // Two full funding pages then a short one, per instrument, at a
        // quarter share of 1,200: 9 s after each, since a forward page is
        // expected to be whole.
        let mut f = walk_fixture(100 * DAY);
        let request = WalkRequest {
            items: vec![(Series::Funding, WalkInterval::needed(MINUTE, 60 * DAY))],
            share: 0.25,
            cold_start_days: 1,
            cap: 500,
        };
        let started = tokio::time::Instant::now();
        let (_, asked) = walk_answering(&mut f, &request, |n, req| {
            let rows = if n % 3 == 2 { 4 } else { 500 };
            Ok(funding_page(
                &req.symbol,
                req.from_micros / 1_000 + 3_600_000,
                rows,
            ))
        })
        .await;
        assert_eq!(asked.len(), 6);
        // Paused between full pages only: two per instrument.
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(4 * 9));
    }

    #[tokio::test(start_paused = true)]
    async fn a_throttled_fill_holds_every_fill() {
        let mut f = walk_fixture(100 * DAY);
        f.capture.report_restart_gap();
        let asked: Asked = Arc::default();
        let log = asked.clone();
        f.capture.fill_with(candles_only(500), move |fetch: Fetch| {
            let first = log.lock().unwrap().is_empty();
            let page = candle_page(&fetch.symbol, fetch.from_micros / 1_000);
            log.lock().unwrap().push(fetch);
            async move {
                if first {
                    Err(FetchFailure::throttled("the venue answered 429", None))
                } else {
                    Ok(page)
                }
            }
        });
        let pace = the_walks_pace(&candles_only(500), &f.capture);
        f.clock.advance_secs(30);
        f.capture.session_lost(f.clock.now_micros());
        f.clock.advance_secs(61);
        settle(&mut f).await;
        assert_eq!(asked.lock().unwrap().len(), 1);

        // The pace has passed many times over, and the minute has not.
        for _ in 0..10 {
            f.clock.advance(pace);
            settle(&mut f).await;
        }
        assert_eq!(
            asked.lock().unwrap().len(),
            1,
            "a fill started inside the venue's wait"
        );
        f.clock.advance_secs(60);
        settle(&mut f).await;
        assert_eq!(asked.lock().unwrap().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn fills_are_paced_by_the_weight_of_the_one_before() {
        // A funding page is expected whole (45); a short candle fill weighs
        // 21. At share 1.0 of 1,200 that is 2.25 s against 1.05 s.
        let mut f = walk_fixture(100 * DAY);
        let asked: Asked = Arc::default();
        let log = asked.clone();
        let request = WalkRequest {
            items: vec![
                (Series::Candles, WalkInterval::live(MINUTE)),
                (Series::Funding, WalkInterval::needed(MINUTE, 30 * DAY)),
            ],
            share: 1.0,
            cold_start_days: 1,
            cap: 500,
        };
        f.capture.fill_with(request.clone(), move |fetch: Fetch| {
            let page = funding_page(&fetch.symbol, fetch.from_micros / 1_000 + 3_600_000, 4);
            log.lock().unwrap().push(fetch);
            async move { Ok(page) }
        });
        f.capture.fill_history(&request.items[1..]);
        settle(&mut f).await;
        assert_eq!(asked.lock().unwrap().len(), 1);
        f.clock.advance(2_249_000);
        settle(&mut f).await;
        assert_eq!(
            asked.lock().unwrap().len(),
            1,
            "inside a funding page's pause"
        );
        f.clock.advance(1_000);
        settle(&mut f).await;
        assert_eq!(asked.lock().unwrap().len(), 2);
    }

    // ---- declared history, asked as fills -----------------------------------

    fn history_filling(
        items: Vec<(Series, WalkInterval)>,
        cap: u32,
        respond: impl Fn(&Fetch) -> FetchResult + Send + Sync + 'static,
    ) -> (Fixture, Asked) {
        let mut f = walk_fixture(100 * DAY);
        let asked = history_filling_on(&mut f, items, 1, cap, respond);
        (f, asked)
    }

    /// The same on a capture the test made, so its record can hold pages
    /// before the history is queued.
    fn history_filling_on(
        f: &mut Fixture,
        items: Vec<(Series, WalkInterval)>,
        cold_start_days: u32,
        cap: u32,
        respond: impl Fn(&Fetch) -> FetchResult + Send + Sync + 'static,
    ) -> Asked {
        let asked: Asked = Arc::default();
        let log = asked.clone();
        let mut all = vec![(Series::Candles, WalkInterval::live(MINUTE))];
        all.extend(items.iter().copied());
        f.capture.fill_with(
            WalkRequest {
                items: all,
                share: 0.25,
                cold_start_days,
                cap,
            },
            move |fetch: Fetch| {
                let answer = respond(&fetch);
                log.lock().unwrap().push(fetch);
                async move { answer }
            },
        );
        f.capture.fill_history(&items);
        asked
    }

    /// What the status says the declared history asked: ticker, resumed,
    /// start, bars.
    fn walked(f: &Fixture) -> Vec<(String, bool, i64, u64)> {
        let mut out: Vec<_> = f
            .capture
            .status(f.clock.now_micros())
            .walked
            .iter()
            .map(|w| {
                (
                    w.ticker.as_str().to_string(),
                    w.resumed,
                    w.from_micros,
                    w.bars,
                )
            })
            .collect();
        out.sort();
        out
    }

    fn hourly() -> Vec<(Series, WalkInterval)> {
        vec![(Series::Candles, WalkInterval::needed(HOUR, 5_000 * HOUR))]
    }

    #[tokio::test(start_paused = true)]
    async fn a_walked_width_resumes_per_instrument_from_the_newest_bar_held() {
        // Until this change every boot asked each walked width for its whole
        // reach, 104 weight per instrument per width, though the settle had
        // fetched the same bars minutes before the stop.
        let now = 100 * DAY;
        let mut f = walk_fixture(now);
        // BTC's 1h bars as a settle left them ten minutes before the stop:
        // two closed, and the hour still forming.
        let page = bars_page(
            "BTC",
            "1h",
            HOUR,
            &[now - 3 * HOUR, now - 2 * HOUR, now - HOUR],
            now - 10 * MINUTE,
        );
        f.capture.take(page).unwrap();
        let asked = history_filling_on(&mut f, hourly(), 1, 500, |req| {
            Ok(candle_page(&req.symbol, req.from_micros / 1_000))
        });

        let resumed = now - 2 * HOUR - MINUTE;
        let whole = now - 5_000 * HOUR;
        assert_eq!(
            queued(&f),
            vec![("BTC".into(), HOUR, resumed), ("ETH".into(), HOUR, whole)],
            "BTC from its newest closed bar less the overlap, never the forming one; \
             ETH, with none held, whole"
        );
        assert_eq!(
            walked(&f),
            vec![
                ("BTC".into(), true, resumed, 0),
                ("ETH".into(), false, whole, 0)
            ]
        );

        drain(&mut f, 10 * SEC).await;
        assert_eq!(asked.lock().unwrap().len(), 2, "one request each");
        assert_eq!(
            walked(&f),
            vec![
                ("BTC".into(), true, resumed, 1),
                ("ETH".into(), false, whole, 1)
            ],
            "the report counts the bars each ask returned"
        );
        let requests = f.capture.status(f.clock.now_micros()).requests;
        assert_eq!(
            requests.by_purpose.history, 42,
            "two pages of one bar: 20 + 1 each"
        );
        assert_eq!(requests.weight_since_start, 42);
        assert_eq!(
            requests.allowance_per_minute,
            Some(300),
            "a quarter of the venue's 1200 a minute"
        );
        assert_eq!((requests.refusals, requests.last_refusal_micros), (0, None));
    }

    #[tokio::test(start_paused = true)]
    async fn a_bar_held_longer_ago_than_the_lookback_is_asked_whole() {
        let now = 100 * DAY;
        let mut f = walk_fixture(now);
        let page = bars_page("BTC", "1h", HOUR, &[now - 80 * HOUR], now - 3 * DAY);
        f.capture.take(page).unwrap();
        // A lookback of one day.
        history_filling_on(&mut f, hourly(), 1, 500, |req| {
            Ok(candle_page(&req.symbol, req.from_micros / 1_000))
        });
        let whole = now - 5_000 * HOUR;
        assert_eq!(
            walked(&f),
            vec![
                ("BTC".into(), false, whole, 0),
                ("ETH".into(), false, whole, 0)
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn three_days_down_resumes_what_is_held_and_asks_a_new_width_whole() {
        let now = 100 * DAY;
        let mut f = walk_fixture(now);
        let newest = now - 3 * DAY - 2 * HOUR;
        let page = bars_page("BTC", "1h", HOUR, &[newest], now - 3 * DAY);
        f.capture.take(page).unwrap();
        // A lookback of seven days, and 4h declared since the stop.
        let mut items = hourly();
        items.push((
            Series::Candles,
            WalkInterval::needed(4 * HOUR, 5_000 * 4 * HOUR),
        ));
        let asked = history_filling_on(&mut f, items, 7, 500, |req| {
            Ok(candle_page(&req.symbol, req.from_micros / 1_000))
        });
        assert_eq!(
            queued(&f),
            vec![
                ("BTC".into(), HOUR, newest - MINUTE),
                ("BTC".into(), 4 * HOUR, now - 5_000 * 4 * HOUR),
                ("ETH".into(), HOUR, now - 5_000 * HOUR),
                ("ETH".into(), 4 * HOUR, now - 5_000 * 4 * HOUR),
            ],
            "the width held resumes from three days back; the new width is asked whole"
        );
        drain(&mut f, 10 * SEC).await;
        let btc_1h: Vec<i64> = asked
            .lock()
            .unwrap()
            .iter()
            .filter(|a| a.symbol == "BTC" && a.interval_label.as_deref() == Some("1h"))
            .map(|a| a.from_micros)
            .collect();
        assert_eq!(
            btc_1h,
            vec![newest - MINUTE],
            "one request covers the outage"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_page_staged_and_not_yet_promoted_is_a_bar_held() {
        let now = 100 * DAY;
        let mut f = walk_fixture_staging(now, true);
        let page = bars_page("BTC", "1h", HOUR, &[now - 2 * HOUR], now - 10 * MINUTE);
        f.capture.take(page).unwrap();
        assert!(
            !f.capture
                .wiring
                .archive_root
                .join("venue=hyperliquid/kind=candles")
                .is_dir(),
            "the page is in staging alone"
        );
        history_filling_on(&mut f, hourly(), 1, 500, |req| {
            Ok(candle_page(&req.symbol, req.from_micros / 1_000))
        });
        assert_eq!(
            walked(&f)[0],
            ("BTC".into(), true, now - 2 * HOUR - MINUTE, 0)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_bar_held_from_before_the_venues_reach_names_the_span_lost() {
        // 1h reaches 5,000 bars, 208 days. The record's newest is 250 days
        // old, and the lookback (300 days) finds it.
        let now = 1_000 * DAY;
        let mut f = walk_fixture(now);
        let newest = now - 250 * DAY - 2 * HOUR;
        let page = bars_page("BTC", "1h", HOUR, &[newest], now - 250 * DAY);
        f.capture.take(page).unwrap();
        history_filling_on(&mut f, hourly(), 300, 500, |req| {
            Ok(candle_page(&req.symbol, req.from_micros / 1_000))
        });
        let reach = now - 5_000 * HOUR;
        let status = f.capture.status(now);
        let btc = status
            .walked
            .iter()
            .find(|w| w.ticker.as_str() == "BTC")
            .unwrap();
        assert!(btc.resumed);
        assert_eq!(btc.from_micros, reach, "asked from what the venue serves");
        assert_eq!(
            (btc.unrecoverable_from_micros, btc.unrecoverable_to_micros),
            (Some(newest + HOUR), Some(reach)),
            "the span between the newest held and the venue's oldest, by instrument and width"
        );
        let eth = status
            .walked
            .iter()
            .find(|w| w.ticker.as_str() == "ETH")
            .unwrap();
        assert_eq!(eth.unrecoverable_from_micros, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_for_pace_is_counted_with_its_time() {
        let refused = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let once = refused.clone();
        let (mut f, _asked) = history_filling(hourly(), 500, move |req| {
            if once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                Ok(candle_page(&req.symbol, req.from_micros / 1_000))
            } else {
                Err(FetchFailure::throttled("429", None))
            }
        });
        settle(&mut f).await;
        let at = f.clock.now_micros();
        let requests = f.capture.status(at).requests;
        assert_eq!(requests.refusals, 1);
        assert_eq!(requests.last_refusal_micros, Some(at));
        assert_eq!(requests.weight_since_start, 0, "a refusal weighs nothing");

        drain(&mut f, 10 * SEC).await;
        let requests = f.capture.status(f.clock.now_micros()).requests;
        assert_eq!(requests.refusals, 1, "the pages asked again were answered");
        assert_eq!(requests.by_purpose.history, 42);
    }

    #[tokio::test(start_paused = true)]
    async fn a_settle_and_a_gap_fill_are_weighed_apart_and_sum_to_the_total() {
        let (mut f, _asked) = filling(candles_only(500));
        f.capture.settle_every(300);
        f.clock.advance_secs(300);
        f.capture.settle_step(f.clock.now_micros());
        drain(&mut f, 10 * SEC).await;
        let settled = f.capture.status(f.clock.now_micros()).requests;
        assert_eq!(settled.by_purpose.settle, 42, "BTC and ETH, a bar each");
        assert_eq!(settled.by_purpose.gap, 0);

        f.capture.session_lost(f.clock.now_micros());
        f.clock.advance_secs(61);
        drain(&mut f, 10 * SEC).await;
        let now = f.clock.now_micros();
        let requests = f.capture.status(now).requests;
        assert!(requests.by_purpose.gap > 0, "{requests:?}");
        assert_eq!(requests.by_purpose.settle, 42);
        assert_eq!(requests.by_purpose.total(), requests.weight_since_start);

        // Two minutes with nothing asked: the last full minute reads 0.
        f.capture.filler.as_mut().unwrap().settle = None;
        f.clock.advance_secs(180);
        assert_eq!(
            f.capture
                .status(f.clock.now_micros())
                .requests
                .weight_last_minute,
            0
        );
    }

    /// Turn the fill until nothing is queued or out, advancing by `step`.
    async fn drain(f: &mut Fixture, step: i64) {
        for _ in 0..200 {
            settle(f).await;
            let filler = f.capture.filler.as_ref().unwrap();
            if filler.queue.is_empty() && filler.in_flight.is_none() {
                return;
            }
            f.clock.advance(step);
        }
        panic!("the fill never drained");
    }

    #[tokio::test(start_paused = true)]
    async fn a_declared_width_is_asked_after_the_subscription_for_its_reach() {
        let hour = 60 * MINUTE;
        let (mut f, asked) = history_filling(
            vec![(Series::Candles, WalkInterval::needed(hour, 5_000 * hour))],
            500,
            |req| Ok(candle_page(&req.symbol, req.from_micros / 1_000)),
        );
        assert!(
            asked.lock().unwrap().is_empty(),
            "nothing is asked until the live loop turns the fill"
        );
        drain(&mut f, 10 * SEC).await;
        let asked = asked.lock().unwrap();
        assert_eq!(
            asked.len(),
            2,
            "one page per instrument: the reach is one page"
        );
        assert_eq!(asked[0].from_micros, 100 * DAY - 5_000 * hour);
        for a in asked.iter() {
            assert_eq!(a.interval_label.as_deref(), Some("1h"));
            assert!(
                a.from_micros >= 100 * DAY - 5_000 * hour,
                "never before the reach as it stood when asked"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_funding_depth_is_a_forward_history_fill_from_the_depth() {
        let (mut f, asked) = history_filling(
            vec![(Series::Funding, WalkInterval::needed(MINUTE, 1_300 * DAY))],
            500,
            |req| {
                // Full pages until the last row passes 1,300 − 40 days.
                let last = req.from_micros / 1_000 + 499 * 3_600_000;
                let rows = if req.from_micros > (100 - 1_300 + 40) * DAY {
                    4
                } else {
                    500
                };
                Ok(funding_page(&req.symbol, last, rows))
            },
        );
        drain(&mut f, 10 * SEC).await;
        let asked = asked.lock().unwrap();
        let btc: Vec<i64> = asked
            .iter()
            .filter(|a| a.symbol == "BTC")
            .map(|a| a.from_micros)
            .collect();
        assert_eq!(btc[0], 100 * DAY - 1_300 * DAY, "from the declared depth");
        assert!(btc.len() >= 2);
        assert_eq!(
            btc[1],
            btc[0] + 499 * 3_600 * SEC + 1,
            "each next page starts past the last row returned"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_history_fill_that_completes_asks_nothing_more() {
        let (mut f, asked) = history_filling(
            vec![(Series::Funding, WalkInterval::needed(MINUTE, 30 * DAY))],
            500,
            |req| {
                Ok(funding_page(
                    &req.symbol,
                    req.from_micros / 1_000 + 3_600_000,
                    4,
                ))
            },
        );
        drain(&mut f, 10 * SEC).await;
        let n = asked.lock().unwrap().len();
        assert_eq!(n, 2, "one short page per instrument ends each chain");
        for _ in 0..10 {
            f.clock.advance(10 * SEC);
            settle(&mut f).await;
        }
        assert_eq!(asked.lock().unwrap().len(), n);
    }

    #[tokio::test(start_paused = true)]
    async fn a_history_fill_that_reaches_the_cap_stops_by_name() {
        let cap = 3;
        let (mut f, asked) = history_filling(
            vec![(Series::Funding, WalkInterval::needed(MINUTE, 1_300 * DAY))],
            cap,
            |req| {
                Ok(funding_page(
                    &req.symbol,
                    req.from_micros / 1_000 + 499 * 3_600_000,
                    500,
                ))
            },
        );
        drain(&mut f, 10 * SEC).await;
        let btc = asked
            .lock()
            .unwrap()
            .iter()
            .filter(|a| a.symbol == "BTC")
            .count();
        assert_eq!(btc, cap as usize, "no page past the cap");
        // And the loop is unharmed: a turn after the stop is still Ok.
        f.capture.fill_step(f.clock.now_micros()).unwrap();
    }

    // ---- reference data (`normalise-instrument-reference`) ----------------

    /// The main dex's `meta`, recorded 2026-11-26.
    fn meta_main() -> Vec<u8> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/hyperliquid/meta_main.json");
        std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
    }

    /// Every instrument row the sink was handed, by ticker, in order.
    fn instruments_emitted(f: &Fixture) -> Vec<String> {
        f.sink
            .emitted()
            .into_iter()
            .filter(|e| matches!(e.event, Event::Instrument(_)))
            .filter_map(|e| e.ticker().map(|t| t.as_str().to_string()))
            .collect()
    }

    #[test]
    fn a_start_records_every_captured_instruments_reference_data() {
        // What the boot does with the universe check's answers: each crosses
        // the one path, archived before it is believed.
        let mut f = fixture(1_000 * SEC);
        let page = crate::adapters::hyperliquid::meta_page(meta_main(), f.clock.now_micros());
        f.capture.take(page).unwrap();
        assert_eq!(instruments_emitted(&f), ["BTC", "ETH"]);
        f.capture.shutdown().unwrap();

        let record = crate::replay::read_all(&f._root.path().join("archive")).unwrap();
        let meta: Vec<_> = record
            .iter()
            .map(|r| r.payload())
            .filter(|p| p.channel == "meta")
            .collect();
        assert_eq!(meta.len(), 1, "the answer itself is in the record");
        assert_eq!(meta[0].kind, "instruments");
    }

    #[tokio::test]
    async fn a_listing_refresh_publishes_each_whole_part_once_and_a_failed_one_not_at_all() {
        let mut f = fixture(1_000 * SEC);
        let clock = f.clock.clone();
        f.capture.refresh_listings_with(30 * 60 * SEC, move || {
            let now = clock.now_micros();
            async move {
                vec![
                    vec![Ok(crate::adapters::hyperliquid::meta_page(
                        meta_main(),
                        now,
                    ))],
                    vec![Err(FetchFailure::from(
                        "the venue did not answer".to_string(),
                    ))],
                ]
            }
        });
        // The first read is due at once, and its answers are taken next turn.
        f.capture.listing_step(f.clock.now_micros()).unwrap();
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        f.capture.listing_step(f.clock.now_micros()).unwrap();
        let listings = f.sink.listings();
        assert_eq!(
            listings.len(),
            1,
            "the whole part once, the failed one never"
        );
        assert_eq!(listings[0].0, "main");
        f.capture.shutdown().unwrap();
    }

    #[test]
    fn a_universe_answer_publishes_the_dexs_whole_listing() {
        // `venue-listings`: every coin on the dex, not only the two captured.
        let mut f = fixture(1_000 * SEC);
        let page = crate::adapters::hyperliquid::meta_page(meta_main(), f.clock.now_micros());
        f.capture.take(page).unwrap();
        let listings = f.sink.listings();
        assert_eq!(listings.len(), 1);
        assert_eq!(listings[0].0, "main");
        let listing: galata_wire::watchlist::Listing =
            serde_json::from_slice(&listings[0].1).unwrap();
        assert_eq!(listing.read_at_micros, 1_000 * SEC);
        assert!(listing.instruments.len() > 2);
        f.capture.shutdown().unwrap();
    }

    fn spot_answer() -> Vec<u8> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/hyperliquid/spot_meta_and_asset_ctxs.json");
        std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
    }

    #[test]
    fn a_spot_answer_is_archived_and_published_as_the_spot_listing() {
        // `summary-algo-windows-usd-trades`: apart from the dexes' listings.
        let mut f = fixture(1_000 * SEC);
        let page = crate::adapters::hyperliquid::spot_page(spot_answer(), f.clock.now_micros());
        f.capture.take(page).unwrap();
        let listings = f.sink.listings();
        assert_eq!(listings.len(), 1);
        assert_eq!(listings[0].0, galata_wire::watchlist::SPOT_PAIRS_PART);
        let spot: galata_wire::watchlist::SpotListing =
            serde_json::from_slice(&listings[0].1).unwrap();
        assert_eq!(spot.read_at_micros, 1_000 * SEC);
        assert!(
            spot.pairs
                .iter()
                .any(|p| p.name == "@107" && p.base == "HYPE")
        );
        assert!(
            f.sink.emitted().is_empty(),
            "no event: nothing captured is in it"
        );
        f.capture.shutdown().unwrap();

        let record = crate::replay::read_all(&f._root.path().join("archive")).unwrap();
        let archived = record
            .iter()
            .filter(|r| r.payload().channel == "spotMetaAndAssetCtxs")
            .count();
        assert_eq!(archived, 1, "the answer itself is in the record");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_spot_read_publishes_no_spot_listing_and_capture_goes_on() {
        // A subscriber of its own: a callsite first hit on a thread with
        // none is cached as unwanted everywhere, and another test counting
        // the same line would then read none.
        let lines = Lines::default();
        let _logging = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(lines.clone())
                .with_ansi(false)
                .finish(),
        );
        let mut f = fixture(1_000 * SEC);
        let every = crate::adapters::hyperliquid::REFERENCE_INTERVAL_MICROS;
        let clock = f.clock.clone();
        // The dex's universe answers; the spot read does not.
        f.capture.refresh_reference_with(every, move |_dexes| {
            let now = clock.now_micros();
            async move {
                vec![
                    Ok(crate::adapters::hyperliquid::meta_page(meta_main(), now)),
                    Err(FetchFailure::from("the venue did not answer".to_string())),
                ]
            }
        });
        f.clock.advance(every);
        f.capture.reference_step(f.clock.now_micros()).unwrap();
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        f.capture.reference_step(f.clock.now_micros()).unwrap();
        f.capture.take_frame(&bbo("BTC", 1_000_000)).unwrap();
        let parts: Vec<String> = f
            .sink
            .listings()
            .into_iter()
            .map(|(part, _)| part)
            .collect();
        assert_eq!(parts, ["main"], "no spot listing, never an empty one");
        assert_eq!(
            lines.count("reference data could not be read"),
            1,
            "said once"
        );
        assert!(
            f.sink
                .emitted()
                .iter()
                .any(|e| matches!(e.event, Event::Quote(_))),
            "capture goes on"
        );
        f.capture.shutdown().unwrap();
    }

    /// Whatever a test makes the loop log, as text.
    #[derive(Clone, Default)]
    struct Lines(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Lines {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Lines {
        type Writer = Lines;
        fn make_writer(&'a self) -> Lines {
            self.clone()
        }
    }

    impl Lines {
        fn count(&self, needle: &str) -> usize {
            String::from_utf8_lossy(&self.0.lock().unwrap())
                .lines()
                .filter(|l| l.contains(needle))
                .count()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failing_reference_read_is_said_once_and_capture_goes_on() {
        let lines = Lines::default();
        let _logging = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(lines.clone())
                .with_ansi(false)
                .finish(),
        );
        let mut f = fixture(1_000 * SEC);
        let every = crate::adapters::hyperliquid::REFERENCE_INTERVAL_MICROS;
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (count, clock) = (asked.clone(), f.clock.clone());
        // Three reads the venue does not answer, then one it does.
        f.capture.refresh_reference_with(every, move |dexes| {
            let call = count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let now = clock.now_micros();
            async move {
                dexes
                    .into_iter()
                    .map(|_| {
                        if call < 3 {
                            Err(FetchFailure::from("the venue did not answer".to_string()))
                        } else {
                            Ok(crate::adapters::hyperliquid::meta_page(meta_main(), now))
                        }
                    })
                    .collect()
            }
        });

        let mut quotes = 0;
        for round in 0..5 {
            f.clock.advance(every);
            // Takes the last round's answers, and asks again.
            f.capture.reference_step(f.clock.now_micros()).unwrap();
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
            // Archiving does not wait on it, failing or not.
            f.capture
                .take_frame(&bbo("BTC", 1_000_000 + round * 300_000))
                .unwrap();
            quotes += 1;
        }

        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 5);
        assert_eq!(
            lines.count("reference data could not be read"),
            1,
            "three failures in a row are one line"
        );
        assert_eq!(lines.count("reference data read again"), 1);
        assert_eq!(instruments_emitted(&f), ["BTC", "ETH"], "recorded again");
        // `venue-listings`: the three failed reads published no listing, so
        // the broker kept the last one; the answer that came published one.
        assert_eq!(f.sink.listings().len(), 1);
        let emitted_quotes = f
            .sink
            .emitted()
            .iter()
            .filter(|e| matches!(e.event, Event::Quote(_)))
            .count();
        assert_eq!(emitted_quotes, quotes);
    }

    // ---- following the shared watchlist (`venue-instrument-set`) ----------

    fn hl_rebuild() -> Rebuild {
        Box::new(|set: &[crate::config::InstrumentDecl]| {
            if set.iter().any(|d| d.ticker == "BREAKS") {
                return Err("the venue's construction refused BREAKS".into());
            }
            let adapter = Hyperliquid::new(
                HlConfig {
                    market: Market::Mainnet,
                    instruments: set
                        .iter()
                        .map(|d| Instrument {
                            ticker: d.ticker.clone(),
                            dex: d.dex.clone(),
                        })
                        .collect(),
                    candle_interval: "1m".into(),
                },
                None,
            )
            .map_err(|e| e.to_string())?;
            let declared = set
                .iter()
                .map(|d| Subscription {
                    ticker: Ticker::new(d.ticker.clone()).unwrap(),
                    series: Series::Quotes,
                })
                .collect();
            Ok((Box::new(adapter) as Box<dyn Adapter>, declared))
        })
    }

    fn pinned() -> Vec<crate::config::InstrumentDecl> {
        ["BTC", "ETH"]
            .into_iter()
            .map(|t| crate::config::InstrumentDecl {
                ticker: t.into(),
                dex: None,
                contract: None,
                decimals: None,
            })
            .collect()
    }

    fn entry(ticker: &str) -> galata_wire::watchlist::Entry {
        galata_wire::watchlist::Entry {
            venue: "hyperliquid".into(),
            dex: None,
            ticker: ticker.into(),
            venue_name: ticker.into(),
            contract: galata_wire::watchlist::Contract::Perpetual,
            added_at_micros: 1,
            added_by: "operator".into(),
        }
    }

    /// A fixture following the watchlist, its main dex's listing read, and a
    /// connection open.
    fn following() -> (
        Fixture,
        tokio::sync::mpsc::UnboundedSender<galata_wire::watchlist::Change>,
    ) {
        let mut f = fixture(1_000 * SEC);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        f.capture.follow_watchlist(rx, hl_rebuild(), pinned());
        let page = crate::adapters::hyperliquid::meta_page(meta_main(), f.clock.now_micros());
        f.capture.take(page).unwrap();
        f.capture.open_session(f.clock.now_micros());
        (f, tx)
    }

    fn settle_watchlist(f: &mut Fixture) {
        f.capture.watchlist_step(f.clock.now_micros());
        f.clock.advance(crate::capture::watchlist::SETTLE_MICROS);
        f.capture.watchlist_step(f.clock.now_micros());
    }

    #[test]
    fn an_added_markets_walked_width_is_asked_whole() {
        // Boots resume a walked width from the record, so the cold start's
        // depth taken at the add would be all the instrument ever held of it.
        use galata_wire::watchlist::Change;
        let hour = 60 * MINUTE;
        let (mut f, tx) = following();
        let mut request = candles_only(500);
        request
            .items
            .push((Series::Candles, WalkInterval::needed(hour, 5_000 * hour)));
        f.capture.fill_with(request, |_fetch: Fetch| async {
            Err(FetchFailure::from("not asked in this test".to_string()))
        });
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        let now = f.clock.now_micros();
        let filler = f.capture.filler.as_ref().unwrap();
        let mut from: Vec<(i64, i64)> = filler
            .queue
            .iter()
            .chain(filler.in_flight.iter())
            .map(|fill| (fill.interval_micros, fill.from_micros))
            .collect();
        from.sort();
        assert_eq!(
            from,
            vec![(MINUTE, now - 7 * 86_400 * SEC), (hour, now - 5_000 * hour)],
            "the subscribed width from the cold start's depth, the walked width whole"
        );
        let status = f.capture.status(now);
        assert_eq!(status.walked.len(), 1);
        assert_eq!(status.walked[0].ticker.as_str(), "SOL");
        assert!(!status.walked[0].resumed);
    }

    fn tickers_declared(f: &Fixture) -> Vec<String> {
        f.capture
            .wiring
            .declared
            .iter()
            .map(|s| s.ticker.as_str().to_string())
            .collect()
    }

    // ---- the watched pairs' restart gaps (record-restart-gaps-for-watched-pairs) ----

    /// The fixture, started again on the same record: its restart gap
    /// reported, and following the watchlist again, its listing read and a
    /// connection open, as `boot` does.
    fn restarted_following(
        f: &mut Fixture,
    ) -> tokio::sync::mpsc::UnboundedSender<galata_wire::watchlist::Change> {
        f.capture = restarted(f);
        f.capture.report_restart_gap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        f.capture.follow_watchlist(rx, hl_rebuild(), pinned());
        let page = crate::adapters::hyperliquid::meta_page(meta_main(), f.clock.now_micros());
        f.capture.take(page).unwrap();
        f.capture.open_session(f.clock.now_micros());
        tx
    }

    /// Quotes for every followed coin, then the record flushed.
    fn quote_and_flush(f: &mut Fixture, coins: &[&str]) -> i64 {
        let at = f.clock.now_micros();
        for coin in coins {
            f.capture.take_frame(&bbo(coin, at / 1_000)).unwrap();
        }
        f.clock.advance_secs(3);
        f.capture.flush_if_due(f.clock.now_micros()).unwrap();
        at
    }

    fn sol_gaps(f: &Fixture) -> Vec<Gap> {
        f.sink
            .emitted()
            .into_iter()
            .filter(|e| e.ticker().is_some_and(|t| t.as_str() == "SOL"))
            .filter_map(|e| match e.event {
                Event::Gap(g) => Some(g),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_watched_pair_the_record_held_gets_the_restart_gap_a_declared_one_gets() {
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        f.capture.report_restart_gap();
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        quote_and_flush(&mut f, &["BTC", "ETH", "SOL"]);
        f.capture.shutdown().unwrap();
        let last_durable = f.capture.archive.last_durable().unwrap();

        f.clock.advance_secs(2);
        let tx = restarted_following(&mut f);
        let start = f.clock.now_micros();
        assert!(
            sol_gaps(&f).is_empty(),
            "SOL is not followed until the watchlist is read"
        );
        let declared_gaps = gaps_emitted(&f).len();
        assert!(
            declared_gaps >= 2,
            "BTC and ETH are gapped at the start, as before"
        );

        f.clock.advance_secs(16);
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        let gaps = sol_gaps(&f);
        assert_eq!(
            gaps.len(),
            1,
            "SOL's quotes, the one series the record held: {gaps:?}"
        );
        assert_eq!(gaps[0].series, Series::Quotes);
        assert_eq!(gaps[0].cause, GapCause::Downtime);
        assert_eq!(
            (gaps[0].from_micros, gaps[0].to_micros),
            (last_durable, start)
        );

        // The watchlist joins through a handover: the replacement subscribes,
        // then takes over. Its subscription closes the gap with the tail, as a
        // declared pair's is closed — and the takeover claims nothing before it.
        let now = f.clock.now_micros();
        assert_eq!(
            f.capture.session.as_ref().unwrap().act(now),
            Act::OpenReplacement
        );
        f.clock.advance_secs(1);
        let subscribed = f.clock.now_micros();
        f.capture
            .session
            .as_mut()
            .unwrap()
            .replacement_subscribed(subscribed);
        f.clock.advance_secs(1);
        f.capture.handed_over(subscribed, f.clock.now_micros());
        let gaps = sol_gaps(&f);
        assert_eq!(gaps.len(), 2, "{gaps:?}");
        assert_eq!(
            (gaps[1].from_micros, gaps[1].to_micros, gaps[1].cause),
            (start, subscribed, GapCause::Downtime)
        );
    }

    #[test]
    fn a_live_handover_claims_no_coverage_for_a_pair_it_was_the_first_to_ask() {
        // Measured 2026-12-01 22:09: derive-xyz's four watched pairs had their
        // downtime gaps to the start, and the 16 s to the handover's
        // subscription read as covered, because the takeover stamped them.
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        f.capture.report_restart_gap();
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        quote_and_flush(&mut f, &["BTC", "ETH", "SOL"]);
        f.capture.shutdown().unwrap();
        f.clock.advance_secs(2);
        let tx = restarted_following(&mut f);
        let start = f.clock.now_micros();
        f.clock.advance_secs(15);
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        let subscribed = f.clock.now_micros();
        f.capture
            .session
            .as_mut()
            .unwrap()
            .replacement_subscribed(subscribed);
        f.capture.handed_over(subscribed, subscribed + SEC);
        let tails: Vec<Gap> = sol_gaps(&f)
            .into_iter()
            .filter(|g| g.from_micros == start)
            .collect();
        assert_eq!(
            tails.len(),
            1,
            "the time from the start to the subscription is a gap, not coverage"
        );
        assert_eq!(tails[0].to_micros, subscribed);
        // BTC and ETH, carried by the replaced connection, have no tail from it.
        let carried = gaps_emitted(&f)
            .iter()
            .filter(|g| g.from_micros == subscribed)
            .count();
        assert_eq!(carried, 0);
    }

    #[test]
    fn a_killed_capture_gives_its_watched_pairs_crash_unflushed() {
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        f.capture.report_restart_gap();
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        quote_and_flush(&mut f, &["BTC", "ETH", "SOL"]);
        // No shutdown: killed.
        f.clock.advance_secs(2);
        let tx = restarted_following(&mut f);
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        let gaps = sol_gaps(&f);
        assert_eq!(gaps.len(), 1, "{gaps:?}");
        assert_eq!(gaps[0].cause, GapCause::CrashUnflushed);
    }

    #[test]
    fn a_pair_added_while_capture_was_down_starts_at_its_add() {
        use galata_wire::watchlist::Change;
        let (mut f, _tx) = following();
        f.capture.report_restart_gap();
        quote_and_flush(&mut f, &["BTC", "ETH"]);
        f.capture.shutdown().unwrap();

        f.clock.advance_secs(60);
        let tx = restarted_following(&mut f);
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        assert_eq!(tickers_declared(&f), ["BTC", "ETH", "SOL"]);
        assert!(sol_gaps(&f).is_empty(), "the record never held SOL: no gap");
    }

    #[test]
    fn only_the_first_read_after_a_start_publishes_restart_gaps() {
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        f.capture.report_restart_gap();
        tx.send(Change::Snapshot(vec![entry("SOL"), entry("BNB")]))
            .unwrap();
        settle_watchlist(&mut f);
        quote_and_flush(&mut f, &["BTC", "ETH", "SOL", "BNB"]);
        f.capture.shutdown().unwrap();

        f.clock.advance_secs(2);
        let tx = restarted_following(&mut f);
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        let after_first = gaps_emitted(&f).len();
        tx.send(Change::Snapshot(vec![entry("SOL"), entry("BNB")]))
            .unwrap();
        settle_watchlist(&mut f);
        assert_eq!(
            gaps_emitted(&f).len(),
            after_first,
            "BNB, added back on a later read, is followed from its add with no restart gap"
        );
    }

    #[test]
    fn an_unread_watchlist_writes_the_restart_gaps_when_it_is_first_read() {
        // The bus down at the start: the watch is lost, capture follows the
        // declared set, and the watched pairs' restart gaps wait for the read.
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        f.capture.report_restart_gap();
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        quote_and_flush(&mut f, &["BTC", "ETH", "SOL"]);
        f.capture.shutdown().unwrap();
        let last_durable = f.capture.archive.last_durable().unwrap();

        f.clock.advance_secs(2);
        let tx = restarted_following(&mut f);
        let start = f.clock.now_micros();
        tx.send(Change::Lost("the broker is not answering".into()))
            .unwrap();
        settle_watchlist(&mut f);
        assert_eq!(
            tickers_declared(&f),
            ["BTC", "ETH"],
            "the declared set alone"
        );
        assert!(sol_gaps(&f).is_empty());

        f.clock.advance_secs(6 * 60);
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        let gaps = sol_gaps(&f);
        assert_eq!(gaps.len(), 1, "{gaps:?}");
        assert_eq!(
            (gaps[0].from_micros, gaps[0].to_micros, gaps[0].cause),
            (last_durable, start, GapCause::Downtime)
        );
        let subscribed = f.clock.now_micros();
        let declared = f.capture.wiring.declared.clone();
        f.capture.asked_again(&declared, subscribed);
        let gaps = sol_gaps(&f);
        assert_eq!(
            (gaps[1].from_micros, gaps[1].to_micros),
            (start, subscribed),
            "the tail runs to the late subscription"
        );
    }

    #[test]
    fn a_declared_venue_restart_is_as_before() {
        let mut f = fixture(1_000 * SEC);
        f.capture.report_restart_gap();
        quote_and_flush(&mut f, &["BTC", "ETH"]);
        f.capture.shutdown().unwrap();
        f.clock.advance_secs(2);
        f.capture = restarted(&f);
        assert_eq!(f.capture.report_restart_gap(), 2, "one per declared pair");
        assert!(
            f.capture.pending_restart.is_some(),
            "kept for the watched pairs"
        );
    }

    #[test]
    fn until_the_watchlist_is_read_only_the_declared_set_is_captured() {
        let (mut f, _tx) = following();
        settle_watchlist(&mut f);
        assert_eq!(tickers_declared(&f), ["BTC", "ETH"]);
        let status = f.capture.status(f.clock.now_micros());
        let watchlist = status.watchlist.unwrap();
        assert!(!watchlist.read, "status says the watchlist is unread");
    }

    #[test]
    fn an_added_market_is_followed_after_a_handover_and_the_others_are_untouched() {
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        assert_eq!(tickers_declared(&f), ["BTC", "ETH", "SOL"]);
        // The handover is due at once, and subscribes the whole new set.
        let now = f.clock.now_micros();
        assert_eq!(
            f.capture.session.as_ref().unwrap().act(now),
            Act::OpenReplacement
        );
        let frames = f
            .capture
            .subscribe_frames_for(&f.capture.wiring.declared.clone());
        assert!(
            frames.iter().any(|frame| frame.contains("\"SOL\"")),
            "{frames:?}"
        );
        let watchlist = f.capture.status(now).watchlist.unwrap();
        assert!(watchlist.read);
        assert_eq!(watchlist.followed, 1);
        assert!(gaps_emitted(&f).is_empty(), "no gap for anything");
    }

    #[test]
    fn a_removed_market_leaves_with_its_reason_and_no_gap_and_is_not_asked_for_again() {
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        f.capture.take_frame(&bbo("SOL", 1_000_000)).unwrap();
        tx.send(Change::Delete("hyperliquid.main.SOL".into()))
            .unwrap();
        settle_watchlist(&mut f);
        assert_eq!(tickers_declared(&f), ["BTC", "ETH"]);
        let status = f.capture.status(f.clock.now_micros());
        let left: Vec<_> = status
            .left
            .iter()
            .map(|l| (l.ticker.as_str(), l.reason.as_str()))
            .collect();
        assert_eq!(left, [("SOL", "removed")]);
        // A lost connection after it records no gap for SOL.
        f.clock.advance(60 * SEC);
        f.capture.session_lost(f.clock.now_micros());
        assert!(
            gaps_emitted(&f)
                .iter()
                .all(|g| !format!("{g:?}").contains("SOL")),
            "the time it was not followed is not a gap"
        );
        // And a reconnect does not ask for it.
        let convergence = f.capture.held.converge();
        assert!(
            convergence
                .to_subscribe
                .iter()
                .all(|s| s.ticker.as_str() != "SOL")
        );

        // Added back, it is followed again and no longer reported as left.
        tx.send(Change::Put(entry("SOL"))).unwrap();
        settle_watchlist(&mut f);
        assert_eq!(tickers_declared(&f), ["BTC", "ETH", "SOL"]);
        assert!(f.capture.status(f.clock.now_micros()).left.is_empty());
    }

    #[test]
    fn an_unlisted_entry_is_named_and_never_subscribed() {
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        tx.send(Change::Snapshot(vec![entry("NOSUCHCOIN")]))
            .unwrap();
        settle_watchlist(&mut f);
        assert_eq!(tickers_declared(&f), ["BTC", "ETH"]);
        let watchlist = f.capture.status(f.clock.now_micros()).watchlist.unwrap();
        assert_eq!(watchlist.not_followed.len(), 1);
        assert_eq!(watchlist.not_followed[0].key, "hyperliquid.main.NOSUCHCOIN");
        assert_eq!(
            watchlist.not_followed[0].reason,
            crate::capture::watchlist::reason::NOT_LISTED
        );
    }

    /// Measured 2026-11-29: with `xyz` unpinned, ten `xyz` markets on the bus
    /// were never followed, because only pinned dexes were ever read.
    #[test]
    fn an_entry_on_a_dex_nothing_pinned_has_its_dex_read_and_is_followed() {
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        let gold = galata_wire::watchlist::Entry {
            dex: Some("xyz".into()),
            venue_name: "xyz:GOLD".into(),
            ..entry("GOLD")
        };
        tx.send(Change::Snapshot(vec![gold])).unwrap();
        settle_watchlist(&mut f);
        // Not yet: the `xyz` listing has not been read.
        assert_eq!(tickers_declared(&f), ["BTC", "ETH"]);
        let watchlist = f.capture.status(f.clock.now_micros()).watchlist.unwrap();
        assert_eq!(
            watchlist.not_followed[0].reason,
            crate::capture::watchlist::reason::LISTING_UNREAD
        );
        // The next reference refresh asks about `xyz`, beside the pinned main
        // dex, though no pinned market is on it.
        assert_eq!(f.capture.reference_symbols(), ["", "xyz"]);
        // Its answer lists GOLD, and GOLD is followed.
        let xyz = std::fs::read(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/hyperliquid/meta_xyz.json"),
        )
        .unwrap();
        let page = crate::adapters::hyperliquid::meta_page(xyz, f.clock.now_micros());
        f.capture.take(page).unwrap();
        settle_watchlist(&mut f);
        assert!(
            tickers_declared(&f).iter().any(|t| t.contains("GOLD")),
            "{:?}",
            tickers_declared(&f)
        );
        let watchlist = f.capture.status(f.clock.now_micros()).watchlist.unwrap();
        assert_eq!(watchlist.followed, 1);
        assert!(watchlist.not_followed.is_empty());
        // Nothing pinned on `xyz`, so its universe still records no
        // instrument row but GOLD's once GOLD is captured.
        assert!(instruments_emitted(&f).iter().all(|t| !t.contains("TSLA")));
    }

    /// Measured 2026-11-29: after a restart the first refresh came five
    /// minutes on, so a dex only the watchlist names stayed uncaptured that
    /// long. It is asked about at once, and only once.
    #[tokio::test]
    async fn a_dex_the_watchlist_names_is_asked_about_at_once_and_once() {
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        let asked: Arc<std::sync::Mutex<Vec<Vec<String>>>> = Arc::default();
        let log = asked.clone();
        let every = crate::adapters::hyperliquid::REFERENCE_INTERVAL_MICROS;
        f.capture
            .refresh_reference_with(every, move |dexes: Vec<String>| {
                log.lock().unwrap().push(dexes);
                async { Vec::new() }
            });
        // Before the watchlist names anything, nothing is due: the boot asked.
        f.capture.reference_step(f.clock.now_micros()).unwrap();
        tokio::task::yield_now().await;
        assert!(asked.lock().unwrap().is_empty());

        let gold = galata_wire::watchlist::Entry {
            dex: Some("xyz".into()),
            venue_name: "xyz:GOLD".into(),
            ..entry("GOLD")
        };
        tx.send(Change::Snapshot(vec![gold])).unwrap();
        settle_watchlist(&mut f);
        // At once, with no interval passed.
        f.capture.reference_step(f.clock.now_micros()).unwrap();
        tokio::task::yield_now().await;
        assert_eq!(
            *asked.lock().unwrap(),
            vec![vec!["".to_string(), "xyz".to_string()]]
        );

        // Answered (here with nothing), and not asked again until the interval.
        for _ in 0..3 {
            tokio::task::yield_now().await;
            f.clock.advance(SEC);
            f.capture.reference_step(f.clock.now_micros()).unwrap();
        }
        assert_eq!(asked.lock().unwrap().len(), 1, "asked once, not in a loop");
        f.clock.advance(every);
        f.capture.reference_step(f.clock.now_micros()).unwrap();
        tokio::task::yield_now().await;
        assert_eq!(asked.lock().unwrap().len(), 2, "and again at the interval");
    }

    #[test]
    fn a_set_that_will_not_build_keeps_the_current_adapter() {
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        // Listed, so it passes the check, and refused by construction.
        let mut listing = f.capture.listed["main"].clone();
        listing.instruments.push(galata_wire::watchlist::Listed {
            name: "BREAKS".into(),
            ticker: "BREAKS".into(),
            contract: galata_wire::watchlist::Contract::Perpetual,
            active: true,
        });
        f.capture.listed.insert("main".into(), listing);
        tx.send(Change::Snapshot(vec![entry("BREAKS")])).unwrap();
        settle_watchlist(&mut f);
        assert_eq!(tickers_declared(&f), ["BTC", "ETH"]);
        let now = f.clock.now_micros();
        assert_eq!(f.capture.session.as_ref().unwrap().act(now), Act::Wait);
        let watchlist = f.capture.status(now).watchlist.unwrap();
        assert!(
            watchlist.not_followed[0]
                .reason
                .contains("could not be built")
        );
    }

    #[test]
    fn a_lost_watch_removes_nothing() {
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        tx.send(Change::Lost("the broker went away".into()))
            .unwrap();
        settle_watchlist(&mut f);
        assert_eq!(tickers_declared(&f), ["BTC", "ETH", "SOL"]);
        let watchlist = f.capture.status(f.clock.now_micros()).watchlist.unwrap();
        assert_eq!(watchlist.lost.as_deref(), Some("the broker went away"));
    }

    #[test]
    fn an_added_market_is_walked_alone_from_the_cold_start_and_a_burst_in_turn() {
        use galata_wire::watchlist::Change;
        let (mut f, tx) = following();
        f.capture
            .fill_with(candles_only(500), |_fetch: Fetch| async {
                Err(FetchFailure::from("not asked in this test".to_string()))
            });
        tx.send(Change::Snapshot(vec![entry("SOL")])).unwrap();
        settle_watchlist(&mut f);
        let now = f.clock.now_micros();
        let queue = &f.capture.filler.as_ref().unwrap().queue;
        let walked: Vec<_> = queue.iter().map(|fill| fill.ticker.as_str()).collect();
        assert_eq!(
            walked,
            ["SOL"],
            "SOL alone; BTC and ETH were walked at the start"
        );
        assert_eq!(
            queue[0].from_micros,
            now - 7 * 86_400 * SEC,
            "the cold start's depth"
        );
        assert!(queue[0].history.is_some());

        // Ten more at once: queued, and asked one request at a time.
        let burst: Vec<_> = [
            "DOGE", "AVAX", "LINK", "ARB", "OP", "SUI", "APT", "INJ", "TIA", "LTC",
        ]
        .into_iter()
        .map(entry)
        .collect();
        let mut all = vec![entry("SOL")];
        all.extend(burst);
        tx.send(Change::Snapshot(all)).unwrap();
        settle_watchlist(&mut f);
        let filler = f.capture.filler.as_ref().unwrap();
        assert_eq!(
            filler.queue.len() + usize::from(filler.in_flight.is_some()),
            11
        );
    }
}
