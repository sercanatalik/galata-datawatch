//! Deciding what history to ask for: where to resume, how far the venue
//! reaches, how fast, and what it says when either bound stops it.
//!
//! **The cursor is implicit.** Where a walk resumes is derived from what the
//! record already holds, never from a cursor file kept beside it. A separate
//! cursor is a second source of truth about the same fact, and losing it is
//! undetectable — the walk would silently start from the beginning, or from
//! nowhere, and every component would report success.
//!
//! **But the record's clock is a receipt clock**, and that is the trap this
//! module is shaped around. A segment is named for when bytes *arrived*, not
//! for the range they cover — so a candle page covering last March, fetched
//! today, lands in a segment named today. For the bar width the live stream
//! pushes, that is harmless: capture keeps the receipt within seconds of now
//! and the stream covers the bars anyway. For **any other** bar width it is
//! ruinous, and an hourly walk resuming from it would ask for one minute and
//! report success. So a bar width the stream does not push states what it
//! needs, its whole reach, and is asked for that where the record holds none
//! of it. Where the record does hold it, the ask starts at the newest bar a
//! **fetched page** holds, per instrument, which [`newest_held_bars`] reads:
//! a page states the bars it covers, as the receipt clock cannot. See
//! [`WalkInterval`].
//!
//! **The ask is clipped to the venue's reach, and the report says so.**
//! Hyperliquid holds the most recent 5,000 bars per interval whatever range is
//! asked: a seven-day cold start at 1m is a 3.5-day one, and a walk reporting
//! *covered* over the difference is the shape of a hole nobody looks for. The
//! venue's bound is a stated fact and exits zero; **our own cap** truncating
//! exits non-zero, because that one is ours to raise.
//!
//! **Every fetch overlaps.** A venue's handling of a chunk boundary is its own
//! business, and re-fetching a little is cheaper than discovering a one-record
//! hole in month four. The duplicate costs nothing downstream because identity
//! is content-derived: a re-fetched bar is the same bar.
//!
//! Nothing here reads a clock and nothing here fetches. It plans; the loop
//! executes and pays for the requests.

use galata_wire::{Series, Ticker};

use crate::record::Archive;
use crate::venue::{Declaration, PageDirection};

const MICROS_PER_MINUTE: i64 = 60_000_000;
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;

/// A span in the units a person reads: `62d`, `3d 11h 20m`, `1h`, `0m`.
pub fn span(micros: i64) -> String {
    let micros = micros.max(0);
    let (d, rem) = (micros / MICROS_PER_DAY, micros % MICROS_PER_DAY);
    let (h, rem) = (rem / MICROS_PER_HOUR, rem % MICROS_PER_HOUR);
    let m = rem / MICROS_PER_MINUTE;
    let mut parts = Vec::new();
    if d > 0 {
        parts.push(format!("{d}d"));
    }
    if h > 0 {
        parts.push(format!("{h}h"));
    }
    if m > 0 || parts.is_empty() {
        parts.push(format!("{m}m"));
    }
    parts.join(" ")
}

/// One request the walk intends to make, at one bar width.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Step {
    /// Which series.
    pub series: Series,
    /// The bar width.
    pub interval_micros: i64,
    /// The range's start.
    pub from_micros: i64,
    /// The range's end.
    pub to_micros: i64,
}

/// One bar width the walk fetches, and how far back it wants it.
///
/// **The distinction exists because the record is dated by receipt.** The bar
/// width the venue pushes live keeps the record's clock within seconds of now,
/// so resuming from it is right. Every other width must say how much it needs,
/// because the record cannot tell it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalkInterval {
    /// The bar width.
    pub interval_micros: i64,
    /// How far back this width is needed. `None` for the width the stream
    /// pushes, which resumes from the record.
    pub need_micros: Option<i64>,
}

impl WalkInterval {
    /// The width the stream pushes: resumes from what the record holds.
    pub fn live(interval_micros: i64) -> WalkInterval {
        WalkInterval {
            interval_micros,
            need_micros: None,
        }
    }

    /// A width the stream does not push: asks for `need_micros` back, where
    /// the record holds no bar of it to resume from. A declared funding depth
    /// is the same shape and is asked every boot.
    pub fn needed(interval_micros: i64, need_micros: i64) -> WalkInterval {
        WalkInterval {
            interval_micros,
            need_micros: Some(need_micros),
        }
    }

    /// Whether this width resumes from the record.
    pub fn is_live(&self) -> bool {
        self.need_micros.is_none()
    }
}

/// What the walk asked for at one width, and where the plan begins after the
/// venue's reach clipped it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ask {
    /// The bar width.
    pub interval_micros: i64,
    /// Where the walk wanted to begin.
    pub asked_from_micros: i64,
    /// Where the venue's declared reach begins, when it declares one.
    pub venue_reach_micros: Option<i64>,
    /// Where the plan begins: the later of the two.
    pub from_micros: i64,
}

/// How a walk ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalkOutcome {
    /// Which series.
    pub series: Series,
    /// The bar width.
    pub interval_micros: i64,
    /// Where the walk wanted to begin.
    pub asked_from_micros: i64,
    /// Where the venue's reach begins, if it states one.
    pub venue_reach_micros: Option<i64>,
    /// Where the plan began — the ask, clipped to the reach.
    pub requested_from_micros: i64,
    /// Where it was asked to reach.
    pub requested_to_micros: i64,
    /// How far it actually got.
    pub reached_micros: i64,
    /// Whether **our** cap stopped it short. The venue's reach never sets
    /// this: a bound the venue states is a fact, not a truncation.
    pub capped: bool,
    /// How many requests were made.
    pub requests_made: u32,
    /// Paged forward from the start rather than by spans of recent rows.
    pub forward: bool,
    /// Every request the venue refused or that never came back. Empty on a
    /// walk that took all it asked for.
    pub failed: Vec<FailedFetch>,
}

/// One walk request that did not come back with a page.
///
/// **Not coverage.** A refused range reported as covered is the hole nobody
/// looks for: on 2026-09-28 every funding instrument met 429 and the outcome
/// read "covered 1300d".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedFetch {
    /// Which instrument.
    pub ticker: Ticker,
    /// Where the request began.
    pub from_micros: i64,
    /// Where it was to end.
    pub to_micros: i64,
    /// The venue's words, or the transport's.
    pub error: String,
}

impl WalkOutcome {
    /// The outcome with the requests that failed: `reached` stops at the
    /// earliest failed start.
    ///
    /// **Coverage is contiguous from where the plan began**, across every
    /// instrument, as a forward walk's minimum already is. A page that arrived
    /// after a failed one is in the record all the same; it is not counted,
    /// because "covered X" with a hole inside it is not what an operator reads.
    pub fn with_failures(mut self, failed: Vec<FailedFetch>) -> WalkOutcome {
        if let Some(earliest) = failed.iter().map(|f| f.from_micros).min() {
            self.reached_micros = self
                .reached_micros
                .min(earliest.max(self.requested_from_micros));
        }
        self.failed = failed;
        self
    }

    /// Whether any request failed, so the walk covered less than it asked.
    pub fn came_back_short(&self) -> bool {
        !self.failed.is_empty()
    }

    /// Whether the venue's reach cut the ask short.
    pub fn clipped_by_reach(&self) -> bool {
        self.venue_reach_micros
            .is_some_and(|reach| reach > self.asked_from_micros)
    }

    /// A line an operator can act on: what was asked, what the venue holds,
    /// and what was covered — **all three**, because "covered 3d" alone cannot
    /// be told from "covered 3d of the 7d asked".
    pub fn report(&self) -> String {
        let what = match self.series {
            Series::Candles => format!("candles at {}", span(self.interval_micros)),
            other if self.forward => format!("{}, paged forward", other.as_str()),
            other => other.as_str().to_string(),
        };
        let asked = span(self.requested_to_micros - self.asked_from_micros);
        let holds = match self.venue_reach_micros {
            Some(reach) => span(self.requested_to_micros - reach),
            None => "no stated bound".to_string(),
        };
        let covered = span(self.reached_micros - self.requested_from_micros);
        if self.came_back_short() {
            let failed: Vec<String> = self
                .failed
                .iter()
                .map(|f| {
                    format!(
                        "{} {}..{} ({})",
                        f.ticker.as_str(),
                        f.from_micros,
                        f.to_micros,
                        f.error
                    )
                })
                .collect();
            let cap = if self.capped {
                " and truncated by its cap"
            } else {
                ""
            };
            return format!(
                "walk of {what} came back short{cap}: asked {asked}, the venue holds {holds}, \
                 covered {covered} ({}..{}) in {} requests; {} failed: {}",
                self.requested_from_micros,
                self.reached_micros,
                self.requests_made,
                self.failed.len(),
                failed.join("; ")
            );
        }
        if self.capped {
            format!(
                "walk of {what} truncated by its cap: asked {asked}, the venue holds {holds}, \
                 covered {covered} ({}..{}) in {} requests",
                self.requested_from_micros, self.reached_micros, self.requests_made
            )
        } else {
            format!(
                "walk of {what}: asked {asked}, the venue holds {holds}, covered {covered} \
                 ({}..{}) in {} requests",
                self.requested_from_micros, self.requested_to_micros, self.requests_made
            )
        }
    }

    /// Zero unless **our own** cap stopped it short.
    ///
    /// **A request the venue refused is not that either.** It is reported,
    /// at error, and exits zero: under launchd's `KeepAlive` a non-zero exit is
    /// a restart, and restarting into a rate limit is a loop that hammers the
    /// venue.
    ///
    /// A run that silently covered less than asked is the shape of a hole
    /// nobody looks for, so an operator sees a failed unit. A bound the venue
    /// states is not that: it is a fact, reported and exited zero, because no
    /// amount of raising our cap would change it.
    pub fn exit_code(&self) -> i32 {
        i32::from(self.capped)
    }
}

/// The walk's plan for one venue.
#[derive(Debug)]
pub struct Walk<'a> {
    declaration: &'a Declaration,
    /// The share of the venue's stated budget this walk may take.
    walk_share: f64,
    /// How far back a cold start goes.
    cold_start_days: u32,
    /// The most requests one run will make — a bound so a run says so rather
    /// than spending a budget nobody watched.
    cap: u32,
    /// How far successive backward steps overlap.
    overlap_micros: i64,
}

impl<'a> Walk<'a> {
    /// A planner for one venue.
    pub fn new(
        declaration: &'a Declaration,
        walk_share: f64,
        cold_start_days: u32,
        cap: u32,
    ) -> Walk<'a> {
        Walk {
            declaration,
            walk_share,
            cold_start_days,
            cap,
            // One minute. Enough to cover a venue's own boundary handling for a
            // one-minute bar, and small enough that the duplicate costs nothing.
            overlap_micros: MICROS_PER_MINUTE,
        }
    }

    /// How far a request reaches back before the moment it resumes from — the
    /// same overlap successive steps take, for a venue's boundary handling.
    pub fn overlap_micros(&self) -> i64 {
        self.overlap_micros
    }

    /// The interval after a call of weight one, from the venue's stated budget
    /// and the declared share. **No interval constant appears here.**
    pub fn request_interval_ms(&self) -> u64 {
        self.declaration.budget.walk_interval_ms(self.walk_share)
    }

    /// What a call for `from..to` at one width is expected to weigh.
    ///
    /// **Expected, not received**: the rows a most-recent step spans, or a
    /// whole page where the venue pages forward. A received count would need
    /// the adapter to parse every page, and the only short page of a forward
    /// walk is its last; over-counting it costs one pause.
    pub fn expected_weight(
        &self,
        series: Series,
        interval_micros: i64,
        from_micros: i64,
        to_micros: i64,
    ) -> u32 {
        let Some(paging) = self.declaration.paging(series) else {
            return 1;
        };
        let rows = match paging.direction {
            PageDirection::MostRecent if interval_micros > 0 => {
                let span = (to_micros - from_micros).max(0);
                u32::try_from((span + interval_micros - 1) / interval_micros).unwrap_or(u32::MAX)
            }
            _ => paging.max_rows_per_call,
        };
        paging.weight(rows.max(1))
    }

    /// The pause after a call for `from..to` at one width: its expected
    /// weight at the declared share of the venue's stated weight a minute.
    pub fn pause_ms(
        &self,
        series: Series,
        interval_micros: i64,
        from_micros: i64,
        to_micros: i64,
    ) -> u64 {
        let weight = self.expected_weight(series, interval_micros, from_micros, to_micros);
        self.declaration.budget.interval_ms(weight, self.walk_share)
    }

    /// Which series this venue serves historically. The rest stay gaps, and are
    /// published as such rather than left as absences.
    pub fn walkable(&self, declared: &[Series]) -> Vec<Series> {
        let mut out: Vec<Series> = declared
            .iter()
            .copied()
            .filter(|s| self.declaration.serves_historically(*s))
            .collect();
        out.sort();
        out.dedup();
        out
    }

    /// How the venue pages a series.
    pub fn direction(&self, series: Series) -> PageDirection {
        self.declaration
            .paging(series)
            .map(|p| p.direction)
            .unwrap_or(PageDirection::MostRecent)
    }

    /// The most rows one call returns, for telling a full page from the last.
    pub fn page_rows(&self, series: Series) -> u32 {
        self.declaration
            .paging(series)
            .map(|p| p.max_rows_per_call)
            .unwrap_or(0)
    }

    /// Where a live width resumes, **read from the record's own contents**.
    ///
    /// Not a bookmark. A bookmark can disagree with the data: delete the store
    /// and keep the bookmark, and the walk is convinced of coverage that is not
    /// there. There is nothing to keep in sync because there is nothing to keep.
    ///
    /// A cold start covers the last `cold_start_days`, bounded by the venue's
    /// own maximum history where it states one in days.
    pub fn resume_from(
        &self,
        archive: &Archive,
        venue: &str,
        series: Series,
        now_micros: i64,
    ) -> i64 {
        let cold_start = {
            let venue_max = self
                .declaration
                .paging(series)
                .and_then(|p| p.max_history_days);
            let days = match venue_max {
                Some(venue_max) => self.cold_start_days.min(venue_max),
                None => self.cold_start_days,
            };
            now_micros - (days as i64) * MICROS_PER_DAY
        };

        match archive.last_durable_for(venue, series.as_str()) {
            // Resume from what the record already holds, less the overlap.
            Some(last) => (last - self.overlap_micros).max(cold_start),
            None => cold_start,
        }
    }

    /// Where the venue's reach begins, when it states one.
    pub fn reach_from(&self, series: Series, interval_micros: i64, now_micros: i64) -> Option<i64> {
        self.declaration
            .reach_micros(series, interval_micros)
            .map(|reach| now_micros - reach)
    }

    /// What to ask for at one width: a live one resumes from the record, one
    /// the stream does not push asks for what it needs. Both are clipped to the
    /// venue's reach.
    pub fn ask(
        &self,
        archive: &Archive,
        venue: &str,
        series: Series,
        interval: WalkInterval,
        now_micros: i64,
    ) -> Ask {
        let asked_from = match interval.need_micros {
            None => self.resume_from(archive, venue, series, now_micros),
            Some(need) => now_micros - need,
        };
        let venue_reach = self.reach_from(series, interval.interval_micros, now_micros);
        Ask {
            interval_micros: interval.interval_micros,
            asked_from_micros: asked_from,
            venue_reach_micros: venue_reach,
            from_micros: match venue_reach {
                Some(reach) => asked_from.max(reach),
                None => asked_from,
            },
        }
    }

    /// The steps covering `from..to` at one bar width, each overlapping the one
    /// before. Nothing before `from` is named, so a clipped ask makes no request
    /// the venue cannot answer.
    ///
    /// Bounded by the cap: the plan states what it will do, and
    /// [`Walk::outcome`] says whether that was everything asked for.
    ///
    /// A series paged **forward from the start** is one step over the whole
    /// range: the venue answers the oldest page at or after the start, and the
    /// loop issues the next from where that page ended. A span plan would name
    /// starts the venue skips past — 480 of every 500 hours on Hyperliquid's
    /// funding.
    pub fn plan(
        &self,
        series: Series,
        from_micros: i64,
        to_micros: i64,
        bar_micros: i64,
    ) -> Vec<Step> {
        if from_micros >= to_micros {
            return Vec::new();
        }
        if self.direction(series) == PageDirection::ForwardFromStart {
            return vec![Step {
                series,
                interval_micros: bar_micros,
                from_micros,
                to_micros,
            }];
        }
        let span = (self.page_rows(series) as i64) * bar_micros;
        if span <= 0 {
            return Vec::new();
        }
        let mut steps = Vec::new();
        let mut cursor = from_micros;
        while cursor < to_micros && (steps.len() as u32) < self.cap {
            let end = (cursor + span).min(to_micros);
            steps.push(Step {
                series,
                interval_micros: bar_micros,
                from_micros: cursor,
                to_micros: end,
            });
            if end >= to_micros {
                break;
            }
            // Overlap rather than abut: a venue's handling of a chunk boundary
            // is its own business.
            cursor = end - self.overlap_micros;
        }
        steps
    }

    /// What a plan amounts to, over `instruments` fetched per step.
    pub fn outcome(
        &self,
        series: Series,
        steps: &[Step],
        ask: &Ask,
        to_micros: i64,
        instruments: usize,
    ) -> WalkOutcome {
        let reached = steps.last().map(|s| s.to_micros).unwrap_or(ask.from_micros);
        WalkOutcome {
            series,
            interval_micros: ask.interval_micros,
            asked_from_micros: ask.asked_from_micros,
            venue_reach_micros: ask.venue_reach_micros,
            requested_from_micros: ask.from_micros,
            requested_to_micros: to_micros,
            reached_micros: reached,
            capped: reached < to_micros,
            requests_made: (steps.len() * instruments) as u32,
            forward: self.direction(series) == PageDirection::ForwardFromStart,
            failed: Vec::new(),
        }
    }
}

/// A declared walk width the walk cannot be asked for.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum WalkWidthError {
    /// The venue has no bar of that label.
    #[error(
        "walk_candles names \"{width}\", which this venue serves no bar of; a walk for it would \
         spend the budget on refusals"
    )]
    Unnamed {
        /// The label.
        width: String,
    },
    /// The live width, walked again.
    #[error(
        "walk_candles names \"{width}\", which is already the live candle width; it is captured \
         live and walked from the record"
    )]
    LiveRepeated {
        /// The label.
        width: String,
    },
    /// A width listed twice.
    #[error("walk_candles names \"{width}\" twice")]
    Duplicate {
        /// The label.
        width: String,
    },
    /// A funding depth on a venue whose funding is not declared, or not
    /// handed back on request: there is no funding walk to deepen.
    #[error(
        "walk_funding_days is declared, and funding is not among the declared series the venue \
         hands back"
    )]
    NoFunding,
    /// Walk widths on a venue that does not capture candles.
    #[error("walk_candles is declared, and candles is not among the declared series")]
    NoCandles,
    /// A width whose reach the venue does not state, so "its whole reach"
    /// has no size.
    #[error(
        "walk_candles names \"{width}\", and the venue states no reach at that width, so there is \
         no whole reach to ask for"
    )]
    NoReach {
        /// The label.
        width: String,
    },
}

/// What the walk is asked for: the declared series at the live width, and
/// each declared walk width's **whole reach**.
///
/// The live width resumes from the record's receipt clock, because live
/// capture keeps that clock within seconds of it. A walk width cannot: the
/// clock cannot say how far a width the stream does not push is covered. So
/// its item states the whole reach, and the history fills start each
/// instrument at the newest bar a fetched page of the record holds, or at the
/// whole reach where none does (`capture-history-walk`).
///
/// `name` is the venue's own mapping from a label to a width, handed in so
/// this stays free of any venue.
pub fn walk_items(
    declaration: &Declaration,
    name: impl Fn(&str) -> Option<i64>,
    declared: &[Series],
    live_interval_micros: i64,
    walk_candles: &[String],
    walk_funding_days: Option<u32>,
) -> Result<Vec<(Series, WalkInterval)>, WalkWidthError> {
    if walk_funding_days.is_some()
        && !(declared.contains(&Series::Funding)
            && declaration.serves_historically(Series::Funding))
    {
        return Err(WalkWidthError::NoFunding);
    }
    let mut items: Vec<(Series, WalkInterval)> = declared
        .iter()
        .filter(|series| declaration.serves_historically(**series))
        .map(|series| match (series, walk_funding_days) {
            // A declared depth is asked every boot: the record, dated by
            // receipt, cannot say how deep its settled funding reaches.
            (Series::Funding, Some(days)) => (
                *series,
                WalkInterval::needed(live_interval_micros, i64::from(days) * MICROS_PER_DAY),
            ),
            _ => (*series, WalkInterval::live(live_interval_micros)),
        })
        .collect();
    if walk_candles.is_empty() {
        return Ok(items);
    }
    if !declared.contains(&Series::Candles) || !declaration.serves_historically(Series::Candles) {
        return Err(WalkWidthError::NoCandles);
    }
    let mut seen: Vec<i64> = Vec::new();
    for width in walk_candles {
        let Some(micros) = name(width) else {
            return Err(WalkWidthError::Unnamed {
                width: width.clone(),
            });
        };
        if micros == live_interval_micros {
            return Err(WalkWidthError::LiveRepeated {
                width: width.clone(),
            });
        }
        if seen.contains(&micros) {
            return Err(WalkWidthError::Duplicate {
                width: width.clone(),
            });
        }
        seen.push(micros);
        let Some(reach) = declaration.reach_micros(Series::Candles, micros) else {
            return Err(WalkWidthError::NoReach {
                width: width.clone(),
            });
        };
        items.push((Series::Candles, WalkInterval::needed(micros, reach)));
    }
    Ok(items)
}

/// The widening receipt windows [`newest_held_bars`] reads, newest first:
/// two hours, the four before them, then a day at a time.
const HELD_WINDOWS: [i64; 2] = [2 * MICROS_PER_HOUR, 6 * MICROS_PER_HOUR];

/// **Where the record's fetched candle pages end**, per instrument and width:
/// the open time of the newest final bar a fetched page of `venue` holds for
/// each wanted pair, read no further back than `lookback_from_micros`.
///
/// This is how a width the stream does not push resumes from the record
/// (`capture-history-walk`). The record's receipt clock cannot say how far
/// such a width is covered, but its fetched pages can: each is normalised by
/// the adapter's own normaliser, which states the ticker, the width's label,
/// the bar's open and whether the bar was heard closed. A page's newest bar,
/// still forming when it was fetched, is not final and is not taken.
///
/// **Read backwards in widening windows, and stopped once every wanted pair
/// is found.** The settle fetches these widths while capture runs, so after
/// an ordinary restart the read ends within a day of segments; a pair never
/// held costs the whole lookback, once. A pair found in a newer window is not
/// looked for in an older one: an older receipt can only hold a newer bar
/// where the newer page was a deep history page, and then the resume point is
/// early, which asks for more rather than less.
///
/// `roots` are the archive and, where staging is on, the staging volume: a
/// page staged is durable. A segment or a page that will not read holds
/// nothing here; the layout check and the one path report those.
pub fn newest_held_bars(
    roots: &[&std::path::Path],
    venue: &str,
    normaliser: &dyn crate::normalise::Normalise,
    width_of: &dyn Fn(&str) -> Option<i64>,
    wanted: &std::collections::BTreeSet<(Ticker, i64)>,
    lookback_from_micros: i64,
    now_micros: i64,
) -> std::collections::BTreeMap<(Ticker, i64), i64> {
    use galata_wire::{Address, Event};

    let mut held = std::collections::BTreeMap::new();
    if wanted.is_empty() {
        return held;
    }
    let scope = format!("venue={venue}/kind={}", Series::Candles.as_str());
    let mut to = now_micros.saturating_add(1);
    let mut spans = HELD_WINDOWS.iter().copied();
    while to > lookback_from_micros && held.len() < wanted.len() {
        let span = spans.next().unwrap_or(MICROS_PER_DAY);
        let from = (to - span).max(lookback_from_micros);
        for root in roots {
            for replayed in crate::replay::stream_range(root, Some(&[scope.as_str()]), from, to) {
                let Ok(replayed) = replayed else {
                    break;
                };
                let payload = replayed.payload();
                if payload.origin != galata_wire::Origin::Fetched {
                    continue;
                }
                let Ok(envelopes) = normaliser.normalise(payload) else {
                    continue;
                };
                for envelope in envelopes {
                    let (Address::Venue { ticker, .. }, Event::Candle(candle), Some(open)) =
                        (&envelope.address, &envelope.event, envelope.at_micros)
                    else {
                        continue;
                    };
                    if !candle.is_final {
                        continue;
                    }
                    let Some(width) = width_of(&candle.interval) else {
                        continue;
                    };
                    let key = (ticker.clone(), width);
                    if !wanted.contains(&key) {
                        continue;
                    }
                    held.entry(key)
                        .and_modify(|newest: &mut i64| *newest = (*newest).max(open))
                        .or_insert(open);
                }
            }
        }
        to = from;
    }
    held
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venue::{Budget, ConnectionPolicy, Paging, RequestCost};
    use std::collections::BTreeMap;

    const MINUTE: i64 = MICROS_PER_MINUTE;
    const HOUR: i64 = MICROS_PER_HOUR;
    const DAY: i64 = MICROS_PER_DAY;

    fn declaration(max_history_days: Option<u32>, max_rows: Option<u32>) -> Declaration {
        Declaration {
            streams: vec![Series::Trades, Series::Quotes, Series::Candles],
            historical: vec![Series::Candles, Series::Funding],
            paging: BTreeMap::from([
                (
                    Series::Candles,
                    Paging::most_recent(5_000, max_rows, max_history_days),
                ),
                (Series::Funding, Paging::forward_from_start(500)),
            ]),
            budget: Budget {
                weight_per_minute: 1_200.0,
                min_historical_interval_ms: 100,
            },
            connection: ConnectionPolicy::KeepAliveOnly {
                keepalive_secs: 20,
                reply_secs: None,
            },
            ws_url: "wss://example.invalid",
            rest_url: "https://example.invalid",
            max_instruments: None,
        }
    }

    fn walk(d: &Declaration) -> Walk<'_> {
        Walk::new(d, 0.5, 7, 500)
    }

    #[test]
    fn the_resume_point_comes_from_the_record_and_no_cursor_file_exists() {
        // A separate cursor is a second source of truth about the same fact,
        // and losing it is undetectable.
        let root = tempfile::tempdir().unwrap();
        let archive = Archive::open(root.path());
        let d = declaration(None, None);
        let now = 100 * DAY;

        assert_eq!(
            walk(&d).resume_from(&archive, "hyperliquid", Series::Candles, now),
            now - 7 * DAY,
            "an empty record starts cold"
        );

        let files: Vec<String> = std::fs::read_dir(root.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert!(
            !files
                .iter()
                .any(|f| f.contains("cursor") || f.contains("bookmark")),
            "{files:?}"
        );
    }

    #[test]
    fn a_cold_start_is_bounded_by_the_venues_own_history() {
        // Asking for seven days of a venue that states three is asking for a
        // range it will not answer.
        let d = declaration(Some(3), None);
        let root = tempfile::tempdir().unwrap();
        let archive = Archive::open(root.path());
        let now = 100 * DAY;
        assert_eq!(
            walk(&d).resume_from(&archive, "hyperliquid", Series::Candles, now),
            now - 3 * DAY
        );
    }

    #[test]
    fn a_width_the_stream_does_not_push_asks_for_what_it_needs() {
        // THE trap: the record is dated by RECEIPT. Live capture keeps that
        // within seconds of now, so an hourly walk resuming from it would ask
        // for one minute and report success.
        let root = tempfile::tempdir().unwrap();
        let archive = Archive::open(root.path());
        let d = declaration(None, None);
        let w = walk(&d);
        let now = 100 * DAY;

        let live = w.ask(
            &archive,
            "hyperliquid",
            Series::Candles,
            WalkInterval::live(MINUTE),
            now,
        );
        let needed = w.ask(
            &archive,
            "hyperliquid",
            Series::Candles,
            WalkInterval::needed(HOUR, 60 * DAY),
            now,
        );
        assert_eq!(
            live.asked_from_micros,
            now - 7 * DAY,
            "resumes from the record"
        );
        assert_eq!(
            needed.asked_from_micros,
            now - 60 * DAY,
            "asks for its need"
        );
        assert!(!WalkInterval::needed(HOUR, 60 * DAY).is_live());
    }

    #[test]
    fn steps_overlap_rather_than_abut() {
        // A venue's handling of a chunk boundary is its own business, and
        // abutting assumes it is exclusive at one end.
        let d = declaration(None, None);
        let w = walk(&d);
        let page = 5_000 * MINUTE;
        let steps = w.plan(Series::Candles, 0, page * 3, MINUTE);
        assert!(steps.len() >= 3);
        for pair in steps.windows(2) {
            assert!(
                pair[1].from_micros < pair[0].to_micros,
                "steps must overlap: {:?} then {:?}",
                pair[0],
                pair[1]
            );
            assert!(pair[0].to_micros - pair[0].from_micros <= page);
        }
    }

    #[test]
    fn a_forward_series_gets_one_open_step() {
        // A span plan would name starts the venue skips past: 480 of every 500
        // hours on Hyperliquid's funding.
        let d = declaration(None, None);
        let steps = walk(&d).plan(Series::Funding, 0, 500 * DAY, HOUR);
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].to_micros, 500 * DAY);
    }

    #[test]
    fn a_range_past_the_reach_is_clipped_reported_and_exits_zero() {
        // The venue holds 5,000 bars. At a one-minute bar that is 3.5 days, so
        // a seven-day cold start cannot be served — and that is a stated fact,
        // not our truncation.
        let root = tempfile::tempdir().unwrap();
        let archive = Archive::open(root.path());
        let d = declaration(None, Some(5_000));
        let w = walk(&d);
        let now = 100 * DAY;

        let ask = w.ask(
            &archive,
            "hyperliquid",
            Series::Candles,
            WalkInterval::live(MINUTE),
            now,
        );
        assert_eq!(ask.asked_from_micros, now - 7 * DAY);
        assert_eq!(ask.venue_reach_micros, Some(now - 5_000 * MINUTE));
        assert_eq!(
            ask.from_micros,
            now - 5_000 * MINUTE,
            "clipped to the reach"
        );

        let steps = w.plan(Series::Candles, ask.from_micros, now, MINUTE);
        let outcome = w.outcome(Series::Candles, &steps, &ask, now, 1);
        assert!(outcome.clipped_by_reach());
        assert!(!outcome.capped);
        assert_eq!(
            outcome.exit_code(),
            0,
            "the venue's bound is not our failure"
        );

        let report = outcome.report();
        assert!(report.contains("asked 7d"), "{report}");
        assert!(report.contains("the venue holds 3d 11h 20m"), "{report}");
        assert!(report.contains("covered 3d 11h 20m"), "{report}");
    }

    #[test]
    fn a_reach_that_is_unstated_clips_nothing() {
        let root = tempfile::tempdir().unwrap();
        let archive = Archive::open(root.path());
        let d = declaration(None, None);
        let now = 100 * DAY;
        let ask = walk(&d).ask(
            &archive,
            "hyperliquid",
            Series::Funding,
            WalkInterval::live(HOUR),
            now,
        );
        assert_eq!(ask.venue_reach_micros, None);
        assert_eq!(ask.from_micros, ask.asked_from_micros);
        assert!(
            walk(&d)
                .outcome(Series::Funding, &[], &ask, now, 1)
                .report()
                .contains("no stated bound")
        );
    }

    #[test]
    fn our_own_cap_truncating_says_so_and_fails() {
        let d = declaration(None, None);
        let w = Walk::new(&d, 0.5, 3_650, 2); // a cap of two steps
        let to = 10_000 * DAY;
        let ask = Ask {
            interval_micros: MINUTE,
            asked_from_micros: 0,
            venue_reach_micros: None,
            from_micros: 0,
        };
        let steps = w.plan(Series::Candles, 0, to, MINUTE);
        assert_eq!(steps.len(), 2, "the cap stopped the plan");

        let outcome = w.outcome(Series::Candles, &steps, &ask, to, 1);
        assert!(outcome.capped);
        assert_eq!(outcome.exit_code(), 1, "this one IS ours to raise");
        assert!(
            outcome.report().contains("truncated by its cap"),
            "{}",
            outcome.report()
        );
    }

    fn failed(ticker: &str, from_micros: i64) -> FailedFetch {
        FailedFetch {
            ticker: Ticker::new(ticker).unwrap(),
            from_micros,
            to_micros: from_micros + HOUR,
            error: "hyperliquid /info: the venue answered 429".into(),
        }
    }

    fn a_whole_outcome(d: &Declaration) -> WalkOutcome {
        let ask = Ask {
            interval_micros: HOUR,
            asked_from_micros: 0,
            venue_reach_micros: None,
            from_micros: 0,
        };
        let steps = walk(d).plan(Series::Candles, 0, 10 * DAY, HOUR);
        walk(d).outcome(Series::Candles, &steps, &ask, 10 * DAY, 2)
    }

    #[test]
    fn a_failed_request_ends_the_coverage_at_its_start() {
        // Measured 2026-09-28: every funding instrument met 429 and the
        // outcome read "covered 1300d". The earliest failure bounds it.
        let d = declaration(None, None);
        let whole = a_whole_outcome(&d);
        assert_eq!(whole.reached_micros, 10 * DAY);
        assert!(!whole.came_back_short());

        let short = whole.with_failures(vec![failed("ETH", 6 * DAY), failed("BTC", 2 * DAY)]);
        assert_eq!(
            short.reached_micros,
            2 * DAY,
            "the earliest failure, of any instrument"
        );
        assert!(short.came_back_short());
        let report = short.report();
        assert!(report.contains("came back short"), "{report}");
        assert!(report.contains("2 failed"), "{report}");
        assert!(report.contains("BTC") && report.contains("ETH"), "{report}");
        assert!(report.contains("429"), "the venue's own words: {report}");
    }

    #[test]
    fn a_short_walk_the_venue_refused_exits_zero() {
        // Under KeepAlive a non-zero exit restarts straight back into the rate
        // limit. Only our own cap fails the unit.
        let d = declaration(None, None);
        let short = a_whole_outcome(&d).with_failures(vec![failed("BTC", DAY)]);
        assert!(!short.capped);
        assert_eq!(short.exit_code(), 0);
    }

    #[test]
    fn no_failures_changes_nothing() {
        let d = declaration(None, None);
        let whole = a_whole_outcome(&d);
        assert_eq!(whole.clone().with_failures(Vec::new()), whole);
    }

    #[test]
    fn requests_are_counted_per_instrument_not_per_step() {
        // Every instrument is fetched at every step, and the budget is spent
        // per call.
        let d = declaration(None, None);
        let w = walk(&d);
        let ask = Ask {
            interval_micros: MINUTE,
            asked_from_micros: 0,
            venue_reach_micros: None,
            from_micros: 0,
        };
        let steps = w.plan(Series::Candles, 0, 5_000 * MINUTE, MINUTE);
        assert_eq!(steps.len(), 1);
        assert_eq!(
            w.outcome(Series::Candles, &steps, &ask, 5_000 * MINUTE, 6)
                .requests_made,
            6
        );
    }

    #[test]
    fn only_what_the_venue_serves_is_walked() {
        // The rest stay gaps, which are published rather than left as absences.
        let d = declaration(None, None);
        let walkable = walk(&d).walkable(&[
            Series::Trades,
            Series::Quotes,
            Series::Candles,
            Series::Funding,
        ]);
        assert_eq!(walkable, vec![Series::Candles, Series::Funding]);
    }

    /// Hyperliquid's own costs on the test declaration.
    fn weighted() -> Declaration {
        let mut d = declaration(None, Some(5_000));
        d.paging.insert(
            Series::Candles,
            Paging::most_recent(5_000, Some(5_000), None).costing(RequestCost {
                base: 20,
                per_rows: 60,
            }),
        );
        d.paging.insert(
            Series::Funding,
            Paging::forward_from_start(500).costing(RequestCost {
                base: 20,
                per_rows: 20,
            }),
        );
        d
    }

    #[test]
    fn each_call_waits_its_own_weight() {
        let d = weighted();
        let w = Walk::new(&d, 0.25, 7, 500);
        // A funding page is a whole page whatever range is asked: 45 at 300
        // a minute.
        assert_eq!(
            w.expected_weight(Series::Funding, MINUTE, 0, 1_000 * DAY),
            45
        );
        assert_eq!(w.pause_ms(Series::Funding, MINUTE, 0, 1_000 * DAY), 9_000);
        // A candle step spanning the venue's reach: 104.
        assert_eq!(w.pause_ms(Series::Candles, HOUR, 0, 5_000 * HOUR), 20_800);
    }

    #[test]
    fn a_one_bar_page_waits_less_than_a_full_one() {
        let d = weighted();
        let w = Walk::new(&d, 0.25, 7, 500);
        // A settle's one-bar page weighs 21, not 104.
        assert_eq!(w.expected_weight(Series::Candles, MINUTE, 0, MINUTE), 21);
        assert_eq!(w.pause_ms(Series::Candles, MINUTE, 0, MINUTE), 4_200);
        assert!(
            w.pause_ms(Series::Candles, MINUTE, 0, MINUTE)
                < w.pause_ms(Series::Candles, MINUTE, 0, 5_000 * MINUTE)
        );
    }

    #[test]
    fn the_pace_respects_the_venues_stated_minimum() {
        let d = declaration(None, None);
        // 1,200/min at half the budget is 100 ms by arithmetic, and the venue
        // asks for 100 ms — so the floor binds exactly.
        assert_eq!(walk(&d).request_interval_ms(), 100);
    }

    #[test]
    fn an_empty_range_plans_nothing() {
        let d = declaration(None, None);
        assert!(walk(&d).plan(Series::Candles, 100, 100, MINUTE).is_empty());
        assert!(walk(&d).plan(Series::Candles, 200, 100, MINUTE).is_empty());
    }

    #[test]
    fn a_span_reads_the_way_a_person_reads_one() {
        assert_eq!(span(0), "0m");
        assert_eq!(span(5_000 * MINUTE), "3d 11h 20m");
        assert_eq!(span(7 * DAY), "7d");
        assert_eq!(span(-1), "0m");
    }

    /// Hyperliquid's labels, for the tests: the venue's mapping is handed in.
    fn named(label: &str) -> Option<i64> {
        match label {
            "1m" => Some(MINUTE),
            "1h" => Some(HOUR),
            "4h" => Some(4 * HOUR),
            "1d" => Some(DAY),
            _ => None,
        }
    }

    const DECLARED: [Series; 3] = [Series::Trades, Series::Candles, Series::Funding];

    fn widths(labels: &[&str]) -> Vec<String> {
        labels.iter().map(|l| l.to_string()).collect()
    }

    #[test]
    fn declared_widths_are_asked_for_their_reach() {
        let d = declaration(None, Some(5_000));
        let items = walk_items(
            &d,
            named,
            &DECLARED,
            MINUTE,
            &widths(&["1h", "4h", "1d"]),
            None,
        )
        .unwrap();
        // The live width for each historical series, as before, then each walk
        // width at its whole reach: 5,000 bars of it.
        assert_eq!(
            items,
            vec![
                (Series::Candles, WalkInterval::live(MINUTE)),
                (Series::Funding, WalkInterval::live(MINUTE)),
                (Series::Candles, WalkInterval::needed(HOUR, 5_000 * HOUR)),
                (
                    Series::Candles,
                    WalkInterval::needed(4 * HOUR, 5_000 * 4 * HOUR)
                ),
                (Series::Candles, WalkInterval::needed(DAY, 5_000 * DAY)),
            ]
        );
    }

    #[test]
    fn absent_means_the_live_width_only() {
        let d = declaration(None, Some(5_000));
        let items = walk_items(&d, named, &DECLARED, MINUTE, &[], None).unwrap();
        assert!(items.iter().all(|(_, i)| i.is_live()));
    }

    #[test]
    fn a_width_the_venue_cannot_name_is_refused() {
        let d = declaration(None, Some(5_000));
        assert_eq!(
            walk_items(&d, named, &DECLARED, MINUTE, &widths(&["7m"]), None),
            Err(WalkWidthError::Unnamed { width: "7m".into() })
        );
    }

    #[test]
    fn the_live_width_repeated_is_refused() {
        let d = declaration(None, Some(5_000));
        assert_eq!(
            walk_items(&d, named, &DECLARED, MINUTE, &widths(&["1m"]), None),
            Err(WalkWidthError::LiveRepeated { width: "1m".into() })
        );
    }

    #[test]
    fn a_width_listed_twice_is_refused() {
        let d = declaration(None, Some(5_000));
        assert_eq!(
            walk_items(&d, named, &DECLARED, MINUTE, &widths(&["1h", "1h"]), None),
            Err(WalkWidthError::Duplicate { width: "1h".into() })
        );
    }

    #[test]
    fn walk_widths_without_candles_are_refused() {
        let d = declaration(None, Some(5_000));
        assert_eq!(
            walk_items(&d, named, &[Series::Trades], MINUTE, &widths(&["1h"]), None),
            Err(WalkWidthError::NoCandles)
        );
    }

    #[test]
    fn a_declared_funding_depth_asks_that_far_back() {
        let d = declaration(None, Some(5_000));
        let items = walk_items(&d, named, &DECLARED, MINUTE, &[], Some(1_300)).unwrap();
        let funding = items.iter().find(|(s, _)| *s == Series::Funding).unwrap().1;
        assert_eq!(funding.need_micros, Some(1_300 * MICROS_PER_DAY));
        // And nothing else moves: candles still resume from the record.
        let candles = items.iter().find(|(s, _)| *s == Series::Candles).unwrap().1;
        assert!(candles.is_live());

        // Asked from the depth, not from what the record holds.
        let walk = walk(&d);
        let now = 2_000 * MICROS_PER_DAY;
        let root = tempfile::tempdir().unwrap();
        let archive = Archive::open(root.path());
        let ask = walk.ask(&archive, "v", Series::Funding, funding, now);
        assert_eq!(ask.from_micros, now - 1_300 * MICROS_PER_DAY);
    }

    #[test]
    fn a_funding_depth_without_funding_is_refused() {
        let d = declaration(None, Some(5_000));
        assert_eq!(
            walk_items(
                &d,
                named,
                &[Series::Trades, Series::Candles],
                MINUTE,
                &[],
                Some(30)
            ),
            Err(WalkWidthError::NoFunding)
        );
    }

    #[test]
    fn a_width_with_no_stated_reach_is_refused() {
        let d = declaration(None, None);
        assert_eq!(
            walk_items(&d, named, &DECLARED, MINUTE, &widths(&["1h"]), None),
            Err(WalkWidthError::NoReach { width: "1h".into() })
        );
    }
}
