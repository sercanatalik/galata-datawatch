//! **The algo registry** (`add-algo-runner`, `algo-registry`).
//!
//! ```text
//!   GET    /v1/algos                          every record       account grant
//!   GET    /v1/algos/{name}                   one record         account grant
//!   GET    /v1/algos/{name}/changes           its changes        account grant
//!   PUT    /v1/algos/{name}  {strategy, venue?, alias, token_sha256, scope?, limits?}
//!                                                                operator, while disabled
//!   DELETE /v1/algos/{name}                                      operator, while disabled
//!   POST   /v1/algos/{name}/enable                               controlboard, operator
//!   POST   /v1/algos/{name}/disable   -> {cancelled: n}          controlboard, operator
//!   PUT    /v1/algos/{name}/params  {set?, clear?}                 controlboard, operator
//!   PUT    /v1/algos/{name}/limits  {order_usd, instrument_usd, gross_usd, classes?}
//!                                     -> {cancelled: n}          controlboard, operator
//! ```
//!
//! **An algo's params** (`add-algo-params`) are values on its record, checked
//! against the newest declaration its runner reported. While it is enabled,
//! a change is taken only when every value it moves moves the safer way, as
//! the param declares; any other waits for a disable.
//!
//! **One record per algo** in the `ALGOS` bucket: the strategy it trades
//! under, the account it trades on (a paper account, or a real one galata-exec
//! trades), its number, the SHA-256 of its galata-markets token, its limits,
//! and whether it is enabled. A strategy, a paper account and a digest each
//! belong to one algo; a real account may be shared by several
//! (`add-hyperliquid-algo-execution`). A new record is disabled.
//!
//! **An algo's number** is given once and never reused, deleted records'
//! included, so the venue client ids it placed (`galata_wire::algo_id`) name
//! it for good.
//!
//! **Every change is kept** on `algos.changes.<name>` (`ALGO_CHANGES`), never
//! expired, with the record before and after it, who made it and when. No
//! answer and no change carries the digest.
//!
//! **The record is the algo's identity and its switch** (design D4): a
//! request whose token is no static client's is hashed and looked up here,
//! and an algo's order is checked against the record as it stands. The copy
//! held here follows the bucket, and a write made here is applied to it
//! before the write is answered, so a disable holds from the moment it is
//! answered even if the watch lags.
//!
//! **Disabling cancels the algo's resting orders** in the same request and
//! closes nothing (design D3): the flag is written first, so an order racing
//! the disable is refused, then each open order of the account placed under
//! the algo's strategy is cancelled through the paper order stream.

// A refusal here IS the answer, built once and returned once, as in `paper`.
#![allow(clippy::result_large_err)]

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_nats::jetstream::{self, consumer::DeliverPolicy, consumer::pull::OrderedConfig, kv};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use futures_util::StreamExt;
use galata_broker::streams::{ALGO_CHANGES_STREAM, ALGOS_BUCKET, algo_changes_subject};
use galata_wire::paper::Command;
use galata_wire::{Num, Side};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::Shared;
use crate::access::{AccountGrant, Client, require_account_grant};
use crate::accounts::{self, PAPER};

/// The prefix an algo's client name carries: `algo:<name>`.
pub const CLIENT_PREFIX: &str = "algo:";

/// The clients that create, change and delete records.
pub const RECORD_CLIENTS: [&str; 1] = ["operator"];

/// The clients that enable an algo, and that resume one on any account.
pub const SWITCH_CLIENTS: [&str; 3] = ["controlboard", "operator", "desk"];

/// The clients that stop an algo: disable it or pause it
/// (`add-mcp-algo-switches`). galata-mcp (`mcp`) and the Telegram app
/// (`telegram`, `add-telegram-app`) stop one but never enable one, and
/// resume only an algo on a paper account ([`PAPER_RESUME_CLIENTS`]);
/// stopping only lowers what an algo may do.
pub const STOP_CLIENTS: [&str; 5] = ["controlboard", "operator", "desk", "mcp", "telegram"];

/// The clients that stop any algo and resume only one on a paper account:
/// galata-mcp and the Telegram app. A real-account algo is resumed from the
/// desk.
pub const PAPER_RESUME_CLIENTS: [&str; 2] = ["mcp", "telegram"];

/// The longest name an algo may have: its order ids are
/// `<name>-<run>-<seq>`, and a galata token is at most 64 characters.
pub const NAME_MAX: usize = 40;

/// The default of `[markets] algo_orders_per_minute` (design D10).
/// **Proposed until a real algo's rate is seen.**
pub const ORDERS_PER_MINUTE: u32 = 60;

const MINUTE_MICROS: i64 = 60_000_000;

/// **One instrument an algo may trade** (`add-algo-scope`, design D2): the
/// venue and galata's ticker a paper order names, and the dex where the venue
/// has more than one. The dex only tells the watchlist where to list it; an
/// order is matched on venue and ticker, as paper trading names instruments.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ScopeEntry {
    /// The venue.
    pub venue: String,
    /// galata's ticker. Empty for a chain, which names no one instrument.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub ticker: String,
    /// The dex, where the venue has more than one and it is not the main.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dex: Option<String>,
    /// **Its asset class** (`add-algo-params`), a token the operator states:
    /// a limit or param set per class takes the class's figure for it. An
    /// entry kept before classes existed states none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<String>,
    /// **An option chain** (`add-derive-algo-execution`, design D8): the
    /// underlying whose listed options the entry admits, in place of a
    /// ticker. Its class, where stated, is each admitted option's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain: Option<String>,
    /// A chain's horizon in whole days: it admits an option expiring within
    /// it at the time of an order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_days: Option<u32>,
}

/// A day, in micros.
const DAY_MICROS: i64 = 86_400_000_000;

impl ScopeEntry {
    /// `<venue>:<ticker>`, or `<venue>:<underlying> options within <n> days`
    /// for a chain, as a refusal names it.
    pub fn label(&self) -> String {
        match &self.chain {
            Some(chain) => format!(
                "{}:{chain} options within {} days",
                self.venue,
                self.max_days.unwrap_or_default()
            ),
            None => format!("{}:{}", self.venue, self.ticker),
        }
    }

    /// **Whether this entry admits `venue:ticker` at `now_micros`**: its own
    /// instrument, or, for a chain, an option of its underlying the venue's
    /// listing shows active and expiring after now and within the horizon.
    /// A chain whose underlying's listing is not held admits nothing.
    pub fn admits(
        &self,
        venue: &str,
        ticker: &str,
        listings: &BTreeMap<String, galata_wire::watchlist::Listing>,
        now_micros: i64,
    ) -> bool {
        if self.venue != venue {
            return false;
        }
        let Some(chain) = &self.chain else {
            return self.ticker == ticker;
        };
        if galata_wire::exec::checks::option_underlying(ticker) != Some(chain.as_str()) {
            return false;
        }
        let horizon = i64::from(self.max_days.unwrap_or_default()) * DAY_MICROS;
        listings.get(chain).is_some_and(|listing| {
            listing.instruments.iter().any(|i| {
                i.ticker == ticker
                    && i.active
                    && matches!(
                        &i.contract,
                        galata_wire::watchlist::Contract::Option(terms)
                            if terms.expiry_micros > now_micros
                                && terms.expiry_micros <= now_micros.saturating_add(horizon)
                    )
            })
        })
    }

    /// The entry's own checks, apart from what only the venue's listing can
    /// say: a chain names an underlying and a horizon of a day or more on a
    /// venue that lists options, and no ticker; any other entry a ticker and
    /// no horizon.
    fn check(&self, ticker_taken: &str) -> Result<(), Response> {
        match &self.chain {
            Some(chain) => {
                if self.venue != crate::watchlist::OPTIONS_VENUE {
                    return Err(invalid(format!(
                        "the scope's {} is a chain on a venue that lists no options; chains are \
                         taken on {}",
                        self.label(),
                        crate::watchlist::OPTIONS_VENUE
                    )));
                }
                let named = !chain.is_empty()
                    && chain
                        .chars()
                        .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit());
                if !named || !self.ticker.is_empty() {
                    return Err(invalid(format!(
                        "the scope's chain {chain:?} names an underlying, upper-case letters and \
                         digits, and no ticker"
                    )));
                }
                if self.max_days.is_none_or(|d| d < 1) {
                    return Err(invalid(format!(
                        "the scope's {} needs a horizon, max_days, of one day or more",
                        self.label()
                    )));
                }
            }
            None => {
                if self.max_days.is_some() {
                    return Err(invalid(format!(
                        "the scope's {} states max_days, which only a chain takes",
                        self.label()
                    )));
                }
                if galata_wire::Ticker::new(self.ticker.clone()).is_err() {
                    return Err(invalid(format!(
                        "the scope's {} names a ticker {ticker_taken} does not take",
                        self.label()
                    )));
                }
            }
        }
        if let Some(class) = &self.class {
            token(&format!("the scope's {} class", self.label()), class)?;
        }
        if let Some(dex) = &self.dex {
            token("the scope's dex", dex)?;
        }
        Ok(())
    }
}

/// A scope as it is stored: sorted, each entry once, so equal scopes compare
/// equal.
pub fn normalised(mut scope: Vec<ScopeEntry>) -> Vec<ScopeEntry> {
    scope.sort();
    // An instrument given twice is kept once, the first class it was given.
    scope.dedup_by(|b, a| {
        a.venue == b.venue && a.ticker == b.ticker && a.dex == b.dex && a.chain == b.chain
    });
    scope
}

/// **The classes a scope states**, each once.
pub fn classes(scope: &[ScopeEntry]) -> Vec<String> {
    let mut classes: Vec<String> = scope.iter().filter_map(|e| e.class.clone()).collect();
    classes.sort();
    classes.dedup();
    classes
}

/// **The instruments of a scope as a param set per instrument keys them**:
/// `<venue>:<ticker>`.
pub fn instrument_keys(scope: &[ScopeEntry]) -> Vec<String> {
    scope
        .iter()
        .filter(|e| e.chain.is_none())
        .map(|e| galata_wire::params::instrument_key(&e.venue, &e.ticker))
        .collect()
}

/// The venue a record names when it names none: one kept before accounts
/// named a venue is on a paper account.
fn paper_venue() -> String {
    PAPER.to_string()
}

/// **The most an algo on a real account may trade**, each in US dollars as a
/// decimal string (money is text): one order's worth, its position's worth in
/// one instrument, and its positions' worth together.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// The most one order may be worth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_usd: Option<String>,
    /// The most its position in one instrument may be worth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument_usd: Option<String>,
    /// The most its positions together may be worth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gross_usd: Option<String>,
    /// **Its VaR budget** (`add-algo-var-budget`): the most its strategy's own
    /// 1-day 99% VaR, as galata-risk last measured it alone, may be for an
    /// order that opens or adds to a position to be placed. Over it, or
    /// without a fresh measurement, only an order that reduces is placed, as
    /// for a paused algo. Optional: none states no budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub var_99_usd: Option<String>,
    /// **Each asset class's own figures** (`add-algo-params`): where stated,
    /// they take the place of `order_usd` and `instrument_usd` for the
    /// instruments whose scope entry states that class. Gross has none.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub classes: BTreeMap<String, ClassLimits>,
    /// **Each underlying's greek limits** (`add-derive-algo-execution`,
    /// `algo-limits`), by the underlying's name: required, all three, for
    /// each underlying the scope may trade options on.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub greeks: BTreeMap<String, GreekFigures>,
}

/// **An underlying's greek limits**, each in US dollars as a decimal string:
/// net delta, gamma per 1% move, and vega per volatility point, either way.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GreekFigures {
    /// The most the strategy's net delta in the underlying may be.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta_usd: Option<String>,
    /// The most its gamma per 1% move may be.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gamma_usd: Option<String>,
    /// The most its vega per volatility point may be.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vega_usd: Option<String>,
}

impl GreekFigures {
    /// Each figure by its name.
    fn named(&self) -> [(&'static str, &Option<String>); 3] {
        [
            ("delta_usd", &self.delta_usd),
            ("gamma_usd", &self.gamma_usd),
            ("vega_usd", &self.vega_usd),
        ]
    }
}

/// **The underlyings a scope may trade options on**: each option entry's
/// underlying, each once.
pub fn option_underlyings(scope: &[ScopeEntry]) -> Vec<String> {
    let mut out: Vec<String> = scope
        .iter()
        .filter_map(|e| {
            e.chain
                .as_deref()
                .or_else(|| galata_wire::exec::checks::option_underlying(&e.ticker))
        })
        .map(str::to_string)
        .collect();
    out.sort();
    out.dedup();
    out
}

/// **The underlyings a scope's greek limits may name**: those of its options
/// and of its `<CCY>-PERP` perpetuals, each once.
pub fn greek_underlyings(scope: &[ScopeEntry]) -> Vec<String> {
    let mut out: Vec<String> = scope
        .iter()
        .filter_map(|e| {
            e.chain
                .as_deref()
                .or_else(|| galata_wire::exec::checks::underlying(&e.ticker))
        })
        .map(str::to_string)
        .collect();
    out.sort();
    out.dedup();
    out
}

/// **The first greek figure a scope's options need and `limits` does not
/// state**: `(underlying, figure)`.
pub fn greeks_missing(
    limits: Option<&Limits>,
    scope: &[ScopeEntry],
) -> Option<(String, &'static str)> {
    let none = Limits::default();
    let limits = limits.unwrap_or(&none);
    for u in option_underlyings(scope) {
        let figures = limits.greeks.get(&u).cloned().unwrap_or_default();
        if let Some((name, _)) = figures.named().into_iter().find(|(_, v)| v.is_none()) {
            return Some((u, name));
        }
    }
    None
}

/// **The first greek figure a change raises**: higher than before, or
/// stated before and no longer. `None` where every figure stays or falls.
pub fn greeks_raised(before: Option<&Limits>, after: &Limits) -> Option<String> {
    let n = |v: &Option<String>| v.as_deref().and_then(|s| s.parse::<Num>().ok());
    let none = GreekFigures::default();
    let before = before.map(|l| &l.greeks);
    let underlyings: std::collections::BTreeSet<&String> = before
        .into_iter()
        .flat_map(|g| g.keys())
        .chain(after.greeks.keys())
        .collect();
    for u in underlyings {
        let was = before.and_then(|g| g.get(u)).unwrap_or(&none);
        let now = after.greeks.get(u).unwrap_or(&none);
        for ((name, w), (_, v)) in was.named().into_iter().zip(now.named()) {
            let raised = match (n(w), n(v)) {
                (Some(w), Some(v)) => v > w,
                (Some(_), None) => true,
                _ => false,
            };
            if raised {
                return Some(format!(
                    "{name} for {u} to {}",
                    v.as_deref().unwrap_or("none")
                ));
            }
        }
    }
    None
}

/// **A class's own figures**, each in US dollars as a decimal string.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClassLimits {
    /// The most one order on an instrument of the class may be worth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_usd: Option<String>,
    /// The most its position in one instrument of the class may be worth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument_usd: Option<String>,
}

impl Limits {
    /// Each required limit by its name, as a refusal names it.
    fn named(&self) -> [(&'static str, &Option<String>); 3] {
        [
            ("order_usd", &self.order_usd),
            ("instrument_usd", &self.instrument_usd),
            ("gross_usd", &self.gross_usd),
        ]
    }

    /// The first required limit not stated, by name. The VaR budget is
    /// optional.
    pub fn missing(&self) -> Option<&'static str> {
        self.named()
            .into_iter()
            .find(|(_, v)| v.is_none())
            .map(|(n, _)| n)
    }

    /// **Its VaR budget**, in US dollars, where it states one.
    pub fn var_budget(&self) -> Option<Num> {
        self.var_99_usd
            .as_deref()
            .and_then(|s| s.parse::<Num>().ok())
    }

    /// Each stated limit a positive decimal written as text, or the refusal
    /// naming the first that is not.
    fn check(&self) -> Result<(), Response> {
        let positive = |value: &str| {
            rust_decimal::Decimal::from_str_exact(value)
                .is_ok_and(|d| d > rust_decimal::Decimal::ZERO)
        };
        for (name, value) in self
            .named()
            .into_iter()
            .chain([("var_99_usd", &self.var_99_usd)])
        {
            let Some(value) = value else { continue };
            if !positive(value) {
                return Err(invalid(format!(
                    "the limit {name} {value:?} is not a positive decimal number of US dollars"
                )));
            }
        }
        for (class, figures) in &self.classes {
            token("a limits class", class)?;
            for (name, value) in [
                ("order_usd", &figures.order_usd),
                ("instrument_usd", &figures.instrument_usd),
            ] {
                let Some(value) = value else { continue };
                if !positive(value) {
                    return Err(invalid(format!(
                        "the limit {name} for {class} {value:?} is not a positive decimal \
                         number of US dollars"
                    )));
                }
            }
        }
        for (underlying, figures) in &self.greeks {
            let named = !underlying.is_empty()
                && underlying
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit());
            if !named {
                return Err(invalid(format!(
                    "{underlying:?} is not an underlying's name: upper-case letters and digits"
                )));
            }
            for (name, value) in figures.named() {
                let Some(value) = value else { continue };
                if !positive(value) {
                    return Err(invalid(format!(
                        "the limit {name} for {underlying} {value:?} is not a positive decimal \
                         number of US dollars"
                    )));
                }
            }
        }
        Ok(())
    }

    /// **Each figure in force for each instrument of `scope`**, and gross:
    /// `(instrument or "gross", limit name, figure)`, the class's own figure
    /// where stated, else the default. What a change of limits is judged by.
    pub fn in_force(&self, scope: &[ScopeEntry]) -> Vec<(String, &'static str, Option<Num>)> {
        let n = |v: &Option<String>| v.as_deref().and_then(|s| s.parse::<Num>().ok());
        let mut out = vec![
            ("gross".to_string(), "gross_usd", n(&self.gross_usd)),
            ("its VaR".to_string(), "var_99_usd", n(&self.var_99_usd)),
        ];
        for entry in scope {
            let own = entry.class.as_ref().and_then(|c| self.classes.get(c));
            for (name, default, class) in [
                (
                    "order_usd",
                    &self.order_usd,
                    own.and_then(|o| o.order_usd.clone()),
                ),
                (
                    "instrument_usd",
                    &self.instrument_usd,
                    own.and_then(|o| o.instrument_usd.clone()),
                ),
            ] {
                let figure = n(&class).or_else(|| n(default));
                out.push((entry.label(), name, figure));
            }
        }
        out
    }
}

/// One algo's record, as the bucket holds it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    /// The strategy every order it places is under.
    pub strategy: String,
    /// The venue of the account it trades on: `paper`, or a venue galata-exec
    /// trades. A record kept before accounts named a venue reads as `paper`.
    #[serde(default = "paper_venue")]
    pub venue: String,
    /// The account it trades on, by alias.
    pub alias: String,
    /// Its number, given once and never reused; `None` on a record kept
    /// before numbers existed and not changed since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub number: Option<u16>,
    /// The most it may trade; required to enable it on a real account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<Limits>,
    /// The SHA-256 of its galata-markets token, lowercase hex.
    pub token_sha256: String,
    /// The instruments it may trade, possibly none. A record kept before
    /// scopes existed reads as having none.
    #[serde(default)]
    pub scope: Vec<ScopeEntry>,
    /// Whether it may trade.
    pub enabled: bool,
    /// **Whether it is paused** (`add-controlroom-algos`): enabled, and held
    /// to orders that only reduce a position. A record kept before pauses
    /// existed reads as not paused; a disabled record is never paused.
    #[serde(default)]
    pub paused: bool,
    /// **The values set for its params** (`add-algo-params`), by name: a
    /// value, or an object of values by class or instrument. A param with
    /// none set takes the default its algo declares. A record kept before
    /// params existed reads as having none.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub params: galata_wire::params::Values,
    /// The client that made the last change.
    pub changed_by: String,
    /// When, in micros since the epoch.
    pub changed_at: i64,
}

impl Record {
    /// What an answer or a change shows of it: never the digest.
    pub fn view(&self, name: &str) -> Value {
        json!({
            "name": name,
            "strategy": self.strategy,
            "venue": self.venue,
            "alias": self.alias,
            "account": format!("{}/{}", self.venue, self.alias),
            "number": self.number,
            "limits": self.limits,
            "scope": self.scope,
            "enabled": self.enabled,
            "paused": self.paused,
            "params": self.params,
            "changed_by": self.changed_by,
            "changed_at": self.changed_at,
        })
    }
}

impl Record {
    /// Whether it trades a paper account.
    pub fn on_paper(&self) -> bool {
        self.venue == PAPER
    }
}

/// The client name of an algo: `algo:<name>`.
pub fn client_name(name: &str) -> String {
    format!("{CLIENT_PREFIX}{name}")
}

/// The algo a client is, where it is one.
pub fn algo_of(client: &Client) -> Option<&str> {
    client.name().strip_prefix(CLIENT_PREFIX)
}

/// The lowercase hex SHA-256 of a presented token.
pub fn digest(token: &[u8]) -> String {
    let mut out = String::with_capacity(64);
    for byte in Sha256::digest(token) {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// What the registry holds, and how well it follows the bucket.
#[derive(Debug, Default)]
struct Held {
    records: BTreeMap<String, Record>,
    /// Whether the watch has read the bucket through and follows it.
    following: bool,
    /// Since when that has been so; `None` before the watch first started.
    since_micros: Option<i64>,
    /// Each algo's placements and amendments in the last minute.
    rates: HashMap<String, VecDeque<i64>>,
}

/// **The registry's copy**, shared by every handler and the token check.
#[derive(Debug, Clone, Default)]
pub struct Registry {
    state: Arc<RwLock<Held>>,
    /// One write at a time, so uniqueness is checked against what is written.
    write: Arc<tokio::sync::Mutex<()>>,
}

impl Registry {
    fn read(&self) -> std::sync::RwLockReadGuard<'_, Held> {
        self.state.read().unwrap_or_else(|p| p.into_inner())
    }

    fn write_state(&self) -> std::sync::RwLockWriteGuard<'_, Held> {
        self.state.write().unwrap_or_else(|p| p.into_inner())
    }

    /// One algo's record.
    pub fn record(&self, name: &str) -> Option<Record> {
        self.read().records.get(name).cloned()
    }

    /// Every record, by name.
    pub fn all(&self) -> BTreeMap<String, Record> {
        self.read().records.clone()
    }

    /// Take one record as it now stands, or its removal.
    pub fn take(&self, name: &str, record: Option<Record>) {
        let mut state = self.write_state();
        match record {
            Some(record) => {
                state.records.insert(name.to_string(), record);
            }
            None => {
                state.records.remove(name);
                state.rates.remove(name);
            }
        }
    }

    /// **The algo a presented token is**, by its digest, looking at every
    /// record's digest, every byte of each, whether or not one has matched.
    pub fn algo_of_token(&self, presented: &[u8]) -> Option<String> {
        let presented = digest(presented);
        let mut found = None;
        for (name, record) in &self.read().records {
            if same(presented.as_bytes(), record.token_sha256.as_bytes()) {
                found = Some(name.clone());
            }
        }
        found
    }

    /// **Admit one placement or amendment** of `name` at `now`, unless it has
    /// had `limit` in the last minute. Cancels are never counted.
    pub fn admit(&self, name: &str, now: i64, limit: u32) -> bool {
        let mut state = self.write_state();
        let window = state.rates.entry(name.to_string()).or_default();
        while window.front().is_some_and(|t| *t <= now - MINUTE_MICROS) {
            window.pop_front();
        }
        if window.len() >= limit as usize {
            return false;
        }
        window.push_back(now);
        true
    }

    /// How the bucket is followed, for the deployment's health: `None`
    /// before the watch first started.
    pub fn following(&self) -> Option<galata_datawatch::health::AlgoRecords> {
        let state = self.read();
        state
            .since_micros
            .map(|since| galata_datawatch::health::AlgoRecords {
                following: state.following,
                since_micros: since,
            })
    }

    /// Say whether the bucket is followed, as of `now`.
    fn followed(&self, following: bool, now: i64) {
        let mut state = self.write_state();
        if state.since_micros.is_none() || state.following != following {
            state.following = following;
            state.since_micros = Some(now);
        }
    }
}

/// Whether two byte strings are equal, looking at every byte of the longer.
fn same(a: &[u8], b: &[u8]) -> bool {
    let mut differ = u8::from(a.len() != b.len());
    for i in 0..a.len().max(b.len()) {
        differ |= a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0);
    }
    differ == 0
}

// ---- following the bucket ------------------------------------------------------

/// **Follow the bucket for good**: every record as it stands, then each
/// change, into `registry`; asked again a second after the watch ends.
pub async fn follow(client: async_nats::Client, registry: Registry) {
    let js = jetstream::new(client);
    let mut said = false;
    registry.followed(false, crate::now_micros());
    loop {
        let watched = watch(&js, &registry).await;
        registry.followed(false, crate::now_micros());
        match watched {
            Ok(()) => said = false,
            Err(error) if !said => {
                tracing::warn!(%error, "the algo records are not being followed; asking again");
                said = true;
            }
            Err(_) => {}
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn watch(js: &jetstream::Context, registry: &Registry) -> Result<(), String> {
    let store = js
        .get_key_value(ALGOS_BUCKET)
        .await
        .map_err(|e| e.to_string())?;
    let mut entries = store
        .watch_with_history(">")
        .await
        .map_err(|e| e.to_string())?;
    // An empty bucket delivers nothing to say it is empty: it is read through
    // once the watch is open and nothing is pending.
    if store
        .status()
        .await
        .map(|s| s.info.state.messages == 0)
        .unwrap_or(false)
    {
        registry.followed(true, crate::now_micros());
    }
    while let Some(entry) = entries.next().await {
        let entry = entry.map_err(|e| e.to_string())?;
        let record = match entry.operation {
            kv::Operation::Put => serde_json::from_slice::<Record>(&entry.value).ok(),
            kv::Operation::Delete | kv::Operation::Purge => None,
        };
        registry.take(&entry.key, record);
        if entry.delta == 0 {
            registry.followed(true, crate::now_micros());
        }
    }
    Ok(())
}

// ---- the routes ------------------------------------------------------------------

/// The routes: reads behind the account grant, writes checked by client.
pub fn routes(markets: Shared, grant: AccountGrant) -> Router {
    let reads = Router::new()
        .route("/v1/algos", get(list_route))
        .route("/v1/algos/{name}/changes", get(changes_route))
        .route("/v1/algos/{name}/activity", get(activity_route))
        .layer(axum::middleware::from_fn_with_state(
            grant,
            require_account_grant,
        ))
        .with_state(markets.clone());
    let one = Router::new()
        .route(
            "/v1/algos/{name}",
            get(one_route).put(put_route).delete(delete_route),
        )
        .route("/v1/algos/{name}/enable", post(enable_route))
        .route("/v1/algos/{name}/disable", post(disable_route))
        .route("/v1/algos/{name}/pause", post(pause_route))
        .route("/v1/algos/{name}/resume", post(resume_route))
        .route("/v1/algos/{name}/params", axum::routing::put(params_route))
        .route("/v1/algos/{name}/limits", axum::routing::put(limits_route))
        .route("/v1/algos/{name}/follow", post(follow_route))
        .route("/v1/algos/{name}/chains", get(chains_route))
        .with_state(markets);
    reads.merge(one).layer(Extension(grant))
}

fn refuse(status: StatusCode, error: impl Into<String>) -> Response {
    (status, Json(json!({ "error": error.into() }))).into_response()
}

fn invalid(error: impl Into<String>) -> Response {
    refuse(StatusCode::UNPROCESSABLE_ENTITY, error)
}

fn forbidden(what: &str) -> Response {
    refuse(
        StatusCode::FORBIDDEN,
        format!("this client is not granted {what}"),
    )
}

/// A galata token: letters, digits, `-` and `_`, at most 64.
fn token(field: &str, value: &str) -> Result<(), Response> {
    let ok = !value.is_empty()
        && value.len() <= 64
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if ok {
        Ok(())
    } else {
        Err(invalid(format!(
            "{field} {value:?} is not a token: letters, digits, '-' and '_', at most 64"
        )))
    }
}

/// An algo's name: a token of at most [`NAME_MAX`].
/// **A scope as a record may hold it** (design D2): each entry on a venue
/// that takes paper orders, with a ticker paper trading takes and a dex that
/// is a token; sorted, each once. The first entry that is not refuses it,
/// naming the entry.
pub fn scope_ok(scope: Vec<ScopeEntry>) -> Result<Vec<ScopeEntry>, Response> {
    for entry in &scope {
        if !crate::paper::VENUES.contains(&entry.venue.as_str()) {
            return Err(invalid(format!(
                "the scope's {} is on a venue that takes no paper orders; paper orders are taken \
                 on {}",
                entry.label(),
                crate::paper::VENUES.join(", ")
            )));
        }
        entry.check("paper trading")?;
    }
    Ok(normalised(scope))
}

fn name_ok(name: &str) -> Result<(), Response> {
    token("the name", name)?;
    if name.len() > NAME_MAX {
        return Err(invalid(format!(
            "the name {name:?} is longer than {NAME_MAX}: an algo's order ids are \
             <name>-<run>-<seq>, and must stay a token"
        )));
    }
    Ok(())
}

fn granted(list: &[&str], client: &Client) -> bool {
    crate::access::granted(list, client)
}

fn not_recorded(name: &str) -> Response {
    refuse(StatusCode::NOT_FOUND, format!("no algo {name} is recorded"))
}

async fn bucket(markets: &Shared) -> Result<kv::Store, Response> {
    let bus = markets.bus.clone().ok_or_else(|| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "galata-markets is not connected to the bus",
        )
    })?;
    jetstream::new(bus)
        .get_key_value(ALGOS_BUCKET)
        .await
        .map_err(|e| {
            refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("the algos bucket: {e}"),
            )
        })
}

/// **Write one record, or remove it**, on the revision the bucket holds,
/// then apply it to the copy here before anything is answered.
async fn store(markets: &Shared, name: &str, record: Option<&Record>) -> Result<(), Response> {
    let bucket = bucket(markets).await?;
    let failed = |e: String| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the record of {name} was not written: {e}"),
        )
    };
    let bytes = record.map(|r| serde_json::to_vec(r).expect("serialises"));
    // Kept on the host first: a change not recorded is not made
    // (`add-state-backup`).
    let by = record.map_or("operator", |r| r.changed_by.as_str());
    let seq = crate::state::before(markets, ALGOS_BUCKET, name, bytes.as_deref(), by)
        .map_err(|e| refuse(StatusCode::SERVICE_UNAVAILABLE, e))?;
    let written = async {
        match bytes {
            Some(bytes) => {
                let bytes = axum::body::Bytes::from(bytes);
                let revision = bucket
                    .entry(name)
                    .await
                    .map_err(|e| e.to_string())?
                    .filter(|e| e.operation == kv::Operation::Put)
                    .map(|e| e.revision);
                match revision {
                    Some(r) => bucket
                        .update(name, bytes, r)
                        .await
                        .map(|_| ())
                        .map_err(|e| e.to_string()),
                    None => bucket
                        .put(name, bytes)
                        .await
                        .map(|_| ())
                        .map_err(|e| e.to_string()),
                }
            }
            None => bucket.delete(name).await.map_err(|e| e.to_string()),
        }
    }
    .await;
    if let Err(e) = written {
        crate::state::failed(markets, ALGOS_BUCKET, name, seq, by);
        return Err(failed(e));
    }
    markets.algos.take(name, record.cloned());
    Ok(())
}

/// **One change as it is kept**: what changed, by whom and when, with
/// `extra` beside it. A change `desk` made names the admitted login it was
/// made under (`algo-registry`), read from the request being served.
pub fn change_body(
    name: &str,
    action: &str,
    before: Option<&Record>,
    after: Option<&Record>,
    by: &str,
    at: i64,
    extra: &Value,
) -> Value {
    let mut change = json!({
        "name": name,
        "action": action,
        "before": before.map(|r| r.view(name)),
        "after": after.map(|r| r.view(name)),
        "by": by,
        "at": at,
    });
    if (by == crate::access::DESK || by == crate::access::TELEGRAM)
        && let Some(login) = crate::admit::current_login()
    {
        change["login"] = json!(login);
    }
    if let (Some(change), Some(extra)) = (change.as_object_mut(), extra.as_object()) {
        for (k, v) in extra {
            change.insert(k.clone(), v.clone());
        }
    }
    change
}

/// **Keep one change** on `algos.changes.<name>`, acknowledged by the broker.
#[allow(clippy::too_many_arguments)]
async fn keep_change(
    markets: &Shared,
    name: &str,
    action: &str,
    before: Option<&Record>,
    after: Option<&Record>,
    by: &str,
    at: i64,
    extra: Value,
) -> Result<(), Response> {
    let bus = markets.bus.clone().ok_or_else(|| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "galata-markets is not connected to the bus",
        )
    })?;
    let change = change_body(name, action, before, after, by, at, &extra);
    let payload = serde_json::to_vec(&change).expect("serialises");
    let stored = async {
        jetstream::new(bus)
            .publish(algo_changes_subject(name), payload.into())
            .await
            .map_err(|e| e.to_string())?
            .await
            .map_err(|e| e.to_string())
    };
    match tokio::time::timeout(Duration::from_secs(5), stored).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the change to {name} was made and not kept: {e}"),
        )),
        Err(_) => Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the change to {name} was made and not kept: the broker did not answer"),
        )),
    }
}

/// `GET /v1/algos`.
pub async fn list_route(State(markets): State<Shared>) -> Response {
    let algos: Vec<Value> = markets
        .algos
        .all()
        .iter()
        .map(|(name, record)| served(&markets, name, record))
        .collect();
    Json(json!({ "algos": algos })).into_response()
}

/// `GET /v1/algos/{name}`, behind the account grant.
pub async fn one_route(
    State(markets): State<Shared>,
    Extension(grant): Extension<AccountGrant>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
) -> Response {
    if !granted(grant.0, &client) {
        return crate::access::not_granted();
    }
    if let Err(r) = name_ok(&name) {
        return r;
    }
    match markets.algos.record(&name) {
        Some(record) => Json(served(&markets, &name, &record)).into_response(),
        None => not_recorded(&name),
    }
}

/// **A record as the reads serve it**: its view, with its runner's `status`
/// beside it (`add-controlroom-algos`, `algo-status`), both from one moment.
/// A write's answer and a kept change hold the view alone.
fn served(markets: &crate::Markets, name: &str, record: &Record) -> Value {
    let mut view = record.view(name);
    view["status"] = crate::algo_status::of(markets, name, record);
    // Its params beside its status, from the same read (`add-algo-params`).
    let files = markets.algo_status.files(&markets.health.status, name);
    markets.algo_params.observe(name, files.report.as_ref());
    view["status"]["params"] = crate::algo_params::served(
        &markets.algo_params,
        name,
        &record.params,
        files.report.as_ref(),
    );
    view
}

/// `GET /v1/algos/{name}/changes`: every change, in order, deleted records'
/// included.
pub async fn changes_route(State(markets): State<Shared>, Path(name): Path<String>) -> Response {
    if let Err(r) = name_ok(&name) {
        return r;
    }
    let Some(bus) = markets.bus.clone() else {
        return refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "galata-markets is not connected to the bus",
        );
    };
    let read = read_changes(bus, algo_changes_subject(&name));
    match tokio::time::timeout(Duration::from_secs(10), read).await {
        Ok(Ok(changes)) => Json(json!({ "name": name, "changes": changes })).into_response(),
        Ok(Err(e)) => refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the changes of {name} could not be read: {e}"),
        ),
        Err(_) => refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the changes of {name} could not be read in time"),
        ),
    }
}

/// **Every change kept under `filter`**, in order, from `ALGO_CHANGES`.
async fn read_changes(bus: async_nats::Client, filter: String) -> Result<Vec<Value>, String> {
    let consumer = jetstream::new(bus)
        .get_stream(ALGO_CHANGES_STREAM)
        .await
        .map_err(|e| e.to_string())?
        .create_consumer(OrderedConfig {
            filter_subject: filter,
            deliver_policy: DeliverPolicy::All,
            ..Default::default()
        })
        .await
        .map_err(|e| e.to_string())?;
    let mut pending = consumer.cached_info().num_pending;
    let mut changes = Vec::new();
    if pending == 0 {
        return Ok(changes);
    }
    let mut messages = consumer.messages().await.map_err(|e| e.to_string())?;
    while pending > 0 {
        let Some(message) = messages.next().await else {
            break;
        };
        let message = message.map_err(|e| e.to_string())?;
        if let Ok(change) = serde_json::from_slice::<Value>(&message.payload) {
            changes.push(change);
        }
        pending = message.info().map(|i| i.pending).unwrap_or(0);
    }
    Ok(changes)
}

/// The highest number any record ever held, in `changes` (each change's
/// record before and after it) and in `records` as they stand.
pub fn highest_number<'a>(changes: &[Value], records: impl IntoIterator<Item = &'a Record>) -> u16 {
    let kept = changes
        .iter()
        .flat_map(|c| [&c["before"]["number"], &c["after"]["number"]])
        .filter_map(Value::as_u64);
    let held = records.into_iter().filter_map(|r| r.number).map(u64::from);
    kept.chain(held)
        .max()
        .map(|n| u16::try_from(n).unwrap_or(u16::MAX))
        .unwrap_or(0)
}

/// One number's changes in order: when, and the algo and strategy from then
/// on, or `None` from its deletion.
type Timeline = Vec<(i64, Option<(String, String)>)>;

/// **Each algo number's strategies over time** (`algo-client-ids`), from the
/// registry's kept changes, deleted records' included: what a real order's
/// client id decodes to.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Numbers {
    /// Per number, each change in order: when, and the algo and strategy from
    /// then on, or `None` from its deletion.
    by: BTreeMap<u16, Timeline>,
}

impl Numbers {
    /// From changes as `ALGO_CHANGES` keeps them, in order.
    pub fn from_changes(changes: &[Value]) -> Numbers {
        let mut by: BTreeMap<u16, Timeline> = BTreeMap::new();
        for change in changes {
            let at = change["at"].as_i64().unwrap_or(0);
            let name = change["name"].as_str().unwrap_or_default().to_string();
            let after = &change["after"];
            let number = after["number"]
                .as_u64()
                .or_else(|| change["before"]["number"].as_u64())
                .and_then(|n| u16::try_from(n).ok());
            let Some(number) = number else { continue };
            let held = after["strategy"]
                .as_str()
                .map(|strategy| (name, strategy.to_string()));
            by.entry(number).or_default().push((at, held));
        }
        Numbers { by }
    }

    /// **Two sources' numbers as one**: each number's history from whichever
    /// holds it from earlier. `ALGO_CHANGES` normally; the state folder where
    /// the broker's volume was lost and the stream began again after it.
    pub fn merged(self, other: Numbers) -> Numbers {
        let mut by = self.by;
        for (number, theirs) in other.by {
            let earlier = match by.get(&number) {
                Some(ours) => theirs.first().map(|t| t.0) < ours.first().map(|o| o.0),
                None => true,
            };
            if earlier {
                by.insert(number, theirs);
            }
        }
        Numbers { by }
    }

    /// **The algo and strategy a client id was placed by**: one that bears
    /// the mark, whose number a record held, and whose run started while that
    /// record existed, under the strategy it held then. Anything else is no
    /// algo's (design D3).
    pub fn of(&self, cloid: &str) -> Option<(String, String)> {
        let id = galata_wire::algo_id::AlgoId::decode(cloid)?;
        let timeline = self.by.get(&id.number)?;
        let started = i64::from(id.run) * 1_000_000;
        // The run's second, not its micro: a run started in the second its
        // record was created is that record's.
        let created = timeline.first()?.0 / 1_000_000 * 1_000_000;
        if started < created {
            return None;
        }
        timeline
            .iter()
            .rev()
            .find(|(at, _)| *at / 1_000_000 * 1_000_000 <= started)
            .and_then(|(_, held)| held.clone())
    }
}

/// **The state folder's algo record lines as `ALGO_CHANGES` changes**
/// (`add-state-backup`): each applied line with the record before it, so a
/// deletion still names the number it removed. Aborted lines are left out.
pub fn changes_from_lines(lines: &[crate::state::Line]) -> Vec<Value> {
    let aborted: std::collections::BTreeSet<u64> = lines.iter().filter_map(|l| l.aborted).collect();
    let mut last: HashMap<&str, Value> = HashMap::new();
    let mut changes = Vec::new();
    for line in lines {
        if line.aborted.is_some() || aborted.contains(&line.seq) {
            continue;
        }
        let after = line.value.clone().unwrap_or(Value::Null);
        let before = last.insert(&line.key, after.clone()).unwrap_or(Value::Null);
        changes.push(json!({
            "name": line.key,
            "at": line.at_micros,
            "before": before,
            "after": after,
        }));
    }
    changes
}

/// The algo record changes the state folder keeps, where one is open.
fn kept_changes(markets: &Shared) -> Result<Vec<Value>, Response> {
    let Some(log) = &markets.state else {
        return Ok(Vec::new());
    };
    crate::state::read(log.dir(), ALGOS_BUCKET)
        .map(|lines| changes_from_lines(&lines))
        .map_err(|e| {
            refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("the state folder's algo changes could not be read: {e}"),
            )
        })
}

/// **Every algo number's timeline**, read from the kept changes: the
/// broker's, and the state folder's (`add-state-backup`), which outlive a lost
/// broker volume.
pub async fn numbers(markets: &Shared) -> Result<Numbers, Response> {
    let bus = markets.bus.clone().ok_or_else(|| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "galata-markets is not connected to the bus",
        )
    })?;
    let changes = tokio::time::timeout(
        Duration::from_secs(10),
        read_changes(bus, algo_changes_subject(">")),
    )
    .await
    .map_err(|_| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "the algo changes could not be read in time",
        )
    })?
    .map_err(|e| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the algo changes could not be read: {e}"),
        )
    })?;
    let kept = kept_changes(markets)?;
    Ok(Numbers::from_changes(&changes).merged(Numbers::from_changes(&kept)))
}

/// **The number a new record is given**: one above every number a record
/// ever held, deleted records' included, read from the kept changes, the
/// broker's and the state folder's (a lost broker volume loses the first);
/// refused once none is left.
async fn next_number(markets: &Shared) -> Result<u16, Response> {
    let bus = markets.bus.clone().ok_or_else(|| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "galata-markets is not connected to the bus",
        )
    })?;
    let changes = tokio::time::timeout(
        Duration::from_secs(10),
        read_changes(bus, algo_changes_subject(">")),
    )
    .await
    .map_err(|_| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "the algo changes could not be read in time: no number can be given",
        )
    })?
    .map_err(|e| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the algo changes could not be read: no number can be given: {e}"),
        )
    })?;
    let mut changes = changes;
    changes.extend(kept_changes(markets)?);
    let records = markets.algos.all();
    let highest = highest_number(&changes, records.values());
    highest.checked_add(1).ok_or_else(|| {
        refuse(
            StatusCode::CONFLICT,
            "every algo number up to 65535 has been given: no record can be created",
        )
    })
}

/// **A scope on a real account**: each entry on the account's own venue,
/// with a ticker galata takes and a dex that is a token; sorted, each once.
pub fn real_scope_ok(venue: &str, scope: Vec<ScopeEntry>) -> Result<Vec<ScopeEntry>, Response> {
    for entry in &scope {
        if entry.venue != venue {
            return Err(invalid(format!(
                "the scope's {} is not on {venue}: an algo on a {venue} account trades {venue} \
                 alone",
                entry.label()
            )));
        }
        entry.check("galata")?;
    }
    Ok(normalised(scope))
}

/// The body of a create or change.
#[derive(Debug, Deserialize)]
pub struct PutBody {
    /// The strategy.
    pub strategy: String,
    /// The account's venue: `paper` where absent.
    #[serde(default = "paper_venue")]
    pub venue: String,
    /// The account's alias.
    pub alias: String,
    /// The most it may trade; none where absent.
    #[serde(default)]
    pub limits: Option<Limits>,
    /// The SHA-256 of the algo's token, lowercase hex.
    pub token_sha256: String,
    /// The instruments it may trade; none where absent.
    #[serde(default)]
    pub scope: Vec<ScopeEntry>,
}

/// `PUT /v1/algos/{name}`: create a record, disabled, or change a disabled
/// one's strategy, account or digest. The operator's alone.
pub async fn put_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
    Json(body): Json<PutBody>,
) -> Response {
    match put(&markets, &client, &name, body).await {
        Ok(r) | Err(r) => r,
    }
}

async fn put(
    markets: &Shared,
    client: &Client,
    name: &str,
    body: PutBody,
) -> Result<Response, Response> {
    if !granted(&RECORD_CLIENTS, client) {
        return Err(forbidden("algo records"));
    }
    name_ok(name)?;
    token("the strategy", &body.strategy)?;
    crate::strategies::not_a_clients_name(&body.strategy)?;
    token("the venue", &body.venue)?;
    token("the alias", &body.alias)?;
    let on_paper = body.venue == PAPER;
    let scope = if on_paper {
        scope_ok(body.scope)?
    } else {
        real_scope_ok(&body.venue, body.scope)?
    };
    if let Some(limits) = &body.limits {
        limits.check()?;
    }
    let digest = body.token_sha256.to_ascii_lowercase();
    if digest.len() != 64 || !digest.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(invalid(
            "token_sha256 must be the token's SHA-256, 64 hex digits",
        ));
    }
    let _one_at_a_time = markets.algos.write.lock().await;
    let records = markets.algos.all();
    let before = records.get(name).cloned();
    if before.as_ref().is_some_and(|r| r.enabled) {
        return Err(refuse(
            StatusCode::CONFLICT,
            format!("{name} is enabled: it must be disabled first"),
        ));
    }
    for (other, record) in records.iter().filter(|(other, _)| *other != name) {
        if record.strategy == body.strategy {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!("the strategy {} is held by {other}", body.strategy),
            ));
        }
        // A paper account is one algo's; a real one may be shared.
        if on_paper && record.on_paper() && record.alias == body.alias {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!("paper/{} is held by {other}", body.alias),
            ));
        }
        if same(record.token_sha256.as_bytes(), digest.as_bytes()) {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!("that token's digest is held by {other}"),
            ));
        }
    }
    if on_paper {
        let epochs = accounts::epochs(markets, &body.alias)
            .await
            .map_err(IntoResponse::into_response)?;
        if epochs.is_empty() {
            return Err(refuse(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("paper/{} does not exist: create it first", body.alias),
            ));
        }
    } else if markets.shared_account(&body.venue, &body.alias) {
        // `shared-account-orders`, "An algo's record never names a shared
        // account": the owner trades it by hand, and an algo's fills there
        // could not be told from theirs.
        return Err(refuse(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!(
                "{}/{} is a shared account: the owner also trades it by hand, and no \
                 algo's record names one",
                body.venue, body.alias
            ),
        ));
    } else if !markets.executes(&body.venue, &body.alias) {
        return Err(refuse(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!(
                "galata-exec does not trade {}/{}: an algo's real account must be one \
                 [exec.{}] accounts names",
                body.venue, body.alias, body.venue
            ),
        ));
    }
    let number = match before.as_ref().and_then(|r| r.number) {
        Some(n) => n,
        None => next_number(markets).await?,
    };
    // A chain's underlying must be one its venue lists options on
    // (`add-derive-algo-execution`); a chain adds nothing to the watchlist.
    for entry in &scope {
        let Some(chain) = &entry.chain else { continue };
        let listings = markets.listings.of(&entry.venue);
        if listings.is_empty() {
            return Err(refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                format!(
                    "{}'s listing has not been read from its capture, so the scope's {} cannot \
                     be checked",
                    entry.venue,
                    entry.label()
                ),
            ));
        }
        let lists_options = chain != galata_wire::watchlist::MAIN_DEX
            && listings.get(chain).is_some_and(|l| {
                l.instruments
                    .iter()
                    .any(|i| matches!(i.contract, galata_wire::watchlist::Contract::Option(_)))
            });
        if !lists_options {
            return Err(invalid(format!(
                "the scope's {} names an underlying {} lists no options on",
                entry.label(),
                entry.venue
            )));
        }
    }
    // Each instrument of its scope followed before the record is kept
    // (design D3): one the watchlist refuses refuses the change.
    for entry in scope.iter().filter(|e| e.chain.is_none()) {
        if crate::paper::follow(
            markets,
            &entry.venue,
            &entry.ticker,
            entry.dex.clone(),
            client.name(),
        )
        .await?
        {
            tracing::info!(
                algo = name,
                instrument = entry.label(),
                "its scope added it to the watchlist"
            );
        }
    }
    let at = crate::now_micros();
    let record = Record {
        strategy: body.strategy,
        venue: body.venue,
        alias: body.alias,
        number: Some(number),
        limits: body.limits,
        token_sha256: digest,
        scope,
        enabled: false,
        paused: false,
        // The operator's PUT names no params: those set are kept.
        params: before
            .as_ref()
            .map(|b| b.params.clone())
            .unwrap_or_default(),
        changed_by: client.name().to_string(),
        changed_at: at,
    };
    store(markets, name, Some(&record)).await?;
    let action = if before.is_some() { "change" } else { "create" };
    keep_change(
        markets,
        name,
        action,
        before.as_ref(),
        Some(&record),
        client.name(),
        at,
        json!({}),
    )
    .await?;
    let status = if before.is_some() {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok((status, Json(record.view(name))).into_response())
}

/// `DELETE /v1/algos/{name}`: the operator's alone, while disabled. Its token
/// is refused from then on, and its changes stay readable.
pub async fn delete_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
) -> Response {
    let deleted = async {
        if !granted(&RECORD_CLIENTS, &client) {
            return Err(forbidden("algo records"));
        }
        name_ok(&name)?;
        let _one_at_a_time = markets.algos.write.lock().await;
        let before = markets
            .algos
            .record(&name)
            .ok_or_else(|| not_recorded(&name))?;
        if before.enabled {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!("{name} is enabled: it must be disabled first"),
            ));
        }
        store(&markets, &name, None).await?;
        keep_change(
            &markets,
            &name,
            "delete",
            Some(&before),
            None,
            client.name(),
            crate::now_micros(),
            json!({}),
        )
        .await?;
        Ok(Json(json!({ "name": name, "deleted": true })).into_response())
    };
    match deleted.await {
        Ok(r) | Err(r) => r,
    }
}

/// `POST /v1/algos/{name}/enable`.
pub async fn enable_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
) -> Response {
    match switch(&markets, &client, &name, true).await {
        Ok(r) | Err(r) => r,
    }
}

/// `POST /v1/algos/{name}/disable`: the flag first, then the algo's resting
/// orders cancelled; nothing closed.
pub async fn disable_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
) -> Response {
    match switch(&markets, &client, &name, false).await {
        Ok(r) | Err(r) => r,
    }
}

async fn switch(
    markets: &Shared,
    client: &Client,
    name: &str,
    enable: bool,
) -> Result<Response, Response> {
    let allowed: &[&str] = if enable {
        &SWITCH_CLIENTS
    } else {
        &STOP_CLIENTS
    };
    if !granted(allowed, client) {
        return Err(forbidden(if enable {
            "enabling an algo"
        } else {
            "algo switches"
        }));
    }
    name_ok(name)?;
    let _one_at_a_time = markets.algos.write.lock().await;
    let before = markets
        .algos
        .record(name)
        .ok_or_else(|| not_recorded(name))?;
    if before.enabled == enable {
        let state = if enable { "enabled" } else { "disabled" };
        return Ok(Json(json!({
            "name": name,
            "enabled": enable,
            "changed": false,
            "note": format!("{name} is already {state}; nothing changed"),
        }))
        .into_response());
    }
    if enable && !before.on_paper() {
        let missing = before.limits.clone().unwrap_or_default().missing();
        if let Some(limit) = missing {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!(
                    "{name} trades {}/{} and states no {limit} limit: an algo on a real \
                     account is enabled only with all three limits",
                    before.venue, before.alias
                ),
            ));
        }
        if let Some((u, figure)) = greeks_missing(before.limits.as_ref(), &before.scope) {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!(
                    "{name} may trade options on {u} and states no {u} {figure} limit: an \
                     algo with options in scope is enabled only with its greek limits"
                ),
            ));
        }
    }
    let at = crate::now_micros();
    let after = Record {
        enabled: enable,
        // A disabled algo is not paused, so one enabled again starts unpaused.
        paused: false,
        changed_by: client.name().to_string(),
        changed_at: at,
        ..before.clone()
    };
    // The flag first: from here an order of the algo's is refused.
    store(markets, name, Some(&after)).await?;
    if enable {
        keep_change(
            markets,
            name,
            "enable",
            Some(&before),
            Some(&after),
            client.name(),
            at,
            json!({}),
        )
        .await?;
        return Ok(Json(json!({ "name": name, "enabled": true, "changed": true })).into_response());
    }
    let (cancelled, unacknowledged) = cancel_resting(markets, client.name(), &after).await;
    keep_change(
        markets,
        name,
        "disable",
        Some(&before),
        Some(&after),
        client.name(),
        at,
        json!({ "cancelled": cancelled, "unacknowledged": unacknowledged }),
    )
    .await?;
    Ok(Json(json!({
        "name": name,
        "enabled": false,
        "changed": true,
        "cancelled": cancelled,
        "unacknowledged": unacknowledged,
    }))
    .into_response())
}

/// `POST /v1/algos/{name}/pause` (`add-controlroom-algos`): the flag first,
/// then the algo's resting orders that would open or add to a position
/// cancelled; those that only reduce one left open, and nothing closed.
pub async fn pause_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
) -> Response {
    match pause(&markets, &client, &name, true).await {
        Ok(r) | Err(r) => r,
    }
}

/// `POST /v1/algos/{name}/resume`: the pause lifted; nothing is placed.
pub async fn resume_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
) -> Response {
    match pause(&markets, &client, &name, false).await {
        Ok(r) | Err(r) => r,
    }
}

async fn pause(
    markets: &Shared,
    client: &Client,
    name: &str,
    pause: bool,
) -> Result<Response, Response> {
    // A pause only stops; a resume lets the algo add again, so `mcp` resumes
    // only an algo on a paper account, judged on the record read below.
    if !granted(&STOP_CLIENTS, client) {
        return Err(forbidden("algo switches"));
    }
    name_ok(name)?;
    let _one_at_a_time = markets.algos.write.lock().await;
    let before = markets
        .algos
        .record(name)
        .ok_or_else(|| not_recorded(name))?;
    if !pause && granted(&PAPER_RESUME_CLIENTS, client) && !before.on_paper() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            format!(
                "{name} trades a real account: this client resumes only a paper algo; \
                 a real-account algo is resumed from the desk"
            ),
        ));
    }
    if !before.enabled {
        return Err(refuse(
            StatusCode::CONFLICT,
            format!("{name} is disabled: only an enabled algo is paused or resumed"),
        ));
    }
    if before.paused == pause {
        let state = if pause { "paused" } else { "not paused" };
        return Ok(Json(json!({
            "name": name,
            "paused": pause,
            "changed": false,
            "note": format!("{name} is already {state}; nothing changed"),
        }))
        .into_response());
    }
    let at = crate::now_micros();
    let after = Record {
        paused: pause,
        changed_by: client.name().to_string(),
        changed_at: at,
        ..before.clone()
    };
    // The flag first: from here an order of the algo's that would add is
    // refused, so nothing it sends while its orders are read slips past.
    store(markets, name, Some(&after)).await?;
    if !pause {
        keep_change(
            markets,
            name,
            "resume",
            Some(&before),
            Some(&after),
            client.name(),
            at,
            json!({}),
        )
        .await?;
        return Ok(Json(json!({ "name": name, "paused": false, "changed": true })).into_response());
    }
    let (cancelled, unacknowledged) = cancel_adding(markets, client.name(), name, &after).await;
    keep_change(
        markets,
        name,
        "pause",
        Some(&before),
        Some(&after),
        client.name(),
        at,
        json!({ "cancelled": cancelled, "unacknowledged": unacknowledged }),
    )
    .await?;
    Ok(Json(json!({
        "name": name,
        "paused": true,
        "changed": true,
        "cancelled": cancelled,
        "unacknowledged": unacknowledged,
    }))
    .into_response())
}

// ---- an algo's params ------------------------------------------------------------

/// One value to clear: a param, and the class or instrument where it is set
/// by one. A whole param is cleared without a key.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Clear {
    /// The param.
    pub name: String,
    /// The class or instrument.
    #[serde(default)]
    pub key: Option<String>,
}

/// `PUT /v1/algos/{name}/params`: values to set, by name (an object of values
/// by class or instrument for a param set by one, merged into what is
/// stored), and values to clear back to their default.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParamsBody {
    /// Values to set.
    #[serde(default)]
    pub set: galata_wire::params::Values,
    /// Values to clear.
    #[serde(default)]
    pub clear: Vec<Clear>,
}

/// **`PUT /v1/algos/{name}/params`** (`add-algo-params`).
pub async fn params_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
    body: Result<Json<ParamsBody>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let body = match body {
        Ok(Json(body)) => body,
        Err(rejection) => return invalid(format!("the params change cannot be read: {rejection}")),
    };
    match set_params(&markets, &client, &name, body).await {
        Ok(r) | Err(r) => r,
    }
}

/// **The params a change leaves on the record**, or the refusal naming the
/// first value the declaration does not take.
pub fn params_after(
    declared: &[galata_wire::params::ParamSpec],
    scope: &[ScopeEntry],
    stored: &galata_wire::params::Values,
    body: &ParamsBody,
) -> Result<galata_wire::params::Values, String> {
    use galata_wire::params::Per;
    let classes = classes(scope);
    let instruments = instrument_keys(scope);
    let mut after = stored.clone();
    for (name, value) in &body.set {
        let spec = declared
            .iter()
            .find(|p| &p.name == name)
            .ok_or_else(|| format!("{name} is not a param the algo declares"))?;
        match spec.per {
            Per::Algo => {
                if value.is_object() {
                    return Err(format!("{name} is set for the algo, not by key"));
                }
                spec.read(value)?;
                after.insert(name.clone(), value.clone());
            }
            Per::Class | Per::Instrument => {
                let by_key = value.as_object().ok_or_else(|| {
                    format!("{name} is set by key: give an object of values by key")
                })?;
                let known = if spec.per == Per::Class {
                    &classes
                } else {
                    &instruments
                };
                let what = if spec.per == Per::Class {
                    "class"
                } else {
                    "instrument"
                };
                let entry = after
                    .entry(name.clone())
                    .or_insert_with(|| Value::Object(serde_json::Map::new()));
                if !entry.is_object() {
                    *entry = Value::Object(serde_json::Map::new());
                }
                for (key, v) in by_key {
                    if !known.contains(key) {
                        return Err(format!(
                            "{name} is set per {what}, and {key} is no {what} of the algo's scope"
                        ));
                    }
                    spec.read(v)?;
                    entry
                        .as_object_mut()
                        .expect("an object")
                        .insert(key.clone(), v.clone());
                }
            }
        }
    }
    for clear in &body.clear {
        match &clear.key {
            None => {
                after.remove(&clear.name);
            }
            Some(key) => {
                if let Some(by_key) = after.get_mut(&clear.name).and_then(Value::as_object_mut) {
                    by_key.remove(key);
                    if by_key.is_empty() {
                        after.remove(&clear.name);
                    }
                }
            }
        }
    }
    Ok(after)
}

async fn set_params(
    markets: &Shared,
    client: &Client,
    name: &str,
    body: ParamsBody,
) -> Result<Response, Response> {
    if !granted(&SWITCH_CLIENTS, client) {
        return Err(forbidden("algo params"));
    }
    name_ok(name)?;
    let _one_at_a_time = markets.algos.write.lock().await;
    let before = markets
        .algos
        .record(name)
        .ok_or_else(|| not_recorded(name))?;
    // The newest declaration: its report's, else the last kept.
    let files = markets.algo_status.files(&markets.health.status, name);
    markets.algo_params.observe(name, files.report.as_ref());
    let Some(declared) = markets.algo_params.of(name) else {
        return Err(refuse(
            StatusCode::CONFLICT,
            format!(
                "{name} has never reported its params: start its runner, which reports them \
                 while the algo is disabled"
            ),
        ));
    };
    let params = params_after(&declared, &before.scope, &before.params, &body).map_err(invalid)?;
    if params == before.params {
        return Ok(Json(json!({
            "name": name,
            "params": before.params,
            "changed": false,
            "note": format!("{name}'s params are already so; nothing changed"),
        }))
        .into_response());
    }
    let moves = galata_wire::params::moves(
        &declared,
        &before.params,
        &params,
        &classes(&before.scope),
        &instrument_keys(&before.scope),
    );
    if before.enabled
        && let Some(riskier) = moves
            .iter()
            .find(|m| m.risk == galata_wire::params::Risk::More)
    {
        let what = match &riskier.key {
            Some(key) => format!("{} for {key}", riskier.name),
            None => riskier.name.clone(),
        };
        return Err(refuse(
            StatusCode::CONFLICT,
            format!(
                "{name} is enabled, and the change to {what} does not lower its risk: disable \
                 {name} first"
            ),
        ));
    }
    let at = crate::now_micros();
    let after = Record {
        params,
        changed_by: client.name().to_string(),
        changed_at: at,
        ..before.clone()
    };
    store(markets, name, Some(&after)).await?;
    keep_change(
        markets,
        name,
        "params",
        Some(&before),
        Some(&after),
        client.name(),
        at,
        json!({}),
    )
    .await?;
    Ok(Json(json!({ "name": name, "params": after.params, "changed": true })).into_response())
}

// ---- an algo's limits ------------------------------------------------------------

/// **`PUT /v1/algos/{name}/limits`** (`add-algo-params`): the record's limits
/// replaced whole, class figures included.
pub async fn limits_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
    body: Result<Json<Limits>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let body = match body {
        Ok(Json(body)) => body,
        Err(rejection) => return invalid(format!("the limits cannot be read: {rejection}")),
    };
    match set_limits(&markets, &client, &name, body).await {
        Ok(r) | Err(r) => r,
    }
}

/// **The first figure a change of limits raises**, for an instrument of the
/// scope or for gross: a figure higher than the one in force before, or one
/// stated before and stated no longer. `None` where every figure stays or
/// falls.
pub fn limits_raised(
    before: Option<&Limits>,
    after: &Limits,
    scope: &[ScopeEntry],
) -> Option<String> {
    let none = Limits::default();
    let old = before.unwrap_or(&none).in_force(scope);
    let new = after.in_force(scope);
    for ((what, name, was), (_, _, now)) in old.iter().zip(new.iter()) {
        let raised = match (was, now) {
            (Some(was), Some(now)) => now > was,
            (Some(_), None) => true,
            _ => false,
        };
        if raised {
            return Some(if what == "gross" || what == "its VaR" {
                format!("{name} to {}", now.map_or("none".into(), |n| n.to_string()))
            } else {
                format!(
                    "{name} for {what} to {}",
                    now.map_or("none".into(), |n| n.to_string())
                )
            });
        }
    }
    greeks_raised(before, after)
}

async fn set_limits(
    markets: &Shared,
    client: &Client,
    name: &str,
    limits: Limits,
) -> Result<Response, Response> {
    if !granted(&SWITCH_CLIENTS, client) {
        return Err(forbidden("algo limits"));
    }
    name_ok(name)?;
    limits.check()?;
    let _one_at_a_time = markets.algos.write.lock().await;
    let before = markets
        .algos
        .record(name)
        .ok_or_else(|| not_recorded(name))?;
    for class in limits.classes.keys() {
        if !before
            .scope
            .iter()
            .any(|e| e.class.as_deref() == Some(class))
        {
            return Err(invalid(format!(
                "{class} is no class of {name}'s scope: the operator states an instrument's \
                 class on its scope entry"
            )));
        }
    }
    let underlyings = greek_underlyings(&before.scope);
    if let Some(u) = limits.greeks.keys().find(|u| !underlyings.contains(u)) {
        return Err(invalid(format!(
            "{u} is no underlying of {name}'s scope: greek limits are stated for the \
             underlyings of its options and perpetuals"
        )));
    }
    if before.limits.as_ref() == Some(&limits) {
        return Ok(Json(json!({
            "name": name,
            "limits": limits,
            "changed": false,
            "note": format!("{name}'s limits are already so; nothing changed"),
        }))
        .into_response());
    }
    if before.enabled {
        if !before.on_paper()
            && let Some(missing) = limits.missing()
        {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!(
                    "{name} is enabled on {}/{} and would state no {missing} limit",
                    before.venue, before.alias
                ),
            ));
        }
        if !before.on_paper()
            && let Some((u, figure)) = greeks_missing(Some(&limits), &before.scope)
        {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!(
                    "{name} is enabled on {}/{} with options on {u} and would state no {u} \
                     {figure} limit",
                    before.venue, before.alias
                ),
            ));
        }
        if let Some(raised) = limits_raised(before.limits.as_ref(), &limits, &before.scope) {
            return Err(refuse(
                StatusCode::CONFLICT,
                format!("{name} is enabled, and the change raises {raised}: disable {name} first"),
            ));
        }
    }
    let at = crate::now_micros();
    let after = Record {
        limits: Some(limits),
        changed_by: client.name().to_string(),
        changed_at: at,
        ..before.clone()
    };
    // The limits first: from here an order beyond them is refused, so
    // nothing the algo sends while its orders are read slips past.
    store(markets, name, Some(&after)).await?;
    let (cancelled, unacknowledged) = if after.enabled && !after.on_paper() {
        match crate::exec::cancel_over_limits(markets, name, &after).await {
            Ok(counts) => counts,
            Err(why) => {
                tracing::warn!(algo = name, why, "limits lowered and orders not cancelled");
                (0, vec![format!("<{why}>")])
            }
        }
    } else {
        (0, Vec::new())
    };
    keep_change(
        markets,
        name,
        "limits",
        Some(&before),
        Some(&after),
        client.name(),
        at,
        json!({ "cancelled": cancelled, "unacknowledged": unacknowledged }),
    )
    .await?;
    Ok(Json(json!({
        "name": name,
        "limits": after.limits,
        "changed": true,
        "cancelled": cancelled,
        "unacknowledged": unacknowledged,
    }))
    .into_response())
}

// ---- an algo's chains (add-derive-algo-execution) ---------------------------

/// What an algo asks to follow.
#[derive(Debug, Deserialize)]
pub struct FollowBody {
    /// The venue.
    pub venue: String,
    /// The option, by galata's ticker: the venue's name for it.
    pub ticker: String,
}

/// `POST /v1/algos/{name}/follow` (`algo-runner`, "The algo may ask to
/// follow an option of its chain"): by the algo itself, an option one of its
/// chains admits now, added to the shared watchlist as added by the algo.
/// Answers whether it was added or already followed; a refusal of the
/// watchlist's is answered as it gave it.
pub async fn follow_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
    body: Result<Json<FollowBody>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let body = match body {
        Ok(Json(body)) => body,
        Err(rejection) => return invalid(format!("the follow cannot be read: {rejection}")),
    };
    if algo_of(&client) != Some(name.as_str()) {
        return forbidden("an algo's follows");
    }
    let Some(record) = markets.algos.record(&name) else {
        return not_recorded(&name);
    };
    let listings = markets.listings.of(&body.venue);
    let now = crate::now_micros();
    let admitted = record
        .scope
        .iter()
        .any(|e| e.chain.is_some() && e.admits(&body.venue, &body.ticker, &listings, now));
    if !admitted {
        return invalid(format!(
            "{}:{} is no option {name}'s chains admit now",
            body.venue, body.ticker
        ));
    }
    match crate::paper::follow(&markets, &body.venue, &body.ticker, None, client.name()).await {
        Ok(added) => Json(json!({
            "venue": body.venue,
            "ticker": body.ticker,
            "followed": true,
            "added": added,
        }))
        .into_response(),
        Err(refused) => refused,
    }
}

/// `GET /v1/algos/{name}/chains` (`algo-runner`, "A chain's listings reach
/// the algo without a restart"): for each chain of the algo's scope, the
/// options it admits now, from the venue's latest listing, and when that
/// listing was read. For the algo itself and the account grant's clients.
pub async fn chains_route(
    State(markets): State<Shared>,
    Extension(grant): Extension<AccountGrant>,
    Extension(client): Extension<Client>,
    Path(name): Path<String>,
) -> Response {
    if algo_of(&client) != Some(name.as_str()) && !granted(grant.0, &client) {
        return crate::access::not_granted();
    }
    let Some(record) = markets.algos.record(&name) else {
        return not_recorded(&name);
    };
    let now = crate::now_micros();
    let chains: Vec<Value> = record
        .scope
        .iter()
        .filter_map(|e| Some((e, e.chain.as_ref()?)))
        .map(|(entry, underlying)| {
            let listings = markets.listings.of(&entry.venue);
            let listing = listings.get(underlying);
            let options: Vec<Value> = listing
                .into_iter()
                .flat_map(|l| l.instruments.iter())
                .filter(|i| entry.admits(&entry.venue, &i.ticker, &listings, now))
                .filter_map(|i| match &i.contract {
                    galata_wire::watchlist::Contract::Option(terms) => Some(json!({
                        "ticker": i.ticker,
                        "strike": terms.strike,
                        "expiry_micros": terms.expiry_micros,
                        "right": terms.right,
                    })),
                    galata_wire::watchlist::Contract::Perpetual => None,
                })
                .collect();
            json!({
                "venue": entry.venue,
                "underlying": underlying,
                "max_days": entry.max_days,
                "read_at_micros": listing.map(|l| l.read_at_micros),
                "options": options,
            })
        })
        .collect();
    Json(json!({ "name": name, "chains": chains })).into_response()
}

// ---- an algo's activity -------------------------------------------------------

/// A repeat of an order already stored: marked on its answer, so that it is
/// counted once.
#[derive(Debug, Clone, Copy)]
pub struct Repeat;

/// **Count an algo's order by its answer** (`algo-activity`): a placement
/// accepted and no repeat is one order placed; a placement or amendment
/// refused is one refused. An answer that galata-markets could not give (the
/// broker away) is neither, and a client that is no algo is not counted.
pub fn count_order(markets: &crate::Markets, who: &Client, placement: bool, answer: &Response) {
    let Some(name) = algo_of(who) else {
        return;
    };
    let status = answer.status();
    let placed = if status.is_success() {
        if !placement || answer.extensions().get::<Repeat>().is_some() {
            return;
        }
        true
    } else if status.is_client_error() {
        false
    } else {
        return;
    };
    markets
        .algo_activity
        .order(name, placed, crate::now_micros());
}

/// The periods an algo's activity is counted for, with each one's length.
const PERIODS: [(&str, i64); 3] = [
    ("24h", 86_400_000_000),
    ("7d", 7 * 86_400_000_000),
    ("30d", 30 * 86_400_000_000),
];

/// `GET /v1/algos/{name}/activity[?epoch=N]`, behind the account grant: the
/// algo's fills, orders placed and refused, and declared counters, for the
/// last 24 hours, 7 days and 30 days of its account's current epoch and for
/// the epoch; for an earlier epoch named, that epoch alone.
pub async fn activity_route(
    State(markets): State<Shared>,
    Path(name): Path<String>,
    axum::extract::Query(query): axum::extract::Query<HashMap<String, String>>,
) -> Response {
    let answered = async {
        name_ok(&name)?;
        let record = markets
            .algos
            .record(&name)
            .ok_or_else(|| not_recorded(&name))?;
        let asked = match query.get("epoch") {
            None => None,
            Some(text) => Some(text.parse::<u32>().map_err(|_| {
                refuse(
                    StatusCode::BAD_REQUEST,
                    format!("`epoch` is a whole number, not {text:?}"),
                )
            })?),
        };
        let (epoch, from, to, fills) = crate::strategies::fill_times(
            &markets,
            &record.venue,
            &record.alias,
            &record.strategy,
            asked,
        )
        .await?;
        let now = crate::now_micros();
        let end = to.min(now.saturating_add(1));
        let of = |start: i64| {
            let fills = fills.iter().filter(|t| **t >= start && **t < end).count();
            crate::algo_activity::period(&markets.algo_activity, &name, start, end, fills)
        };
        let mut periods = serde_json::Map::new();
        if asked.is_none() {
            for (label, length) in PERIODS {
                periods.insert(label.into(), of(from.max(now - length)));
            }
        }
        periods.insert("epoch".into(), of(from));
        Ok(Json(json!({
            "name": name,
            "account": format!("{}/{}", record.venue, record.alias),
            "strategy": record.strategy,
            "epoch": epoch,
            "as_of_micros": now,
            "periods": periods,
        }))
        .into_response())
    };
    match answered.await {
        Ok(r) | Err(r) => r,
    }
}

// ---- a paused algo ------------------------------------------------------------

/// **Whether an order only reduces a position** (`add-controlroom-algos`):
/// on the side opposite to what is `held`, signed, and no larger than it.
/// An order while flat, on the position's own side, or through it to the
/// other side, opens or adds. Each order is judged alone: several reducing
/// orders resting together may sum to more than the position.
pub fn reducing(held: Num, side: Side, size: Num) -> bool {
    let opposite = !held.is_zero() && held.is_sign_positive() != (side == Side::Bid);
    opposite && size <= held.abs()
}

/// The refusal of what a paused algo may not send.
pub fn paused_refusal(name: &str) -> Response {
    refuse(
        StatusCode::FORBIDDEN,
        format!(
            "algo {name} is paused: only an order that reduces its position is placed, and \
             this one would open or add to one"
        ),
    )
}

/// **An order that would open or add to a position, admitted or refused by
/// the algo's VaR budget** (`add-algo-var-budget`): `var` is its strategy's
/// own VaR as last measured, or why it cannot be read.
pub fn within_var_budget(
    name: &str,
    budget: Num,
    var: Result<f64, String>,
) -> Result<(), Response> {
    let budget_f = budget.to_string().parse::<f64>().unwrap_or(0.0);
    match var {
        Ok(var) if var <= budget_f => Ok(()),
        Ok(var) => Err(refuse(
            StatusCode::FORBIDDEN,
            format!(
                "algo {name} is over its VaR budget: its VaR is ${var:.0}, its budget ${budget}; \
                 only an order that reduces its position is placed, and this one would open or \
                 add to one"
            ),
        )),
        Err(why) => Err(refuse(
            StatusCode::FORBIDDEN,
            format!(
                "algo {name} has a VaR budget of ${budget} and its VaR cannot be read ({why}): \
                 only an order that reduces its position is placed, and this one would open or \
                 add to one"
            ),
        )),
    }
}

/// **A paused algo's order or amendment, admitted or refused**: `held` is its
/// strategy's own position in the instrument as it stands now.
pub fn while_paused(name: &str, held: Num, side: Side, size: Num) -> Result<(), Response> {
    if reducing(held, side, size) {
        Ok(())
    } else {
        Err(paused_refusal(name))
    }
}

/// **A strategy's own position in one instrument of a paper account**,
/// signed, from the strategy fold of the account's current epoch; nothing
/// held where it has traded none of it.
pub async fn paper_held(
    markets: &Shared,
    alias: &str,
    strategy: &str,
    ticker: &str,
) -> Result<Num, Response> {
    Ok(
        crate::strategies::positions(markets, PAPER, alias, strategy)
            .await?
            .get(ticker)
            .copied()
            .unwrap_or_default(),
    )
}

/// A side as a row states it.
fn side_of(row: &Value) -> Option<Side> {
    match row["side"].as_str()? {
        "bid" | "buy" => Some(Side::Bid),
        "ask" | "sell" => Some(Side::Ask),
        _ => None,
    }
}

fn num_of(row: &Value, field: &str) -> Option<Num> {
    row[field].as_str().and_then(|s| s.parse().ok())
}

/// **Cancel each resting order of a paused algo that would open or add to a
/// position**, leaving those that only reduce one: how many the broker
/// stored, and the ids it did not. An order whose side or size cannot be
/// read is cancelled, as one that might add.
async fn cancel_adding(
    markets: &Shared,
    by: &str,
    name: &str,
    record: &Record,
) -> (usize, Vec<String>) {
    if !record.on_paper() {
        return match crate::exec::cancel_adding(markets, name, record).await {
            Ok(counts) => counts,
            Err(why) => {
                tracing::warn!(
                    alias = record.alias,
                    why,
                    "an algo was paused and its adding orders were not cancelled"
                );
                (0, vec![format!("<{why}>")])
            }
        };
    }
    let unread = |what: &str| (0, vec![format!("<the account's {what} could not be read>")]);
    let Ok(now) = accounts::now(markets, PAPER, &record.alias).await else {
        tracing::warn!(
            alias = record.alias,
            "an algo was paused and its resting orders could not be read"
        );
        return unread("orders");
    };
    let rows: Vec<Value> = now["kinds"]["orders"]["rows"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|row| row["strategy"].as_str() == Some(record.strategy.as_str()))
        .collect();
    if rows.is_empty() {
        return (0, Vec::new());
    }
    let Ok(held) =
        crate::strategies::positions(markets, PAPER, &record.alias, &record.strategy).await
    else {
        return unread("positions");
    };
    let mut cancelled = 0;
    let mut unacknowledged = Vec::new();
    for row in rows {
        let Some(id) = row["order_id"].as_str().map(str::to_string) else {
            continue;
        };
        let ticker = row["ticker"].as_str().unwrap_or_default();
        let position = held.get(ticker).copied().unwrap_or_default();
        let size = num_of(&row, "remaining").or_else(|| num_of(&row, "size"));
        if let (Some(side), Some(size)) = (side_of(&row), size)
            && reducing(position, side, size)
        {
            continue;
        }
        let command = Command::Cancel {
            order_id: id.clone(),
        };
        let message_id = format!("{}:cancel:{id}", record.alias);
        match crate::paper::publish(markets, by, &record.alias, &message_id, command).await {
            Ok(_) => cancelled += 1,
            Err(_) => unacknowledged.push(id),
        }
    }
    (cancelled, unacknowledged)
}

// ---- an algo's paper orders -------------------------------------------------

/// **What an algo client may do on a paper account** (`paper-orders-api`,
/// "An algo trades only its own account and strategy" and "A disabled
/// algo's orders are refused"): `None` for a client that is no algo; the
/// algo's record where it is recorded, enabled and on this account; and the
/// refusal otherwise, as the record stands now.
pub fn admitted(
    markets: &crate::Markets,
    client: &Client,
    alias: &str,
) -> Result<Option<Record>, Response> {
    let Some(name) = algo_of(client) else {
        return Ok(None);
    };
    let disabled = || {
        refuse(
            StatusCode::FORBIDDEN,
            format!("algo {name} is disabled: nothing it sends is placed"),
        )
    };
    let record = markets.algos.record(name).ok_or_else(disabled)?;
    if !record.enabled {
        return Err(disabled());
    }
    if !record.on_paper() || record.alias != alias {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            format!(
                "algo {name} trades on {}/{} alone",
                record.venue, record.alias
            ),
        ));
    }
    Ok(Some(record))
}

/// The strategy an algo's order is placed under: its record's, which an
/// order naming another may not change.
pub fn strategy_of(record: &Record, named: Option<&str>) -> Result<String, Response> {
    match named {
        None => Ok(record.strategy.clone()),
        Some(s) if s == record.strategy => Ok(record.strategy.clone()),
        Some(s) => Err(refuse(
            StatusCode::FORBIDDEN,
            format!(
                "this algo places under the strategy {} alone, not {s}",
                record.strategy
            ),
        )),
    }
}

/// **An algo's placement on an instrument of its scope**, or the refusal
/// `out_of_scope` naming it (`add-algo-scope`, design D4). An empty scope
/// refuses every one.
pub fn in_scope(
    markets: &crate::Markets,
    record: &Record,
    name: &str,
    venue: &str,
    ticker: &str,
) -> Result<(), Response> {
    let listings = markets.listings.of(venue);
    let now = crate::now_micros();
    if record
        .scope
        .iter()
        .any(|e| e.admits(venue, ticker, &listings, now))
    {
        return Ok(());
    }
    Err(refuse(
        StatusCode::FORBIDDEN,
        format!("out_of_scope: {venue}:{ticker} is not in algo {name}'s scope"),
    ))
}

/// **An amendment of an order whose row names no venue**, by ticker alone:
/// one placed before paper rows named their instrument's venue (design D9).
/// Every newer order is checked by [`in_scope`], venue and ticker.
pub fn ticker_in_scope(record: &Record, name: &str, ticker: &str) -> Result<(), Response> {
    let option_of = galata_wire::exec::checks::option_underlying(ticker);
    if record
        .scope
        .iter()
        .any(|e| e.ticker == ticker || (e.chain.is_some() && e.chain.as_deref() == option_of))
    {
        return Ok(());
    }
    Err(refuse(
        StatusCode::FORBIDDEN,
        format!("out_of_scope: {ticker} is not in algo {name}'s scope"),
    ))
}

/// **Count one placement or amendment** of an algo against its rate, or
/// refuse it as `rate_limited` (design D10). Cancels are never counted.
pub fn within_rate(markets: &crate::Markets, client: &Client) -> Result<(), Response> {
    let Some(name) = algo_of(client) else {
        return Ok(());
    };
    let limit = markets.algo_orders_per_minute;
    if markets.algos.admit(name, crate::now_micros(), limit) {
        Ok(())
    } else {
        Err(refuse(
            StatusCode::TOO_MANY_REQUESTS,
            format!(
                "rate_limited: algo {name} has placed or amended {limit} orders in the last                  minute; cancels are not limited"
            ),
        ))
    }
}

/// An order an algo may change or read: one placed under its strategy.
pub fn owns(record: &Record, order: &Value, order_id: &str) -> Result<(), Response> {
    if order["strategy"].as_str() == Some(record.strategy.as_str()) {
        Ok(())
    } else {
        Err(refuse(
            StatusCode::FORBIDDEN,
            format!(
                "order {order_id} was not placed under {}: this algo may not touch it",
                record.strategy
            ),
        ))
    }
}

/// **Cancel each resting order an algo placed** on its account, one cancel
/// each, leaving every other order: an algo's "cancel all". How many the
/// broker stored, and the ids it did not.
pub async fn cancel_own(markets: &Shared, by: &str, record: &Record) -> (usize, Vec<String>) {
    cancel_resting(markets, by, record).await
}

/// The order ids open on an algo's account under its strategy, from the
/// account's newest set of orders.
pub async fn resting(
    markets: &Shared,
    alias: &str,
    strategy: &str,
) -> Result<Vec<String>, Response> {
    let now = accounts::now(markets, PAPER, alias)
        .await
        .map_err(IntoResponse::into_response)?;
    let rows = now["kinds"]["orders"]["rows"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    Ok(rows
        .iter()
        .filter(|row| row["strategy"].as_str() == Some(strategy))
        .filter_map(|row| row["order_id"].as_str().map(str::to_string))
        .collect())
}

/// **Cancel each resting order of the algo**, through the paper order
/// stream: how many the broker stored, and the ids it did not.
async fn cancel_resting(markets: &Shared, by: &str, record: &Record) -> (usize, Vec<String>) {
    if !record.on_paper() {
        // A real account's orders are cancelled through galata-exec, by
        // strategy, leaving every other algo's on the account
        // (`add-hyperliquid-algo-execution`): as many as the window says are
        // open.
        let name = markets
            .algos
            .all()
            .into_iter()
            .find(|(_, r)| r.strategy == record.strategy)
            .map(|(n, _)| n)
            .unwrap_or_default();
        return match crate::exec::cancel_strategy(markets, &name, record).await {
            Ok(n) => (n, Vec::new()),
            Err(why) => {
                tracing::warn!(
                    alias = record.alias,
                    why,
                    "an algo was disabled and its cancel was not stored"
                );
                (0, vec![format!("<{why}>")])
            }
        };
    }
    let ids = match resting(markets, &record.alias, &record.strategy).await {
        Ok(ids) => ids,
        Err(_) => {
            tracing::warn!(
                alias = record.alias,
                "an algo was disabled and its resting orders could not be read"
            );
            return (0, vec!["<the account's orders could not be read>".into()]);
        }
    };
    let mut cancelled = 0;
    let mut unacknowledged = Vec::new();
    for id in ids {
        let command = Command::Cancel {
            order_id: id.clone(),
        };
        let message_id = format!("{}:cancel:{id}", record.alias);
        match crate::paper::publish(markets, by, &record.alias, &message_id, command).await {
            Ok(_) => cancelled += 1,
            Err(_) => unacknowledged.push(id),
        }
    }
    (cancelled, unacknowledged)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_order_reduces_only_opposite_to_the_position_and_within_it() {
        let n = |s: &str| s.parse::<Num>().unwrap();
        // Long 2: a sell of up to 2 reduces; a buy, or a sell through, does not.
        assert!(reducing(n("2"), Side::Ask, n("1")));
        assert!(reducing(n("2"), Side::Ask, n("2")), "closing it whole");
        assert!(!reducing(n("2"), Side::Ask, n("3")), "through to short");
        assert!(!reducing(n("2"), Side::Bid, n("1")), "adding");
        // Short 2: the mirror.
        assert!(reducing(n("-2"), Side::Bid, n("2")));
        assert!(!reducing(n("-2"), Side::Bid, n("2.5")));
        assert!(!reducing(n("-2"), Side::Ask, n("1")));
        // Flat: every order opens.
        assert!(!reducing(n("0"), Side::Bid, n("1")));
        assert!(!reducing(n("0"), Side::Ask, n("1")));
    }

    #[test]
    fn a_record_kept_before_pauses_reads_as_not_paused_and_its_view_says_so() {
        let kept = json!({
            "strategy": "s1", "alias": "p1", "token_sha256": digest(b"t"),
            "enabled": true, "changed_by": "operator", "changed_at": 1
        });
        let record: Record = serde_json::from_value(kept).unwrap();
        assert!(!record.paused);
        assert_eq!(record.view("a1")["paused"], false);
    }

    fn record(strategy: &str, alias: &str, token: &str) -> Record {
        Record {
            strategy: strategy.into(),
            venue: PAPER.into(),
            alias: alias.into(),
            number: Some(1),
            limits: None,
            token_sha256: digest(token.as_bytes()),
            scope: Vec::new(),
            enabled: false,
            paused: false,
            params: Default::default(),
            changed_by: "operator".into(),
            changed_at: 0,
        }
    }

    #[test]
    fn a_record_without_a_scope_reads_as_empty_and_its_view_lists_one() {
        let old = json!({
            "strategy": "s1", "alias": "p1", "token_sha256": digest(b"t"),
            "enabled": false, "changed_by": "operator", "changed_at": 0,
        });
        let read: Record = serde_json::from_value(old).unwrap();
        assert!(read.scope.is_empty());
        let mut scoped = record("s1", "p1", "t");
        scoped.scope = normalised(vec![
            ScopeEntry {
                venue: "hyperliquid".into(),
                ticker: "HYPE".into(),
                dex: None,
                class: None,
                ..ScopeEntry::default()
            },
            ScopeEntry {
                venue: "derive-xyz".into(),
                ticker: "HYPE-20261225-40-C".into(),
                dex: None,
                class: None,
                ..ScopeEntry::default()
            },
            ScopeEntry {
                venue: "hyperliquid".into(),
                ticker: "HYPE".into(),
                dex: None,
                class: None,
                ..ScopeEntry::default()
            },
        ]);
        assert_eq!(scoped.scope.len(), 2, "a repeated entry is kept once");
        let view = scoped.view("a1");
        assert_eq!(
            view["scope"][1],
            json!({"venue": "hyperliquid", "ticker": "HYPE"})
        );
        assert_eq!(view["scope"][0]["venue"], "derive-xyz");
        assert!(view.get("token_sha256").is_none());
    }

    fn entry(venue: &str, ticker: &str) -> ScopeEntry {
        ScopeEntry {
            venue: venue.into(),
            ticker: ticker.into(),
            dex: None,
            class: None,
            ..ScopeEntry::default()
        }
    }

    #[test]
    fn a_scope_is_refused_by_its_first_bad_entry_and_may_be_empty() {
        assert_eq!(scope_ok(Vec::new()).unwrap(), Vec::new());
        let refused =
            scope_ok(vec![entry("hyperliquid", "HYPE"), entry("nowhere", "HYPE")]).unwrap_err();
        assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let refused = scope_ok(vec![entry("hyperliquid", "PURR/USDC")]).unwrap_err();
        assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let mut with_dex = entry("hyperliquid", "CL");
        with_dex.dex = Some("x.y".into());
        assert!(scope_ok(vec![with_dex]).is_err(), "a dex is a token");
        let kept = scope_ok(vec![
            entry("hyperliquid", "HYPE"),
            entry("derive-xyz", "HYPE-20261225-40-C"),
            entry("hyperliquid", "HYPE"),
        ])
        .unwrap();
        assert_eq!(kept.len(), 2);
    }

    #[test]
    fn an_entry_admits_its_own_instrument_by_venue_and_ticker() {
        let none = BTreeMap::new();
        let e = entry("hyperliquid", "HYPE");
        assert!(e.admits("hyperliquid", "HYPE", &none, 0));
        assert!(!e.admits("hyperliquid", "BTC", &none, 0));
        assert!(
            !e.admits("derive-xyz", "HYPE", &none, 0),
            "the venue counts"
        );
    }

    /// A chain of BTC options within `days`, and BTC's listing: a put expiring
    /// on day 10, a call on day 45, and an inactive put on day 5.
    fn chain_and_listing(
        days: u32,
    ) -> (
        ScopeEntry,
        BTreeMap<String, galata_wire::watchlist::Listing>,
    ) {
        use galata_wire::watchlist::{Contract, Listed, Listing, OptionTerms, Right};
        let day = |d: i64| d * DAY_MICROS;
        let option = |name: &str, expiry: i64, active: bool| Listed {
            name: name.into(),
            ticker: name.into(),
            contract: Contract::Option(OptionTerms {
                underlying: "BTC".into(),
                strike: "60000".into(),
                expiry_micros: expiry,
                right: Right::Put,
            }),
            active,
        };
        let listing = Listing {
            venue: "derive-xyz".into(),
            part: "BTC".into(),
            dex: None,
            read_at_micros: 0,
            refresh_secs: 1_800,
            quote: None,
            instruments: vec![
                option("BTC-19700111-60000-P", day(10), true),
                option("BTC-19700215-60000-C", day(45), true),
                option("BTC-19700106-60000-P", day(5), false),
            ],
        };
        let chain = ScopeEntry {
            venue: "derive-xyz".into(),
            chain: Some("BTC".into()),
            max_days: Some(days),
            ..ScopeEntry::default()
        };
        (chain, BTreeMap::from([("BTC".to_string(), listing)]))
    }

    #[test]
    fn a_chain_admits_its_listed_active_options_within_its_horizon() {
        let (chain, listings) = chain_and_listing(30);
        assert!(chain.admits("derive-xyz", "BTC-19700111-60000-P", &listings, 0));
        assert!(
            !chain.admits("derive-xyz", "BTC-19700215-60000-C", &listings, 0),
            "past the horizon"
        );
        assert!(
            !chain.admits("derive-xyz", "BTC-19700106-60000-P", &listings, 0),
            "inactive"
        );
        assert!(
            !chain.admits(
                "derive-xyz",
                "BTC-19700111-60000-P",
                &listings,
                11 * DAY_MICROS
            ),
            "expired by then"
        );
        assert!(
            !chain.admits("derive-xyz", "BTC-PERP", &listings, 0),
            "no option"
        );
        assert!(
            !chain.admits("derive-xyz", "BTC-19700111-60000-P", &BTreeMap::new(), 0),
            "nothing without the listing"
        );
        // Wider, the later expiry is in.
        let (wide, listings) = chain_and_listing(60);
        assert!(wide.admits("derive-xyz", "BTC-19700215-60000-C", &listings, 0));
    }

    #[test]
    fn a_chain_entry_names_an_underlying_and_a_horizon_on_an_options_venue() {
        let chain = |venue: &str, u: &str, days: Option<u32>, ticker: &str| ScopeEntry {
            venue: venue.into(),
            ticker: ticker.into(),
            chain: Some(u.into()),
            max_days: days,
            ..ScopeEntry::default()
        };
        let kept = scope_ok(vec![chain("derive-xyz", "BTC", Some(30), "")]).unwrap();
        assert_eq!(kept[0].label(), "derive-xyz:BTC options within 30 days");
        // On a venue with no options, no horizon, a zero one, a name that is
        // not an underlying's, a ticker beside the chain.
        for bad in [
            chain("hyperliquid", "BTC", Some(30), ""),
            chain("derive-xyz", "BTC", None, ""),
            chain("derive-xyz", "BTC", Some(0), ""),
            chain("derive-xyz", "btc", Some(30), ""),
            chain("derive-xyz", "BTC", Some(30), "BTC-PERP"),
        ] {
            let refused = scope_ok(vec![bad]).unwrap_err();
            assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
        }
        let mut horizon_on_ticker = entry("derive-xyz", "BTC-PERP");
        horizon_on_ticker.max_days = Some(3);
        assert!(scope_ok(vec![horizon_on_ticker]).is_err());
        // Two chains are two entries; the same chain twice is one.
        let two = scope_ok(vec![
            chain("derive-xyz", "BTC", Some(30), ""),
            chain("derive-xyz", "ETH", Some(30), ""),
            chain("derive-xyz", "BTC", Some(7), ""),
        ])
        .unwrap();
        assert_eq!(two.len(), 2);
        // A chain's underlying is one its greek limits may name.
        assert_eq!(option_underlyings(&two), ["BTC", "ETH"]);
        assert!(instrument_keys(&two).is_empty(), "a chain is no instrument");
    }

    #[test]
    fn a_token_is_its_algo_by_digest_and_no_other() {
        let registry = Registry::default();
        registry.take("a1", Some(record("s1", "p1", "token-one")));
        registry.take("a2", Some(record("s2", "p2", "token-two")));
        assert_eq!(registry.algo_of_token(b"token-one").as_deref(), Some("a1"));
        assert_eq!(registry.algo_of_token(b"token-two").as_deref(), Some("a2"));
        assert_eq!(registry.algo_of_token(b"token-on"), None);
        registry.take("a1", None);
        assert_eq!(
            registry.algo_of_token(b"token-one"),
            None,
            "deleted, refused"
        );
    }

    #[test]
    fn a_digest_is_lowercase_hex_sha256() {
        assert_eq!(
            digest(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn no_view_carries_the_digest() {
        let r = record("s1", "p1", "secret-token");
        let shown = r.view("a1").to_string();
        assert!(!shown.contains(&r.token_sha256), "{shown}");
        assert!(!shown.contains("token"), "{shown}");
    }

    #[test]
    fn the_rate_counts_a_rolling_minute_per_algo() {
        let registry = Registry::default();
        let t0 = 1_000 * MINUTE_MICROS;
        for i in 0..3 {
            assert!(registry.admit("a1", t0 + i, 3));
        }
        assert!(
            !registry.admit("a1", t0 + 10, 3),
            "the fourth in the minute"
        );
        assert!(
            registry.admit("a2", t0 + 10, 3),
            "another algo is not slowed"
        );
        assert!(
            registry.admit("a1", t0 + MINUTE_MICROS + 1, 3),
            "a minute on, the first has left the window"
        );
    }

    #[test]
    fn a_client_id_names_the_algo_and_strategy_its_run_was_under() {
        use galata_wire::algo_id::AlgoId;
        let s = 1_000_000_i64;
        let changes = vec![
            json!({"name": "a1", "at": 100 * s, "before": null,
                   "after": {"number": 7, "strategy": "s1"}}),
            json!({"name": "a1", "at": 200 * s, "before": {"number": 7, "strategy": "s1"},
                   "after": {"number": 7, "strategy": "s2"}}),
            json!({"name": "a1", "at": 300 * s, "before": {"number": 7, "strategy": "s2"},
                   "after": null}),
        ];
        let numbers = Numbers::from_changes(&changes);
        let cloid = |run: u32| {
            AlgoId {
                number: 7,
                run,
                seq: 1,
            }
            .to_cloid()
        };
        let held = |name: &str, strategy: &str| Some((name.to_string(), strategy.to_string()));
        assert_eq!(numbers.of(&cloid(150)), held("a1", "s1"));
        assert_eq!(
            numbers.of(&cloid(100)),
            held("a1", "s1"),
            "the creation's second"
        );
        assert_eq!(numbers.of(&cloid(250)), held("a1", "s2"));
        assert_eq!(numbers.of(&cloid(99)), None, "before the record existed");
        assert_eq!(numbers.of(&cloid(350)), None, "after it was deleted");
        assert_eq!(
            numbers.of(&AlgoId {
                number: 8,
                run: 150,
                seq: 1
            }
            .to_cloid()),
            None,
            "a number no record held"
        );
        assert_eq!(numbers.of("0x00000000000000000000000000000abc"), None);
    }

    fn line(seq: u64, key: &str, value: Option<Value>, at: i64) -> crate::state::Line {
        crate::state::Line {
            seq,
            key: key.into(),
            value,
            client: "operator".into(),
            at_micros: at,
            seeded: false,
            aborted: None,
        }
    }

    #[test]
    fn the_state_folder_keeps_the_numbers_a_lost_broker_volume_took_with_it() {
        let lines = vec![
            line(
                1,
                "a1",
                Some(json!({"strategy": "s1", "number": 1})),
                1_000_000,
            ),
            line(
                2,
                "a2",
                Some(json!({"strategy": "s2", "number": 2})),
                2_000_000,
            ),
            line(
                3,
                "a3",
                Some(json!({"strategy": "s3", "number": 3})),
                3_000_000,
            ),
            line(4, "a3", None, 4_000_000),
            // A change the bucket refused, and its abort: neither counts.
            line(
                5,
                "a4",
                Some(json!({"strategy": "s4", "number": 9})),
                5_000_000,
            ),
            crate::state::Line {
                aborted: Some(5),
                ..line(6, "a4", None, 5_000_001)
            },
        ];
        let kept = changes_from_lines(&lines);
        assert_eq!(kept.len(), 4);
        // ALGO_CHANGES empty after the loss; the records rebuilt are 1 and 2.
        let mut one = record("s1", "p1", "t");
        one.number = Some(1);
        let mut two = record("s2", "p2", "t");
        two.number = Some(2);
        assert_eq!(
            highest_number(&kept, [&one, &two]),
            3,
            "the deleted 3 counts"
        );

        // Its old orders still name it, from the state folder's history,
        // while the restarted stream holds only what came after.
        let cloid = |number| {
            galata_wire::algo_id::AlgoId {
                number,
                run: 3,
                seq: 1,
            }
            .to_cloid()
        };
        let restarted = vec![json!({
            "name": "a1", "at": 10_000_000,
            "before": {"strategy": "s1", "number": 1},
            "after": {"strategy": "s9", "number": 1},
        })];
        let numbers = Numbers::from_changes(&restarted).merged(Numbers::from_changes(&kept));
        assert_eq!(numbers.of(&cloid(3)), Some(("a3".into(), "s3".into())));
        assert_eq!(numbers.of(&cloid(1)), Some(("a1".into(), "s1".into())));
        assert_eq!(
            numbers.of(&cloid(9)),
            None,
            "an aborted record held nothing"
        );
    }

    #[test]
    fn the_next_number_is_above_every_number_ever_held() {
        let changes = vec![
            json!({"before": null, "after": {"number": 1}}),
            json!({"before": {"number": 4}, "after": null}),
            json!({"before": null, "after": {"name": "old", "number": null}}),
        ];
        let mut held = record("s1", "p1", "t");
        held.number = Some(2);
        assert_eq!(highest_number(&changes, [&held]), 4, "a deleted 4 counts");
        assert_eq!(highest_number(&[], std::iter::empty()), 0);
    }

    #[test]
    fn a_var_budget_is_optional_a_positive_decimal_and_raised_only_up_or_away() {
        let full = Limits {
            order_usd: Some("10".into()),
            instrument_usd: Some("50".into()),
            gross_usd: Some("300".into()),
            ..Limits::default()
        };
        assert_eq!(full.missing(), None);
        assert_eq!(full.var_budget(), None);
        let budget = |figure: &str| Limits {
            var_99_usd: Some(figure.into()),
            ..full.clone()
        };
        assert_eq!(budget("1300").var_budget(), Some(Num::from(1_300)));
        assert!(budget("1300").check().is_ok());
        assert!(budget("0").check().is_err());
        assert!(budget("lots").check().is_err());
        let scope = [entry("hyperliquid", "BTC")];
        // Stating one, or lowering it, raises nothing.
        assert_eq!(limits_raised(Some(&full), &budget("1300"), &scope), None);
        assert_eq!(
            limits_raised(Some(&budget("1300")), &budget("1000"), &scope),
            None
        );
        // Raising it, or taking it away, does.
        assert_eq!(
            limits_raised(Some(&budget("1300")), &budget("2000"), &scope).as_deref(),
            Some("var_99_usd to 2000")
        );
        assert_eq!(
            limits_raised(Some(&budget("1300")), &full, &scope).as_deref(),
            Some("var_99_usd to none")
        );
        // It is kept and read back as written.
        let text = serde_json::to_string(&budget("1300")).unwrap();
        assert!(text.contains(r#""var_99_usd":"1300""#), "{text}");
        assert_eq!(
            serde_json::from_str::<Limits>(&text).unwrap(),
            budget("1300")
        );
    }

    #[test]
    fn over_its_var_budget_or_unread_an_order_that_adds_is_refused() {
        let budget = Num::from(1_300);
        assert!(within_var_budget("a1", budget, Ok(1_194.7)).is_ok());
        assert!(within_var_budget("a1", budget, Ok(1_300.0)).is_ok());
        let over = within_var_budget("a1", budget, Ok(1_300.4)).unwrap_err();
        assert_eq!(over.status(), StatusCode::FORBIDDEN);
        let unread = within_var_budget("a1", budget, Err("stale".into())).unwrap_err();
        assert_eq!(unread.status(), StatusCode::FORBIDDEN);
    }

    #[test]
    fn limits_name_the_first_missing_and_refuse_what_is_not_a_positive_decimal() {
        let none = Limits::default();
        assert_eq!(none.missing(), Some("order_usd"));
        let two = Limits {
            order_usd: Some("100".into()),
            instrument_usd: None,
            gross_usd: Some("1000.50".into()),
            var_99_usd: None,
            classes: BTreeMap::new(),
            greeks: BTreeMap::new(),
        };
        assert_eq!(two.missing(), Some("instrument_usd"));
        assert!(two.check().is_ok());
        // A class's figures are positive decimals too, under a token.
        let classed = |class: &str, figure: &str| Limits {
            classes: [(
                class.to_string(),
                ClassLimits {
                    order_usd: None,
                    instrument_usd: Some(figure.into()),
                },
            )]
            .into(),
            ..two.clone()
        };
        assert!(classed("commodities", "40").check().is_ok());
        assert!(classed("commodities", "0").check().is_err());
        assert!(classed("raw materials", "40").check().is_err());
        for bad in ["-5", "0", "1e3", "ten", ""] {
            let l = Limits {
                order_usd: Some(bad.into()),
                ..Limits::default()
            };
            assert!(l.check().is_err(), "{bad}");
        }
    }

    #[test]
    fn a_scope_entry_states_its_class_and_one_that_is_not_a_token_is_refused() {
        let classed = |class: &str| ScopeEntry {
            class: Some(class.into()),
            ..entry("hyperliquid", "BTC")
        };
        let kept = real_scope_ok("hyperliquid", vec![classed("crypto")]).unwrap();
        assert_eq!(kept[0].class.as_deref(), Some("crypto"));
        assert_eq!(classes(&kept), ["crypto"]);
        assert_eq!(instrument_keys(&kept), ["hyperliquid:BTC"]);
        let refused = real_scope_ok("hyperliquid", vec![classed("raw materials")]).unwrap_err();
        assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
        // One instrument given twice is kept once.
        assert_eq!(
            normalised(vec![classed("crypto"), entry("hyperliquid", "BTC")]).len(),
            1
        );
        // A record from before classes states none, and none is written.
        let read: ScopeEntry =
            serde_json::from_value(json!({"venue": "hyperliquid", "ticker": "BTC"})).unwrap();
        assert_eq!(read.class, None);
        assert_eq!(
            serde_json::to_value(&read).unwrap(),
            json!({"venue": "hyperliquid", "ticker": "BTC"})
        );
    }

    #[test]
    fn a_change_of_limits_is_judged_per_instrument_after_its_class() {
        let scope = vec![ScopeEntry {
            class: Some("majors".into()),
            ..entry("hyperliquid", "BTC")
        }];
        let base = Limits {
            order_usd: Some("10".into()),
            instrument_usd: Some("50".into()),
            gross_usd: Some("300".into()),
            var_99_usd: None,
            classes: BTreeMap::new(),
            greeks: BTreeMap::new(),
        };
        let majors = |figure: &str| Limits {
            classes: [(
                "majors".to_string(),
                ClassLimits {
                    order_usd: None,
                    instrument_usd: Some(figure.into()),
                },
            )]
            .into(),
            ..base.clone()
        };
        assert_eq!(limits_raised(Some(&base), &majors("40"), &scope), None);
        assert_eq!(
            limits_raised(Some(&majors("40")), &majors("40"), &scope),
            None
        );
        let raised = limits_raised(Some(&majors("40")), &majors("45"), &scope).unwrap();
        assert!(
            raised.contains("instrument_usd") && raised.contains("BTC"),
            "{raised}"
        );
        assert!(
            limits_raised(Some(&majors("40")), &base, &scope).is_some(),
            "back to 50"
        );
        let mut gross = base.clone();
        gross.gross_usd = Some("400".into());
        assert!(
            limits_raised(Some(&base), &gross, &scope)
                .unwrap()
                .contains("gross")
        );
        let mut dropped = base.clone();
        dropped.order_usd = None;
        assert!(
            limits_raised(Some(&base), &dropped, &scope).is_some(),
            "none is higher"
        );
        assert_eq!(
            limits_raised(None, &base, &scope),
            None,
            "limits stated afresh"
        );
    }

    #[test]
    fn a_real_scope_holds_its_venue_alone() {
        assert!(real_scope_ok("hyperliquid", vec![entry("hyperliquid", "BTC")]).is_ok());
        let refused = real_scope_ok(
            "hyperliquid",
            vec![entry("derive-xyz", "HYPE-20261225-40-C")],
        )
        .unwrap_err();
        assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }

    #[test]
    fn a_record_without_a_venue_is_on_paper_and_its_view_names_the_account() {
        let old = json!({
            "strategy": "s1", "alias": "p1", "token_sha256": digest(b"t"),
            "enabled": false, "changed_by": "operator", "changed_at": 0,
        });
        let read: Record = serde_json::from_value(old).unwrap();
        assert!(read.on_paper());
        assert_eq!(read.number, None);
        let view = read.view("a1");
        assert_eq!(view["account"], "paper/p1");
        assert_eq!(view["alias"], "p1");
    }

    #[test]
    fn an_algo_client_is_named_with_its_prefix() {
        let client = Client::named(&client_name("a1"));
        assert_eq!(algo_of(&client), Some("a1"));
        assert_eq!(algo_of(&Client::named("operator")), None);
    }
}
