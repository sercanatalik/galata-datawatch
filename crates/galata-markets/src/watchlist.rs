//! **The shared watchlist** (`watchlist-api`, `dynamic-watchlist-on-bus`): the
//! one list every component follows, read and changed through galata-markets.
//!
//! ```text
//!   GET    /v1/watchlist                               the whole list
//!   GET    /v1/watchlist/live                          snapshot, then add / remove
//!   POST   /v1/watchlist                               add a perpetual or an option
//!   DELETE /v1/watchlist/{venue}/{dex}/{name}          remove one
//!   GET    /v1/watchlist/candidates/{venue}?q=         what can be added
//!   GET    /v1/watchlist/candidates/{venue}/{underlying}           expiries
//!   GET    /v1/watchlist/candidates/{venue}/{underlying}/{expiry}  strikes
//! ```
//!
//! **Membership is a bucket on the bus** (`WATCHLIST`), one key per entry,
//! and this service is its only writer. **The declared set is pinned**: read
//! from the configuration, shown first, never written to the bucket and never
//! removed here. **An add is decided from the bus alone** — the venue's latest
//! listing, which its capture publishes, and its capture's status for the
//! venue's own limit — and never by asking a venue.
//!
//! Reading needs a token; adding and removing need the watchlist grant too
//! ([`crate::access::WATCHLIST_CLIENTS`]).

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_nats::jetstream::{self, consumer::DeliverPolicy, consumer::pull::OrderedConfig, kv};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get};
use axum::{Extension, Json, Router};
use futures_util::StreamExt;
use galata_wire::watchlist::{Contract, Entry, Listing, MAIN_DEX, OptionTerms, Right, SpotListing};
use serde::{Deserialize, Serialize};

use crate::Shared;
use crate::access::Client;

/// The venues whose capture follows the watchlist.
pub const VENUES: [&str; 2] = ["hyperliquid", "derive-xyz"];

/// The one venue of options among them: its candidates are underlyings.
pub const OPTIONS_VENUE: &str = "derive-xyz";

// ---- what the venues list -------------------------------------------------

/// Every venue's latest listing of each part, and its latest spot pairs
/// (`summary-algo-windows-usd-trades`), followed from the bus.
#[derive(Debug, Clone, Default)]
pub struct Listings(
    Arc<RwLock<BTreeMap<(String, String), Listing>>>,
    Arc<RwLock<BTreeMap<String, SpotListing>>>,
);

impl Listings {
    /// Take a listing, where it is newer than the one held for its part.
    pub fn take(&self, listing: Listing) {
        if let Ok(mut held) = self.0.write() {
            let key = (listing.venue.clone(), listing.part.clone());
            if held
                .get(&key)
                .is_none_or(|seen| seen.read_at_micros <= listing.read_at_micros)
            {
                held.insert(key, listing);
            }
        }
    }

    /// Take one message of the LISTINGS stream: a listing, or a venue's spot
    /// pairs, which never parse as a listing since they name no part.
    /// Anything else is not one, and is passed over.
    pub fn take_message(&self, payload: &[u8]) {
        if let Ok(listing) = serde_json::from_slice::<Listing>(payload) {
            self.take(listing);
        } else if let Ok(spot) = serde_json::from_slice::<SpotListing>(payload) {
            self.take_spot(spot);
        }
    }

    /// Take a venue's spot pairs, where newer than those held for it.
    pub fn take_spot(&self, spot: SpotListing) {
        if let Ok(mut held) = self.1.write()
            && held
                .get(&spot.venue)
                .is_none_or(|seen| seen.read_at_micros <= spot.read_at_micros)
        {
            held.insert(spot.venue.clone(), spot);
        }
    }

    /// A venue's latest spot pairs, if any were published.
    pub fn spot_of(&self, venue: &str) -> Option<SpotListing> {
        self.1.read().ok()?.get(venue).cloned()
    }

    /// One venue's listings, by part.
    pub fn of(&self, venue: &str) -> BTreeMap<String, Listing> {
        self.0
            .read()
            .map(|held| {
                held.iter()
                    .filter(|((v, _), _)| v == venue)
                    .map(|((_, part), listing)| (part.clone(), listing.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// **Follow the LISTINGS stream** into `listings`, for as long as the process
/// runs, as [`crate::status::follow`] follows status: one message per part
/// from the stream's start, then each new one.
pub async fn follow_listings(client: async_nats::Client, listings: Listings) {
    let js = jetstream::new(client);
    let mut said = false;
    loop {
        match consume(&js, &listings).await {
            Ok(()) => said = false,
            Err(error) if !said => {
                tracing::warn!(%error, "the venues' listings are not being read; asking again");
                said = true;
            }
            Err(_) => {}
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn consume(js: &jetstream::Context, listings: &Listings) -> Result<(), String> {
    let stream = js
        .get_stream(galata_broker::streams::LISTINGS_STREAM)
        .await
        .map_err(|e| e.to_string())?;
    let mut messages = stream
        .create_consumer(OrderedConfig {
            filter_subject: "listings.>".into(),
            deliver_policy: DeliverPolicy::All,
            ..Default::default()
        })
        .await
        .map_err(|e| e.to_string())?
        .messages()
        .await
        .map_err(|e| e.to_string())?;
    while let Some(message) = messages.next().await {
        let message = message.map_err(|e| e.to_string())?;
        listings.take_message(&message.payload);
    }
    Ok(())
}

// ---- the pinned set --------------------------------------------------------

/// An instrument the configuration declares, which the watchlist cannot
/// remove.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pinned {
    /// The venue.
    pub venue: String,
    /// Its dex, where not the main one.
    pub dex: Option<String>,
    /// galata's ticker, which for an option is the venue's name.
    pub ticker: String,
}

impl Pinned {
    /// Its key, as an entry for it would have.
    pub fn key(&self) -> String {
        galata_wire::watchlist::key(&self.venue, self.dex.as_deref(), &self.ticker)
    }
}

/// The pinned set: every declared instrument of a venue whose capture follows
/// the watchlist, in declared order.
pub fn pinned_of(config: &galata_datawatch::config::Config) -> Vec<Pinned> {
    VENUES
        .iter()
        .filter_map(|venue| config.venue.get(*venue).map(|v| (*venue, v)))
        .flat_map(|(venue, declared)| {
            declared.instruments.iter().map(move |i| Pinned {
                venue: venue.to_string(),
                dex: i.dex.clone(),
                ticker: i.ticker.clone(),
            })
        })
        .collect()
}

// ---- one row of the list ---------------------------------------------------

/// One entry as a client reads it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Row {
    /// Its key: `<venue>.<dex>.<name>`.
    pub key: String,
    /// The venue.
    pub venue: String,
    /// Its dex, where not the main one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dex: Option<String>,
    /// galata's ticker.
    pub ticker: String,
    /// The venue's own name for it.
    pub venue_name: String,
    /// `perpetual` or `option`.
    pub kind: String,
    /// Declared in the deployment's configuration: never removed here.
    pub pinned: bool,
    /// When it was added, where it was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_at_micros: Option<i64>,
    /// Who added it, where it was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_by: Option<String>,
    /// An option's underlying.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub underlying: Option<String>,
    /// An option's strike, as the venue printed it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strike: Option<String>,
    /// An option's expiry, as the venue states it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expiry_micros: Option<i64>,
    /// `call` or `put`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right: Option<Right>,
    /// An option whose expiry has passed: shown, not live, until removed.
    pub expired: bool,
}

impl Row {
    fn of_entry(entry: &Entry, now_micros: i64) -> Row {
        let mut row = Row {
            key: entry.key(),
            venue: entry.venue.clone(),
            dex: entry.dex.clone(),
            ticker: entry.ticker.clone(),
            venue_name: entry.venue_name.clone(),
            kind: "perpetual".into(),
            pinned: false,
            added_at_micros: Some(entry.added_at_micros),
            added_by: Some(entry.added_by.clone()),
            underlying: None,
            strike: None,
            expiry_micros: None,
            right: None,
            expired: false,
        };
        if let Contract::Option(terms) = &entry.contract {
            row.with_terms(terms, now_micros);
        }
        row
    }

    fn of_pinned(pinned: &Pinned, listings: &BTreeMap<String, Listing>, now_micros: i64) -> Row {
        let mut row = Row {
            key: pinned.key(),
            venue: pinned.venue.clone(),
            dex: pinned.dex.clone(),
            ticker: pinned.ticker.clone(),
            venue_name: pinned.ticker.clone(),
            kind: "perpetual".into(),
            pinned: true,
            added_at_micros: None,
            added_by: None,
            underlying: None,
            strike: None,
            expiry_micros: None,
            right: None,
            expired: false,
        };
        // A pinned option's terms are the venue's, from its listing, where it
        // is still listed: never read off its name.
        let terms = listings.values().find_map(|l| {
            l.instruments
                .iter()
                .find(|i| i.ticker == pinned.ticker)
                .and_then(|i| match &i.contract {
                    Contract::Option(terms) => Some(terms.clone()),
                    Contract::Perpetual => None,
                })
        });
        if let Some(terms) = terms {
            row.with_terms(&terms, now_micros);
        } else if pinned.venue == OPTIONS_VENUE {
            row.kind = "option".into();
        }
        row
    }

    fn with_terms(&mut self, terms: &OptionTerms, now_micros: i64) {
        self.kind = "option".into();
        self.underlying = Some(terms.underlying.clone());
        self.strike = Some(terms.strike.clone());
        self.expiry_micros = Some(terms.expiry_micros);
        self.right = Some(terms.right);
        self.expired = terms.expiry_micros <= now_micros;
    }
}

/// **The whole list**: pinned first, in declared order, then every entry by
/// when it was added. An entry that names a pinned instrument is shown once,
/// as pinned.
pub fn rows(
    pinned: &[Pinned],
    entries: &[Entry],
    listings: &Listings,
    now_micros: i64,
) -> Vec<Row> {
    let mut rows: Vec<Row> = pinned
        .iter()
        .map(|p| Row::of_pinned(p, &listings.of(&p.venue), now_micros))
        .collect();
    let pinned_keys: BTreeSet<String> = rows.iter().map(|r| r.key.clone()).collect();
    let mut added: Vec<&Entry> = entries
        .iter()
        .filter(|e| !pinned_keys.contains(&e.key()))
        .collect();
    added.sort_by_key(|e| (e.added_at_micros, e.key()));
    rows.extend(added.into_iter().map(|e| Row::of_entry(e, now_micros)));
    rows
}

// ---- why not ---------------------------------------------------------------

/// Why a watchlist request was not done, and what status says so.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    /// Not an entry that can be: unlisted, expired, delisted, malformed, a
    /// venue that takes no watchlist.
    Invalid(String),
    /// The venue's limit, or a pinned entry.
    Conflict(String),
    /// The bus, or a listing that is not current.
    Unavailable(String),
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let (status, error) = match self {
            Refusal::Invalid(e) => (StatusCode::UNPROCESSABLE_ENTITY, e),
            Refusal::Conflict(e) => (StatusCode::CONFLICT, e),
            Refusal::Unavailable(e) => (StatusCode::SERVICE_UNAVAILABLE, e),
        };
        (status, Json(serde_json::json!({ "error": error }))).into_response()
    }
}

// ---- deciding an add -------------------------------------------------------

/// What an add asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ask {
    /// A perpetual, by venue, dex and ticker.
    Perpetual {
        /// The venue.
        venue: String,
        /// Its dex, where not the main one.
        dex: Option<String>,
        /// The ticker.
        ticker: String,
    },
    /// An option, by its terms.
    Option {
        /// The venue.
        venue: String,
        /// The underlying.
        underlying: String,
        /// The expiry date, `YYYY-MM-DD`.
        expiry: String,
        /// The strike, a decimal string.
        strike: String,
        /// Call or put.
        right: Right,
    },
}

impl Ask {
    /// Read an add's body. **A strike must be a string**: a JSON number has
    /// already been through a binary float in somebody's encoder.
    pub fn parse(body: &serde_json::Value) -> Result<Ask, Refusal> {
        let text = |field: &str| -> Result<String, Refusal> {
            match &body[field] {
                serde_json::Value::String(s) if !s.is_empty() => Ok(s.clone()),
                serde_json::Value::Null => Err(Refusal::Invalid(format!("`{field}` is missing"))),
                _ => Err(Refusal::Invalid(format!("`{field}` must be a string"))),
            }
        };
        let venue = text("venue")?;
        if !VENUES.contains(&venue.as_str()) {
            return Err(Refusal::Invalid(format!(
                "{venue} does not take a watchlist; the venues that do are {}",
                VENUES.join(", ")
            )));
        }
        if body.get("underlying").is_some() {
            let right = match text("right")?.as_str() {
                "call" | "C" | "c" => Right::Call,
                "put" | "P" | "p" => Right::Put,
                other => {
                    return Err(Refusal::Invalid(format!(
                        "`right` is `call` or `put`, not {other:?}"
                    )));
                }
            };
            return Ok(Ask::Option {
                venue,
                underlying: text("underlying")?,
                expiry: text("expiry")?,
                strike: text("strike")?,
                right,
            });
        }
        let dex = match &body["dex"] {
            serde_json::Value::Null => None,
            serde_json::Value::String(s) if s.is_empty() || s == MAIN_DEX => None,
            serde_json::Value::String(s) => Some(s.clone()),
            _ => return Err(Refusal::Invalid("`dex` must be a string".into())),
        };
        Ok(Ask::Perpetual {
            venue,
            dex,
            ticker: text("ticker")?,
        })
    }

    /// The venue asked about.
    pub fn venue(&self) -> &str {
        match self {
            Ask::Perpetual { venue, .. } | Ask::Option { venue, .. } => venue,
        }
    }
}

/// **Decide an add from the venue's listings alone**: the entry it makes, or
/// why not. `listings` are the venue's, by part.
pub fn decide(
    ask: &Ask,
    listings: &BTreeMap<String, Listing>,
    client: &str,
    now_micros: i64,
) -> Result<Entry, Refusal> {
    if listings.is_empty() {
        return Err(Refusal::Unavailable(format!(
            "{}'s listing has not been read from its capture, so nothing can be checked",
            ask.venue()
        )));
    }
    match ask {
        Ask::Perpetual { venue, dex, ticker } => {
            let part = dex.clone().unwrap_or_else(|| MAIN_DEX.to_string());
            let Some(listing) = listings.get(&part) else {
                return Err(Refusal::Invalid(format!(
                    "{venue} lists nothing on dex {part} that is captured here"
                )));
            };
            current(listing, now_micros)?;
            let Some(listed) = listing.instruments.iter().find(|i| &i.ticker == ticker) else {
                return Err(Refusal::Invalid(format!(
                    "{ticker} is not listed by {venue} on dex {part}"
                )));
            };
            if !listed.active {
                return Err(Refusal::Invalid(format!("{ticker} is delisted by {venue}")));
            }
            Ok(Entry {
                venue: venue.clone(),
                dex: dex.clone(),
                ticker: ticker.clone(),
                venue_name: ticker.clone(),
                contract: Contract::Perpetual,
                added_at_micros: now_micros,
                added_by: client.to_string(),
            })
        }
        Ask::Option {
            venue,
            underlying,
            expiry,
            strike,
            right,
        } => {
            let date = compact_date(expiry).ok_or_else(|| {
                Refusal::Invalid(format!("`expiry` is a date, YYYY-MM-DD, not {expiry:?}"))
            })?;
            let name =
                galata_wire::watchlist::derive_option_name(underlying, &date, strike, *right)
                    .map_err(|e| Refusal::Invalid(e.to_string()))?;
            let Some(listing) = listings.get(underlying) else {
                return Err(Refusal::Invalid(format!(
                    "{venue} lists no options on {underlying}"
                )));
            };
            current(listing, now_micros)?;
            let Some(listed) = listing.instruments.iter().find(|i| i.name == name) else {
                let strikes: Vec<String> = strikes_on(listing, expiry)
                    .into_iter()
                    .map(|(strike, _, _)| strike)
                    .collect();
                return Err(Refusal::Invalid(if strikes.is_empty() {
                    format!("{venue} lists no {underlying} option expiring {expiry}")
                } else {
                    format!(
                        "{name} is not listed by {venue}; the strikes listed for {underlying} on \
                         {expiry} are {}",
                        strikes.join(", ")
                    )
                }));
            };
            let Contract::Option(terms) = &listed.contract else {
                return Err(Refusal::Invalid(format!("{name} is not an option")));
            };
            if terms.expiry_micros <= now_micros {
                return Err(Refusal::Invalid(format!("{name} has expired")));
            }
            if !listed.active {
                return Err(Refusal::Invalid(format!(
                    "{name} is listed by {venue} as inactive"
                )));
            }
            Ok(Entry {
                venue: venue.clone(),
                dex: None,
                ticker: name.clone(),
                venue_name: name,
                contract: Contract::Option(terms.clone()),
                added_at_micros: now_micros,
                added_by: client.to_string(),
            })
        }
    }
}

/// A listing older than twice its refresh is not current.
fn current(listing: &Listing, now_micros: i64) -> Result<(), Refusal> {
    if listing.is_stale(now_micros) {
        return Err(Refusal::Unavailable(format!(
            "{}'s listing of {} was read at {} and is not current",
            listing.venue,
            listing.part,
            galata_datawatch::calendar::date_of(listing.read_at_micros)
        )));
    }
    Ok(())
}

/// `2026-12-25` as `20261225`.
fn compact_date(date: &str) -> Option<String> {
    let parts: Vec<&str> = date.split('-').collect();
    match parts.as_slice() {
        [y, m, d]
            if y.len() == 4
                && m.len() == 2
                && d.len() == 2
                && date
                    .bytes()
                    .filter(|b| *b != b'-')
                    .all(|b| b.is_ascii_digit()) =>
        {
            Some(format!("{y}{m}{d}"))
        }
        _ => None,
    }
}

/// Every active strike on one expiry date, with the call's and put's names
/// where listed, in strike order.
fn strikes_on(listing: &Listing, expiry: &str) -> Vec<(String, Option<String>, Option<String>)> {
    let mut by_strike: BTreeMap<StrikeOrder, (String, Option<String>, Option<String>)> =
        BTreeMap::new();
    for listed in &listing.instruments {
        let Contract::Option(terms) = &listed.contract else {
            continue;
        };
        if !listed.active || galata_datawatch::calendar::date_of(terms.expiry_micros) != expiry {
            continue;
        }
        let slot = by_strike
            .entry(StrikeOrder::of(&terms.strike))
            .or_insert_with(|| (terms.strike.clone(), None, None));
        match terms.right {
            Right::Call => slot.1 = Some(listed.name.clone()),
            Right::Put => slot.2 = Some(listed.name.clone()),
        }
    }
    by_strike.into_values().collect()
}

/// A decimal strike's order, **compared digit by digit**: the whole part by
/// length then digits, then the fraction. No float is involved.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct StrikeOrder(usize, String, String);

impl StrikeOrder {
    fn of(strike: &str) -> StrikeOrder {
        let (whole, frac) = strike.split_once('.').unwrap_or((strike, ""));
        let whole = whole.trim_start_matches('0');
        StrikeOrder(whole.len(), whole.to_string(), frac.to_string())
    }
}

// ---- the bucket ------------------------------------------------------------

async fn bucket(markets: &Shared) -> Result<kv::Store, Refusal> {
    let client = markets
        .bus
        .clone()
        .ok_or_else(|| Refusal::Unavailable("galata-markets is not connected to the bus".into()))?;
    jetstream::new(client)
        .get_key_value(galata_broker::streams::WATCHLIST_BUCKET)
        .await
        .map_err(|e| Refusal::Unavailable(format!("the watchlist could not be read: {e}")))
}

/// Every entry the bucket holds. A value that is not an entry is left out.
async fn entries(store: &kv::Store) -> Result<Vec<Entry>, Refusal> {
    let unread = |e: &dyn std::fmt::Display| {
        Refusal::Unavailable(format!("the watchlist could not be read: {e}"))
    };
    let mut keys = store.keys().await.map_err(|e| unread(&e))?;
    let mut out = Vec::new();
    while let Some(key) = keys.next().await {
        let key = key.map_err(|e| unread(&e))?;
        if let Some(value) = store.get(&key).await.map_err(|e| unread(&e))?
            && let Ok(entry) = serde_json::from_slice::<Entry>(&value)
            && entry.key() == key
        {
            out.push(entry);
        }
    }
    Ok(out)
}

// ---- routes ----------------------------------------------------------------

/// The watchlist routes, the writes behind the watchlist grant.
pub fn routes(markets: Shared, grant: crate::access::WatchlistGrant) -> Router {
    let writes = Router::new()
        .route("/v1/watchlist", axum::routing::post(add_route))
        .route("/v1/watchlist/{venue}/{dex}/{name}", delete(remove_route))
        .layer(axum::middleware::from_fn_with_state(
            grant,
            crate::access::require_watchlist_grant,
        ));
    Router::new()
        .route("/v1/watchlist", get(list_route))
        .route("/v1/watchlist/live", get(live_route))
        .route("/v1/watchlist/candidates/{venue}", get(candidates_route))
        .route(
            "/v1/watchlist/candidates/{venue}/{underlying}",
            get(expiries_route),
        )
        .route(
            "/v1/watchlist/candidates/{venue}/{underlying}/{expiry}",
            get(strikes_route),
        )
        .merge(writes)
        .with_state(markets)
}

/// `GET /v1/watchlist`.
pub async fn list_route(State(markets): State<Shared>) -> Response {
    let now = crate::now_micros();
    let store = match bucket(&markets).await {
        Ok(store) => store,
        Err(refusal) => return refusal.into_response(),
    };
    match entries(&store).await {
        Ok(entries) => Json(serde_json::json!({
            "entries": rows(&markets.pinned, &entries, &markets.listings, now),
        }))
        .into_response(),
        Err(refusal) => refusal.into_response(),
    }
}

/// `POST /v1/watchlist`.
pub async fn add_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Json(body): Json<serde_json::Value>,
) -> Response {
    let now = crate::now_micros();
    let ask = match Ask::parse(&body) {
        Ok(ask) => ask,
        Err(refusal) => return refusal.into_response(),
    };
    match add(&markets, &ask, client, now).await {
        Ok(Added::Already(entry)) => already(&markets, &entry, now),
        Ok(Added::New(entry)) => (
            StatusCode::CREATED,
            Json(serde_json::json!({
                "already_watched": false,
                "entry": Row::of_entry(&entry, now),
            })),
        )
            .into_response(),
        Err(refusal) => refusal.into_response(),
    }
}

/// What an add came to.
#[derive(Debug, Clone, PartialEq)]
pub enum Added {
    /// It was watched already: pinned, or in the bucket.
    Already(Entry),
    /// It is watched now.
    New(Entry),
}

/// **Add an entry to the watchlist**, as `POST /v1/watchlist` does: decided
/// from the venue's listing, refused past the venue's limit, written to the
/// bucket. A paper order on an instrument nobody watches comes here too
/// (`add-paper-trading`), as the client `paper`.
pub async fn add(markets: &Shared, ask: &Ask, client: &str, now: i64) -> Result<Added, Refusal> {
    let entry = decide(ask, &markets.listings.of(ask.venue()), client, now)?;
    let key = entry.key();
    if markets.pinned.iter().any(|p| p.key() == key) {
        return Ok(Added::Already(entry));
    }
    let store = bucket(markets).await?;
    match store.get(&key).await {
        Ok(Some(value)) => {
            let held = serde_json::from_slice::<Entry>(&value).unwrap_or(entry);
            return Ok(Added::Already(held));
        }
        Ok(None) => {}
        Err(e) => {
            return Err(Refusal::Unavailable(format!(
                "the watchlist could not be read: {e}"
            )));
        }
    }
    if let Some(refusal) = over_limit(markets, &entry) {
        return Err(refusal);
    }
    let value = serde_json::to_vec(&entry)
        .map_err(|_| Refusal::Invalid("the entry could not be written".into()))?;
    // Kept on the host first: a change not recorded is not made
    // (`add-state-backup`).
    let seq = crate::state::before(
        markets,
        galata_broker::streams::WATCHLIST_BUCKET,
        &key,
        Some(&value),
        client,
    )
    .map_err(Refusal::Unavailable)?;
    if let Err(e) = store.put(&key, value.into()).await {
        crate::state::failed(
            markets,
            galata_broker::streams::WATCHLIST_BUCKET,
            &key,
            seq,
            client,
        );
        return Err(Refusal::Unavailable(format!(
            "the watchlist could not be written: {e}"
        )));
    }
    tracing::info!(key, client, "added to the watchlist");
    Ok(Added::New(entry))
}

fn already(markets: &Shared, entry: &Entry, now: i64) -> Response {
    let row = rows(
        &markets.pinned,
        std::slice::from_ref(entry),
        &markets.listings,
        now,
    )
    .into_iter()
    .find(|r| r.key == entry.key())
    .unwrap_or_else(|| Row::of_entry(entry, now));
    Json(serde_json::json!({ "already_watched": true, "entry": row })).into_response()
}

/// Whether an add would take the venue's capture past the venue's own limit,
/// as its capture last reported what it follows.
fn over_limit(markets: &Shared, entry: &Entry) -> Option<Refusal> {
    let status = markets.statuses.of(&entry.venue)?;
    let limit = status.subscription_limit?;
    let cost = status.subscriptions_per_instrument.unwrap_or(1).max(1);
    (status.subs_declared + cost > limit).then(|| {
        Refusal::Conflict(format!(
            "{} allows {limit} subscriptions and its capture follows {}; one more instrument \
             needs {cost}",
            entry.venue, status.subs_declared
        ))
    })
}

/// `DELETE /v1/watchlist/{venue}/{dex}/{name}`.
pub async fn remove_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, dex, name)): Path<(String, String, String)>,
) -> Response {
    let key = galata_wire::watchlist::key(&venue, (dex != MAIN_DEX).then_some(dex.as_str()), &name);
    if markets.pinned.iter().any(|p| p.key() == key) {
        return Refusal::Conflict(format!(
            "{key} is declared in the deployment's configuration and is removed only there"
        ))
        .into_response();
    }
    let store = match bucket(&markets).await {
        Ok(store) => store,
        Err(refusal) => return refusal.into_response(),
    };
    let held = match store.get(&key).await {
        Ok(held) => held.is_some(),
        Err(e) => {
            return Refusal::Unavailable(format!("the watchlist could not be read: {e}"))
                .into_response();
        }
    };
    if held && let Err(refusal) = held_by_the_book(&markets, &key).await {
        return refusal.into_response();
    }
    if held {
        let bucket = galata_broker::streams::WATCHLIST_BUCKET;
        let seq = match crate::state::before(&markets, bucket, &key, None, client) {
            Ok(seq) => seq,
            Err(e) => return Refusal::Unavailable(e).into_response(),
        };
        if let Err(e) = store.delete(&key).await {
            crate::state::failed(&markets, bucket, &key, seq, client);
            return Refusal::Unavailable(format!("the watchlist could not be written: {e}"))
                .into_response();
        }
        tracing::info!(key, client = &**client, "removed from the watchlist");
    }
    Json(serde_json::json!({ "removed": held, "key": key })).into_response()
}

/// **The watchlist key of an instrument an account holds or rests an order
/// in**: its dex where a row states one, else a Hyperliquid builder dex's
/// `dex:` prefix, else the main dex.
pub(crate) fn key_of(venue: &str, dex: Option<&str>, instrument: &str) -> String {
    let dex = dex.filter(|d| !d.is_empty() && *d != MAIN_DEX);
    let (dex, name) = match (dex, instrument.split_once(':')) {
        (Some(dex), Some((_, name))) => (Some(dex), name),
        (Some(dex), None) => (Some(dex), instrument),
        (None, Some((dex, name))) if venue == "hyperliquid" => (Some(dex), name),
        (None, _) => (None, instrument),
    };
    galata_wire::watchlist::key(venue, dex, name)
}

/// The keys the book holds a position in, from a book-risk measurement: its
/// perpetual and option legs with a non-zero amount. A spot balance is no
/// position in a perpetual of the same name.
pub(crate) fn positions_in(measurement: &serde_json::Value) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    for factor in measurement["breakdown"].as_array().into_iter().flatten() {
        for leg in factor["legs"].as_array().into_iter().flatten() {
            let held = matches!(leg["leg"].as_str(), Some("perp" | "option"))
                && leg["units"].as_f64().is_some_and(|u| u != 0.0);
            if let (true, Some(venue), Some(instrument)) =
                (held, leg["venue"].as_str(), leg["instrument"].as_str())
            {
                keys.insert(key_of(venue, None, instrument));
            }
        }
    }
    keys
}

/// The keys an account rests orders in, from its newest state
/// ([`crate::accounts`]' `now`): its `orders` set's rows.
pub(crate) fn orders_in(venue: &str, now: &serde_json::Value) -> BTreeSet<String> {
    now["kinds"]["orders"]["rows"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let ticker = row["ticker"].as_str()?;
            Some(key_of(venue, row["dex"].as_str(), ticker))
        })
        .collect()
}

/// **Whether the book holds what a remove would drop** (`watchlist-api`,
/// "Entries can be removed except pinned ones"): a live position in it on
/// any real account, by the newest book-risk measurement, or an order
/// resting in it, by each account's newest open orders. Either refuses as a
/// conflict, saying which; a book that cannot be read refuses as
/// unavailable, rather than a remove taken blind. Paper accounts are not
/// read (`add-telegram-app`, design D8).
async fn held_by_the_book(markets: &Shared, key: &str) -> Result<(), Refusal> {
    let measurement = crate::risk::newest_fresh(markets).await.map_err(|why| {
        Refusal::Unavailable(format!(
            "whether {key} is held cannot be told, so it is not removed: {why}"
        ))
    })?;
    if measurement.is_some_and(|m| positions_in(&m).contains(key)) {
        return Err(Refusal::Conflict(format!(
            "{key} has a live position: it is removed once the position is closed"
        )));
    }
    let accounts = crate::accounts::real_accounts(markets)
        .await
        .map_err(|why| {
            Refusal::Unavailable(format!(
                "whether orders rest in {key} cannot be told, so it is not removed: {why}"
            ))
        })?;
    for (venue, alias) in accounts {
        match crate::accounts::now(markets, &venue, &alias).await {
            Ok(now) if orders_in(&venue, &now).contains(key) => {
                return Err(Refusal::Conflict(format!(
                    "{key} has resting orders: it is removed once they are cancelled or filled"
                )));
            }
            Ok(_) | Err(crate::accounts::Refused::NotHeld { .. }) => {}
            Err(why) => {
                return Err(Refusal::Unavailable(format!(
                    "{venue}/{alias}'s open orders cannot be read, so {key} is not removed: {why}"
                )));
            }
        }
    }
    Ok(())
}

/// The `q` a candidates list is searched by.
#[derive(Debug, Deserialize)]
pub struct Search {
    /// Part of a ticker, in any case.
    #[serde(default)]
    pub q: Option<String>,
}

pub(crate) async fn watched_keys(markets: &Shared) -> BTreeSet<String> {
    let mut keys: BTreeSet<String> = markets.pinned.iter().map(Pinned::key).collect();
    if let Ok(store) = bucket(markets).await
        && let Ok(held) = entries(&store).await
    {
        keys.extend(held.iter().map(Entry::key));
    }
    keys
}

/// `GET /v1/watchlist/candidates/{venue}?q=`: a perpetual venue's perpetuals
/// by dex, or an options venue's underlyings.
pub async fn candidates_route(
    State(markets): State<Shared>,
    Path(venue): Path<String>,
    Query(search): Query<Search>,
) -> Response {
    if !VENUES.contains(&venue.as_str()) {
        return Refusal::Invalid(format!("{venue} does not take a watchlist")).into_response();
    }
    let listings = markets.listings.of(&venue);
    if listings.is_empty() {
        return Refusal::Unavailable(format!("{venue}'s listing has not been read"))
            .into_response();
    }
    let q = search.q.unwrap_or_default().to_uppercase();
    let watched = watched_keys(&markets).await;
    if venue == OPTIONS_VENUE {
        // Its perpetuals' listing, under `main`, is no underlying
        // (`add-derive-algo-execution`): they are offered beside them.
        let underlyings: Vec<serde_json::Value> = listings
            .values()
            .filter(|l| l.part != MAIN_DEX && l.part.to_uppercase().contains(&q))
            .map(|l| {
                serde_json::json!({
                    "underlying": l.part,
                    "options": l.instruments.iter().filter(|i| i.active).count(),
                    "read_at_micros": l.read_at_micros,
                })
            })
            .collect();
        let perpetuals = perpetuals_of(
            &venue,
            listings.values().filter(|l| l.part == MAIN_DEX),
            &q,
            &watched,
        );
        return Json(serde_json::json!({
            "underlyings": underlyings,
            "perpetuals": perpetuals,
        }))
        .into_response();
    }
    let perpetuals = perpetuals_of(&venue, listings.values(), &q, &watched);
    Json(serde_json::json!({ "perpetuals": perpetuals })).into_response()
}

/// **The perpetuals of `listings` a search finds**, each with its dex and
/// whether it is watched.
fn perpetuals_of<'a>(
    venue: &str,
    listings: impl Iterator<Item = &'a Listing>,
    q: &str,
    watched: &std::collections::BTreeSet<String>,
) -> Vec<serde_json::Value> {
    listings
        .flat_map(|l| l.instruments.iter().map(move |i| (l, i)))
        .filter(|(_, i)| i.ticker.to_uppercase().contains(q))
        .map(|(l, i)| {
            let key = galata_wire::watchlist::key(venue, l.dex.as_deref(), &i.ticker);
            serde_json::json!({
                "dex": l.dex,
                "ticker": i.ticker,
                "name": i.name,
                "active": i.active,
                "watched": watched.contains(&key),
            })
        })
        .collect()
}

/// `GET /v1/watchlist/candidates/{venue}/{underlying}`: its expiries.
pub async fn expiries_route(
    State(markets): State<Shared>,
    Path((venue, underlying)): Path<(String, String)>,
) -> Response {
    let Some(listing) = markets.listings.of(&venue).remove(&underlying) else {
        return Refusal::Invalid(format!("{venue} lists no options on {underlying}"))
            .into_response();
    };
    let mut expiries: BTreeMap<i64, String> = BTreeMap::new();
    for listed in listing.instruments.iter().filter(|i| i.active) {
        if let Contract::Option(terms) = &listed.contract {
            expiries.insert(
                terms.expiry_micros,
                galata_datawatch::calendar::date_of(terms.expiry_micros),
            );
        }
    }
    let expiries: Vec<serde_json::Value> = expiries
        .into_iter()
        .map(|(micros, date)| serde_json::json!({ "date": date, "expiry_micros": micros }))
        .collect();
    Json(serde_json::json!({ "underlying": underlying, "expiries": expiries })).into_response()
}

/// `GET /v1/watchlist/candidates/{venue}/{underlying}/{expiry}`: its strikes,
/// each with the call and put listed, each marked watched or not.
pub async fn strikes_route(
    State(markets): State<Shared>,
    Path((venue, underlying, expiry)): Path<(String, String, String)>,
) -> Response {
    let Some(listing) = markets.listings.of(&venue).remove(&underlying) else {
        return Refusal::Invalid(format!("{venue} lists no options on {underlying}"))
            .into_response();
    };
    let watched = watched_keys(&markets).await;
    let side = |name: Option<String>| {
        name.map(|name| {
            let watched = watched.contains(&galata_wire::watchlist::key(&venue, None, &name));
            serde_json::json!({ "name": name, "watched": watched })
        })
    };
    let strikes: Vec<serde_json::Value> = strikes_on(&listing, &expiry)
        .into_iter()
        .map(|(strike, call, put)| {
            serde_json::json!({ "strike": strike, "call": side(call), "put": side(put) })
        })
        .collect();
    Json(serde_json::json!({
        "underlying": underlying,
        "expiry": expiry,
        "strikes": strikes,
    }))
    .into_response()
}

/// `GET /v1/watchlist/live`: the whole list as `event: snapshot`, then each
/// change as `event: add` (a row) or `event: remove` (its key).
///
/// The watch of changes starts **before** the snapshot is read, so nothing
/// made between the two is missed; a change in both is sent twice, and a
/// client applies an add or a remove it already has as nothing.
pub async fn live_route(State(markets): State<Shared>) -> Response {
    let store = match bucket(&markets).await {
        Ok(store) => store,
        Err(refusal) => return refusal.into_response(),
    };
    let changes = match store.watch(">").await {
        Ok(watch) => watch,
        Err(e) => {
            return Refusal::Unavailable(format!("the watchlist could not be watched: {e}"))
                .into_response();
        }
    };
    let held = match entries(&store).await {
        Ok(held) => held,
        Err(refusal) => return refusal.into_response(),
    };
    let snapshot = rows(
        &markets.pinned,
        &held,
        &markets.listings,
        crate::now_micros(),
    );
    let first = futures_util::stream::once(async move {
        Ok::<_, Infallible>(
            SseEvent::default()
                .event("snapshot")
                .data(serde_json::json!({ "entries": snapshot }).to_string()),
        )
    });
    let pinned: BTreeSet<String> = markets.pinned.iter().map(Pinned::key).collect();
    let rest = changes.filter_map(move |change| {
        let pinned = pinned.clone();
        async move {
            let change = change.ok()?;
            if pinned.contains(&change.key) {
                return None;
            }
            Some(Ok::<_, Infallible>(match change.operation {
                kv::Operation::Put => {
                    let entry = serde_json::from_slice::<Entry>(&change.value).ok()?;
                    SseEvent::default().event("add").data(
                        serde_json::to_string(&Row::of_entry(&entry, crate::now_micros())).ok()?,
                    )
                }
                kv::Operation::Delete | kv::Operation::Purge => SseEvent::default()
                    .event("remove")
                    .data(serde_json::json!({ "key": change.key }).to_string()),
            }))
        }
    });
    Sse::new(first.chain(rest))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

#[cfg(test)]
mod tests;
