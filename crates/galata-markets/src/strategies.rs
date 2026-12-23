//! **Strategy attribution and its drill-down** (`add-strategy-attribution`,
//! `attribute-real-accounts`).
//!
//! ```text
//!   GET    /v1/strategies/{venue}/{alias}[?epoch&period]                   strategies, with totals
//!   GET    /v1/strategies/{venue}/{alias}/{strategy}[?epoch&period]        its instruments
//!   GET    /v1/strategies/{venue}/{alias}/{strategy}/fills[?ticker&from&to&epoch]
//!   GET    /v1/strategies/{venue}/{alias}/bookings[?epoch]                 by bookings, beside today's
//!   GET    /v1/strategies/{venue}/{alias}/orders/{order_id}/history        its label's changes
//!   PUT    /v1/strategies/{venue}/{alias}/orders/{order_id}   {strategy}   move one order
//!   DELETE /v1/strategies/{venue}/{alias}/orders/{order_id}                clear its override
//!   PUT    /v1/strategies/{venue}/{alias}/client-ids/{client_id} {strategy} set by client id
//!   DELETE /v1/strategies/{venue}/{alias}/client-ids/{client_id}
//!   PUT    /v1/strategies/{venue}/{alias}/openings/{ticker}   {strategy}   move an opening holding
//!   DELETE /v1/strategies/{venue}/{alias}/openings/{ticker}                back to `opening`
//!   GET    /v1/strategies/{venue}/{alias}/openings/{ticker}/history
//!   POST   /v1/strategies/{venue}/{alias}/move    {order_ids, strategy}    move several
//!   POST   /v1/strategies/{venue}/{alias}/rename  {from, to}               rename
//!   PUT    /v1/strategies/{venue}/{alias}/{strategy}/pnl-from {at?, marks?} PnL from then
//!   DELETE /v1/strategies/{venue}/{alias}/{strategy}/pnl-from              back to its history
//!   GET    /v1/strategies/{venue}/{alias}/{strategy}/pnl-from/history
//! ```
//!
//! **A strategy's PnL start** (`strategy-pnl-start`): from it on, a strategy's
//! PnL is what it made after it. What it realised, paid and received before
//! is dropped, and each position it held then is entered at its price then,
//! so its PnL is zero at the start. Positions, fills and execution are
//! untouched; `?lifetime=true` reads the whole history as before.
//!
//! **A strategy is a label, never part of execution**: an order's strategy is
//! its override in the `STRATEGIES` bucket, by its venue order id, else by the
//! client id it was placed with, else the strategy it was placed with (its
//! order updates' `strategy`), else its venue's name. Moving an order changes
//! no fill, position or cash; it changes only how the account's executions
//! are grouped here.
//!
//! **The fold** runs over a paper account's epoch, or a real account's whole
//! history, in time order, each strategy holding its own position per
//! instrument by its own average cost. A funding payment on a net position is
//! split by each strategy's signed share of it; an option's settlement closes
//! each strategy's own position at the settlement price. Totals, fees, funding
//! and positions reconcile with the account's; realised and unrealised are
//! each strategy's own split. A period's realised PnL, fees and funding are
//! the books at its end less the books at its start, so a period never
//! changes how an average cost is reached.
//!
//! **On an algo account, an instrument one algo trades is that algo's**
//! (`resync-algo-to-venue`): an order no algo placed, and an opening holding,
//! in an instrument exactly one algo of the account has in its scope, are
//! under that algo's strategy, whatever an override says, and are moved no
//! more than its own orders are. galata-exec's strategy window gives those
//! fills to the same algo ([`galata_wire::ownership`]), so position and PnL
//! by strategy agree between the two.
//!
//! **A real account's opening holding** is what its fills do not explain:
//! each instrument's position now less every fill since the history began,
//! held from that start under `opening` until it is moved, as a whole.
//!
//! Reads need the account grant, and the paper grant for a paper account;
//! writes need [`STRATEGY_CLIENTS`]; a PnL start needs [`PNL_START_CLIENTS`],
//! which `mcp` is granted as well.

// A refusal is the answer here, as in `paper`: built once, returned once.
#![allow(clippy::result_large_err)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use async_nats::jetstream::{self, kv};
use axum::extract::{Path, Query, Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use futures_util::StreamExt;
use galata_broker::streams::{ACCOUNT_STREAM, STRATEGIES_BUCKET, STRATEGIES_STREAM};
use galata_wire::{Event, Kind, Num};
use serde::Deserialize;
use serde_json::{Value, json};

pub mod booked;

use crate::Shared;
use crate::access::{
    AccountGrant, Client, PNL_START_CLIENTS, STRATEGY_CLIENTS, require_account_grant,
};
use crate::accounts::{self, PAPER, Refused, Row};
use galata_book::accounting::{Ledger, Split, money, split_by_signed_share};
use galata_book::assets::{Assets, Kind as AssetKind};
use galata_book::holdings;
pub use galata_book::spot::{spot_asset, spot_instrument};
use galata_quant::valuation as qv;

/// How a strategy holds an instrument, as the drill-down states it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Leg {
    /// A spot balance or collateral.
    Spot,
    /// A perpetual.
    Perp,
    /// An option, by its delta.
    Options,
}

/// How an instrument is held, by its name: an option's, else a perpetual's
/// (galata-book's option name).
fn leg_of(ticker: &str) -> Leg {
    if holdings::is_option_name(ticker) {
        Leg::Options
    } else {
        Leg::Perp
    }
}

/// Where funding paid with no net position is shown (design D3): no
/// strategy holds the position it was paid on.
pub const UNATTRIBUTED: &str = "unattributed";

/// Words the routes use where a strategy's name would go: never a name.
const RESERVED: [&str; 6] = [
    "orders",
    "move",
    "rename",
    "openings",
    "client-ids",
    "bookings",
];

/// The strategy an opening holding is under until it is moved: cleared, it
/// returns here, so nothing is moved *to* it.
pub const OPENING: &str = "opening";

/// How a synthetic opening fill names its order: never a venue's order id,
/// which is a token and holds no `:`.
const OPENING_ORDER: &str = "opening:";

/// A mark older than this is stale: its unrealised PnL is not stated.
const FRESH_MICROS: i64 = 60_000_000;

// ---- routes ------------------------------------------------------------------

/// The routes: reads behind the account grant, writes behind the strategy
/// grant as well.
pub fn routes(markets: Shared, grant: AccountGrant) -> Router {
    let writes = Router::new()
        .route(
            "/v1/strategies/{venue}/{alias}/orders/{order_id}",
            axum::routing::put(move_route).delete(clear_route),
        )
        .route(
            "/v1/strategies/{venue}/{alias}/client-ids/{client_id}",
            axum::routing::put(client_id_route).delete(clear_client_id_route),
        )
        .route(
            "/v1/strategies/{venue}/{alias}/openings/{ticker}",
            axum::routing::put(move_opening_route).delete(clear_opening_route),
        )
        .route("/v1/strategies/{venue}/{alias}/move", post(move_many_route))
        .route("/v1/strategies/{venue}/{alias}/rename", post(rename_route))
        .layer(axum::middleware::from_fn(require_strategy_grant));
    let starts = Router::new()
        .route(
            "/v1/strategies/{venue}/{alias}/{strategy}/pnl-from",
            axum::routing::put(set_start_route).delete(clear_start_route),
        )
        .layer(axum::middleware::from_fn(require_start_grant));
    Router::new()
        // Rolling PnL over the real book (add-telegram-app, rolling-pnl),
        // behind the account grant as every route here is.
        .route("/v1/pnl/rolling", get(rolling_route))
        .route("/v1/strategies/{venue}/{alias}", get(list_route))
        .route(
            "/v1/strategies/{venue}/{alias}/bookings",
            get(booked::compare_route),
        )
        .route(
            "/v1/strategies/{venue}/{alias}/orders/{order_id}/history",
            get(history_route),
        )
        .route(
            "/v1/strategies/{venue}/{alias}/openings/{ticker}/history",
            get(opening_history_route),
        )
        .route(
            "/v1/strategies/{venue}/{alias}/{strategy}",
            get(strategy_route),
        )
        .route(
            "/v1/strategies/{venue}/{alias}/{strategy}/fills",
            get(fills_route),
        )
        .route(
            "/v1/strategies/{venue}/{alias}/{strategy}/pnl-from/history",
            get(start_history_route),
        )
        .merge(writes)
        .merge(starts)
        .layer(axum::middleware::from_fn_with_state(
            grant,
            require_account_grant,
        ))
        .with_state(markets)
}

/// The layer on the writes: a client not granted them is refused, and
/// nothing is stored.
pub async fn require_strategy_grant(request: Request, next: Next) -> Response {
    match request.extensions().get::<Client>() {
        Some(client) if crate::access::granted(&STRATEGY_CLIENTS, client) => {
            next.run(request).await
        }
        _ => refuse(
            StatusCode::FORBIDDEN,
            "this client is not granted strategy writes".into(),
        ),
    }
}

/// The layer on a PnL start's writes: a client not granted them is refused,
/// and nothing is stored.
pub async fn require_start_grant(request: Request, next: Next) -> Response {
    match request.extensions().get::<Client>() {
        Some(client) if crate::access::granted(&PNL_START_CLIENTS, client) => {
            next.run(request).await
        }
        _ => refuse(
            StatusCode::FORBIDDEN,
            "this client is not granted a strategy's PnL start".into(),
        ),
    }
}

fn refuse(status: StatusCode, error: String) -> Response {
    (status, Json(json!({ "error": error }))).into_response()
}

fn invalid(error: impl Into<String>) -> Response {
    refuse(StatusCode::UNPROCESSABLE_ENTITY, error.into())
}

/// The account, if this client may have it attributed: any real account it
/// is granted account data on (the layer before this checks that), and a
/// paper account only where it is granted paper data as well. A paper
/// account the client does not see does not exist.
fn attributed(markets: &Shared, client: &str, venue: &str, alias: &str) -> Result<(), Response> {
    if venue == PAPER && !accounts::sees_paper(markets, client) {
        return Err(Refused::NotHeld {
            venue: venue.into(),
            alias: alias.into(),
        }
        .into_response());
    }
    token("the venue", venue)?;
    token("the alias", alias)
}

/// A client id in its venue's form (design D1): Hyperliquid's `cloid` is
/// `0x` and 32 hex digits; any other venue's, a token.
fn client_id(venue: &str, value: &str) -> Result<(), Response> {
    if venue == "hyperliquid" {
        let ok = value.len() == 34
            && value.starts_with("0x")
            && value[2..].chars().all(|c| c.is_ascii_hexdigit());
        if !ok {
            return Err(invalid(format!(
                "{value:?} is not Hyperliquid's client id form: 0x and 32 hex digits"
            )));
        }
        return Ok(());
    }
    token("the client id", value)
}

fn token(what: &str, value: &str) -> Result<(), Response> {
    let ok = !value.is_empty()
        && value.len() <= 64
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if ok {
        Ok(())
    } else {
        Err(invalid(format!(
            "{what} {value:?} is not a token: letters, digits, '-' and '_', at most 64"
        )))
    }
}

fn strategy_name(value: &str) -> Result<(), Response> {
    token("the strategy", value)?;
    if RESERVED.contains(&value) || value == UNATTRIBUTED || value == OPENING {
        return Err(invalid(format!(
            "{value:?} is a word the routes use, not a strategy"
        )));
    }
    not_a_clients_name(value)
}

/// **`client-<name>` is no strategy's name** (`add-exec-shared-accounts`,
/// design D10): galata-exec publishes what became of a client's own orders
/// under it, on the strategy window. Refused wherever a strategy is named.
pub(crate) fn not_a_clients_name(value: &str) -> Result<(), Response> {
    if galata_wire::client_id::is_window_name(value) {
        return Err(invalid(format!(
            "{value:?} is reserved for a client's own orders, not a strategy's name"
        )));
    }
    Ok(())
}

/// **The strategy a client order names** (`shared-account-orders`, "A client
/// order names its strategy"): a strategy's name, and none an algo's record
/// holds, whose book is its own orders alone. The refusal names the algo.
pub(crate) fn client_strategy(markets: &Shared, strategy: &str) -> Result<(), Response> {
    strategy_name(strategy)?;
    match markets
        .algos
        .all()
        .into_iter()
        .find(|(_, record)| record.strategy == strategy)
    {
        Some((algo, _)) => Err(refuse(
            StatusCode::CONFLICT,
            format!("{strategy} is algo {algo}'s strategy: a client order names another"),
        )),
        None => Ok(()),
    }
}

/// **Store a client order's strategy by its venue client id**, before its
/// command is published (design D8): an order whose answer is lost is still
/// attributed, as an order the desk named is. The client's own id is kept
/// beside it, since the venue's is a hash of it.
pub(crate) async fn name_client_order(
    markets: &Shared,
    venue: &str,
    alias: &str,
    cloid: &str,
    client_order_id: &str,
    strategy: &str,
    by: &str,
) -> Result<(), Response> {
    let store = bucket(markets).await?;
    let value = Override {
        strategy: Some(strategy.to_string()),
        from: venue.to_string(),
        by: by.to_string(),
        at: crate::now_micros(),
        client_order_id: Some(client_order_id.to_string()),
    };
    store_value(markets, &store, &client_key(venue, alias, cloid), &value)
        .await
        .map_err(|e| refuse(StatusCode::SERVICE_UNAVAILABLE, format!("not placed: {e}")))
}

/// The client's own id of each of these venue client ids, where the bucket
/// still holds the entry its placement stored.
pub(crate) async fn client_order_ids(
    markets: &Shared,
    venue: &str,
    alias: &str,
    cloids: &[String],
) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let Ok(store) = bucket(markets).await else {
        return out;
    };
    for cloid in cloids {
        if let Ok(Some(bytes)) = store.get(client_key(venue, alias, cloid)).await
            && let Ok(held) = serde_json::from_slice::<Override>(&bytes)
            && let Some(id) = held.client_order_id
        {
            out.insert(cloid.clone(), id);
        }
    }
    out
}

// ---- the labels --------------------------------------------------------------

/// One override, as the bucket keeps it.
#[derive(Debug, Clone, PartialEq, serde::Serialize, Deserialize)]
pub struct Override {
    /// The strategy now; `None` on the marker a clear leaves.
    pub strategy: Option<String>,
    /// The strategy before it.
    pub from: String,
    /// The client that made it.
    pub by: String,
    /// When.
    pub at: i64,
    /// The `client_order_id` a granted client placed it under
    /// (`shared-account-orders`): the venue client id the key names is a hash
    /// of it, and this is what the client amends and cancels it by.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<String>,
}

/// An order's key in the bucket.
pub fn key(venue: &str, alias: &str, order_id: &str) -> String {
    format!("{venue}.{alias}.{order_id}")
}

/// The key of an override by client id (design D1).
pub fn client_key(venue: &str, alias: &str, client_id: &str) -> String {
    format!("{venue}.{alias}.cid.{client_id}")
}

/// The key of an opening holding's override (design D3), its ticker escaped.
pub fn opening_key(venue: &str, alias: &str, ticker: &str) -> String {
    format!("{venue}.{alias}.opening.{}", escape(ticker))
}

/// The key of a strategy's PnL start (`strategy-pnl-start`).
pub fn pnl_from_key(venue: &str, alias: &str, strategy: &str) -> String {
    format!("{venue}.{alias}.pnl-from.{strategy}")
}

/// **A strategy's PnL start, as the bucket keeps it** (`strategy-pnl-start`):
/// from `at` on, its PnL is what it made after `at`, each instrument it held
/// then entered at its price then. A clear leaves the marker with no `at`.
#[derive(Debug, Clone, PartialEq, serde::Serialize, Deserialize)]
pub struct PnlStart {
    /// From when, in micros; `None` on the marker a clear leaves.
    pub at: Option<i64>,
    /// Each instrument the strategy held at `at`, and its price then, a
    /// decimal string.
    #[serde(default)]
    pub marks: BTreeMap<String, String>,
    /// Where each price came from: `live`, `tape` or `given`.
    #[serde(default)]
    pub sources: BTreeMap<String, String>,
    /// The start before this one, where there was one.
    pub before: Option<i64>,
    /// The client that set it.
    pub by: String,
    /// When it was set.
    pub set_at: i64,
}

/// A strategy's PnL start as the fold applies it: when, and the price each
/// instrument held then is entered at.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Start {
    /// In micros: events at or after it count.
    pub at: i64,
    /// By instrument.
    pub marks: BTreeMap<String, Num>,
}

impl Start {
    fn of(held: &PnlStart) -> Option<Start> {
        Some(Start {
            at: held.at?,
            marks: held
                .marks
                .iter()
                .filter_map(|(t, m)| Num::from_str(m).ok().map(|m| (t.clone(), m)))
                .collect(),
        })
    }
}

/// **A ticker as a key's last token**: the bucket's keys hold only
/// `[-/_=.A-Za-z0-9]`, and tickers hold `:` (`xyz:TSLA`) and `@` (`@107`).
/// Every byte outside `[A-Za-z0-9_-]` is written `=XX`, so it reads back.
pub fn escape(ticker: &str) -> String {
    let mut out = String::new();
    for b in ticker.bytes() {
        if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' {
            out.push(b as char);
        } else {
            out.push_str(&format!("={b:02X}"));
        }
    }
    out
}

/// [`escape`] undone; `None` where it is not one.
pub fn unescape(escaped: &str) -> Option<String> {
    let bytes = escaped.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'=' {
            let hex = escaped.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// **An account's overrides**, by the form each names what it moves.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Labels {
    /// By venue order id.
    pub orders: BTreeMap<String, String>,
    /// By the client id an order was placed with.
    pub client_ids: BTreeMap<String, String>,
    /// By the instrument of an opening holding.
    pub openings: BTreeMap<String, String>,
    /// Each strategy's PnL start, where one is set (`strategy-pnl-start`).
    pub starts: BTreeMap<String, Start>,
}

impl Labels {
    /// **Every order's override, by order id** (design D1): its own, else its
    /// client id's. `client_of` is each order's client id.
    pub fn by_order(&self, client_of: &BTreeMap<String, String>) -> BTreeMap<String, String> {
        let mut held = self.orders.clone();
        for (order_id, client) in client_of {
            if !held.contains_key(order_id)
                && let Some(strategy) = self.client_ids.get(client)
            {
                held.insert(order_id.clone(), strategy.clone());
            }
        }
        held
    }

    /// An opening holding's strategy.
    pub fn opening(&self, ticker: &str) -> String {
        self.openings
            .get(ticker)
            .cloned()
            .unwrap_or_else(|| OPENING.to_string())
    }
}

/// **Each TWAP galata started on `venue`/`alias` and its strategy**, by the
/// venue's TWAP id (`twap-orders`, design D2), as galata-exec recorded it. A
/// slice's fill bears no client id, so this is how it is attributed. Empty
/// where the records cannot be read: the slices then fall to the venue's
/// name, as any order with no strategy does, and a warning says why.
pub(crate) async fn twap_strategies(
    markets: &Shared,
    venue: &str,
    alias: &str,
) -> BTreeMap<u64, String> {
    use futures_util::StreamExt;
    let read = async {
        let bus = markets.bus.clone().ok_or("not connected to the bus")?;
        let kv = jetstream::new(bus)
            .get_key_value(galata_broker::streams::EXEC_TWAPS_BUCKET)
            .await
            .map_err(|e| e.to_string())?;
        let prefix = format!("{venue}.{alias}.");
        let mut keys = kv.keys().await.map_err(|e| e.to_string())?;
        let mut out = BTreeMap::new();
        while let Some(key) = keys.next().await {
            let key = key.map_err(|e| e.to_string())?;
            if !key.starts_with(&prefix) {
                continue;
            }
            if let Ok(Some(value)) = kv.get(&key).await
                && let Ok(record) = serde_json::from_slice::<galata_wire::exec::TwapRecord>(&value)
            {
                out.insert(record.twap_id, record.strategy);
            }
        }
        Ok::<_, String>(out)
    };
    match read.await {
        Ok(out) => out,
        Err(why) => {
            tracing::warn!(venue, alias, why, "the TWAP records could not be read");
            BTreeMap::new()
        }
    }
}

/// **A slice of a recorded TWAP is placed under its TWAP's strategy**
/// (`strategy-attribution`): below an override and a strategy it was placed
/// with, above the venue's name. `twaps` by TWAP id.
pub(crate) fn place_twap_slices(
    fills: &[Row],
    twaps: &BTreeMap<u64, String>,
    placed: &mut BTreeMap<String, String>,
) {
    for row in fills {
        let (Some(order_id), Some(twap_id)) = (
            text(row, "order_id"),
            row.get("twap_id").and_then(Value::as_u64),
        ) else {
            continue;
        };
        if let Some(strategy) = twaps.get(&twap_id) {
            placed
                .entry(order_id.to_string())
                .or_insert_with(|| strategy.clone());
        }
    }
}

async fn bucket(markets: &Shared) -> Result<kv::Store, Response> {
    let bus = markets.bus.clone().ok_or_else(|| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "galata-markets is not connected to the bus".into(),
        )
    })?;
    jetstream::new(bus)
        .get_key_value(STRATEGIES_BUCKET)
        .await
        .map_err(|e| {
            refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("the strategies bucket: {e}"),
            )
        })
}

/// Every override the account has, by the form it names what it moves.
async fn overrides(store: &kv::Store, venue: &str, alias: &str) -> Result<Labels, Response> {
    let prefix = format!("{venue}.{alias}.");
    let unavailable = |e: String| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the strategies bucket: {e}"),
        )
    };
    let mut keys = store.keys().await.map_err(|e| unavailable(e.to_string()))?;
    let mut held = Labels::default();
    while let Some(key) = keys.next().await {
        let key = key.map_err(|e| unavailable(e.to_string()))?;
        let Some(rest) = key.strip_prefix(&prefix) else {
            continue;
        };
        let Some(value) = store
            .get(&key)
            .await
            .map_err(|e| unavailable(e.to_string()))?
        else {
            continue;
        };
        if let Some(strategy) = rest.strip_prefix("pnl-from.") {
            if let Some(start) = serde_json::from_slice::<PnlStart>(&value)
                .ok()
                .as_ref()
                .and_then(Start::of)
            {
                held.starts.insert(strategy.to_string(), start);
            }
            continue;
        }
        let Some(strategy) = serde_json::from_slice::<Override>(&value)
            .ok()
            .and_then(|o| o.strategy)
        else {
            continue;
        };
        if let Some(client) = rest.strip_prefix("cid.") {
            held.client_ids.insert(client.to_string(), strategy);
        } else if let Some(ticker) = rest.strip_prefix("opening.").and_then(unescape) {
            held.openings.insert(ticker, strategy);
        } else if !rest.contains('.') {
            held.orders.insert(rest.to_string(), strategy);
        }
    }
    Ok(held)
}

/// **An order's strategy** (design D2): its override, else the strategy it
/// was placed with, else its venue's name. A paper order always carries the
/// strategy it was placed with; the venue is what a real order falls to.
pub fn effective(
    order_id: &str,
    overrides: &BTreeMap<String, String>,
    placed: &BTreeMap<String, String>,
    venue: &str,
) -> String {
    overrides
        .get(order_id)
        .or_else(|| placed.get(order_id))
        .cloned()
        .unwrap_or_else(|| venue.to_string())
}

// ---- the account's rows --------------------------------------------------------

fn time_of(row: &Row) -> i64 {
    row.get("at_micros")
        .and_then(Value::as_i64)
        .or_else(|| row.get("recv_micros").and_then(Value::as_i64))
        .unwrap_or_default()
}

fn num(row: &Row, field: &str) -> Num {
    row.get(field)
        .and_then(Value::as_str)
        .and_then(|s| Num::from_str(s).ok())
        .unwrap_or(Num::ZERO)
}

fn text<'a>(row: &'a Row, field: &str) -> Option<&'a str> {
    row.get(field)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

fn ticker_of(row: &Row) -> String {
    text(row, "ticker")
        .or_else(|| text(row, "market"))
        .unwrap_or_default()
        .to_string()
}

/// One epoch of an account: its number and span.
#[derive(Debug, Clone, Copy)]
struct Span {
    number: u32,
    from: i64,
    to: i64,
}

/// One epoch's order updates, fills and funding.
struct Epoch {
    updates: Vec<Row>,
    fills: Vec<Row>,
    funding: Vec<Row>,
}

async fn span(markets: &Shared, alias: &str, asked: Option<u32>) -> Result<Span, Response> {
    let starts = accounts::epochs(markets, alias)
        .await
        .map_err(IntoResponse::into_response)?;
    if starts.is_empty() {
        return Err(Refused::NotHeld {
            venue: PAPER.into(),
            alias: alias.into(),
        }
        .into_response());
    }
    let number = asked.unwrap_or(starts.len() as u32);
    let Some(from) = usize::try_from(number)
        .ok()
        .filter(|n| (1..=starts.len()).contains(n))
        .map(|n| starts[n - 1])
    else {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            format!(
                "{alias} has epochs 1 to {}; there is no epoch {number}",
                starts.len()
            ),
        ));
    };
    let to = starts.get(number as usize).copied().unwrap_or(i64::MAX);
    Ok(Span { number, from, to })
}

async fn epoch(markets: &Shared, alias: &str, span: Span) -> Result<Epoch, Response> {
    let read = |kind| accounts::rows_between(markets, PAPER, alias, kind, (span.from, span.to));
    Ok(Epoch {
        updates: read(Kind::OrderUpdates)
            .await
            .map_err(IntoResponse::into_response)?
            .rows,
        fills: read(Kind::Fills)
            .await
            .map_err(IntoResponse::into_response)?
            .rows,
        funding: read(Kind::FundingPayments)
            .await
            .map_err(IntoResponse::into_response)?
            .rows,
    })
}

/// Each order's client id, from its updates.
fn client_ids(updates: &[Row]) -> BTreeMap<String, String> {
    let mut held = BTreeMap::new();
    for row in updates {
        if let (Some(id), Some(client)) = (text(row, "order_id"), text(row, "client_id")) {
            held.entry(id.to_string())
                .or_insert_with(|| client.to_string());
        }
    }
    held
}

/// **Each order an algo placed on a real account**, by order id: the algo and
/// the strategy its client id decodes to. None on a paper account, whose
/// orders carry the strategy they were placed with.
async fn algo_orders(
    markets: &Shared,
    venue: &str,
    client_of: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, (String, String)>, Response> {
    let marked = |cid: &String| galata_wire::algo_id::AlgoId::decode(cid).is_some();
    if venue == crate::accounts::PAPER || !client_of.values().any(marked) {
        return Ok(BTreeMap::new());
    }
    let numbers = crate::algos::numbers(markets).await?;
    Ok(client_of
        .iter()
        .filter_map(|(order_id, cid)| numbers.of(cid).map(|held| (order_id.clone(), held)))
        .collect())
}

/// **Each ticker one algo owns on a real account**, with its algo and
/// strategy, from the registry as it stands (`resync-algo-to-venue`). None
/// on a paper account: every paper order carries its strategy.
fn owned_on(markets: &Shared, venue: &str, alias: &str) -> BTreeMap<String, (String, String)> {
    if venue == crate::accounts::PAPER {
        return BTreeMap::new();
    }
    let records = markets.algos.all();
    let owned = galata_wire::ownership::owned(
        records.values().map(|r| galata_wire::ownership::Algo {
            strategy: &r.strategy,
            venue: &r.venue,
            alias: &r.alias,
            scope: r
                .scope
                .iter()
                .map(|e| (e.venue.as_str(), e.ticker.as_str()))
                .collect(),
        }),
        venue,
        alias,
    );
    owned
        .into_iter()
        .filter_map(|(ticker, strategy)| {
            let (algo, _) = records.iter().find(|(_, r)| r.strategy == strategy)?;
            Some((ticker, (algo.clone(), strategy)))
        })
        .collect()
}

/// **The refusal of a move touching an algo's order**
/// (`strategy-attribution`, "An algo's order cannot be moved").
fn an_algos_order(order_id: &str, algo: &str) -> Response {
    refuse(
        StatusCode::CONFLICT,
        format!("{order_id} is {algo}'s order: an algo's order is never moved"),
    )
}

/// **The refusal of a move to, or a rename of, a strategy an algo holds**:
/// its book is its own orders alone.
fn held_by_an_algo(markets: &Shared, strategy: &str) -> Result<(), Response> {
    match markets
        .algos
        .all()
        .into_iter()
        .find(|(_, record)| record.strategy == strategy)
    {
        Some((algo, _)) => Err(refuse(
            StatusCode::CONFLICT,
            format!(
                "{strategy} is algo {algo}'s strategy: no order is moved to or from it by hand"
            ),
        )),
        None => Ok(()),
    }
}

/// Each order's placed strategy, from its updates.
fn placed(updates: &[Row]) -> BTreeMap<String, String> {
    let mut placed = BTreeMap::new();
    for row in updates {
        if let (Some(id), Some(strategy)) = (text(row, "order_id"), text(row, "strategy")) {
            placed
                .entry(id.to_string())
                .or_insert_with(|| strategy.to_string());
        }
    }
    placed
}

// ---- the fold ------------------------------------------------------------------

/// One strategy's holding in one instrument: how it is held, and its
/// ledger, kept by galata-book's accounting (`position-accounting`), which
/// the paper engine keeps its positions by too.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Book {
    /// How it is held, from its fills.
    pub leg: Option<Leg>,
    /// The venue a paper fill stated for it (`instrument_venue`), where one
    /// did; a strategy's books are kept by ticker, so its newest.
    pub venue: Option<String>,
    /// Size, entry, realised PnL, fees and funding.
    pub ledger: Ledger,
}

impl std::ops::Deref for Book {
    type Target = Ledger;
    fn deref(&self) -> &Ledger {
        &self.ledger
    }
}

impl std::ops::DerefMut for Book {
    fn deref_mut(&mut self) -> &mut Ledger {
        &mut self.ledger
    }
}

impl Book {
    /// This book less an earlier one of the same strategy and instrument:
    /// the realised PnL, fees and funding between them (design D4).
    pub fn since(&self, earlier: Option<&Book>) -> (Option<Num>, Num, Num) {
        self.ledger.since(earlier.map(|b| &b.ledger))
    }
}

/// Every strategy's books, by strategy then instrument.
pub type Books = BTreeMap<String, BTreeMap<String, Book>>;

/// What one fill was attributed to, for the fills route.
#[derive(Debug, Clone, PartialEq)]
pub struct Attributed {
    /// The strategy.
    pub strategy: String,
    /// The fill, as the account stores it.
    pub row: Row,
}

/// **The fold** (design D3): fills and funding in time order, each strategy
/// keeping its own book per instrument.
pub fn fold(
    fills: &[Row],
    funding: &[Row],
    strategy_of: impl Fn(&str) -> String,
) -> (Books, Vec<Attributed>) {
    let (books, _, attributed) = fold_until(fills, funding, strategy_of, None, &BTreeMap::new());
    (books, attributed)
}

/// **A strategy's books from its PnL start on** (`strategy-pnl-start`): what
/// it realised, paid and received before is dropped, and each position it
/// holds is entered at its price then. Sizes are untouched. A position with
/// no price stated has an unknown entry, so no unrealised PnL is stated.
fn rebase(instruments: &mut BTreeMap<String, Book>, marks: &BTreeMap<String, Num>) {
    for (ticker, book) in instruments.iter_mut() {
        book.realised = Num::ZERO;
        book.unknown_closes = 0;
        book.fees = Num::ZERO;
        book.funding = Num::ZERO;
        if !book.size.is_zero() {
            match marks.get(ticker) {
                Some(mark) => {
                    book.entry = *mark;
                    book.entry_unknown = false;
                }
                None => book.entry_unknown = true,
            }
        }
    }
}

/// A fill's effect on its instrument's holding, signed, and its fee in USD.
/// A spot fill whose fee is paid in the token bought holds that much less of
/// it, and the fee is worth its size at the fill's price.
fn effect(row: &Row) -> (Num, Num) {
    let sign = if text(row, "side") == Some("ask") {
        -Num::ONE
    } else {
        Num::ONE
    };
    let (size, fee) = (num(row, "size"), num(row, "fee"));
    let spot = matches!(text(row, "direction"), Some("Buy" | "Sell"));
    let ticker = ticker_of(row);
    // A fee in the token bought: a pair's base, never its stablecoin quote.
    let in_token = spot && text(row, "fee_token").is_some_and(|t| t == spot_asset(&ticker));
    if in_token {
        (sign * size - fee, money(fee * num(row, "price")))
    } else {
        (sign * size, fee)
    }
}

/// The fold of [`fold`], and the books as they stood when it reached
/// `snapshot_at`: a period's start (design D4). With no time, no copy.
///
/// Each strategy in `starts` is rebased when the fold reaches its start
/// (`strategy-pnl-start`): a period that begins before it begins at it.
pub fn fold_until(
    fills: &[Row],
    funding: &[Row],
    strategy_of: impl Fn(&str) -> String,
    snapshot_at: Option<i64>,
    starts: &BTreeMap<String, Start>,
) -> (Books, Option<Books>, Vec<Attributed>) {
    let mut pending: Vec<(&String, &Start)> = starts.iter().collect();
    pending.sort_by_key(|(_, s)| std::cmp::Reverse(s.at));
    // Rebase every strategy whose start is at or before `t`, in time order.
    let mut rebase_until = |t: i64, books: &mut Books, snapshot: &mut Option<Books>| {
        while let Some((strategy, start)) = pending.last().copied() {
            if start.at > t {
                break;
            }
            pending.pop();
            let Some(instruments) = books.get_mut(strategy) else {
                continue;
            };
            rebase(instruments, &start.marks);
            // A period that began before the start begins at it.
            if let Some(copy) = snapshot.as_mut() {
                copy.insert(strategy.clone(), instruments.clone());
            }
        }
    };
    // Fills before funding at one time: a payment settles on the position
    // as it stands after that moment's fills.
    let mut events: Vec<(i64, u8, &Row)> = fills
        .iter()
        .map(|r| (time_of(r), 0, r))
        .chain(funding.iter().map(|r| (time_of(r), 1, r)))
        .collect();
    events.sort_by_key(|(t, k, r)| (*t, *k, r.get("recv_micros").and_then(Value::as_i64)));
    let mut books: Books = BTreeMap::new();
    let mut snapshot = None;
    let mut attributed = Vec::new();
    for (t, kind, row) in events {
        // The snapshot and the starts, in time order: a start at the
        // snapshot's moment comes after it, and replaces its strategy there.
        if let Some(at) = snapshot_at.filter(|at| *at <= t && snapshot.is_none()) {
            rebase_until(at - 1, &mut books, &mut snapshot);
            snapshot = Some(books.clone());
        }
        rebase_until(t, &mut books, &mut snapshot);
        let ticker = ticker_of(row);
        if kind == 1 {
            split_funding(&mut books, &ticker, num(row, "usdc"));
            continue;
        }
        let order_id = text(row, "order_id").unwrap_or_default();
        let price = num(row, "price");
        let spot = matches!(text(row, "direction"), Some("Buy" | "Sell"));
        let leg = if spot { Leg::Spot } else { leg_of(&ticker) };
        if order_id.starts_with("settlement-") {
            // An option's settlement closes every strategy's own position.
            for (strategy, instruments) in books.iter_mut() {
                if let Some(book) = instruments.get_mut(&ticker)
                    && !book.size.is_zero()
                {
                    let closing = -book.size;
                    book.fill(closing, price);
                    attributed.push(Attributed {
                        strategy: strategy.clone(),
                        row: row.clone(),
                    });
                }
            }
            continue;
        }
        let strategy = strategy_of(order_id);
        let book = books
            .entry(strategy.clone())
            .or_default()
            .entry(ticker)
            .or_default();
        book.leg = Some(leg);
        if let Some(venue) = text(row, "instrument_venue") {
            book.venue = Some(venue.to_string());
        }
        let (signed, fee) = effect(row);
        // An opening holding's entry may be unknown: its row states none.
        let known = row.get("price").is_some_and(|p| !p.is_null());
        book.fill_at(signed, known.then_some(price));
        book.fees += fee;
        attributed.push(Attributed {
            strategy,
            row: row.clone(),
        });
    }
    if let Some(at) = snapshot_at.filter(|_| snapshot.is_none()) {
        rebase_until(at - 1, &mut books, &mut snapshot);
        snapshot = Some(books.clone());
    }
    rebase_until(i64::MAX, &mut books, &mut snapshot);
    (books, snapshot, attributed)
}

/// **Hyperliquid's spot pairs, named by their token**: galata-book's rule
/// (`holding-factors`), its stablecoins the asset table's.
pub fn resolve_spot(fills: &mut [Row], assets: &Assets) -> BTreeSet<String> {
    galata_book::spot::resolve_pairs(fills, assets)
}

/// What an account holds now, by instrument: signed size and leg.
pub type Held = BTreeMap<String, (Num, Leg)>;

/// **The opening holdings** (design D3): for each instrument, held now less
/// the signed fills since the history began, as a fill at `start` with the
/// entry `entries` states, or none. A spot token's opening is not computed
/// while a pair is unresolved: the fills it may hold are not known; those
/// tokens are returned instead.
pub fn openings(
    held: &Held,
    fills: &[Row],
    entries: &BTreeMap<String, Num>,
    start: i64,
    unresolved: &BTreeSet<String>,
) -> (Vec<Row>, BTreeSet<String>) {
    let mut moved: BTreeMap<String, Num> = BTreeMap::new();
    let mut legs: BTreeMap<String, Leg> = BTreeMap::new();
    for row in fills {
        let ticker = ticker_of(row);
        if !unresolved.contains(&ticker) {
            *moved.entry(ticker.clone()).or_default() += effect(row).0;
            if matches!(text(row, "direction"), Some("Buy" | "Sell")) {
                legs.insert(ticker, Leg::Spot);
            }
        }
    }
    let mut tickers: BTreeSet<String> = moved.keys().cloned().collect();
    tickers.extend(held.keys().cloned());
    let (mut rows, mut unknown) = (Vec::new(), BTreeSet::new());
    for ticker in tickers {
        let (now, leg) = held.get(&ticker).copied().unwrap_or_else(|| {
            let leg = legs
                .get(&ticker)
                .copied()
                .unwrap_or_else(|| leg_of(&ticker));
            (Num::ZERO, leg)
        });
        if leg == Leg::Spot && !unresolved.is_empty() {
            unknown.insert(ticker);
            continue;
        }
        let opening = (now - moved.get(&ticker).copied().unwrap_or_default()).normalize();
        if opening.is_zero() {
            continue;
        }
        let spot = leg == Leg::Spot;
        let side = if opening.is_sign_positive() {
            "bid"
        } else {
            "ask"
        };
        let direction = match (spot, opening.is_sign_positive()) {
            (true, true) => "Buy",
            (true, false) => "Sell",
            (false, true) => "Open Long",
            (false, false) => "Open Short",
        };
        let mut row = Row::new();
        row.insert("ticker".into(), json!(ticker));
        row.insert("order_id".into(), json!(format!("{OPENING_ORDER}{ticker}")));
        row.insert("side".into(), json!(side));
        row.insert("size".into(), json!(opening.abs().to_string()));
        row.insert(
            "price".into(),
            json!(entries.get(&ticker).map(|e| e.normalize().to_string())),
        );
        row.insert("fee".into(), json!("0"));
        row.insert("direction".into(), json!(direction));
        row.insert("fill_model".into(), json!(OPENING));
        // Before every event of the history: the holding precedes it.
        row.insert("at_micros".into(), json!(start - 1));
        rows.push(row);
    }
    (rows, unknown)
}

/// **A funding payment split by signed share** (design D3): each strategy's
/// part is the payment times its position over the net, rounded, the
/// remainder to the largest position, so the parts sum exactly. With no net
/// position it is `unattributed`.
pub fn split_funding(books: &mut Books, ticker: &str, usdc: Num) {
    let holders: Vec<(String, Num)> = books
        .iter()
        .filter_map(|(s, i)| {
            i.get(ticker)
                .filter(|b| !b.size.is_zero())
                .map(|b| (s.clone(), b.size))
        })
        .collect();
    match split_by_signed_share(&holders, usdc) {
        Split::Unattributed => {
            books
                .entry(UNATTRIBUTED.into())
                .or_default()
                .entry(ticker.into())
                .or_default()
                .funding += usdc;
        }
        Split::Parts(parts) => {
            for (strategy, part) in parts {
                if let Some(book) = books.get_mut(&strategy).and_then(|i| i.get_mut(ticker)) {
                    book.funding += part;
                }
            }
        }
    }
}

// ---- valuing ---------------------------------------------------------------------

/// Where an instrument trades: the account's venue, or, for a paper account,
/// the venue its rows stated, or for older rows by the instrument's name: an
/// option or a `-PERP` is Derive's, spot is Robinhood Crypto's, anything else
/// a Hyperliquid perpetual.
fn instrument_venue(venue: &str, stated: Option<&str>, ticker: &str, leg: Leg) -> String {
    if venue != PAPER {
        return venue.to_string();
    }
    holdings::stated_paper_venue(stated, ticker, book_leg(leg)).to_string()
}

fn book_leg(leg: Leg) -> holdings::Leg {
    match leg {
        Leg::Spot => holdings::Leg::Spot,
        Leg::Perp => holdings::Leg::Perp,
        Leg::Options => holdings::Leg::Option,
    }
}

/// **A strategy's holding as galata-book names it** (`holding-factors`):
/// its venue, the instrument (a spot holding's token), its leg, its signed
/// size and, on a venue that states greeks, its delta per contract (a
/// perpetual's is 1).
fn book_holding(
    venue: &str,
    stated: Option<&str>,
    alias: &str,
    ticker: &str,
    leg: Leg,
    size: f64,
    delta: Option<f64>,
) -> holdings::Holding {
    let at = instrument_venue(venue, stated, ticker, leg);
    let greeks_venue = at.starts_with("derive");
    holdings::Holding {
        account: alias.to_string(),
        instrument: match leg {
            Leg::Spot => spot_asset(ticker).to_string(),
            _ => ticker.to_string(),
        },
        leg: book_leg(leg),
        amount: size,
        delta: delta.or((greeks_venue && leg == Leg::Perp).then_some(1.0)),
        venue: at,
        ..Default::default()
    }
}

/// An instrument's risk factor, as the book's risk names it.
fn factor_of(venue: &str, ticker: &str, leg: Leg, assets: &Assets) -> Option<String> {
    holdings::factor(
        &book_holding(venue, None, "", ticker, leg, 0.0, None),
        assets,
    )
    .ok()
    .flatten()
}

fn as_f64(n: Num) -> f64 {
    f64::from_str(&n.to_string()).unwrap_or(f64::NAN)
}

/// A USD figure to the cent, as text.
fn cents(x: f64) -> String {
    Num::from_str(&format!("{x}"))
        .map(|n| {
            n.round_dp_with_strategy(2, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
                .normalize()
                .to_string()
        })
        .unwrap_or_else(|_| "NaN".into())
}

/// **Holdings' exposure by factor**, named by galata-book and folded by
/// galata-quant as the book's risk folds them (`valuation-math`), to the
/// cent; and what could not be valued, named, with whether its units are
/// known (`fix-strategy-risk-reasons`): not when galata-book cannot name the
/// holding as units of a factor, but when only the factor's price is missing.
fn exposure_json(held: &[holdings::Holding], prices: &Prices, assets: &Assets) -> (Value, Value) {
    let mut unvalued = Vec::new();
    let mut named = Vec::new();
    for h in held {
        match holdings::to_quant(h, assets) {
            Ok(Some(q)) => named.push(q),
            Ok(None) => {}
            Err(u) => unvalued.push(json!({"what": u.what, "why": u.why, "units_known": false})),
        }
    }
    let factor_prices: BTreeMap<String, f64> = prices
        .factors
        .iter()
        .map(|(f, m)| (f.clone(), as_f64(*m)))
        .collect();
    let e = qv::exposure(&named, &factor_prices);
    unvalued.extend(
        e.unvalued
            .iter()
            .map(|u| json!({"what": u.what, "why": u.why, "units_known": true})),
    );
    // Each factor's signed units, priced or not, so galata-risk values a
    // strategy at its own prices (`add-strategy-risk`, D2).
    let mut units: BTreeMap<&String, f64> = BTreeMap::new();
    for held in &named {
        *units.entry(&held.factor).or_default() += held.units;
    }
    let legs: BTreeMap<&String, Value> = units
        .iter()
        .map(|(f, u)| {
            let mut entry = json!({ "units": u });
            if let Some(l) = e.by_factor.get(*f) {
                entry["spot"] = json!(cents(l.spot));
                entry["perp"] = json!(cents(l.perp));
                entry["options"] = json!(cents(l.options));
                entry["net"] = json!(cents(l.net));
            }
            (*f, entry)
        })
        .collect();
    (json!(legs), json!(unvalued))
}

/// Each instrument's mark and each option's delta, where known and fresh.
#[derive(Debug, Default, Clone)]
struct Prices {
    marks: BTreeMap<String, Num>,
    deltas: BTreeMap<String, Num>,
    factors: BTreeMap<String, Num>,
}

async fn newest_event(markets: &Shared, venue: &str, ticker: &str, kind: Kind) -> Option<Event> {
    let e = crate::paper::newest(
        markets,
        format!("markets.{venue}.{ticker}.{}", kind.as_str()),
    )
    .await?;
    (crate::now_micros() - e.recv_micros <= FRESH_MICROS).then_some(e.event)
}

fn mark_of(event: Event) -> Option<Num> {
    match event {
        Event::Mark(m) => m.mark.or(m.index),
        Event::Quote(q) => Some((q.bid_px? + q.ask_px?) / Num::TWO),
        _ => None,
    }
}

/// The prices the books are valued at: the account's own positions' marks
/// first (galata-paper's, or the venue's, as they were valued), the market
/// window after.
async fn prices(markets: &Shared, venue: &str, alias: &str, books: &Books) -> Prices {
    let mut p = Prices::default();
    if let Ok(now) = accounts_now(markets, venue, alias).await {
        for kind in ["positions", "position_state"] {
            for row in now["kinds"][kind]["rows"].as_array().into_iter().flatten() {
                let mark = row["mark"].as_str().or_else(|| row["mark_price"].as_str());
                if let (Some(t), Some(m)) = (row["ticker"].as_str(), mark)
                    && let Ok(m) = Num::from_str(m)
                {
                    p.marks.insert(t.to_string(), m);
                }
                // Derive states each instrument's delta per contract, as the
                // book's risk reads it.
                if let (Some(t), Some(d)) = (row["ticker"].as_str(), row_num(row, "delta")) {
                    p.deltas.insert(t.to_string(), d);
                }
            }
        }
    }
    let held: BTreeSet<(String, Leg)> = books
        .values()
        .flat_map(|i| i.iter().filter_map(|(t, b)| b.leg.map(|l| (t.clone(), l))))
        .collect();
    // Each instrument's lookups are independent: asked all at once, as the
    // book's instruments are dozens and each is a round trip to the bus.
    let lookups = held.iter().map(|(ticker, leg)| {
        let need_mark = !p.marks.contains_key(ticker);
        let need_delta = *leg == Leg::Options && !p.deltas.contains_key(ticker);
        async move {
            let mark = if need_mark {
                let found = match leg {
                    Leg::Spot => newest_event(markets, "rh-crypto", ticker, Kind::Quotes).await,
                    Leg::Options => newest_event(markets, "derive-xyz", ticker, Kind::Marks).await,
                    Leg::Perp => {
                        match newest_event(markets, "hyperliquid", ticker, Kind::Marks).await {
                            Some(e) => Some(e),
                            None => newest_event(markets, "derive-xyz", ticker, Kind::Marks).await,
                        }
                    }
                };
                found.and_then(mark_of)
            } else {
                None
            };
            let delta = if need_delta {
                match newest_event(markets, "derive-xyz", ticker, Kind::OptionPricing).await {
                    Some(Event::OptionPricing(op)) => op.delta,
                    _ => None,
                }
            } else {
                None
            };
            (ticker, mark, delta)
        }
    });
    for (ticker, mark, delta) in futures_util::future::join_all(lookups).await {
        if let Some(m) = mark {
            p.marks.insert(ticker.clone(), m);
        }
        if let Some(d) = delta {
            p.deltas.insert(ticker.clone(), d);
        }
    }
    // Each factor's mark: its perpetual's or spot's, else the underlying's
    // index on Derive.
    let factors: BTreeSet<String> = held
        .iter()
        .filter_map(|(t, l)| factor_of(venue, t, *l, &markets.assets))
        .collect();
    let lookups = factors.into_iter().map(|factor| {
        let known = p.marks.get(&factor).copied();
        async move {
            let mark = match known {
                Some(m) => Some(m),
                None => match newest_event(markets, "hyperliquid", &factor, Kind::Marks).await {
                    Some(e) => mark_of(e),
                    None => {
                        newest_event(markets, "derive-xyz", &format!("{factor}-USD"), Kind::Marks)
                            .await
                            .and_then(mark_of)
                    }
                },
            };
            (factor, mark)
        }
    });
    for (factor, mark) in futures_util::future::join_all(lookups).await {
        if let Some(m) = mark {
            p.factors.insert(factor, m);
        }
    }
    // A spot holding with no quote of its own is valued at its token's mark,
    // as `book-risk` values spot.
    for (ticker, leg) in &held {
        if *leg == Leg::Spot
            && !p.marks.contains_key(ticker)
            && let Some(m) =
                factor_of(venue, ticker, *leg, &markets.assets).and_then(|f| p.factors.get(&f))
        {
            p.marks.insert(ticker.clone(), *m);
        }
    }
    p
}

async fn accounts_now(markets: &Shared, venue: &str, alias: &str) -> Result<Value, Response> {
    let response = crate::accounts::now(markets, venue, alias).await;
    response.map_err(IntoResponse::into_response)
}

/// One instrument's figures for a period: realised PnL, fees and funding
/// over the period; unrealised as of now.
#[derive(Debug, Clone, Copy, Default)]
struct Figures {
    realised: Option<Num>,
    unrealised: Option<Num>,
    fees: Num,
    funding: Num,
    /// A fee or payment was not stated: the two above are not known.
    costs_unknown: bool,
}

impl Figures {
    /// Their total: with the unrealised PnL over all of the history, without
    /// it over a period (design D4). `None` where a part is unknown or stale.
    fn total(&self, all: bool) -> Option<Num> {
        let realised = self.realised.filter(|_| !self.costs_unknown)?;
        let unrealised = if all { self.unrealised? } else { Num::ZERO };
        Some(money(realised + unrealised - self.fees + self.funding))
    }

    fn add(&mut self, other: &Figures) {
        self.realised = self.realised.zip(other.realised).map(|(a, b)| a + b);
        self.unrealised = self.unrealised.zip(other.unrealised).map(|(a, b)| a + b);
        self.fees += other.fees;
        self.funding += other.funding;
        self.costs_unknown |= other.costs_unknown;
    }

    /// A fee or funding figure as text, where the two are known.
    fn cost(&self, n: Num) -> Option<String> {
        (!self.costs_unknown).then(|| n.normalize().to_string())
    }
}

/// Where a strategy's instruments are held: the account, its venue and alias.
#[derive(Clone, Copy)]
struct Account<'a> {
    venue: &'a str,
    alias: &'a str,
}

fn instrument_json(
    account: Account,
    ticker: &str,
    book: &Book,
    earlier: Option<&Book>,
    all: bool,
    prices: &Prices,
) -> (Value, Figures, Option<holdings::Holding>) {
    let mark = prices.marks.get(ticker).copied();
    let unknown = book.entry_unknown && !book.size.is_zero();
    let unrealised = mark
        .filter(|_| !unknown)
        .map(|m| money(book.size * (m - book.entry)));
    let leg = book.leg.unwrap_or(Leg::Perp);
    let holding = (!book.size.is_zero()).then(|| {
        book_holding(
            account.venue,
            book.venue.as_deref(),
            account.alias,
            ticker,
            leg,
            as_f64(book.size),
            prices.deltas.get(ticker).copied().map(as_f64),
        )
    });
    let (realised, fees, funding) = book.since(earlier);
    let figures = Figures {
        realised,
        unrealised: unrealised.or(book.size.is_zero().then_some(Num::ZERO)),
        fees,
        funding,
        costs_unknown: !book.costs_known_since(earlier.map(|b| &b.ledger)),
    };
    (
        json!({
            "ticker": ticker,
            "leg": leg,
            "size": book.size.normalize().to_string(),
            "entry": (!book.size.is_zero() && !unknown).then(|| book.entry.normalize().to_string()),
            "entry_unknown": unknown,
            "mark": mark.map(|m| m.normalize().to_string()),
            "realised": realised.map(|r| r.normalize().to_string()),
            "unrealised": unrealised.map(|u| u.to_string()),
            "fees": figures.cost(fees),
            "funding": figures.cost(funding),
            "total": figures.total(all).map(|t| t.to_string()),
            "stale": mark.is_none() && !book.size.is_zero() && !unknown,
        }),
        figures,
        holding,
    )
}

// ---- a real account's inputs --------------------------------------------------------

fn row_num(row: &Value, field: &str) -> Option<Num> {
    row[field].as_str().and_then(|s| Num::from_str(s).ok())
}

/// **What a real account holds now** (design D3), from its newest state:
/// positions' signed size (Hyperliquid's `positions`, Derive's
/// `position_state`), and every token but a stablecoin in spot
/// (Hyperliquid's `balances`, Derive's `collateral`).
fn held_now(now: &Value, assets: &Assets) -> Held {
    let rows = |kind: &str| -> Vec<Value> {
        now["kinds"][kind]["rows"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    };
    let mut held = Held::new();
    for (kind, size) in [("positions", "size"), ("position_state", "amount")] {
        for row in rows(kind) {
            if let (Some(t), Some(n)) = (row["ticker"].as_str(), row_num(&row, size))
                && !n.is_zero()
            {
                held.insert(t.to_string(), (n, leg_of(t)));
            }
        }
    }
    for (kind, amount) in [("balances", "total"), ("collateral", "amount")] {
        for row in rows(kind) {
            if let (Some(asset), Some(n)) = (row["asset"].as_str(), row_num(&row, amount))
                && matches!(assets.kind(asset), AssetKind::Factor(_))
                && !n.is_zero()
            {
                held.insert(spot_instrument(asset), (n, Leg::Spot));
            }
        }
    }
    held
}

/// How many of a kind's oldest rows are looked through for each
/// instrument's first stated entry.
const OLDEST_ROWS: usize = 5_000;

/// **Each instrument's entry as the history first states it** (design D3):
/// the oldest position with an entry price, or the oldest balance with an
/// entry notional, per instrument.
async fn first_entries(markets: &Shared, venue: &str, alias: &str) -> BTreeMap<String, Num> {
    let mut entries = BTreeMap::new();
    for kind in [Kind::Positions, Kind::PositionState, Kind::Balances] {
        let Ok(rows) = accounts::oldest_rows(markets, venue, alias, kind, OLDEST_ROWS).await else {
            continue;
        };
        for row in rows {
            let row = Value::Object(row);
            let found = match kind {
                Kind::Balances => row["asset"].as_str().and_then(|asset| {
                    let total = row_num(&row, "total").filter(|t| !t.is_zero())?;
                    let notional = row_num(&row, "entry_notional")?;
                    Some((spot_instrument(asset), money(notional / total)))
                }),
                _ => row["ticker"].as_str().and_then(|t| {
                    let entry =
                        row_num(&row, "entry_price").or_else(|| row_num(&row, "average_price"))?;
                    Some((t.to_string(), entry))
                }),
            };
            if let Some((ticker, entry)) = found {
                entries.entry(ticker).or_insert(entry);
            }
        }
    }
    entries
}

/// [`first_entries`], read once.
async fn entries(markets: &Shared, venue: &str, alias: &str) -> Entries {
    let key = (venue.to_string(), alias.to_string());
    let held = markets.strategies.entries.lock().ok();
    if let Some(entries) = held.and_then(|c| c.get(&key).cloned()) {
        return entries;
    }
    let entries = first_entries(markets, venue, alias).await;
    if !entries.is_empty()
        && let Ok(mut c) = markets.strategies.entries.lock()
    {
        c.insert(key, entries.clone());
    }
    entries
}

// ---- the drill-down, cached -------------------------------------------------------

/// The drill-down's inputs per account and epoch, and each real account's
/// first stated entries (design D5).
#[derive(Debug, Clone, Default)]
pub struct Cache {
    folds: Arc<Mutex<HashMap<CacheKey, Cached>>>,
    entries: Arc<Mutex<HashMap<(String, String), Entries>>>,
    reads: Arc<std::sync::atomic::AtomicU64>,
    kept: Arc<std::sync::atomic::AtomicU64>,
}

impl Cache {
    /// How many times an account's rows have been read for a drill-down:
    /// each a miss of the cache.
    pub fn reads(&self) -> u64 {
        self.reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many of those were an account switched to bookings that was
    /// answered by today's fold, its bookings not being complete.
    pub fn kept_today(&self) -> u64 {
        self.kept.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Each instrument's first stated entry.
type Entries = BTreeMap<String, Num>;

/// Inputs and the version they were read at.
type Cached = (Version, std::time::Instant, Arc<Folded>);

/// A venue, an alias and an epoch: 0 for a real account.
type CacheKey = (String, String, u32);

/// The last sequence on each of the account's own subjects, then the
/// overrides' (design D5): another account's messages leave it unchanged.
type Version = Vec<u64>;

/// The kinds whose new messages change an account's drill-down: what it
/// folds, how its orders are named, its epochs, and what it holds now.
const VERSIONED: [Kind; 10] = [
    Kind::Fills,
    Kind::FundingPayments,
    Kind::OrderUpdates,
    Kind::LedgerUpdates,
    Kind::Positions,
    Kind::Balances,
    Kind::PositionState,
    Kind::Collateral,
    Kind::Liquidations,
    Kind::OptionSettlements,
];

/// One account's drill-down inputs: its rows in their span, its opening
/// holdings, its labels and each order's strategy now.
#[derive(Debug)]
pub struct Folded {
    venue: String,
    /// The paper epoch; `None` for a real account.
    epoch: Option<u32>,
    from: i64,
    to: i64,
    /// Every fill, the opening holdings' first.
    fills: Vec<Row>,
    funding: Vec<Row>,
    labels: Labels,
    placed: BTreeMap<String, String>,
    client_of: BTreeMap<String, String>,
    /// Each real order that is an algo's: its algo and strategy. One the
    /// algo placed, or one no algo placed in an instrument the algo owns.
    algo_of: BTreeMap<String, (String, String)>,
    /// Each ticker one algo owns on a real account: its algo and strategy.
    owned: BTreeMap<String, (String, String)>,
    /// Each order's strategy now: every order with an update or a fill,
    /// never a settlement or an opening holding.
    orders: BTreeMap<String, String>,
    /// Each opening holding's signed size.
    openings: BTreeMap<String, Num>,
    /// Spot tokens whose opening is not known, and the pairs that made it so.
    openings_unknown: BTreeSet<String>,
    unresolved: BTreeSet<String>,
    /// The newest account stream position it reflects.
    position: u64,
    /// Its bookings, where it is answered from them.
    booked: Option<Arc<booked::Booked>>,
}

impl Folded {
    /// Whether its books are its bookings'.
    fn serves_bookings(&self) -> bool {
        self.booked.is_some()
    }

    fn strategy_of(&self, order_id: &str) -> String {
        match order_id.strip_prefix(OPENING_ORDER) {
            Some(ticker) => match self.owner_of(ticker) {
                // What an owned instrument held from before the history
                // is its algo's, as galata-exec's window adopts it.
                Some((_, strategy)) => strategy.clone(),
                None => self.labels.opening(ticker),
            },
            None => self
                .orders
                .get(order_id)
                .cloned()
                .unwrap_or_else(|| self.venue.clone()),
        }
    }

    /// The algo that owns `ticker` and its strategy, where one does.
    fn owner_of(&self, ticker: &str) -> Option<&(String, String)> {
        self.owned.get(galata_wire::ownership::ticker_of(ticker))
    }

    /// The fold, with the books copied at `since`, a period's start; each
    /// strategy from its PnL start (`strategy-pnl-start`).
    fn run(&self, since: Option<i64>) -> (Books, Option<Books>, Vec<Attributed>) {
        self.run_with(since, &self.labels.starts)
    }

    /// The fold over the whole history, every PnL start ignored.
    fn run_lifetime(&self, since: Option<i64>) -> (Books, Option<Books>, Vec<Attributed>) {
        self.run_with(since, &BTreeMap::new())
    }

    fn run_with(
        &self,
        since: Option<i64>,
        starts: &BTreeMap<String, Start>,
    ) -> (Books, Option<Books>, Vec<Attributed>) {
        let strategy_of = |id: &str| self.strategy_of(id);
        let today = fold_until(&self.fills, &self.funding, strategy_of, since, starts);
        // The fills listed are the account's rows either way.
        match &self.booked {
            Some(booked) => {
                let (books, earlier) = booked.run(&strategy_of, since, starts);
                (books, earlier, today.2)
            }
            None => today,
        }
    }

    /// The fold as `lifetime` asks.
    fn read(&self, since: Option<i64>, lifetime: bool) -> (Books, Option<Books>, Vec<Attributed>) {
        if lifetime {
            self.run_lifetime(since)
        } else {
            self.run(since)
        }
    }

    /// Each strategy's PnL start, unless the whole history is asked for.
    fn start_of(&self, strategy: &str, lifetime: bool) -> Option<i64> {
        (!lifetime)
            .then(|| self.labels.starts.get(strategy).map(|s| s.at))
            .flatten()
    }
}

/// **A strategy's own position in each instrument of an account**, signed,
/// as the fold of the account's current epoch (or a real account's whole
/// history) leaves it: what a paused algo's orders are judged against
/// (`add-controlroom-algos`). An instrument it holds none of is absent or
/// zero.
pub async fn positions(
    markets: &Shared,
    venue: &str,
    alias: &str,
    strategy: &str,
) -> Result<BTreeMap<String, Num>, Response> {
    let folded = folded(markets, venue, alias, None).await?;
    let (books, _, _) = folded.run(None);
    Ok(books
        .get(strategy)
        .map(|instruments| {
            instruments
                .iter()
                .map(|(ticker, book)| (ticker.clone(), book.size))
                .collect()
        })
        .unwrap_or_default())
}

/// **When each fill attributed to a strategy was made**, in an account's
/// epoch (its current one where none is named; a real account's whole
/// history), with the epoch's number and where it starts and ends: what an
/// algo's fills are counted from (`add-controlroom-algos`). An opening
/// holding is no fill.
pub async fn fill_times(
    markets: &Shared,
    venue: &str,
    alias: &str,
    strategy: &str,
    epoch: Option<u32>,
) -> Result<(Option<u32>, i64, i64, Vec<i64>), Response> {
    let folded = folded(markets, venue, alias, epoch).await?;
    let (_, _, attributed) = folded.run(None);
    let times = attributed
        .iter()
        .filter(|a| a.strategy == strategy)
        .filter(|a| !text(&a.row, "order_id").is_some_and(|id| id.starts_with(OPENING_ORDER)))
        .map(|a| time_of(&a.row))
        .collect();
    Ok((folded.epoch, folded.from, folded.to, times))
}

async fn version(markets: &Shared, venue: &str, alias: &str) -> Version {
    let Some(bus) = markets.bus.clone() else {
        return Vec::new();
    };
    let js = jetstream::new(bus);
    let mut version = Vec::new();
    if let Ok(stream) = js.get_stream(ACCOUNT_STREAM).await {
        for kind in VERSIONED {
            let last = stream
                .get_last_raw_message_by_subject(&accounts::subject(venue, alias, kind))
                .await
                .map(|m| m.sequence)
                .unwrap_or(0);
            version.push(last);
        }
    }
    let strategies = match js.get_stream(STRATEGIES_STREAM).await {
        Ok(mut s) => s.info().await.map(|i| i.state.last_sequence).unwrap_or(0),
        Err(_) => 0,
    };
    version.push(strategies);
    version
}

/// A real account's whole history: its fills, funding and order updates.
/// A real account's fills and funding from `start`, micros, on: what came
/// before is in the opening holdings. Order updates are kept whole, for the
/// client id and placed strategy of an order filled after `start`.
fn since(rows: &mut Epoch, start: i64) {
    rows.fills.retain(|r| time_of(r) >= start);
    rows.funding.retain(|r| time_of(r) >= start);
}

async fn history(markets: &Shared, venue: &str, alias: &str) -> Result<Epoch, Response> {
    let read = |kind| accounts::rows_between(markets, venue, alias, kind, (i64::MIN, i64::MAX));
    Ok(Epoch {
        updates: read(Kind::OrderUpdates)
            .await
            .map_err(IntoResponse::into_response)?
            .rows,
        fills: read(Kind::Fills)
            .await
            .map_err(IntoResponse::into_response)?
            .rows,
        funding: read(Kind::FundingPayments)
            .await
            .map_err(IntoResponse::into_response)?
            .rows,
    })
}

async fn folded(
    markets: &Shared,
    venue: &str,
    alias: &str,
    asked: Option<u32>,
) -> Result<Arc<Folded>, Response> {
    let mut version = version(markets, venue, alias).await;
    // Who owns what is part of what a fold reflects: a scope that changes
    // changes how the same fills are attributed.
    let owned = owned_on(markets, venue, alias);
    version.push({
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        owned.hash(&mut h);
        h.finish()
    });
    let span = if venue == PAPER {
        Some(span(markets, alias, asked).await?)
    } else if asked.is_some() {
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            format!("{venue}/{alias} is a real account: it has no epochs"),
        ));
    } else {
        None
    };
    let cache_key = (
        venue.to_string(),
        alias.to_string(),
        span.map_or(0, |s| s.number),
    );
    if let Ok(cache) = markets.strategies.folds.lock()
        && let Some((v, read, f)) = cache.get(&cache_key)
        && *v == version
        && (!markets.on_bookings(venue, alias)
            || booked::lasts(f.serves_bookings(), read.elapsed()))
    {
        return Ok(f.clone());
    }
    markets
        .strategies
        .reads
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let (mut rows, from, to) = match span {
        Some(span) => (epoch(markets, alias, span).await?, span.from, span.to),
        None => {
            let mut rows = history(markets, venue, alias).await?;
            // Where galata-exec's books begin, the drill-down's do: what was
            // held then is the opening holding (`exec-books-reset`).
            let start = markets
                .books_from
                .get(&(venue.to_string(), alias.to_string()))
                .copied();
            if let Some(start) = start {
                since(&mut rows, start);
            }
            let from = start.unwrap_or_else(|| {
                rows.fills
                    .iter()
                    .chain(&rows.funding)
                    .map(time_of)
                    .min()
                    .unwrap_or_else(crate::now_micros)
            });
            (rows, from, i64::MAX)
        }
    };
    let store = bucket(markets).await?;
    let labels = overrides(&store, venue, alias).await?;
    let mut placed = placed(&rows.updates);
    // A real account's TWAP slices, by their TWAP's record.
    if span.is_none()
        && rows
            .fills
            .iter()
            .any(|r| r.get("twap_id").is_some_and(|t| !t.is_null()))
    {
        let twaps = twap_strategies(markets, venue, alias).await;
        place_twap_slices(&rows.fills, &twaps, &mut placed);
    }
    let client_of = client_ids(&rows.updates);
    // **An algo's real order is its algo's strategy** (`algo-client-ids`):
    // below an override, above what it was placed with, decoded from its
    // client id against every number the registry ever gave.
    let mut algo_of = algo_orders(markets, venue, &client_of).await?;
    for (order_id, (_, strategy)) in &algo_of {
        placed.insert(order_id.clone(), strategy.clone());
    }
    // **An order no algo placed, in an instrument one algo owns, is that
    // algo's** (`resync-algo-to-venue`), above any override.
    let mut owned_orders: BTreeMap<String, String> = BTreeMap::new();
    for row in &rows.fills {
        let Some(order_id) = text(row, "order_id") else {
            continue;
        };
        if algo_of.contains_key(order_id)
            || order_id.starts_with("settlement-")
            || order_id.starts_with(OPENING_ORDER)
        {
            continue;
        }
        let ticker = ticker_of(row);
        if let Some((algo, strategy)) = owned.get(galata_wire::ownership::ticker_of(&ticker)) {
            owned_orders.insert(order_id.to_string(), strategy.clone());
            algo_of.insert(order_id.to_string(), (algo.clone(), strategy.clone()));
        }
    }
    let (mut openings_at, mut openings_unknown, mut unresolved) =
        (BTreeMap::new(), BTreeSet::new(), BTreeSet::new());
    if span.is_none() {
        if venue == "hyperliquid" {
            unresolved = resolve_spot(&mut rows.fills, &markets.assets);
        }
        let now = accounts_now(markets, venue, alias).await?;
        let held = held_now(&now, &markets.assets);
        let entries = entries(markets, venue, alias).await;
        let (opening_rows, unknown) = openings(&held, &rows.fills, &entries, from, &unresolved);
        for row in &opening_rows {
            let (signed, _) = effect(row);
            openings_at.insert(ticker_of(row), signed);
        }
        openings_unknown = unknown;
        let mut fills = opening_rows;
        fills.append(&mut rows.fills);
        rows.fills = fills;
    }
    let by_order = labels.by_order(&client_of);
    let orders = placed
        .keys()
        .map(String::as_str)
        .chain(rows.fills.iter().filter_map(|r| text(r, "order_id")))
        .filter(|id| !id.starts_with("settlement-") && !id.starts_with(OPENING_ORDER))
        .map(|id| {
            let strategy = match owned_orders.get(id) {
                Some(owner) => owner.clone(),
                None => effective(id, &by_order, &placed, venue),
            };
            (id.to_string(), strategy)
        })
        .collect();
    let position = version
        .iter()
        .take(VERSIONED.len())
        .copied()
        .max()
        .unwrap_or(0);
    let mut f = Folded {
        venue: venue.to_string(),
        epoch: span.map(|s| s.number),
        from,
        to,
        fills: rows.fills,
        funding: rows.funding,
        labels,
        placed,
        client_of,
        algo_of,
        owned,
        orders,
        openings: openings_at,
        openings_unknown,
        unresolved,
        position,
        booked: None,
    };
    if markets.on_bookings(venue, alias) {
        let made = booked::of(markets, &f, alias).await;
        match made.and_then(|b| b.incomplete().map_or(Ok(b), Err)) {
            Ok(booked) => f.booked = Some(Arc::new(booked)),
            Err(why) => {
                let kept = &markets.strategies.kept;
                kept.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::warn!(
                    venue,
                    alias,
                    why,
                    "answered by today's fold: its bookings are not complete"
                );
            }
        }
    }
    let f = Arc::new(f);
    if let Ok(mut cache) = markets.strategies.folds.lock() {
        cache.insert(cache_key, (version, std::time::Instant::now(), f.clone()));
    }
    Ok(f)
}

/// Which epoch and period to read.
#[derive(Debug, Default, Deserialize)]
pub struct ReadQuery {
    /// The paper epoch; the newest when not given. Refused for a real
    /// account.
    pub epoch: Option<u32>,
    /// `3h`, `6h`, `24h`, `7d`, `30d` or `all`, the default (design D4).
    pub period: Option<String>,
    /// `true` for the whole history, every PnL start ignored
    /// (`strategy-pnl-start`).
    #[serde(default)]
    pub lifetime: bool,
}

/// A period's length, or `None` for all of it.
fn period(asked: Option<&str>) -> Result<Option<i64>, Response> {
    const HOUR: i64 = 3_600_000_000;
    match asked.unwrap_or("all") {
        "all" => Ok(None),
        "3h" => Ok(Some(3 * HOUR)),
        "6h" => Ok(Some(6 * HOUR)),
        "24h" => Ok(Some(24 * HOUR)),
        "7d" => Ok(Some(7 * 24 * HOUR)),
        "30d" => Ok(Some(30 * 24 * HOUR)),
        other => Err(refuse(
            StatusCode::BAD_REQUEST,
            format!("{other:?} is not a period: 3h, 6h, 24h, 7d, 30d or all"),
        )),
    }
}

/// What every read answers beside its own: the account, its span, and what
/// it reflects.
fn heading(f: &Folded, alias: &str, period: Option<&str>, lifetime: bool) -> Value {
    json!({
        "venue": f.venue,
        "alias": alias,
        "epoch": f.epoch,
        "history_from": (f.epoch.is_none()).then_some(f.from),
        "lifetime": lifetime,
        "period": period.unwrap_or("all"),
        "total_includes_unrealised": period.unwrap_or("all") == "all",
        "computed_at": crate::now_micros(),
        "position": f.position,
        "openings_unknown": f.openings_unknown,
        "unresolved_pairs": f.unresolved,
    })
}

fn merge(mut into: Value, more: Value) -> Value {
    if let (Some(a), Value::Object(b)) = (into.as_object_mut(), more) {
        a.extend(b);
    }
    into
}

/// `GET /v1/strategies/{venue}/{alias}`: every strategy with its totals.
pub async fn list_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
    Query(q): Query<ReadQuery>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        let length = period(q.period.as_deref())?;
        let all = length.is_none();
        let f = folded(&markets, &venue, &alias, q.epoch).await?;
        let (books, earlier, attributed) =
            f.read(length.map(|l| crate::now_micros() - l), q.lifetime);
        let prices = prices(&markets, &venue, &alias, &books).await;
        let mut strategies = Vec::new();
        for (strategy, instruments) in &books {
            let mut sum = Figures {
                realised: Some(Num::ZERO),
                unrealised: Some(Num::ZERO),
                ..Figures::default()
            };
            let mut holdings = Vec::new();
            for (ticker, book) in instruments {
                let before = earlier
                    .as_ref()
                    .and_then(|e| e.get(strategy))
                    .and_then(|i| i.get(ticker));
                let account = Account {
                    venue: &venue,
                    alias: &alias,
                };
                let (_, figures, h) = instrument_json(account, ticker, book, before, all, &prices);
                sum.add(&figures);
                holdings.extend(h);
            }
            let (legs, unvalued) = exposure_json(&holdings, &prices, &markets.assets);
            strategies.push(json!({
                "strategy": strategy,
                "realised": sum.realised.map(|r| r.normalize().to_string()),
                "unrealised": sum.unrealised.map(|u| u.normalize().to_string()),
                "fees": sum.cost(sum.fees),
                "funding": sum.cost(sum.funding),
                "total": sum.total(all).map(|t| t.to_string()),
                "exposure": legs,
                "unvalued": unvalued,
                "stale": sum.unrealised.is_none(),
                "pnl_from": f.start_of(strategy, q.lifetime),
            }));
        }
        // Most recent first: the strategy whose newest fill is latest.
        let mut latest: BTreeMap<&str, i64> = BTreeMap::new();
        for a in &attributed {
            let t = time_of(&a.row);
            let e = latest.entry(a.strategy.as_str()).or_default();
            *e = (*e).max(t);
        }
        strategies.sort_by_key(|s| {
            std::cmp::Reverse(
                latest
                    .get(s["strategy"].as_str().unwrap_or(""))
                    .copied()
                    .unwrap_or(0),
            )
        });
        Ok::<_, Response>(
            Json(merge(
                heading(&f, &alias, q.period.as_deref(), q.lifetime),
                json!({ "strategies": strategies }),
            ))
            .into_response(),
        )
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// `GET /v1/strategies/{venue}/{alias}/{strategy}`: its instruments.
pub async fn strategy_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, strategy)): Path<(String, String, String)>,
    Query(q): Query<ReadQuery>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        let length = period(q.period.as_deref())?;
        let all = length.is_none();
        let f = folded(&markets, &venue, &alias, q.epoch).await?;
        let (books, earlier, _) = f.read(length.map(|l| crate::now_micros() - l), q.lifetime);
        let Some(instruments) = books.get(&strategy) else {
            let within = f
                .epoch
                .map(|e| format!(" in epoch {e}"))
                .unwrap_or_default();
            return Err(refuse(
                StatusCode::NOT_FOUND,
                format!("no strategy {strategy} on {venue}/{alias}{within}"),
            ));
        };
        let prices = prices(&markets, &venue, &alias, &books).await;
        let mut rows = Vec::new();
        for (ticker, book) in instruments {
            let before = earlier
                .as_ref()
                .and_then(|e| e.get(&strategy))
                .and_then(|i| i.get(ticker));
            let account = Account {
                venue: &venue,
                alias: &alias,
            };
            let (mut row, _, holding) =
                instrument_json(account, ticker, book, before, all, &prices);
            let (legs, unvalued) = exposure_json(
                &holding.into_iter().collect::<Vec<_>>(),
                &prices,
                &markets.assets,
            );
            row["exposure"] = legs;
            row["unvalued"] = unvalued;
            // The account's opening holding, where this strategy holds it.
            row["opening"] = json!(
                f.openings
                    .get(ticker)
                    .filter(|_| f.labels.opening(ticker) == strategy)
                    .map(|n| n.normalize().to_string())
            );
            rows.push(row);
        }
        Ok(Json(merge(
            heading(&f, &alias, q.period.as_deref(), q.lifetime),
            json!({
                "strategy": strategy,
                "pnl_from": f.start_of(&strategy, q.lifetime),
                "instruments": rows,
            }),
        ))
        .into_response())
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// Which of a strategy's fills to read.
#[derive(Debug, Default, Deserialize)]
pub struct FillsQuery {
    /// The epoch; the newest when not given.
    pub epoch: Option<u32>,
    /// Only this instrument.
    pub ticker: Option<String>,
    /// From this time, in microseconds.
    pub from: Option<i64>,
    /// Until this time, exclusive.
    pub to: Option<i64>,
}

/// `GET /v1/strategies/{venue}/{alias}/{strategy}/fills`: its fills, newest
/// first, each with its order id; an opening holding is one fill, its order
/// id `opening:<ticker>`.
pub async fn fills_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, strategy)): Path<(String, String, String)>,
    Query(q): Query<FillsQuery>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        let f = folded(&markets, &venue, &alias, q.epoch).await?;
        let (_, _, attributed) = f.run(None);
        // An opening holding is stated just before the history's start.
        let (from, to) = (q.from.unwrap_or(f.from - 1), q.to.unwrap_or(f.to));
        let mut rows: Vec<&Row> = attributed
            .iter()
            .filter(|a| a.strategy == strategy)
            .map(|a| &a.row)
            .filter(|r| q.ticker.as_deref().is_none_or(|t| ticker_of(r) == t))
            .filter(|r| (from..to).contains(&time_of(r)))
            .collect();
        rows.sort_by_key(|r| std::cmp::Reverse(time_of(r)));
        Ok::<_, Response>(
            Json(merge(
                heading(&f, &alias, None, false),
                json!({ "strategy": strategy, "rows": rows }),
            ))
            .into_response(),
        )
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

// ---- writes -----------------------------------------------------------------------

/// Store one order's override: `strategy` `None` clears it, leaving the
/// marker that keeps who cleared it, from what, and when.
async fn store_override(
    markets: &Shared,
    store: &kv::Store,
    key: &str,
    strategy: Option<&str>,
    from: &str,
    by: &str,
) -> Result<(), String> {
    let value = Override {
        strategy: strategy.map(str::to_string),
        from: from.to_string(),
        by: by.to_string(),
        at: crate::now_micros(),
        client_order_id: None,
    };
    store_value(markets, store, key, &value).await
}

/// Store one override as it is given.
async fn store_value(
    markets: &Shared,
    store: &kv::Store,
    key: &str,
    value: &Override,
) -> Result<(), String> {
    let strategy = value.strategy.as_deref();
    let by = value.by.as_str();
    let bytes = axum::body::Bytes::from(serde_json::to_vec(value).expect("serialises"));
    // Kept on the host first: a change not recorded is not made
    // (`add-state-backup`). A cleared override is a deleted key.
    let seq = crate::state::before(
        markets,
        STRATEGIES_BUCKET,
        key,
        strategy.is_some().then_some(&bytes[..]),
        by,
    )?;
    let written = write_override(store, key, strategy, bytes).await;
    if written.is_err() {
        crate::state::failed(markets, STRATEGIES_BUCKET, key, seq, by);
    }
    written
}

async fn write_override(
    store: &kv::Store,
    key: &str,
    strategy: Option<&str>,
    bytes: axum::body::Bytes,
) -> Result<(), String> {
    // Compare-and-set on the key's revision, once retried (design D2).
    for _ in 0..2 {
        let revision = store
            .entry(key)
            .await
            .map_err(|e| e.to_string())?
            .map(|e| e.revision);
        let written = match revision {
            Some(r) => store
                .update(key, bytes.clone(), r)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
            None => store
                .create(key, bytes.clone())
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
        };
        if written.is_ok() {
            if strategy.is_none() {
                store.delete(key).await.map_err(|e| e.to_string())?;
            }
            return Ok(());
        }
    }
    Err(format!("{key} changed while it was written; ask again"))
}

/// A move of one order, client id or opening holding.
#[derive(Debug, Deserialize)]
pub struct MoveBody {
    /// The strategy it moves to.
    pub strategy: String,
}

fn conflict(e: String) -> Response {
    refuse(StatusCode::CONFLICT, e)
}

/// `PUT /v1/strategies/{venue}/{alias}/orders/{order_id}`.
pub async fn move_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, order_id)): Path<(String, String, String)>,
    Json(body): Json<MoveBody>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        token("the order id", &order_id)?;
        strategy_name(&body.strategy)?;
        held_by_an_algo(&markets, &body.strategy)?;
        let f = folded(&markets, &venue, &alias, None).await?;
        let Some(from) = f.orders.get(&order_id) else {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                format!("no order {order_id} on {venue}/{alias}"),
            ));
        };
        if let Some((algo, _)) = f.algo_of.get(&order_id) {
            return Err(an_algos_order(&order_id, algo));
        }
        let store = bucket(&markets).await?;
        store_override(
            &markets,
            &store,
            &key(&venue, &alias, &order_id),
            Some(&body.strategy),
            from,
            client,
        )
        .await
        .map_err(conflict)?;
        Ok(
            Json(json!({"order_id": order_id, "strategy": body.strategy, "from": from}))
                .into_response(),
        )
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// `DELETE /v1/strategies/{venue}/{alias}/orders/{order_id}`.
pub async fn clear_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, order_id)): Path<(String, String, String)>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        token("the order id", &order_id)?;
        let f = folded(&markets, &venue, &alias, None).await?;
        let Some(from) = f.orders.get(&order_id) else {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                format!("no order {order_id} on {venue}/{alias}"),
            ));
        };
        let store = bucket(&markets).await?;
        let key = key(&venue, &alias, &order_id);
        let held = store
            .get(&key)
            .await
            .map_err(|e| refuse(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
        if held.is_none() {
            return Ok(
                Json(json!({"order_id": order_id, "strategy": from, "cleared": false}))
                    .into_response(),
            );
        }
        store_override(&markets, &store, &key, None, from, client)
            .await
            .map_err(conflict)?;
        // Without its own override: its client id's, else as placed, else
        // its venue.
        let mut labels = f.labels.clone();
        labels.orders.remove(&order_id);
        let now = effective(&order_id, &labels.by_order(&f.client_of), &f.placed, &venue);
        Ok(Json(json!({"order_id": order_id, "strategy": now, "cleared": true})).into_response())
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// `PUT /v1/strategies/{venue}/{alias}/client-ids/{client_id}`: an order's
/// strategy by the client id it is, or will be, placed with (design D1). No
/// order need carry it yet.
pub async fn client_id_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, cid)): Path<(String, String, String)>,
    Json(body): Json<MoveBody>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        client_id(&venue, &cid)?;
        strategy_name(&body.strategy)?;
        held_by_an_algo(&markets, &body.strategy)?;
        if galata_wire::algo_id::AlgoId::decode(&cid).is_some()
            && let Some((algo, _)) = crate::algos::numbers(&markets).await?.of(&cid)
        {
            return Err(an_algos_order(&cid, &algo));
        }
        let store = bucket(&markets).await?;
        let labels = overrides(&store, &venue, &alias).await?;
        let from = labels
            .client_ids
            .get(&cid)
            .cloned()
            .unwrap_or_else(|| venue.clone());
        store_override(
            &markets,
            &store,
            &client_key(&venue, &alias, &cid),
            Some(&body.strategy),
            &from,
            client,
        )
        .await
        .map_err(conflict)?;
        Ok(
            Json(json!({"client_id": cid, "strategy": body.strategy, "from": from}))
                .into_response(),
        )
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// `DELETE /v1/strategies/{venue}/{alias}/client-ids/{client_id}`.
pub async fn clear_client_id_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, cid)): Path<(String, String, String)>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        client_id(&venue, &cid)?;
        let store = bucket(&markets).await?;
        let labels = overrides(&store, &venue, &alias).await?;
        let Some(from) = labels.client_ids.get(&cid) else {
            return Ok(Json(json!({"client_id": cid, "cleared": false})).into_response());
        };
        store_override(
            &markets,
            &store,
            &client_key(&venue, &alias, &cid),
            None,
            from,
            client,
        )
        .await
        .map_err(conflict)?;
        Ok(Json(json!({"client_id": cid, "cleared": true})).into_response())
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// The opening holding of `ticker`, and its strategy now: refused where the
/// account holds none.
fn opening_of(f: &Folded, venue: &str, alias: &str, ticker: &str) -> Result<String, Response> {
    if let (true, Some((algo, _))) = (f.openings.contains_key(ticker), f.owner_of(ticker)) {
        Err(refuse(
            StatusCode::CONFLICT,
            format!(
                "{ticker} is algo {algo}'s instrument on {venue}/{alias}: \
                 its opening holding is {algo}'s and is never moved"
            ),
        ))
    } else if f.openings.contains_key(ticker) {
        Ok(f.labels.opening(ticker))
    } else {
        Err(refuse(
            StatusCode::NOT_FOUND,
            format!("{venue}/{alias} has no opening holding in {ticker}"),
        ))
    }
}

/// `PUT /v1/strategies/{venue}/{alias}/openings/{ticker}`: the whole opening
/// holding moved to one strategy.
pub async fn move_opening_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, ticker)): Path<(String, String, String)>,
    Json(body): Json<MoveBody>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        strategy_name(&body.strategy)?;
        let f = folded(&markets, &venue, &alias, None).await?;
        let from = opening_of(&f, &venue, &alias, &ticker)?;
        let store = bucket(&markets).await?;
        store_override(
            &markets,
            &store,
            &opening_key(&venue, &alias, &ticker),
            Some(&body.strategy),
            &from,
            client,
        )
        .await
        .map_err(conflict)?;
        Ok(
            Json(json!({"ticker": ticker, "strategy": body.strategy, "from": from}))
                .into_response(),
        )
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// `DELETE /v1/strategies/{venue}/{alias}/openings/{ticker}`: back under
/// `opening`.
pub async fn clear_opening_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, ticker)): Path<(String, String, String)>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        let f = folded(&markets, &venue, &alias, None).await?;
        let from = opening_of(&f, &venue, &alias, &ticker)?;
        if !f.labels.openings.contains_key(&ticker) {
            return Ok(
                Json(json!({"ticker": ticker, "strategy": OPENING, "cleared": false}))
                    .into_response(),
            );
        }
        let store = bucket(&markets).await?;
        store_override(
            &markets,
            &store,
            &opening_key(&venue, &alias, &ticker),
            None,
            &from,
            client,
        )
        .await
        .map_err(conflict)?;
        Ok(Json(json!({"ticker": ticker, "strategy": OPENING, "cleared": true})).into_response())
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// A move of several orders.
#[derive(Debug, Deserialize)]
pub struct MoveManyBody {
    /// The orders to move.
    pub order_ids: Vec<String>,
    /// The strategy they move to.
    pub strategy: String,
}

/// One thing a move or a rename writes: its key, how the answer names it,
/// and its strategy before.
struct Moving {
    key: String,
    name: String,
    from: String,
}

async fn move_all(markets: &Shared, client: &str, moving: Vec<Moving>, to: &str) -> Response {
    let store = match bucket(markets).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    let (mut moved, mut not_moved) = (Vec::new(), Vec::new());
    for m in moving {
        match store_override(markets, &store, &m.key, Some(to), &m.from, client).await {
            Ok(()) => moved.push(m.name),
            Err(why) => not_moved.push(json!({"order_id": m.name, "why": why})),
        }
    }
    let status = if not_moved.is_empty() {
        StatusCode::OK
    } else {
        StatusCode::CONFLICT
    };
    (
        status,
        Json(json!({"strategy": to, "moved": moved, "not_moved": not_moved})),
    )
        .into_response()
}

/// `POST /v1/strategies/{venue}/{alias}/move`: every order checked before
/// any is moved.
pub async fn move_many_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
    Json(body): Json<MoveManyBody>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        strategy_name(&body.strategy)?;
        held_by_an_algo(&markets, &body.strategy)?;
        let f = folded(&markets, &venue, &alias, None).await?;
        let mut moving = Vec::new();
        for id in &body.order_ids {
            token("the order id", id)?;
            let Some(from) = f.orders.get(id) else {
                return Err(refuse(
                    StatusCode::NOT_FOUND,
                    format!("no order {id} on {venue}/{alias}; no order was moved"),
                ));
            };
            if let Some((algo, _)) = f.algo_of.get(id) {
                return Err(an_algos_order(id, algo));
            }
            moving.push(Moving {
                key: key(&venue, &alias, id),
                name: id.clone(),
                from: from.clone(),
            });
        }
        Ok(move_all(&markets, client, moving, &body.strategy).await)
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// A rename of a strategy on an account.
#[derive(Debug, Deserialize)]
pub struct RenameBody {
    /// The strategy renamed.
    pub from: String,
    /// Its new name.
    pub to: String,
}

/// `POST /v1/strategies/{venue}/{alias}/rename`: every order and opening
/// holding whose strategy is `from` now, by default included, moved to `to`.
pub async fn rename_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
    Json(body): Json<RenameBody>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        strategy_name(&body.to)?;
        held_by_an_algo(&markets, &body.from)?;
        held_by_an_algo(&markets, &body.to)?;
        let f = folded(&markets, &venue, &alias, None).await?;
        let mut moving: Vec<Moving> = f
            .orders
            .iter()
            .filter(|(_, s)| **s == body.from)
            .map(|(id, s)| Moving {
                key: key(&venue, &alias, id),
                name: id.clone(),
                from: s.clone(),
            })
            .collect();
        for ticker in f.openings.keys() {
            let now = f.labels.opening(ticker);
            if now == body.from {
                moving.push(Moving {
                    key: opening_key(&venue, &alias, ticker),
                    name: format!("{OPENING_ORDER}{ticker}"),
                    from: now,
                });
            }
        }
        if moving.is_empty() {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                format!("nothing on {venue}/{alias} is under {}", body.from),
            ));
        }
        Ok(move_all(&markets, client, moving, &body.to).await)
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// Each change kept under one key, in order.
async fn changes(store: &kv::Store, key: String) -> Vec<Value> {
    let mut changes = Vec::new();
    if let Ok(mut history) = store.history(key).await {
        while let Some(Ok(entry)) = history.next().await {
            if let Ok(o) = serde_json::from_slice::<Override>(&entry.value) {
                changes.push(json!({
                    "strategy": o.strategy,
                    "from": o.from,
                    "by": o.by,
                    "at": o.at,
                }));
            }
            if entry.delta == 0 {
                break;
            }
        }
    }
    changes
}

/// `GET /v1/strategies/{venue}/{alias}/orders/{order_id}/history`: each
/// change of the order's label, in order.
pub async fn history_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, order_id)): Path<(String, String, String)>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        token("the order id", &order_id)?;
        let store = bucket(&markets).await?;
        let changes = changes(&store, key(&venue, &alias, &order_id)).await;
        Ok::<_, Response>(Json(json!({"order_id": order_id, "changes": changes})).into_response())
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// `GET /v1/strategies/{venue}/{alias}/openings/{ticker}/history`.
pub async fn opening_history_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, ticker)): Path<(String, String, String)>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        let store = bucket(&markets).await?;
        let changes = changes(&store, opening_key(&venue, &alias, &ticker)).await;
        Ok::<_, Response>(Json(json!({"ticker": ticker, "changes": changes})).into_response())
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

// ---- a strategy's PnL start --------------------------------------------------------

/// How near now a start is for the live marks to be its prices.
const LIVE_WITHIN_MICROS: i64 = 120_000_000;

/// A start set: when, and prices the client gives for what was held then.
#[derive(Debug, Default, Deserialize)]
pub struct StartBody {
    /// In micros; now where not given.
    pub at: Option<i64>,
    /// By instrument, decimal strings: used before the live marks or tape.
    #[serde(default)]
    pub marks: BTreeMap<String, String>,
}

/// **The price of `ticker` at `at` from the tape**: the close of the minute
/// that ended at or before it, else the open of the minute holding it.
fn tape_price(root: &std::path::Path, venue: &str, ticker: &str, at: i64) -> Option<Num> {
    use galata_datawatch::tape::bars::{self, Period, SCALE};
    let minute = Period::parse("1m").ok()?;
    // The minute holding `at`, and the one before it, which ended by then.
    let holding = minute.start_of(at);
    let ended = holding - minute.micros();
    let (_, sources) =
        crate::periods::sources(root, venue, ticker, ended, holding + minute.micros()).ok()?;
    let raw = match bars::bar_at(&sources, minute, ended, &[]) {
        Some(bar) => bar.close,
        None => bars::bar_at(&sources, minute, holding, &[])?.open,
    };
    Num::try_from_i128_with_scale(raw, u32::from(SCALE.unsigned_abs()))
        .ok()
        .map(|n| n.normalize())
}

/// One strategy's PnL start key's stored value.
async fn stored_start(store: &kv::Store, key: &str) -> Option<PnlStart> {
    let bytes = store.get(key).await.ok()??;
    serde_json::from_slice(&bytes).ok()
}

async fn store_start(
    markets: &Shared,
    store: &kv::Store,
    key: &str,
    value: &PnlStart,
) -> Result<(), String> {
    let bytes = axum::body::Bytes::from(serde_json::to_vec(value).expect("serialises"));
    let kept = value.at.is_some();
    let seq = crate::state::before(
        markets,
        STRATEGIES_BUCKET,
        key,
        kept.then_some(&bytes[..]),
        &value.by,
    )?;
    let written = write_override(store, key, kept.then_some("pnl-from"), bytes).await;
    if written.is_err() {
        crate::state::failed(markets, STRATEGIES_BUCKET, key, seq, &value.by);
    }
    written
}

/// `PUT /v1/strategies/{venue}/{alias}/{strategy}/pnl-from`: the strategy's
/// PnL counts from `at` (now where not given). Each instrument it held then
/// is entered at a price: the client's, else the live mark where `at` is
/// within two minutes of now, else the tape's. Refused, naming them, where
/// any has none, and nothing is stored.
pub async fn set_start_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, strategy)): Path<(String, String, String)>,
    Json(body): Json<StartBody>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        strategy_name(&strategy)?;
        let now = crate::now_micros();
        let at = body.at.unwrap_or(now);
        if at > now {
            return Err(invalid(format!(
                "{at} is in the future: a start is now or before"
            )));
        }
        let mut given = BTreeMap::new();
        for (ticker, mark) in &body.marks {
            match Num::from_str(mark) {
                Ok(m) if m.is_sign_positive() && !m.is_zero() => {
                    given.insert(ticker.clone(), m);
                }
                _ => return Err(invalid(format!("{ticker}'s mark {mark:?} is not a price"))),
            }
        }
        let f = folded(&markets, &venue, &alias, None).await?;
        let (books, held_then, _) = f.run_with(Some(at), &BTreeMap::new());
        if !books.contains_key(&strategy) {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                format!("no strategy {strategy} on {venue}/{alias}"),
            ));
        }
        let held: Vec<(String, Option<String>)> = held_then
            .unwrap_or_default()
            .remove(&strategy)
            .unwrap_or_default()
            .into_iter()
            .filter(|(_, b)| !b.size.is_zero())
            .map(|(t, b)| (t, b.venue))
            .collect();
        let live = if now - at <= LIVE_WITHIN_MICROS {
            prices(&markets, &venue, &alias, &books).await.marks
        } else {
            BTreeMap::new()
        };
        let (mut marks, mut sources, mut missing) = (BTreeMap::new(), BTreeMap::new(), Vec::new());
        for (ticker, stated_venue) in held {
            let found = if let Some(m) = given.get(&ticker) {
                Some((*m, "given"))
            } else if let Some(m) = live.get(&ticker) {
                Some((*m, "live"))
            } else {
                let (root, tape_venue, t) = (
                    markets.tape.clone(),
                    stated_venue.unwrap_or_else(|| venue.clone()),
                    ticker.clone(),
                );
                tokio::task::spawn_blocking(move || tape_price(&root, &tape_venue, &t, at))
                    .await
                    .ok()
                    .flatten()
                    .map(|m| (m, "tape"))
            };
            match found {
                Some((m, source)) => {
                    marks.insert(ticker.clone(), m.normalize().to_string());
                    sources.insert(ticker, source.to_string());
                }
                None => missing.push(ticker),
            }
        }
        if !missing.is_empty() {
            return Err(invalid(format!(
                "no price at {at} for {}: give `marks`, or ask again once the tape holds that minute",
                missing.join(", ")
            )));
        }
        let store = bucket(&markets).await?;
        let key = pnl_from_key(&venue, &alias, &strategy);
        let before = stored_start(&store, &key).await.and_then(|s| s.at);
        let value = PnlStart {
            at: Some(at),
            marks,
            sources,
            before,
            by: client.to_string(),
            set_at: now,
        };
        store_start(&markets, &store, &key, &value)
            .await
            .map_err(conflict)?;
        Ok(Json(json!({
            "strategy": strategy,
            "pnl_from": at,
            "marks": value.marks,
            "sources": value.sources,
            "before": before,
        }))
        .into_response())
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// `DELETE /v1/strategies/{venue}/{alias}/{strategy}/pnl-from`: its PnL is
/// its whole history again.
pub async fn clear_start_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, strategy)): Path<(String, String, String)>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        strategy_name(&strategy)?;
        let store = bucket(&markets).await?;
        let key = pnl_from_key(&venue, &alias, &strategy);
        let Some(before) = stored_start(&store, &key).await.and_then(|s| s.at) else {
            return Ok(Json(json!({"strategy": strategy, "cleared": false})).into_response());
        };
        let value = PnlStart {
            at: None,
            marks: BTreeMap::new(),
            sources: BTreeMap::new(),
            before: Some(before),
            by: client.to_string(),
            set_at: crate::now_micros(),
        };
        store_start(&markets, &store, &key, &value)
            .await
            .map_err(conflict)?;
        Ok(Json(json!({"strategy": strategy, "cleared": true, "before": before})).into_response())
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// `GET /v1/strategies/{venue}/{alias}/{strategy}/pnl-from/history`: each
/// start set or cleared, in order.
pub async fn start_history_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias, strategy)): Path<(String, String, String)>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        token("the strategy", &strategy)?;
        let store = bucket(&markets).await?;
        let mut changes = Vec::new();
        if let Ok(mut history) = store.history(pnl_from_key(&venue, &alias, &strategy)).await {
            while let Some(Ok(entry)) = history.next().await {
                if let Ok(s) = serde_json::from_slice::<PnlStart>(&entry.value) {
                    changes.push(serde_json::to_value(s).unwrap_or(Value::Null));
                }
                if entry.delta == 0 {
                    break;
                }
            }
        }
        Ok::<_, Response>(Json(json!({"strategy": strategy, "changes": changes})).into_response())
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

// ---- rolling PnL (add-telegram-app, rolling-pnl) ---------------------------

/// How many closes at a window's start are read from the tape at once.
const CLOSES_AT_ONCE: usize = 8;

/// The windows rolling PnL is stated over, each ending at the request.
pub const ROLLING: [(&str, i64); 3] = [
    ("3h", 3 * 3_600_000_000),
    ("6h", 6 * 3_600_000_000),
    ("1d", 24 * 3_600_000_000),
];

/// **One position's PnL over a window** (`rolling-pnl`, "A position's
/// rolling PnL is marked to market"): realised in the window, less fees,
/// plus funding, plus its unrealised PnL now less its unrealised PnL at the
/// window's start. `Err` names the mark it lacks.
pub fn position_pnl(
    now: &Ledger,
    start: Option<&Ledger>,
    mark_now: Option<Num>,
    mark_start: Option<Num>,
) -> Result<Num, String> {
    let (realised, fees, funding) = now.since(start);
    let realised = realised.ok_or("a close in the window has no known entry")?;
    if !now.costs_known_since(start) {
        return Err("a fee in the window is not stated".into());
    }
    let unrealised = |l: &Ledger, mark: Option<Num>, when: &str| -> Result<Num, String> {
        if l.size.is_zero() {
            return Ok(Num::ZERO);
        }
        if l.entry_unknown {
            return Err(format!("its entry {when} is not known"));
        }
        let mark = mark.ok_or_else(|| format!("no mark is held for {when}"))?;
        Ok(l.size * (mark - l.entry))
    };
    let u_now = unrealised(now, mark_now, "now")?;
    let u_start = match start {
        Some(l) => unrealised(l, mark_start, "the window's start")?,
        None => Num::ZERO,
    };
    Ok(money(realised + u_now - u_start - fees + funding))
}

/// The newest close at or before `at` of `ticker` on `venue`: its one-minute
/// candles, else its sampled marks built into minutes.
async fn close_at(markets: &Shared, venue: &str, ticker: &str, at: i64) -> Option<Num> {
    for series in [None, Some("mark")] {
        let query = crate::periods::CandleQuery {
            venue: venue.to_string(),
            ticker: ticker.to_string(),
            period: "1m".into(),
            from: at - 15 * 60_000_000,
            to: at + 1,
            format: Some("json".into()),
            series: series.map(str::to_string),
        };
        let root = markets.tape.clone();
        let max = markets.limits.bars;
        let answer = tokio::task::spawn_blocking(move || {
            crate::periods::read(&root, &query, max).map(|a| crate::periods::as_json(&query, &a))
        })
        .await
        .ok()
        .and_then(Result::ok);
        let close = answer.and_then(|a| {
            a["bars"]
                .as_array()?
                .iter()
                .filter(|b| b["start_micros"].as_i64().is_some_and(|s| s <= at))
                .max_by_key(|b| b["start_micros"].as_i64())
                .and_then(|b| b["close"].as_str().and_then(|c| Num::from_str(c).ok()))
        });
        if close.is_some() {
            return close;
        }
    }
    None
}

/// **One account's rolling PnL**: each position's over each window of
/// [`ROLLING`], and the account's, the sum of its positions', naming those
/// left out. Positions are by strategy and instrument, as the drill-down
/// keeps them, with the whole history (no strategy's PnL start applies).
pub async fn rolling_account(
    markets: &Shared,
    venue: &str,
    alias: &str,
    now: i64,
) -> Result<Value, Response> {
    let f = folded(markets, venue, alias, None).await?;
    let (books, _, _) = f.read(None, true);
    let prices = prices(markets, venue, alias, &books).await;
    // Each window's books at its start, then every close at a start a
    // position held then needs, read together (at most CLOSES_AT_ONCE at a
    // time) before any figure is computed.
    let starts: Vec<(&str, i64, Books)> = ROLLING
        .iter()
        .map(|(name, length)| {
            let start = now - length;
            let (_, earlier, _) = f.read(Some(start), true);
            (*name, start, earlier.unwrap_or_default())
        })
        .collect();
    let mut wanted: BTreeSet<(String, String, i64)> = BTreeSet::new();
    for (_, start, earlier) in &starts {
        for (strategy, instruments) in earlier {
            for (ticker, then) in instruments {
                if then.ledger.size.is_zero() {
                    continue;
                }
                let mark_venue = books
                    .get(strategy)
                    .and_then(|i| i.get(ticker))
                    .unwrap_or(then)
                    .venue
                    .clone()
                    .unwrap_or_else(|| venue.to_string());
                wanted.insert((mark_venue, ticker.clone(), *start));
            }
        }
    }
    let closes: BTreeMap<(String, String, i64), Option<Num>> = futures_util::stream::iter(wanted)
        .map(|(v, t, at)| async move {
            let close = close_at(markets, &v, &t, at).await;
            ((v, t, at), close)
        })
        .buffer_unordered(CLOSES_AT_ONCE)
        .collect()
        .await;
    let mut positions: BTreeMap<(String, String), Value> = BTreeMap::new();
    let mut windows = serde_json::Map::new();
    for (name, start, earlier) in starts {
        let mut keys: BTreeSet<(String, String)> = BTreeSet::new();
        for b in [&books, &earlier] {
            for (strategy, instruments) in b {
                for ticker in instruments.keys() {
                    keys.insert((strategy.clone(), ticker.clone()));
                }
            }
        }
        let mut total = Num::ZERO;
        let mut left_out = Vec::new();
        for (strategy, ticker) in keys {
            let held_now = books.get(&strategy).and_then(|i| i.get(&ticker));
            let held_then = earlier.get(&strategy).and_then(|i| i.get(&ticker));
            let at_now = held_now.map(|b| b.ledger.clone()).unwrap_or_default();
            let then = held_then.map(|b| &b.ledger);
            let mark_venue = held_now
                .or(held_then)
                .and_then(|b| b.venue.clone())
                .unwrap_or_else(|| venue.to_string());
            let mark_start = match then {
                Some(l) if !l.size.is_zero() => closes
                    .get(&(mark_venue, ticker.clone(), start))
                    .copied()
                    .flatten(),
                _ => None,
            };
            let figure = position_pnl(
                &at_now,
                then,
                prices.marks.get(&ticker).copied(),
                mark_start,
            );
            let entry = positions
                .entry((strategy.clone(), ticker.clone()))
                .or_insert_with(|| {
                    json!({
                        "strategy": strategy,
                        "ticker": ticker,
                        "size": at_now.size.normalize().to_string(),
                        "pnl": {},
                        "missing": {},
                    })
                });
            match figure {
                Ok(pnl) => {
                    total += pnl;
                    entry["pnl"][name] = json!(pnl.normalize().to_string());
                }
                Err(why) => {
                    entry["pnl"][name] = Value::Null;
                    entry["missing"][name] = json!(why);
                    left_out.push(format!("{strategy}/{ticker}"));
                }
            }
        }
        windows.insert(
            name.to_string(),
            json!({
                "from_micros": start,
                "to_micros": now,
                "pnl": money(total).normalize().to_string(),
                "left_out": left_out,
            }),
        );
    }
    Ok(json!({
        "venue": venue,
        "alias": alias,
        "windows": windows,
        "positions": positions.into_values().collect::<Vec<_>>(),
    }))
}

/// **Sum accounts' rolling PnL** into the book's and each algo's, by the
/// strategy each algo's record names (`rolling-pnl`, "Algo, account and book
/// PnL are sums of positions").
pub fn rolling_sum(accounts: &[Value], algo_of: &BTreeMap<String, String>, now: i64) -> Value {
    let mut book: BTreeMap<&str, (Num, Vec<String>)> = BTreeMap::new();
    let mut algos: BTreeMap<String, BTreeMap<&str, (Num, Vec<String>)>> = BTreeMap::new();
    for algo in algo_of.values() {
        algos.entry(algo.clone()).or_default();
    }
    for account in accounts {
        let where_ = format!(
            "{}/{}",
            account["venue"].as_str().unwrap_or(""),
            account["alias"].as_str().unwrap_or("")
        );
        for (name, _) in ROLLING {
            let w = &account["windows"][name];
            let slot = book.entry(name).or_default();
            slot.0 += w["pnl"]
                .as_str()
                .and_then(|p| Num::from_str(p).ok())
                .unwrap_or_default();
            for l in w["left_out"].as_array().into_iter().flatten() {
                slot.1
                    .push(format!("{where_} {}", l.as_str().unwrap_or("")));
            }
        }
        for position in account["positions"].as_array().into_iter().flatten() {
            let Some(algo) = position["strategy"].as_str().and_then(|s| algo_of.get(s)) else {
                continue;
            };
            for (name, _) in ROLLING {
                let slot = algos
                    .entry(algo.clone())
                    .or_default()
                    .entry(name)
                    .or_default();
                match position["pnl"][name]
                    .as_str()
                    .and_then(|p| Num::from_str(p).ok())
                {
                    Some(p) => slot.0 += p,
                    None => slot.1.push(format!(
                        "{where_} {}",
                        position["ticker"].as_str().unwrap_or("")
                    )),
                }
            }
        }
    }
    let figure = |m: &BTreeMap<&str, (Num, Vec<String>)>| -> Value {
        ROLLING
            .iter()
            .map(|(name, length)| {
                let (pnl, left_out) = m.get(name).cloned().unwrap_or_default();
                (
                    name.to_string(),
                    json!({
                        "from_micros": now - length,
                        "to_micros": now,
                        "pnl": money(pnl).normalize().to_string(),
                        "left_out": left_out,
                    }),
                )
            })
            .collect::<serde_json::Map<_, _>>()
            .into()
    };
    json!({
        "book": figure(&book),
        "algos": algos.iter().map(|(a, m)| (a.clone(), figure(m))).collect::<serde_json::Map<_, _>>(),
    })
}

/// `GET /v1/pnl/rolling`: the book's, each real account's, each algo's and
/// each position's PnL over 3h, 6h and 1d to now. Computed when asked and
/// kept nowhere.
pub async fn rolling_route(State(markets): State<Shared>) -> Response {
    let now = crate::now_micros();
    let held = match crate::accounts::real_accounts(&markets).await {
        Ok(held) => held,
        Err(refused) => return refused.into_response(),
    };
    // Accounts are independent: computed together, answered in their order.
    let computed = futures_util::future::join_all(
        held.iter()
            .map(|(venue, alias)| rolling_account(&markets, venue, alias, now)),
    )
    .await;
    let mut accounts = Vec::new();
    for account in computed {
        match account {
            Ok(account) => accounts.push(account),
            Err(refused) => return refused,
        }
    }
    let algo_of: BTreeMap<String, String> = markets
        .algos
        .all()
        .into_iter()
        .map(|(name, record)| (record.strategy, name))
        .collect();
    let mut answer = rolling_sum(&accounts, &algo_of, now);
    answer["as_of_micros"] = json!(now);
    answer["accounts"] = Value::Array(accounts);
    Json(answer).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_real_accounts_fills_are_folded_from_where_its_books_begin() {
        let row = |at: i64| -> Row { serde_json::from_value(json!({"at_micros": at})).unwrap() };
        let mut rows = Epoch {
            updates: vec![row(1), row(5)],
            fills: vec![row(1), row(4), row(5)],
            funding: vec![row(2), row(6)],
        };
        since(&mut rows, 4);
        assert_eq!(rows.fills.iter().map(time_of).collect::<Vec<_>>(), [4, 5]);
        assert_eq!(rows.funding.iter().map(time_of).collect::<Vec<_>>(), [6]);
        assert_eq!(rows.updates.len(), 2, "every update kept, for client ids");
    }

    fn n(s: &str) -> Num {
        Num::from_str(s).unwrap()
    }

    fn ledger(size: &str, entry: &str, realised: &str, fees: &str) -> Ledger {
        Ledger {
            size: n(size),
            entry: n(entry),
            realised: n(realised),
            fees: n(fees),
            ..Ledger::default()
        }
    }

    #[test]
    fn a_position_held_through_the_window_is_marked_from_start_to_now() {
        // rolling-pnl: 2.4 ETH from 3,395.05 to 3,412.6, no fills or funding.
        let held = ledger("2.4", "3300", "0", "0");
        let pnl = position_pnl(&held, Some(&held), Some(n("3412.6")), Some(n("3395.05")));
        assert_eq!(pnl, Ok(n("42.12")));
        // Short: the same move loses.
        let short = ledger("-2.4", "3300", "0", "0");
        let pnl = position_pnl(&short, Some(&short), Some(n("3412.6")), Some(n("3395.05")));
        assert_eq!(pnl, Ok(n("-42.12")));
    }

    #[test]
    fn a_position_opened_in_the_window_counts_from_its_opening() {
        // 1 SOL bought at 210.00 with a 0.10 fee, none before; marked 212.35.
        let now = ledger("1", "210", "0", "0.1");
        let pnl = position_pnl(&now, None, Some(n("212.35")), None);
        assert_eq!(pnl, Ok(n("2.25")));
        // Closed again inside it: realised alone.
        let closed = ledger("0", "0", "5", "0.2");
        assert_eq!(position_pnl(&closed, None, None, None), Ok(n("4.8")));
    }

    #[test]
    fn a_position_with_no_mark_is_left_out_saying_which() {
        let held = ledger("1", "100", "0", "0");
        let why = position_pnl(&held, Some(&held), Some(n("101")), None).unwrap_err();
        assert!(why.contains("the window's start"), "{why}");
        let why = position_pnl(&held, Some(&held), None, Some(n("100"))).unwrap_err();
        assert!(why.contains("now"), "{why}");
        // Flat then and now needs no mark.
        let flat = Ledger::default();
        assert_eq!(position_pnl(&flat, Some(&flat), None, None), Ok(Num::ZERO));
    }

    #[test]
    fn the_book_and_each_algo_are_sums_of_positions() {
        let window = |pnl: &str, left: &[&str]| json!({"pnl": pnl, "left_out": left});
        let account = |alias: &str, w3: Value, positions: Value| {
            json!({
                "venue": "hyperliquid", "alias": alias,
                "windows": {"3h": w3, "6h": window("0", &[]), "1d": window("0", &[])},
                "positions": positions,
            })
        };
        let a = account(
            "acct_s1",
            window("50.85", &[]),
            json!([
                {"strategy": "s1", "ticker": "ETH", "pnl": {"3h": "42.1", "6h": "0", "1d": "0"}},
                {"strategy": "s1", "ticker": "BTC", "pnl": {"3h": null, "6h": "0", "1d": "0"}},
                {"strategy": "hand", "ticker": "SOL", "pnl": {"3h": "8.75", "6h": "0", "1d": "0"}},
            ]),
        );
        let b = account("acct", window("-40.9", &["hand/GOLD"]), json!([]));
        let algo_of = BTreeMap::from([("s1".to_string(), "a1".to_string())]);
        let sum = rolling_sum(&[a, b], &algo_of, 1_000);
        assert_eq!(sum["book"]["3h"]["pnl"], "9.95");
        assert_eq!(
            sum["book"]["3h"]["left_out"],
            json!(["hyperliquid/acct hand/GOLD"])
        );
        assert_eq!(sum["book"]["3h"]["to_micros"], 1_000);
        assert_eq!(sum["algos"]["a1"]["3h"]["pnl"], "42.1");
        assert_eq!(
            sum["algos"]["a1"]["3h"]["left_out"],
            json!(["hyperliquid/acct_s1 BTC"])
        );
    }

    fn fill(order: &str, side: &str, size: &str, price: &str, at: i64) -> Row {
        let v = json!({"ticker": "BTC", "order_id": order, "side": side, "size": size,
            "price": price, "fee": "0", "at_micros": at, "direction": "Open Long"});
        v.as_object().unwrap().clone()
    }

    #[test]
    fn a_slice_of_a_recorded_twap_takes_its_strategy_below_an_override() {
        let slice = |order: &str, twap: Option<u64>| {
            let mut row = fill(order, "bid", "0.01", "100", 1);
            row.insert("twap_id".into(), json!(twap));
            row
        };
        let fills = vec![
            // A slice of galata's TWAP 71.
            slice("9001", Some(71)),
            // A slice of a TWAP started on the venue's site.
            slice("9002", Some(99)),
            // An ordinary fill.
            slice("9003", None),
            // A slice moved by an override by order id.
            slice("9004", Some(71)),
        ];
        let twaps = BTreeMap::from([(71, "basis-carry".to_string())]);
        let mut placed = BTreeMap::new();
        place_twap_slices(&fills, &twaps, &mut placed);
        assert_eq!(placed.get("9001").map(String::as_str), Some("basis-carry"));
        assert!(!placed.contains_key("9002") && !placed.contains_key("9003"));
        let overrides = BTreeMap::from([("9004".to_string(), "trend".to_string())]);
        let of = |id: &str| effective(id, &overrides, &placed, "hyperliquid");
        assert_eq!(of("9001"), "basis-carry");
        assert_eq!(
            of("9002"),
            "hyperliquid",
            "a hand TWAP's slice is the venue's"
        );
        assert_eq!(of("9004"), "trend", "an override wins");
        // A strategy an order was placed with is never replaced by a record.
        let mut placed = BTreeMap::from([("9001".to_string(), "momentum".to_string())]);
        place_twap_slices(&fills, &twaps, &mut placed);
        assert_eq!(placed["9001"], "momentum");
    }

    fn funding(usdc: &str, at: i64) -> Row {
        json!({"ticker": "BTC", "usdc": usdc, "at_micros": at})
            .as_object()
            .unwrap()
            .clone()
    }

    fn by_order(id: &str) -> String {
        match id {
            "a" => "hyperliquid".into(),
            "b" => "basis-carry".into(),
            _ => "trend".into(),
        }
    }

    #[test]
    fn opposite_strategies_hold_their_own_positions() {
        let (books, _) = fold(
            &[
                fill("a", "bid", "2", "91000", 1),
                fill("b", "ask", "1", "93000", 2),
            ],
            &[],
            by_order,
        );
        let hl = &books["hyperliquid"]["BTC"];
        let basis = &books["basis-carry"]["BTC"];
        assert_eq!((hl.size, hl.entry), (n("2"), n("91000")));
        assert_eq!((basis.size, basis.entry), (n("-1"), n("93000")));
        let net: Num = books.values().map(|i| i["BTC"].size).sum();
        assert_eq!(net, n("1"), "the account's net position");
        assert_eq!(hl.realised + basis.realised, Num::ZERO, "each only opened");
    }

    #[test]
    fn a_partial_close_realises_by_the_strategys_average_cost() {
        let (books, _) = fold(
            &[
                fill("t", "bid", "2", "90000", 1),
                fill("t", "ask", "1", "92000", 2),
            ],
            &[],
            by_order,
        );
        let t = &books["trend"]["BTC"];
        assert_eq!((t.size, t.realised), (n("1"), n("2000")));
        // At a mark of 91,000, 1,000 unrealised.
        assert_eq!(t.size * (n("91000") - t.entry), n("1000"));
    }

    #[test]
    fn totals_reconcile_when_strategies_trade_against_each_other() {
        // `hyperliquid` +2 at 91,000, then `basis-carry` −1 at 93,000; mark 92,000.
        let (books, _) = fold(
            &[
                fill("a", "bid", "2", "91000", 1),
                fill("b", "ask", "1", "93000", 2),
            ],
            &[],
            by_order,
        );
        let mark = n("92000");
        let total: Num = books
            .values()
            .map(|i| i["BTC"].realised + i["BTC"].size * (mark - i["BTC"].entry))
            .sum();
        // The account: net +2 at 91,000, 1 sold at 93,000 (2,000 realised),
        // 1 left at 91,000 (1,000 unrealised at 92,000).
        assert_eq!(total, n("3000"));
    }

    #[test]
    fn funding_on_opposite_positions_splits_by_signed_share_and_sums_exactly() {
        let (books, _) = fold(
            &[
                fill("a", "bid", "2", "91000", 1),
                fill("b", "ask", "1", "93000", 2),
            ],
            &[funding("-9", 3)],
            by_order,
        );
        assert_eq!(books["hyperliquid"]["BTC"].funding, n("-18"));
        assert_eq!(books["basis-carry"]["BTC"].funding, n("9"));
        // An awkward payment still sums to the cent and beyond.
        let (books, _) = fold(
            &[
                fill("a", "bid", "2", "91000", 1),
                fill("b", "bid", "1", "91000", 2),
                fill("t", "bid", "4", "91000", 2),
            ],
            &[funding("-0.0000123457", 3)],
            by_order,
        );
        let parts: Num = books.values().map(|i| i["BTC"].funding).sum();
        assert_eq!(parts, n("-0.0000123457"));
    }

    #[test]
    fn funding_with_no_net_position_is_unattributed() {
        let (books, _) = fold(
            &[
                fill("a", "bid", "1", "91000", 1),
                fill("b", "ask", "1", "93000", 2),
            ],
            &[funding("-1", 3)],
            by_order,
        );
        assert_eq!(books[UNATTRIBUTED]["BTC"].funding, n("-1"));
    }

    #[test]
    fn a_settlement_closes_each_strategys_own_position() {
        let mut settle = fill("settlement-BTC", "ask", "3", "2000", 9);
        settle.insert("ticker".into(), json!("BTC"));
        let (books, attributed) = fold(
            &[
                fill("a", "bid", "2", "1000", 1),
                fill("b", "bid", "1", "1500", 2),
                settle,
            ],
            &[],
            by_order,
        );
        assert_eq!(books["hyperliquid"]["BTC"].realised, n("2000"));
        assert_eq!(books["basis-carry"]["BTC"].realised, n("500"));
        assert!(books.values().all(|i| i["BTC"].size.is_zero()));
        assert_eq!(attributed.len(), 4);
    }

    #[test]
    fn precedence_is_override_then_placed_then_venue() {
        let overrides = BTreeMap::from([("2".to_string(), "momentum".to_string())]);
        let placed = BTreeMap::from([
            ("1".to_string(), "basis-carry".to_string()),
            ("2".to_string(), "hyperliquid".to_string()),
        ]);
        assert_eq!(effective("1", &overrides, &placed, "paper"), "basis-carry");
        assert_eq!(effective("2", &overrides, &placed, "paper"), "momentum");
        assert_eq!(
            effective("3", &overrides, &placed, "hyperliquid"),
            "hyperliquid"
        );
    }

    #[test]
    fn an_algo_id_sits_below_an_override_and_above_the_placed_strategy() {
        // As `folded` composes them: the algo's strategy laid over what the
        // order was placed with, the overrides above both.
        let mut placed = BTreeMap::from([("1".to_string(), "hyperliquid".to_string())]);
        placed.insert("1".to_string(), "s1".to_string());
        assert_eq!(
            effective("1", &BTreeMap::new(), &placed, "hyperliquid"),
            "s1"
        );
        let moved = BTreeMap::from([("1".to_string(), "manual".to_string())]);
        assert_eq!(effective("1", &moved, &placed, "hyperliquid"), "manual");
    }

    #[test]
    fn a_route_word_is_never_a_strategy() {
        for word in ["orders", "move", "rename", "unattributed", "basis.carry"] {
            assert!(strategy_name(word).is_err(), "{word}");
        }
        assert!(strategy_name("basis-carry").is_ok());
    }

    /// A small deterministic generator, so the property tests need no crate.
    struct Lcg(u64);

    impl Lcg {
        fn next(&mut self, below: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.0 >> 33) % below
        }
    }

    #[test]
    fn strategy_books_reconcile_with_the_accounts_own_book() {
        let mut rng = Lcg(7);
        for _ in 0..200 {
            let mut fills = Vec::new();
            let mut account = Book::default();
            for i in 0..12 {
                let order = ["a", "b", "t"][rng.next(3) as usize];
                let side = if rng.next(2) == 0 { "bid" } else { "ask" };
                let size = Num::from(rng.next(9) + 1) / Num::from(4);
                let price = Num::from(90_000 + rng.next(4_000));
                let signed = if side == "bid" { size } else { -size };
                account.fill(signed, price);
                fills.push(fill(order, side, &size.to_string(), &price.to_string(), i));
            }
            let (books, _) = fold(&fills, &[], by_order);
            let mark = Num::from(91_500);
            let net: Num = books
                .values()
                .filter_map(|i| i.get("BTC"))
                .map(|b| b.size)
                .sum();
            assert_eq!(net, account.size, "positions sum to the account's");
            let total: Num = books
                .values()
                .filter_map(|i| i.get("BTC"))
                .map(|b| b.realised + b.size * (mark - b.entry))
                .sum();
            let whole = account.realised + account.size * (mark - account.entry);
            assert!((total - whole).abs() < n("0.000001"), "{total} != {whole}");
        }
    }

    #[test]
    fn funding_parts_always_sum_exactly_to_the_payment() {
        let mut rng = Lcg(11);
        for _ in 0..500 {
            let fills: Vec<Row> = (0..3)
                .map(|i| {
                    let side = if rng.next(3) == 0 { "ask" } else { "bid" };
                    let size = Num::from(rng.next(1000) + 1) / Num::from(1000);
                    fill(
                        ["a", "b", "t"][i],
                        side,
                        &size.to_string(),
                        "90000",
                        i as i64,
                    )
                })
                .collect();
            let usdc =
                (Num::from(rng.next(10_000_000)) - Num::from(5_000_000)) / Num::from(1_000_000);
            let (books, _) = fold(&fills, &[funding(&usdc.to_string(), 9)], by_order);
            let parts: Num = books
                .values()
                .filter_map(|i| i.get("BTC"))
                .map(|b| b.funding)
                .sum();
            assert_eq!(parts, usdc);
        }
    }

    #[test]
    fn a_stale_mark_states_no_unrealised_and_no_total() {
        let book = Book {
            venue: None,
            leg: Some(Leg::Perp),
            ledger: Ledger {
                size: n("1"),
                entry: n("90000"),
                ..Ledger::default()
            },
        };
        let (row, figures, _) = instrument_json(MAIN, "BTC", &book, None, true, &Prices::default());
        assert_eq!(
            (row["stale"].as_bool(), figures.unrealised),
            (Some(true), None)
        );
        assert!(row["unrealised"].is_null() && row["total"].is_null());
        let prices = Prices {
            marks: BTreeMap::from([("BTC".into(), n("91000"))]),
            ..Prices::default()
        };
        let (row, _, _) = instrument_json(MAIN, "BTC", &book, None, true, &prices);
        assert_eq!(
            (row["stale"].as_bool(), row["unrealised"].as_str()),
            (Some(false), Some("1000"))
        );
    }

    // ---- attribute-real-accounts ---------------------------------------------

    fn row(v: Value) -> Row {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn an_override_by_client_id_and_an_order_ids_wins_over_it() {
        let cid = "0x00000000000000000000000000000abc";
        let labels = Labels {
            client_ids: BTreeMap::from([(cid.to_string(), "trend".to_string())]),
            ..Labels::default()
        };
        let client_of = BTreeMap::from([("91234567".to_string(), cid.to_string())]);
        let by_order = labels.by_order(&client_of);
        assert_eq!(
            effective("91234567", &by_order, &BTreeMap::new(), "hyperliquid"),
            "trend"
        );
        // Both forms set: the order id's wins.
        let both = Labels {
            orders: BTreeMap::from([("91234567".to_string(), "momentum".to_string())]),
            ..labels
        };
        assert_eq!(
            effective(
                "91234567",
                &both.by_order(&client_of),
                &BTreeMap::new(),
                "hyperliquid"
            ),
            "momentum"
        );
    }

    #[test]
    fn an_opening_ticker_reads_back_from_its_key() {
        for ticker in [
            "xyz:TSLA",
            "@107",
            "BTC",
            "HYPE/USDC",
            "ETH-20261225-2000-C",
        ] {
            let escaped = escape(ticker);
            assert!(
                escaped
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-_=".contains(c)),
                "{escaped}"
            );
            assert_eq!(unescape(&escaped).as_deref(), Some(ticker));
        }
        assert_eq!(escape("xyz:TSLA"), "xyz=3ATSLA");
        assert_eq!(
            opening_key("hyperliquid", "acct", "@107"),
            "hyperliquid.acct.opening.=40107"
        );
    }

    #[test]
    fn a_client_id_is_checked_against_its_venues_form() {
        assert!(client_id("hyperliquid", "0x00000000000000000000000000000abc").is_ok());
        assert!(client_id("hyperliquid", "abc").is_err());
        assert!(client_id("hyperliquid", "0x0000000000000000000000000000zabc").is_err());
        assert!(client_id("derive-xyz", "my-label_1").is_ok());
        for word in ["openings", "client-ids", "opening"] {
            assert!(strategy_name(word).is_err(), "{word}");
        }
    }

    fn real_fill(ticker: &str, side: &str, size: &str, price: &str, at: i64) -> Row {
        row(
            json!({"ticker": ticker, "order_id": format!("o{at}"), "side": side,
            "size": size, "price": price, "fee": "0", "at_micros": at,
            "direction": "Open Long"}),
        )
    }

    #[test]
    fn a_position_older_than_the_history_is_an_opening_holding() {
        let held = Held::from([("BTC".to_string(), (n("1.5"), Leg::Perp))]);
        let fills = [real_fill("BTC", "bid", "1", "90000", 10)];
        let entries = BTreeMap::from([("BTC".to_string(), n("80000"))]);
        let (rows, unknown) = openings(&held, &fills, &entries, 10, &BTreeSet::new());
        assert!(unknown.is_empty());
        assert_eq!(rows.len(), 1);
        assert_eq!(
            (rows[0]["size"].as_str(), rows[0]["side"].as_str()),
            (Some("0.5"), Some("bid"))
        );
        assert_eq!(rows[0]["price"].as_str(), Some("80000"));
        assert!(time_of(&rows[0]) < 10, "held from before the history");
        // Folded: positions sum to the account's now, `opening` holds 0.5.
        let mut all = rows;
        all.extend(fills);
        let (books, _) = fold(&all, &[], |id| {
            if id.starts_with(OPENING_ORDER) {
                OPENING.into()
            } else {
                "hyperliquid".into()
            }
        });
        assert_eq!(books[OPENING]["BTC"].size, n("0.5"));
        assert_eq!(books["hyperliquid"]["BTC"].size, n("1"));
    }

    #[test]
    fn everything_explained_by_fills_holds_no_opening() {
        let held = Held::from([("ETH".to_string(), (n("2"), Leg::Perp))]);
        let fills = [
            real_fill("ETH", "bid", "3", "3000", 1),
            real_fill("ETH", "ask", "1", "3100", 2),
        ];
        let (rows, _) = openings(&held, &fills, &BTreeMap::new(), 1, &BTreeSet::new());
        assert!(rows.is_empty());
    }

    #[test]
    fn a_spot_token_deposited_later_is_an_opening_holding() {
        let held = Held::from([(spot_instrument("HYPE"), (n("100"), Leg::Spot))]);
        let (rows, _) = openings(&held, &[], &BTreeMap::new(), 5, &BTreeSet::new());
        assert_eq!(rows[0]["ticker"].as_str(), Some("HYPE/USDC"));
        assert_eq!(rows[0]["direction"].as_str(), Some("Buy"));
        assert!(rows[0]["price"].is_null(), "no entry stated: unknown");
    }

    #[test]
    fn spot_pairs_are_named_by_the_token_their_buys_paid_fees_in() {
        let mut fills = vec![
            row(
                json!({"ticker": "@107", "order_id": "1", "side": "bid", "size": "10",
                "price": "40", "fee": "0.01", "fee_token": "HYPE", "at_micros": 1,
                "direction": "Buy"}),
            ),
            row(
                json!({"ticker": "@107", "order_id": "2", "side": "ask", "size": "4",
                "price": "41", "fee": "0.1", "fee_token": "USDC", "at_micros": 2,
                "direction": "Sell"}),
            ),
            row(
                json!({"ticker": "@200", "order_id": "3", "side": "ask", "size": "1",
                "price": "1", "fee": "0", "fee_token": "USDC", "at_micros": 3,
                "direction": "Sell"}),
            ),
            row(
                json!({"ticker": "PURR/USDC", "order_id": "4", "side": "bid", "size": "5",
                "price": "0.2", "fee": "0", "at_micros": 4, "direction": "Buy"}),
            ),
        ];
        let unresolved = resolve_spot(&mut fills, &Assets::default());
        assert_eq!(unresolved, BTreeSet::from(["@200".to_string()]));
        assert_eq!(ticker_of(&fills[0]), "HYPE/USDC");
        assert_eq!(ticker_of(&fills[1]), "HYPE/USDC");
        assert_eq!(ticker_of(&fills[3]), "PURR/USDC");
        // A buy's fee paid in the token holds that much less of it, and is
        // worth its size at the price.
        assert_eq!(effect(&fills[0]), (n("9.99"), n("0.4")));
        // With HYPE held now as the fills leave it, no opening; while @200 is
        // unresolved, no spot opening is stated at all.
        let held = Held::from([(spot_instrument("HYPE"), (n("5.99"), Leg::Spot))]);
        let (rows, unknown) = openings(&held, &fills, &BTreeMap::new(), 1, &unresolved);
        assert!(rows.is_empty());
        assert!(unknown.contains("HYPE/USDC"));
        let (rows, _) = openings(&held, &fills[..2], &BTreeMap::new(), 1, &BTreeSet::new());
        assert!(rows.is_empty(), "{rows:?}");
    }

    #[test]
    fn strategy_positions_sum_to_the_accounts_position_now() {
        let mut rng = Lcg(11);
        for _ in 0..200 {
            let held_size = Num::from(rng.next(9)) - Num::from(4);
            let held = Held::from([("BTC".to_string(), (held_size, Leg::Perp))]);
            let mut fills = Vec::new();
            for i in 0..8 {
                let side = if rng.next(2) == 0 { "bid" } else { "ask" };
                let size = Num::from(rng.next(5) + 1) / Num::from(2);
                fills.push(real_fill("BTC", side, &size.to_string(), "90000", 10 + i));
            }
            let (mut rows, _) = openings(&held, &fills, &BTreeMap::new(), 10, &BTreeSet::new());
            rows.extend(fills);
            let (books, _) = fold(&rows, &[], |id| {
                if id.starts_with(OPENING_ORDER) {
                    OPENING.into()
                } else if id.ends_with('1') {
                    "trend".into()
                } else {
                    "hyperliquid".into()
                }
            });
            let sum: Num = books
                .values()
                .filter_map(|i| i.get("BTC"))
                .map(|b| b.size)
                .sum();
            assert_eq!(sum, held_size);
        }
    }

    #[test]
    fn a_close_of_an_opening_with_no_known_entry_realises_an_unknown() {
        let mut book = Book::default();
        book.fill_at(n("2"), None);
        assert!(book.entry_unknown);
        let before = book.clone();
        book.fill(n("-1"), n("95000"));
        assert_eq!(book.unknown_closes, 1);
        let (realised, _, _) = book.since(None);
        assert_eq!(realised, None);
        // Over a period before the close, the realised PnL is known: none.
        assert_eq!(before.since(None).0, Some(Num::ZERO));
        let prices = Prices {
            marks: BTreeMap::from([("BTC".into(), n("96000"))]),
            ..Prices::default()
        };
        book.leg = Some(Leg::Perp);
        let (row, figures, _) = instrument_json(MAIN, "BTC", &book, None, true, &prices);
        assert!(row["realised"].is_null() && row["unrealised"].is_null());
        assert!(row["total"].is_null() && row["entry_unknown"] == json!(true));
        assert_eq!(figures.total(true), None);
        // Closed out entirely, a new position has a known entry again.
        book.fill(n("-1"), n("95000"));
        book.fill(n("1"), n("97000"));
        assert!(!book.entry_unknown);
    }

    #[test]
    fn a_period_states_what_was_realised_inside_it_by_the_whole_average_cost() {
        const DAY: i64 = 86_400_000_000;
        let now = 100 * DAY;
        let fills = [
            fill("t1", "bid", "1", "80000", now - 40 * DAY),
            fill("t2", "ask", "1", "90000", now - 2 * DAY),
            fill("t3", "bid", "2", "1000", now - 20 * DAY),
        ];
        let mut fills = fills.to_vec();
        for f in &mut fills {
            if f["order_id"] == "t3" {
                f.insert("ticker".into(), json!("ETH"));
            }
        }
        fills.push(row(
            json!({"ticker": "ETH", "order_id": "t4", "side": "ask",
            "size": "1", "price": "1500", "fee": "0", "at_micros": now - 20 * DAY + 1,
            "direction": "Close Long"}),
        ));
        let (books, earlier, _) = fold_until(
            &fills,
            &[],
            |_| "trend".into(),
            Some(now - 7 * DAY),
            &BTreeMap::new(),
        );
        let earlier = earlier.unwrap();
        let btc = books["trend"]["BTC"].since(earlier.get("trend").and_then(|i| i.get("BTC")));
        let eth = books["trend"]["ETH"].since(earlier.get("trend").and_then(|i| i.get("ETH")));
        assert_eq!(btc.0, Some(n("10000")));
        assert_eq!(
            eth.0,
            Some(Num::ZERO),
            "500 realised twenty days ago is outside 7D"
        );
        assert_eq!(books["trend"]["ETH"].realised, n("500"));
    }

    // ---- strategy-pnl-start -------------------------------------------------------

    /// Momentum buys 1 at 100, sells half at 110 (5 realised), pays a fee and
    /// funding, is reset at 30 with the mark at 120, then sells the rest at
    /// 130. Trend trades beside it, never reset.
    fn started() -> (Vec<Row>, Vec<Row>) {
        let mut fills = vec![
            fill("p1", "bid", "1", "100", 10),
            fill("p2", "ask", "0.5", "110", 20),
            fill("p3", "ask", "0.5", "130", 40),
            fill("t1", "bid", "1", "100", 10),
            fill("t2", "ask", "1", "90", 40),
        ];
        fills[0].insert("fee".into(), json!("1"));
        (fills, vec![funding("2", 25)])
    }

    fn of(id: &str) -> String {
        if id.starts_with('p') {
            "momentum"
        } else {
            "trend"
        }
        .into()
    }

    fn starts(at: i64, marks: &[(&str, &str)]) -> BTreeMap<String, Start> {
        BTreeMap::from([(
            "momentum".to_string(),
            Start {
                at,
                marks: marks.iter().map(|(t, m)| (t.to_string(), n(m))).collect(),
            },
        )])
    }

    #[test]
    fn a_strategy_counts_from_its_start_with_what_it_held_entered_at_the_price_then() {
        let (fills, funding) = started();
        let (books, _, _) = fold_until(&fills, &funding, of, None, &starts(30, &[("BTC", "120")]));
        let momentum = &books["momentum"]["BTC"];
        assert_eq!(momentum.size, Num::ZERO, "sizes are untouched");
        assert_eq!(momentum.realised, n("5"), "only the move from 120 to 130");
        assert_eq!((momentum.fees, momentum.funding), (Num::ZERO, Num::ZERO));
        assert_eq!(
            books["trend"]["BTC"].realised,
            n("-10"),
            "trend is not reset"
        );
        let (lifetime, _, _) = fold_until(&fills, &funding, of, None, &BTreeMap::new());
        assert_eq!(lifetime["momentum"]["BTC"].realised, n("20"));
        assert_eq!(lifetime["momentum"]["BTC"].fees, n("1"));
    }

    #[test]
    fn a_strategys_pnl_is_zero_at_its_start() {
        let (fills, funding) = started();
        let (books, _, _) = fold_until(
            &fills[..2],
            &funding,
            of,
            None,
            &starts(30, &[("BTC", "120")]),
        );
        let momentum = &books["momentum"]["BTC"];
        assert_eq!((momentum.size, momentum.entry), (n("0.5"), n("120")));
        let prices = Prices {
            marks: BTreeMap::from([("BTC".to_string(), n("120"))]),
            ..Prices::default()
        };
        let (_, figures, _) = instrument_json(MAIN, "BTC", momentum, None, true, &prices);
        assert_eq!(figures.total(true), Some(Num::ZERO));
    }

    #[test]
    fn a_period_that_began_before_the_start_begins_at_it() {
        let (fills, funding) = started();
        let start = starts(30, &[("BTC", "120")]);
        for since in [0, 15, 30] {
            let (books, earlier, _) = fold_until(&fills, &funding, of, Some(since), &start);
            let before = earlier
                .as_ref()
                .and_then(|e| e.get("momentum"))
                .and_then(|i| i.get("BTC"));
            let (realised, fees, paid) = books["momentum"]["BTC"].since(before);
            assert_eq!(realised, Some(n("5")), "a period from {since}");
            assert_eq!(
                (fees, paid),
                (Num::ZERO, Num::ZERO),
                "a period from {since}"
            );
        }
        // A period that begins after the start and after the last close.
        let (books, earlier, _) = fold_until(&fills, &funding, of, Some(45), &start);
        let before = earlier
            .as_ref()
            .and_then(|e| e.get("momentum"))
            .and_then(|i| i.get("BTC"));
        assert_eq!(books["momentum"]["BTC"].since(before).0, Some(Num::ZERO));
    }

    #[test]
    fn a_position_held_at_the_start_with_no_price_has_no_known_entry() {
        let (fills, funding) = started();
        let (books, _, _) = fold_until(&fills[..2], &funding, of, None, &starts(30, &[]));
        assert!(books["momentum"]["BTC"].entry_unknown);
        let (_, figures, _) = instrument_json(
            MAIN,
            "BTC",
            &books["momentum"]["BTC"],
            None,
            true,
            &Prices::default(),
        );
        assert_eq!(figures.total(true), None, "no total over an unknown entry");
    }

    #[test]
    fn a_start_after_every_event_still_applies() {
        let (fills, funding) = started();
        let (books, _, _) = fold_until(
            &fills[..2],
            &funding,
            of,
            None,
            &starts(99, &[("BTC", "150")]),
        );
        let momentum = &books["momentum"]["BTC"];
        assert_eq!((momentum.realised, momentum.entry), (Num::ZERO, n("150")));
    }

    #[test]
    fn a_start_is_read_from_the_bucket_by_its_strategy() {
        let held = PnlStart {
            at: Some(30),
            marks: BTreeMap::from([("xyz:NVDA".to_string(), "120.5".to_string())]),
            sources: BTreeMap::new(),
            before: None,
            by: "desk".into(),
            set_at: 31,
        };
        let start = Start::of(&held).unwrap();
        assert_eq!((start.at, start.marks["xyz:NVDA"]), (30, n("120.5")));
        let cleared = PnlStart { at: None, ..held };
        assert_eq!(Start::of(&cleared), None, "a cleared start applies none");
        assert_eq!(
            pnl_from_key("hyperliquid", "acct", "momentum"),
            "hyperliquid.acct.pnl-from.momentum"
        );
    }

    #[test]
    fn the_short_periods_are_offered() {
        const HOUR: i64 = 3_600_000_000;
        assert_eq!(period(Some("3h")).unwrap(), Some(3 * HOUR));
        assert_eq!(period(Some("6h")).unwrap(), Some(6 * HOUR));
        assert!(period(Some("2h")).is_err());
    }

    // ---- consolidate-valuation --------------------------------------------------

    const MAIN: Account = Account {
        venue: "hyperliquid",
        alias: "acct",
    };

    fn factor_prices(pairs: &[(&str, &str)]) -> Prices {
        Prices {
            factors: pairs.iter().map(|(f, p)| (f.to_string(), n(p))).collect(),
            ..Prices::default()
        }
    }

    #[test]
    fn a_hedged_strategy_nets_to_zero() {
        let held = [
            book_holding(
                "hyperliquid",
                None,
                "acct",
                "ETH/USDC",
                Leg::Spot,
                3.0,
                None,
            ),
            book_holding("hyperliquid", None, "acct", "ETH", Leg::Perp, -3.0, None),
        ];
        let (legs, unvalued) = exposure_json(
            &held,
            &factor_prices(&[("ETH", "3000")]),
            &Assets::default(),
        );
        assert_eq!(
            legs["ETH"],
            json!({"spot": "9000", "perp": "-9000", "options": "0", "net": "0", "units": 0.0})
        );
        assert_eq!(unvalued, json!([]));
    }

    #[test]
    fn a_derive_perpetual_is_under_its_underlying_as_the_books_risk_names_it() {
        let held = [book_holding(
            "derive-xyz",
            None,
            "acct_s1",
            "BTC-PERP",
            Leg::Perp,
            -0.5,
            None,
        )];
        let (legs, unvalued) = exposure_json(
            &held,
            &factor_prices(&[("BTC", "90000")]),
            &Assets::default(),
        );
        assert_eq!(legs["BTC"]["perp"], "-45000");
        assert_eq!(legs["BTC"]["units"], -0.5);
        assert!(legs.get("BTC-PERP").is_none());
        assert_eq!(unvalued, json!([]));
        // On a paper account too: a `-PERP` is Derive's.
        let paper = [book_holding(
            PAPER,
            None,
            "alpha",
            "BTC-PERP",
            Leg::Perp,
            1.0,
            None,
        )];
        let (legs, _) = exposure_json(
            &paper,
            &factor_prices(&[("BTC", "90000")]),
            &Assets::default(),
        );
        assert_eq!(legs["BTC"]["perp"], "90000");
    }

    #[test]
    fn a_paper_holding_is_named_by_the_venue_its_rows_state() {
        let stated = book_holding(
            PAPER,
            Some("derive-xyz"),
            "alpha",
            "BTC",
            Leg::Perp,
            1.0,
            None,
        );
        assert_eq!(
            stated.venue, "derive-xyz",
            "not Hyperliquid's, as the name reads"
        );
        assert_eq!(stated.delta, Some(1.0), "a Derive perpetual's delta");
        let older = book_holding(PAPER, None, "alpha", "BTC", Leg::Perp, 1.0, None);
        assert_eq!(older.venue, "hyperliquid");
        // The fold keeps the venue its fills state.
        let mut fill = serde_json::Map::new();
        for (k, v) in [
            ("ticker", json!("BTC")),
            ("instrument_venue", json!("derive-xyz")),
            ("side", json!("bid")),
            ("price", json!("90000")),
            ("size", json!("1")),
            ("order_id", json!("o1")),
            ("at_micros", json!(1)),
        ] {
            fill.insert(k.into(), v);
        }
        let (books, _, _) = fold_until(&[fill], &[], |_| "s1".into(), None, &BTreeMap::new());
        assert_eq!(books["s1"]["BTC"].venue.as_deref(), Some("derive-xyz"));
    }

    #[test]
    fn a_wrapped_token_is_under_the_asset_it_wraps() {
        let table: toml::Table = toml::from_str("aliases = { UBTC = \"BTC\" }").unwrap();
        let assets = Assets::parse(Some(&table)).unwrap();
        let held = [book_holding(
            "hyperliquid",
            None,
            "acct",
            "UBTC/USDC",
            Leg::Spot,
            0.5,
            None,
        )];
        let (legs, _) = exposure_json(&held, &factor_prices(&[("BTC", "90000")]), &assets);
        assert_eq!(legs["BTC"]["spot"], "45000");
        assert_eq!(
            factor_of("hyperliquid", "UBTC/USDC", Leg::Spot, &assets).as_deref(),
            Some("BTC")
        );
    }

    #[test]
    fn exposure_is_stated_to_the_cent_and_an_option_without_a_delta_is_named() {
        assert_eq!(cents(50.025), "50.03");
        assert_eq!(cents(-0.004), "0");
        let held = [book_holding(
            PAPER,
            None,
            "alpha",
            "ETH-20261225-2000-C",
            Leg::Options,
            2.0,
            None,
        )];
        let (legs, unvalued) = exposure_json(
            &held,
            &factor_prices(&[("ETH", "3000")]),
            &Assets::default(),
        );
        assert!(legs.get("ETH").is_none());
        assert_eq!(unvalued[0]["why"], "its venue states no delta for it");
        assert_eq!(
            unvalued[0]["units_known"], false,
            "no units without a delta"
        );
    }

    #[test]
    fn a_factor_with_no_price_states_its_units_and_names_the_holding_as_unpriced() {
        let held = [book_holding(
            "hyperliquid",
            None,
            "acct",
            "xyz:30Y",
            Leg::Perp,
            2.0,
            None,
        )];
        let (legs, unvalued) = exposure_json(
            &held,
            &factor_prices(&[("BTC", "90000")]),
            &Assets::default(),
        );
        let factor = legs.as_object().unwrap().keys().next().unwrap().clone();
        assert_eq!(
            legs[&factor],
            json!({"units": 2.0}),
            "units, and no USD legs"
        );
        assert_eq!(unvalued.as_array().unwrap().len(), 1, "{unvalued}");
        assert_eq!(unvalued[0]["units_known"], true, "{unvalued}");
        assert!(
            unvalued[0]["why"]
                .as_str()
                .unwrap()
                .starts_with("no price for its factor"),
            "{unvalued}"
        );
    }
}
