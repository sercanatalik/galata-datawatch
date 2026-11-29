//! **Strategy attribution and its drill-down** (`add-strategy-attribution`).
//!
//! ```text
//!   GET    /v1/strategies/{venue}/{alias}[?epoch]                          strategies, with totals
//!   GET    /v1/strategies/{venue}/{alias}/{strategy}[?epoch]               its instruments
//!   GET    /v1/strategies/{venue}/{alias}/{strategy}/fills[?ticker&from&to&epoch]
//!   GET    /v1/strategies/{venue}/{alias}/orders/{order_id}/history        its label's changes
//!   PUT    /v1/strategies/{venue}/{alias}/orders/{order_id}   {strategy}   move one order
//!   DELETE /v1/strategies/{venue}/{alias}/orders/{order_id}                clear its override
//!   POST   /v1/strategies/{venue}/{alias}/move    {order_ids, strategy}    move several
//!   POST   /v1/strategies/{venue}/{alias}/rename  {from, to}               rename
//! ```
//!
//! **A strategy is a label, never part of execution** (design D1, D2): an
//! order's strategy is its override in the `STRATEGIES` bucket, else the
//! strategy it was placed with (its order updates' `strategy`), else its
//! venue's name. Moving an order changes no fill, position or cash; it
//! changes only how the account's executions are grouped here.
//!
//! **The fold** (design D3) runs over one epoch of the account's fills and
//! funding, in time order, each strategy holding its own position per
//! instrument by its own average cost. A funding payment on a net position is
//! split by each strategy's signed share of it; an option's settlement closes
//! each strategy's own position at the settlement price. Totals, fees, funding
//! and positions reconcile with the account's; realised and unrealised are
//! each strategy's own split.
//!
//! **Paper accounts only, for now**: a real account is refused as
//! `not_yet_attributed` at one check here, which the follow-up removes
//! (design D5). Reads need the account and paper grants; writes need
//! [`STRATEGY_CLIENTS`](crate::access::STRATEGY_CLIENTS).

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

use crate::Shared;
use crate::access::{AccountGrant, Client, STRATEGY_CLIENTS, require_account_grant};
use crate::accounts::{self, PAPER, Refused, Row};
use crate::valuation::{self, Holding, Leg};

/// Where funding paid with no net position is shown (design D3): no
/// strategy holds the position it was paid on.
pub const UNATTRIBUTED: &str = "unattributed";

/// Words the routes use where a strategy's name would go: never a name.
const RESERVED: [&str; 3] = ["orders", "move", "rename"];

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
        .route("/v1/strategies/{venue}/{alias}/move", post(move_many_route))
        .route("/v1/strategies/{venue}/{alias}/rename", post(rename_route))
        .layer(axum::middleware::from_fn(require_strategy_grant));
    Router::new()
        .route("/v1/strategies/{venue}/{alias}", get(list_route))
        .route(
            "/v1/strategies/{venue}/{alias}/orders/{order_id}/history",
            get(history_route),
        )
        .route(
            "/v1/strategies/{venue}/{alias}/{strategy}",
            get(strategy_route),
        )
        .route(
            "/v1/strategies/{venue}/{alias}/{strategy}/fills",
            get(fills_route),
        )
        .merge(writes)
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
        Some(Client(client)) if STRATEGY_CLIENTS.contains(client) => next.run(request).await,
        _ => refuse(
            StatusCode::FORBIDDEN,
            "this client is not granted strategy writes".into(),
        ),
    }
}

fn refuse(status: StatusCode, error: String) -> Response {
    (status, Json(json!({ "error": error }))).into_response()
}

fn invalid(error: impl Into<String>) -> Response {
    refuse(StatusCode::UNPROCESSABLE_ENTITY, error.into())
}

/// The account, if this client may have it attributed: a paper account it
/// is granted. A real account is not yet attributed; a paper account the
/// client does not see does not exist.
fn attributed(markets: &Shared, client: &str, venue: &str, alias: &str) -> Result<(), Response> {
    if venue == PAPER && !accounts::sees_paper(markets, client) {
        return Err(Refused::NotHeld {
            venue: venue.into(),
            alias: alias.into(),
        }
        .into_response());
    }
    if venue != PAPER {
        return Err(refuse(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!(
                "not_yet_attributed: {venue}/{alias} is a real account; strategies are attributed \
                 for paper accounts until real accounts' opening positions are"
            ),
        ));
    }
    token("the alias", alias)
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
    if RESERVED.contains(&value) || value == UNATTRIBUTED {
        return Err(invalid(format!(
            "{value:?} is a word the routes use, not a strategy"
        )));
    }
    Ok(())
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
}

/// An order's key in the bucket.
pub fn key(venue: &str, alias: &str, order_id: &str) -> String {
    format!("{venue}.{alias}.{order_id}")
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

/// Every override the account has, by order id.
async fn overrides(
    store: &kv::Store,
    venue: &str,
    alias: &str,
) -> Result<BTreeMap<String, String>, Response> {
    let prefix = format!("{venue}.{alias}.");
    let unavailable = |e: String| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the strategies bucket: {e}"),
        )
    };
    let mut keys = store.keys().await.map_err(|e| unavailable(e.to_string()))?;
    let mut held = BTreeMap::new();
    while let Some(key) = keys.next().await {
        let key = key.map_err(|e| unavailable(e.to_string()))?;
        let Some(order_id) = key.strip_prefix(&prefix) else {
            continue;
        };
        if let Some(value) = store
            .get(&key)
            .await
            .map_err(|e| unavailable(e.to_string()))?
            && let Ok(o) = serde_json::from_slice::<Override>(&value)
            && let Some(strategy) = o.strategy
        {
            held.insert(order_id.to_string(), strategy);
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

/// One strategy's holding in one instrument.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Book {
    /// How it is held, from its fills.
    pub leg: Option<Leg>,
    /// Signed.
    pub size: Num,
    /// The average entry price of what is held.
    pub entry: Num,
    /// Realised PnL, by the strategy's own average cost.
    pub realised: Num,
    /// Fees paid.
    pub fees: Num,
    /// Received is positive.
    pub funding: Num,
}

impl Book {
    /// Apply a fill of signed `size` at `price`, by average cost.
    pub fn fill(&mut self, size: Num, price: Num) {
        let before = self.size;
        if before.is_zero() || before.is_sign_positive() == size.is_sign_positive() {
            let total = before + size;
            if !total.is_zero() {
                self.entry = money((self.entry * before.abs() + price * size.abs()) / total.abs());
            }
            self.size = total;
        } else {
            let closed = size.abs().min(before.abs());
            let direction = if before.is_sign_positive() {
                Num::ONE
            } else {
                -Num::ONE
            };
            self.realised += money((price - self.entry) * closed * direction);
            self.size = before + size;
            if self.size.is_zero() {
                self.entry = Num::ZERO;
            } else if self.size.is_sign_positive() != before.is_sign_positive() {
                self.entry = price;
            }
        }
    }
}

fn money(n: Num) -> Num {
    n.round_dp(12).normalize()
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
    // Fills before funding at one time: a payment settles on the position
    // as it stands after that moment's fills.
    let mut events: Vec<(i64, u8, &Row)> = fills
        .iter()
        .map(|r| (time_of(r), 0, r))
        .chain(funding.iter().map(|r| (time_of(r), 1, r)))
        .collect();
    events.sort_by_key(|(t, k, r)| (*t, *k, r.get("recv_micros").and_then(Value::as_i64)));
    let mut books: Books = BTreeMap::new();
    let mut attributed = Vec::new();
    for (_, kind, row) in events {
        let ticker = ticker_of(row);
        if kind == 1 {
            split_funding(&mut books, &ticker, num(row, "usdc"));
            continue;
        }
        let order_id = text(row, "order_id").unwrap_or_default();
        let sign = if text(row, "side") == Some("ask") {
            -Num::ONE
        } else {
            Num::ONE
        };
        let (price, size) = (num(row, "price"), num(row, "size"));
        let spot = matches!(text(row, "direction"), Some("Buy" | "Sell"));
        let leg = if spot {
            Leg::Spot
        } else {
            valuation::position_factor(&ticker).1
        };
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
        book.fill(sign * size, price);
        book.fees += num(row, "fee");
        attributed.push(Attributed {
            strategy,
            row: row.clone(),
        });
    }
    (books, attributed)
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
    let net: Num = holders.iter().map(|(_, size)| *size).sum();
    if net.is_zero() {
        books
            .entry(UNATTRIBUTED.into())
            .or_default()
            .entry(ticker.into())
            .or_default()
            .funding += usdc;
        return;
    }
    let mut parts: Vec<(String, Num, Num)> = holders
        .iter()
        .map(|(s, size)| (s.clone(), *size, money(usdc * size / net)))
        .collect();
    let remainder = usdc - parts.iter().map(|(_, _, p)| *p).sum::<Num>();
    if let Some(largest) = parts.iter_mut().max_by_key(|(_, size, _)| size.abs()) {
        largest.2 += remainder;
    }
    for (strategy, _, part) in parts {
        if let Some(book) = books.get_mut(&strategy).and_then(|i| i.get_mut(ticker)) {
            book.funding += part;
        }
    }
}

// ---- valuing ---------------------------------------------------------------------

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
/// first (galata-paper's, as it valued them), the market window after.
async fn prices(markets: &Shared, alias: &str, books: &Books) -> Prices {
    let mut p = Prices::default();
    if let Ok(now) = accounts_now(markets, alias).await {
        for row in now["kinds"]["positions"]["rows"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if let (Some(t), Some(m)) = (row["ticker"].as_str(), row["mark"].as_str())
                && let Ok(m) = Num::from_str(m)
            {
                p.marks.insert(t.to_string(), m);
            }
        }
    }
    let held: BTreeSet<(String, Leg)> = books
        .values()
        .flat_map(|i| i.iter().filter_map(|(t, b)| b.leg.map(|l| (t.clone(), l))))
        .collect();
    for (ticker, leg) in &held {
        if !p.marks.contains_key(ticker) {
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
            if let Some(m) = found.and_then(mark_of) {
                p.marks.insert(ticker.clone(), m);
            }
        }
        if *leg == Leg::Options
            && let Some(Event::OptionPricing(op)) =
                newest_event(markets, "derive-xyz", ticker, Kind::OptionPricing).await
            && let Some(d) = op.delta
        {
            p.deltas.insert(ticker.clone(), d);
        }
    }
    // Each factor's mark: its perpetual's or spot's, else the underlying's
    // index on Derive.
    let factors: BTreeSet<String> = held
        .iter()
        .filter_map(|(t, l)| match l {
            Leg::Spot => valuation::asset_factor(t),
            _ => Some(valuation::position_factor(t).0),
        })
        .collect();
    for factor in factors {
        let mark = match p.marks.get(&factor) {
            Some(m) => Some(*m),
            None => match newest_event(markets, "hyperliquid", &factor, Kind::Marks).await {
                Some(e) => mark_of(e),
                None => newest_event(markets, "derive-xyz", &format!("{factor}-USD"), Kind::Marks)
                    .await
                    .and_then(mark_of),
            },
        };
        if let Some(m) = mark {
            p.factors.insert(factor, m);
        }
    }
    p
}

async fn accounts_now(markets: &Shared, alias: &str) -> Result<Value, Response> {
    let response = crate::accounts::now(markets, PAPER, alias).await;
    response.map_err(IntoResponse::into_response)
}

fn instrument_json(
    ticker: &str,
    book: &Book,
    prices: &Prices,
) -> (Value, Option<Num>, Option<Holding>) {
    let mark = prices.marks.get(ticker).copied();
    let unrealised = mark.map(|m| money(book.size * (m - book.entry)));
    let leg = book.leg.unwrap_or(Leg::Perp);
    let factor = match leg {
        Leg::Spot => valuation::asset_factor(ticker),
        _ => Some(valuation::position_factor(ticker).0),
    };
    let holding = factor
        .filter(|_| !book.size.is_zero())
        .map(|factor| Holding {
            what: ticker.to_string(),
            factor,
            leg,
            units: book.size,
            delta: prices.deltas.get(ticker).copied(),
        });
    let total = unrealised.map(|u| money(book.realised + u - book.fees + book.funding));
    (
        json!({
            "ticker": ticker,
            "leg": leg,
            "size": book.size.normalize().to_string(),
            "entry": (!book.size.is_zero()).then(|| book.entry.normalize().to_string()),
            "mark": mark.map(|m| m.normalize().to_string()),
            "realised": book.realised.normalize().to_string(),
            "unrealised": unrealised.map(|u| u.to_string()),
            "fees": book.fees.normalize().to_string(),
            "funding": book.funding.normalize().to_string(),
            "total": total.map(|t| t.to_string()),
            "stale": mark.is_none() && !book.size.is_zero(),
        }),
        unrealised.or(book.size.is_zero().then_some(Num::ZERO)),
        holding,
    )
}

// ---- the drill-down, cached -------------------------------------------------------

/// The drill-down folded for one account and epoch, and the stream positions
/// it reflects (design D3: invalidated by any new account message or
/// override).
#[derive(Debug, Clone, Default)]
pub struct Cache(Arc<Mutex<HashMap<CacheKey, Cached>>>);

/// A fold and the version it was folded at.
type Cached = (Version, Arc<Folded>);

/// An account and epoch.
type CacheKey = (String, u32);

/// The account stream's and the overrides' last sequences.
type Version = (u64, u64);

/// One account and epoch, folded.
#[derive(Debug)]
pub struct Folded {
    epoch: u32,
    from: i64,
    to: i64,
    books: Books,
    attributed: Vec<Attributed>,
    /// The orders of the epoch and their strategies now.
    orders: BTreeMap<String, String>,
    /// The account stream position it reflects.
    position: u64,
}

async fn positions(markets: &Shared) -> (u64, u64) {
    let Some(bus) = markets.bus.clone() else {
        return (0, 0);
    };
    let js = jetstream::new(bus);
    let last = |name: &'static str| {
        let js = js.clone();
        async move {
            match js.get_stream(name).await {
                Ok(mut s) => s.info().await.map(|i| i.state.last_sequence).unwrap_or(0),
                Err(_) => 0,
            }
        }
    };
    (last(ACCOUNT_STREAM).await, last(STRATEGIES_STREAM).await)
}

async fn folded(
    markets: &Shared,
    alias: &str,
    asked: Option<u32>,
) -> Result<Arc<Folded>, Response> {
    let version = positions(markets).await;
    let span = span(markets, alias, asked).await?;
    let cache_key = (alias.to_string(), span.number);
    if let Ok(cache) = markets.strategies.0.lock()
        && let Some((v, f)) = cache.get(&cache_key)
        && *v == version
    {
        return Ok(f.clone());
    }
    let e = epoch(markets, alias, span).await?;
    let store = bucket(markets).await?;
    let held = overrides(&store, PAPER, alias).await?;
    let placed = placed(&e.updates);
    let (books, attributed) = fold(&e.fills, &e.funding, |id| {
        effective(id, &held, &placed, PAPER)
    });
    // The epoch's orders: every order with an update or a fill (design D2),
    // never a settlement.
    let orders = placed
        .keys()
        .map(String::as_str)
        .chain(e.fills.iter().filter_map(|r| text(r, "order_id")))
        .filter(|id| !id.starts_with("settlement-"))
        .map(|id| (id.to_string(), effective(id, &held, &placed, PAPER)))
        .collect();
    let f = Arc::new(Folded {
        epoch: span.number,
        from: span.from,
        to: span.to,
        books,
        attributed,
        orders,
        position: version.0,
    });
    if let Ok(mut cache) = markets.strategies.0.lock() {
        cache.insert(cache_key, (version, f.clone()));
    }
    Ok(f)
}

/// Which epoch to read.
#[derive(Debug, Default, Deserialize)]
pub struct EpochQuery {
    /// The epoch; the newest when not given.
    pub epoch: Option<u32>,
}

/// `GET /v1/strategies/{venue}/{alias}`: every strategy with its totals.
pub async fn list_route(
    State(markets): State<Shared>,
    Extension(Client(client)): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
    Query(q): Query<EpochQuery>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        let f = folded(&markets, &alias, q.epoch).await?;
        let prices = prices(&markets, &alias, &f.books).await;
        let mut strategies = Vec::new();
        for (strategy, instruments) in &f.books {
            let (mut realised, mut unrealised, mut fees, mut funding) =
                (Num::ZERO, Some(Num::ZERO), Num::ZERO, Num::ZERO);
            let mut holdings = Vec::new();
            for (ticker, book) in instruments {
                let (_, u, h) = instrument_json(ticker, book, &prices);
                realised += book.realised;
                fees += book.fees;
                funding += book.funding;
                unrealised = unrealised.zip(u).map(|(a, b)| a + b);
                holdings.extend(h);
            }
            let (legs, unvalued) = valuation::exposures(&holdings, &prices.factors);
            strategies.push(json!({
                "strategy": strategy,
                "realised": realised.normalize().to_string(),
                "unrealised": unrealised.map(|u| u.normalize().to_string()),
                "fees": fees.normalize().to_string(),
                "funding": funding.normalize().to_string(),
                "total": unrealised.map(|u| money(realised + u - fees + funding).to_string()),
                "exposure": legs,
                "unvalued": unvalued,
                "stale": unrealised.is_none(),
            }));
        }
        // Most recent first: the strategy whose newest fill is latest.
        let mut latest: BTreeMap<&str, i64> = BTreeMap::new();
        for a in &f.attributed {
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
            Json(json!({
                "venue": venue,
                "alias": alias,
                "epoch": f.epoch,
                "computed_at": crate::now_micros(),
                "position": f.position,
                "strategies": strategies,
            }))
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
    Extension(Client(client)): Extension<Client>,
    Path((venue, alias, strategy)): Path<(String, String, String)>,
    Query(q): Query<EpochQuery>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        let f = folded(&markets, &alias, q.epoch).await?;
        let Some(instruments) = f.books.get(&strategy) else {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                format!(
                    "no strategy {strategy} on paper/{alias} in epoch {}",
                    f.epoch
                ),
            ));
        };
        let prices = prices(&markets, &alias, &f.books).await;
        let mut rows = Vec::new();
        for (ticker, book) in instruments {
            let (mut row, _, holding) = instrument_json(ticker, book, &prices);
            let (legs, unvalued) =
                valuation::exposures(&holding.into_iter().collect::<Vec<_>>(), &prices.factors);
            row["exposure"] = json!(legs);
            row["unvalued"] = json!(unvalued);
            rows.push(row);
        }
        Ok(Json(json!({
            "venue": venue,
            "alias": alias,
            "epoch": f.epoch,
            "strategy": strategy,
            "computed_at": crate::now_micros(),
            "position": f.position,
            "instruments": rows,
        }))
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
/// first, each with its order id.
pub async fn fills_route(
    State(markets): State<Shared>,
    Extension(Client(client)): Extension<Client>,
    Path((venue, alias, strategy)): Path<(String, String, String)>,
    Query(q): Query<FillsQuery>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        let f = folded(&markets, &alias, q.epoch).await?;
        let (from, to) = (q.from.unwrap_or(f.from), q.to.unwrap_or(f.to));
        let mut rows: Vec<&Row> = f
            .attributed
            .iter()
            .filter(|a| a.strategy == strategy)
            .map(|a| &a.row)
            .filter(|r| q.ticker.as_deref().is_none_or(|t| ticker_of(r) == t))
            .filter(|r| (from..to).contains(&time_of(r)))
            .collect();
        rows.sort_by_key(|r| std::cmp::Reverse(time_of(r)));
        Ok::<_, Response>(
            Json(json!({
                "venue": venue,
                "alias": alias,
                "epoch": f.epoch,
                "strategy": strategy,
                "computed_at": crate::now_micros(),
                "position": f.position,
                "rows": rows,
            }))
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
    };
    let bytes = axum::body::Bytes::from(serde_json::to_vec(&value).expect("serialises"));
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

/// A move of one order.
#[derive(Debug, Deserialize)]
pub struct MoveBody {
    /// The strategy they move to.
    pub strategy: String,
}

/// `PUT /v1/strategies/{venue}/{alias}/orders/{order_id}`.
pub async fn move_route(
    State(markets): State<Shared>,
    Extension(Client(client)): Extension<Client>,
    Path((venue, alias, order_id)): Path<(String, String, String)>,
    Json(body): Json<MoveBody>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        token("the order id", &order_id)?;
        strategy_name(&body.strategy)?;
        let f = folded(&markets, &alias, None).await?;
        let Some(from) = f.orders.get(&order_id) else {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                format!("no order {order_id} on paper/{alias}"),
            ));
        };
        let store = bucket(&markets).await?;
        store_override(
            &store,
            &key(&venue, &alias, &order_id),
            Some(&body.strategy),
            from,
            client,
        )
        .await
        .map_err(|e| refuse(StatusCode::CONFLICT, e))?;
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
    Extension(Client(client)): Extension<Client>,
    Path((venue, alias, order_id)): Path<(String, String, String)>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        token("the order id", &order_id)?;
        let f = folded(&markets, &alias, None).await?;
        let Some(from) = f.orders.get(&order_id) else {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                format!("no order {order_id} on paper/{alias}"),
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
        store_override(&store, &key, None, from, client)
            .await
            .map_err(|e| refuse(StatusCode::CONFLICT, e))?;
        let newest = span(&markets, &alias, None).await?;
        let placed_now = placed(&epoch(&markets, &alias, newest).await?.updates);
        let now = effective(&order_id, &BTreeMap::new(), &placed_now, &venue);
        Ok(Json(json!({"order_id": order_id, "strategy": now, "cleared": true})).into_response())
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

async fn move_orders(
    markets: &Shared,
    client: &str,
    venue: &str,
    alias: &str,
    orders: Vec<(String, String)>,
    to: &str,
) -> Response {
    let store = match bucket(markets).await {
        Ok(s) => s,
        Err(r) => return r,
    };
    let (mut moved, mut not_moved) = (Vec::new(), Vec::new());
    for (order_id, from) in orders {
        match store_override(
            &store,
            &key(venue, alias, &order_id),
            Some(to),
            &from,
            client,
        )
        .await
        {
            Ok(()) => moved.push(order_id),
            Err(why) => not_moved.push(json!({"order_id": order_id, "why": why})),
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
    Extension(Client(client)): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
    Json(body): Json<MoveManyBody>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        strategy_name(&body.strategy)?;
        let f = folded(&markets, &alias, None).await?;
        let mut orders = Vec::new();
        for id in &body.order_ids {
            token("the order id", id)?;
            let Some(from) = f.orders.get(id) else {
                return Err(refuse(
                    StatusCode::NOT_FOUND,
                    format!("no order {id} on paper/{alias}; no order was moved"),
                ));
            };
            orders.push((id.clone(), from.clone()));
        }
        Ok(move_orders(&markets, client, &venue, &alias, orders, &body.strategy).await)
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

/// `POST /v1/strategies/{venue}/{alias}/rename`: every order whose strategy
/// is `from` now, by default included, moved to `to`.
pub async fn rename_route(
    State(markets): State<Shared>,
    Extension(Client(client)): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
    Json(body): Json<RenameBody>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        strategy_name(&body.to)?;
        let f = folded(&markets, &alias, None).await?;
        let orders: Vec<(String, String)> = f
            .orders
            .iter()
            .filter(|(_, s)| **s == body.from)
            .map(|(id, s)| (id.clone(), s.clone()))
            .collect();
        if orders.is_empty() {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                format!("no order on paper/{alias} is under {}", body.from),
            ));
        }
        Ok(move_orders(&markets, client, &venue, &alias, orders, &body.to).await)
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

/// `GET /v1/strategies/{venue}/{alias}/orders/{order_id}/history`: each
/// change of the order's label, in order.
pub async fn history_route(
    State(markets): State<Shared>,
    Extension(Client(client)): Extension<Client>,
    Path((venue, alias, order_id)): Path<(String, String, String)>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        token("the order id", &order_id)?;
        let store = bucket(&markets).await?;
        let mut changes = Vec::new();
        if let Ok(mut history) = store.history(key(&venue, &alias, &order_id)).await {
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
        Ok::<_, Response>(Json(json!({"order_id": order_id, "changes": changes})).into_response())
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(s: &str) -> Num {
        Num::from_str(s).unwrap()
    }

    fn fill(order: &str, side: &str, size: &str, price: &str, at: i64) -> Row {
        let v = json!({"ticker": "BTC", "order_id": order, "side": side, "size": size,
            "price": price, "fee": "0", "at_micros": at, "direction": "Open Long"});
        v.as_object().unwrap().clone()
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
            leg: Some(Leg::Perp),
            size: n("1"),
            entry: n("90000"),
            ..Book::default()
        };
        let (row, unrealised, _) = instrument_json("BTC", &book, &Prices::default());
        assert_eq!((row["stale"].as_bool(), unrealised), (Some(true), None));
        assert!(row["unrealised"].is_null() && row["total"].is_null());
        let prices = Prices {
            marks: BTreeMap::from([("BTC".into(), n("91000"))]),
            ..Prices::default()
        };
        let (row, _, _) = instrument_json("BTC", &book, &prices);
        assert_eq!(
            (row["stale"].as_bool(), row["unrealised"].as_str()),
            (Some(false), Some("1000"))
        );
    }
}
