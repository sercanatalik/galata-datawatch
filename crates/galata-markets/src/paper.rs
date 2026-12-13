//! **Paper orders, taken and checked** (`add-paper-trading`, `paper-orders-api`).
//!
//! ```text
//!   POST   /v1/paper/accounts                              create   {alias, cash}
//!   POST   /v1/paper/accounts/{alias}/reset                reset    {cash}
//!   POST   /v1/paper/accounts/{alias}/orders               place    {client_order_id, venue, ticker,
//!                                                                    side, size, type, limit_price?,
//!                                                                    time_in_force?, reduce_only?,
//!                                                                    strategy?, dex?}
//!   GET    /v1/paper/accounts/{alias}/orders/{order_id}    an order's state
//!   PATCH  /v1/paper/accounts/{alias}/orders/{order_id}    amend    {price?, size?}
//!   DELETE /v1/paper/accounts/{alias}/orders/{order_id}    cancel
//!   DELETE /v1/paper/accounts/{alias}/orders               cancel every open order
//! ```
//!
//! **The one write to account data galata-markets makes, and it reaches no
//! venue**: an accepted command is published to `paper.orders.<alias>`
//! (`PAPER_ORDERS`) and the client is answered once the broker has stored it.
//! galata-paper executes it; its outcome arrives on the account's own routes.
//!
//! **Only clients granted paper data** reach these routes: a paper read
//! (`PAPER_READ_CLIENTS`) to read an order, a paper write
//! (`PAPER_WRITE_CLIENTS`) to change anything (`add-strategy-risk`, D3).
//!
//! **An order's id is the client's `client_order_id`**, a galata token: a
//! retried request names the same order, so it is placed once however often
//! it is sent — by the stream's duplicate window first, and by the engine,
//! which refuses an id it has seen, after that (design D2, revised in apply).
//!
//! **Money is text**: a size or price sent as a JSON number has been through a
//! binary float in somebody's encoder, and is refused.

// A refusal here IS the answer: a `Response`, built once and returned once per
// request. Boxing it would only add an allocation to the path that refuses.
#![allow(clippy::result_large_err)]

use std::str::FromStr;
use std::time::Duration;

use async_nats::jetstream::{self, consumer::DeliverPolicy, consumer::pull::OrderedConfig};
use axum::extract::{Path, Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use futures_util::StreamExt;
use galata_wire::paper::{Command, Message, OrderType, Place, SCHEMA, TimeInForce};
use galata_wire::watchlist::Right;
use galata_wire::{Account, Envelope, Event, Instrument, Kind, Num, Quote, Side, Ticker, Venue};
use serde_json::{Value, json};

use crate::Shared;
use crate::access::Client;
use crate::accounts::{self, PAPER, Refused};
use crate::algos;
use crate::watchlist::{self, Added, Ask};

/// The venues paper orders are taken on.
pub const VENUES: [&str; 3] = ["hyperliquid", "derive-xyz", "rh-crypto"];

/// How long an order on an instrument nobody watched waits for its first
/// quote. **Proposed until measured** (design D2).
pub const FIRST_QUOTE: Duration = Duration::from_secs(15);

/// A quote older than this is not the instrument being followed now.
const FLOWING_MICROS: i64 = 60_000_000;

/// How long the broker has to store a command.
const STORED: Duration = Duration::from_secs(5);

/// The routes, behind the paper grant.
pub fn routes(markets: Shared) -> Router {
    Router::new()
        .route("/v1/paper/accounts", post(create_route))
        .route("/v1/paper/accounts/{alias}/reset", post(reset_route))
        .route(
            "/v1/paper/accounts/{alias}/orders",
            post(place_route).delete(cancel_all_route),
        )
        .route(
            "/v1/paper/accounts/{alias}/orders/{order_id}",
            get(order_route).patch(amend_route).delete(cancel_route),
        )
        .layer(axum::middleware::from_fn_with_state(
            markets.clone(),
            require_paper_grant,
        ))
        .with_state(markets)
}

/// The layer on the paper routes, inside the token's: reading an order needs
/// a paper read, anything else a paper write; a client without it is refused
/// as forbidden, and nothing is published.
pub async fn require_paper_grant(
    State(markets): State<Shared>,
    request: Request,
    next: Next,
) -> Response {
    let reads = request.method() == axum::http::Method::GET;
    match request.extensions().get::<Client>() {
        Some(client) if reads && accounts::sees_paper(&markets, client.name()) => {
            next.run(request).await
        }
        Some(client) if !reads && crate::access::granted(markets.paper_writers, client) => {
            next.run(request).await
        }
        // An algo reaches its own account's orders (`add-algo-runner`); what
        // it may do there is checked by each route against its record.
        Some(client) if algos::algo_of(client).is_some() => next.run(request).await,
        _ => refuse(
            StatusCode::FORBIDDEN,
            if reads {
                "this client is not granted paper data"
            } else {
                "this client is not granted paper writes"
            }
            .into(),
        ),
    }
}

fn refuse(status: StatusCode, error: String) -> Response {
    (status, Json(json!({ "error": error }))).into_response()
}

fn invalid(error: impl Into<String>) -> Response {
    refuse(StatusCode::UNPROCESSABLE_ENTITY, error.into())
}

// ---- reading a body ------------------------------------------------------

/// A field that must be text, or absent where `required` is false.
fn text(body: &Value, field: &str, required: bool) -> Result<Option<String>, Response> {
    match &body[field] {
        Value::String(s) if !s.is_empty() => Ok(Some(s.clone())),
        Value::Null if !required => Ok(None),
        Value::Null => Err(invalid(format!("`{field}` is missing"))),
        _ => Err(invalid(format!("`{field}` must be a string"))),
    }
}

/// An amount: text spelling a positive decimal. A JSON number is refused.
fn amount(body: &Value, field: &str, required: bool) -> Result<Option<Num>, Response> {
    let Some(raw) = text(body, field, required).map_err(|_| {
        invalid(format!(
            "`{field}` must be a decimal string, never a JSON number"
        ))
    })?
    else {
        return Ok(None);
    };
    let value =
        Num::from_str(&raw).map_err(|_| invalid(format!("`{field}` {raw:?} is not a number")))?;
    if value <= Num::ZERO {
        return Err(invalid(format!("`{field}` must be positive, not {raw}")));
    }
    Ok(Some(value))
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

// ---- the account ---------------------------------------------------------

/// The epochs of a paper account; refused as not held where it has none.
async fn held(markets: &Shared, alias: &str) -> Result<Vec<i64>, Response> {
    let epochs = accounts::epochs(markets, alias)
        .await
        .map_err(IntoResponse::into_response)?;
    if epochs.is_empty() {
        return Err(Refused::NotHeld {
            venue: PAPER.into(),
            alias: alias.into(),
        }
        .into_response());
    }
    Ok(epochs)
}

/// Publish one command and wait for the broker to store it.
pub(crate) async fn publish(
    markets: &Shared,
    client: &str,
    alias: &str,
    id: &str,
    command: Command,
) -> Result<bool, Response> {
    let bus = markets.bus.clone().ok_or_else(|| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "not placed: galata-markets is not connected to the bus".into(),
        )
    })?;
    let message = Message {
        schema: SCHEMA,
        alias: Account::new(alias).map_err(|e| invalid(e.to_string()))?,
        client: client.to_string(),
        received_micros: crate::now_micros(),
        command,
    };
    let payload = serde_json::to_vec(&message).expect("a command serialises");
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", id);
    let stored = async {
        jetstream::new(bus)
            .publish_with_headers(format!("paper.orders.{alias}"), headers, payload.into())
            .await
            .map_err(|e| e.to_string())?
            .await
            .map_err(|e| e.to_string())
    };
    match tokio::time::timeout(STORED, stored).await {
        Ok(Ok(ack)) => Ok(ack.duplicate),
        Ok(Err(e)) => Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("not placed: the broker did not store it: {e}"),
        )),
        Err(_) => Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "not placed: the broker did not answer in time".into(),
        )),
    }
}

/// `POST /v1/paper/accounts`.
pub async fn create_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Json(body): Json<Value>,
) -> Response {
    if client.starts_with(algos::CLIENT_PREFIX) {
        return refuse(
            StatusCode::FORBIDDEN,
            "an algo may not create an account".into(),
        );
    }
    let alias = match text(&body, "alias", true) {
        Ok(Some(alias)) => alias,
        Ok(None) => return invalid("`alias` is missing"),
        Err(r) => return r,
    };
    if let Err(r) = token("the alias", &alias) {
        return r;
    }
    let cash = match amount(&body, "cash", true) {
        Ok(Some(cash)) => cash,
        Ok(None) => return invalid("`cash` is missing"),
        Err(r) => return r,
    };
    match accounts::epochs(&markets, &alias).await {
        Ok(epochs) if !epochs.is_empty() => {
            return refuse(
                StatusCode::CONFLICT,
                format!("paper/{alias} exists; reset it to start again"),
            );
        }
        Ok(_) => {}
        Err(refused) => return refused.into_response(),
    }
    match publish(&markets, client, &alias, &format!("create:{alias}"), Command::Create { cash }).await {
        Ok(_) => (
            StatusCode::CREATED,
            Json(json!({ "venue": PAPER, "alias": alias, "cash": cash.to_string(), "status": "submitted" })),
        )
            .into_response(),
        Err(r) => r,
    }
}

/// `POST /v1/paper/accounts/{alias}/reset`.
pub async fn reset_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path(alias): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    if client.starts_with(algos::CLIENT_PREFIX) {
        return refuse(
            StatusCode::FORBIDDEN,
            "an algo may not reset an account".into(),
        );
    }
    if let Err(r) = token("the alias", &alias) {
        return r;
    }
    // Not under an enabled algo (`add-controlroom-algos`): its runner holds
    // the account's book in memory, and would trade on from what is gone.
    if let Some(name) = markets
        .algos
        .all()
        .into_iter()
        .find(|(_, r)| r.on_paper() && r.alias == alias && r.enabled)
        .map(|(name, _)| name)
    {
        return refuse(
            StatusCode::CONFLICT,
            format!(
                "algo {name} trades paper/{alias} and is enabled: disable it first, then reset"
            ),
        );
    }
    let cash = match amount(&body, "cash", true) {
        Ok(Some(cash)) => cash,
        Ok(None) => return invalid("`cash` is missing"),
        Err(r) => return r,
    };
    let epochs = match held(&markets, &alias).await {
        Ok(epochs) => epochs,
        Err(r) => return r,
    };
    let id = format!("reset:{alias}:{}", epochs.len() + 1);
    match publish(&markets, client, &alias, &id, Command::Reset { cash }).await {
        Ok(_) => (
            StatusCode::ACCEPTED,
            Json(json!({
                "venue": PAPER,
                "alias": alias,
                "cash": cash.to_string(),
                "epoch": epochs.len() + 1,
                "status": "submitted",
            })),
        )
            .into_response(),
        Err(r) => r,
    }
}

// ---- the market ------------------------------------------------------------

/// The newest message on one market subject the window holds, if any.
pub(crate) async fn newest(markets: &Shared, subject: String) -> Option<Envelope> {
    let bus = markets.bus.clone()?;
    let read = async {
        let consumer = jetstream::new(bus)
            .get_stream(galata_broker::streams::MARKET_STREAM)
            .await
            .ok()?
            .create_consumer(OrderedConfig {
                filter_subject: subject,
                deliver_policy: DeliverPolicy::LastPerSubject,
                ..Default::default()
            })
            .await
            .ok()?;
        if consumer.cached_info().num_pending == 0 {
            return None;
        }
        let message = consumer.messages().await.ok()?.next().await?.ok()?;
        galata_broker::decode(&message.payload).ok()
    };
    tokio::time::timeout(Duration::from_secs(3), read)
        .await
        .ok()
        .flatten()
}

fn subject(venue: &str, ticker: &str, kind: Kind) -> String {
    format!("markets.{venue}.{ticker}.{}", kind.as_str())
}

/// The instrument's newest quote received within the last minute.
pub(crate) async fn flowing_quote(markets: &Shared, venue: &str, ticker: &str) -> Option<Quote> {
    let envelope = newest(markets, subject(venue, ticker, Kind::Quotes)).await?;
    let fresh = crate::now_micros() - envelope.recv_micros <= FLOWING_MICROS;
    match envelope.event {
        Event::Quote(quote) if fresh => Some(quote),
        _ => None,
    }
}

/// The instrument's terms, as its capture last published them.
pub(crate) async fn instrument(markets: &Shared, venue: &str, ticker: &str) -> Option<Instrument> {
    match newest(markets, subject(venue, ticker, Kind::Instruments))
        .await?
        .event
    {
        Event::Instrument(instrument) => Some(instrument),
        _ => None,
    }
}

/// What the watchlist must be asked for, to follow an instrument by its bus
/// name: a perpetual by ticker, a Derive option by its terms
/// (`BTC-20261225-60000-P`). A Derive perpetual (`BTC-PERP`) is a perpetual
/// on Derive's `main` listing (`add-derive-algo-execution`).
pub fn ask_for(venue: &str, ticker: &str, dex: Option<String>) -> Result<Ask, String> {
    if venue == "derive-xyz"
        && galata_wire::exec::checks::underlying(ticker).is_some()
        && galata_wire::exec::checks::option_underlying(ticker).is_none()
    {
        return Ok(Ask::Perpetual {
            venue: venue.into(),
            dex: None,
            ticker: ticker.into(),
        });
    }
    if venue == "derive-xyz" {
        let parts: Vec<&str> = ticker.split('-').collect();
        let [underlying, date, strike, right] = parts[..] else {
            return Err(format!(
                "{ticker} is neither a Derive option's name (BTC-20261225-60000-P) nor a \
                 perpetual's (BTC-PERP)"
            ));
        };
        let right = match right {
            "C" => Right::Call,
            "P" => Right::Put,
            other => return Err(format!("{ticker}: {other:?} is not C or P")),
        };
        if date.len() != 8 || !date.chars().all(|c| c.is_ascii_digit()) {
            return Err(format!("{ticker}: {date:?} is not a YYYYMMDD expiry"));
        }
        return Ok(Ask::Option {
            venue: venue.into(),
            underlying: underlying.into(),
            expiry: format!("{}-{}-{}", &date[..4], &date[4..6], &date[6..]),
            strike: strike.replace('_', "."),
            right,
        });
    }
    Ok(Ask::Perpetual {
        venue: venue.into(),
        dex,
        ticker: ticker.into(),
    })
}

/// **Make sure an instrument is followed**, without waiting for a quote: an
/// algo's scope entry (`add-algo-scope`, design D3). One quoted now is left
/// alone; any other is added to the watchlist by `by`, as an order's would be.
/// `true` where it was added.
pub(crate) async fn follow(
    markets: &Shared,
    venue: &str,
    ticker: &str,
    dex: Option<String>,
    by: &str,
) -> Result<bool, Response> {
    if flowing_quote(markets, venue, ticker).await.is_some() {
        return Ok(false);
    }
    if venue == "rh-crypto" {
        return Err(invalid(format!(
            "no_market_data: rh-crypto {ticker} is not quoted on the bus; its capture follows \
             only the instruments its configuration pins"
        )));
    }
    let ask = ask_for(venue, ticker, dex).map_err(invalid)?;
    match watchlist::add(markets, &ask, by, crate::now_micros()).await {
        Ok(Added::New(_)) => Ok(true),
        Ok(Added::Already(_)) => Ok(false),
        Err(refusal) => Err(refusal.into_response()),
    }
}

/// **Make sure the instrument is followed** and quoted now: an instrument
/// nobody watches is added to the watchlist, and its first quote waited for,
/// at most [`FIRST_QUOTE`]. The quote, or why there is none.
async fn followed(
    markets: &Shared,
    venue: &str,
    ticker: &str,
    dex: Option<String>,
) -> Result<Quote, Response> {
    if let Some(quote) = flowing_quote(markets, venue, ticker).await {
        return Ok(quote);
    }
    if venue == "rh-crypto" {
        return Err(invalid(format!(
            "no_market_data: rh-crypto {ticker} is not quoted on the bus; its capture follows \
             only the instruments its configuration pins"
        )));
    }
    let ask = ask_for(venue, ticker, dex).map_err(invalid)?;
    match watchlist::add(markets, &ask, "paper", crate::now_micros()).await {
        Ok(Added::New(_)) => {
            tracing::info!(venue, ticker, "a paper order added it to the watchlist")
        }
        Ok(Added::Already(_)) => {}
        Err(refusal) => return Err(refusal.into_response()),
    }
    let deadline = tokio::time::Instant::now() + FIRST_QUOTE;
    while tokio::time::Instant::now() < deadline {
        if let Some(quote) = flowing_quote(markets, venue, ticker).await {
            return Ok(quote);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(invalid(format!(
        "no_market_data: {venue} {ticker} is watched now, and no quote arrived within {}s; \
         ask again shortly",
        FIRST_QUOTE.as_secs()
    )))
}

/// **The venue's rules for an order**, as its reference data states them:
/// what the venue would refuse is refused here, naming the rule.
pub fn rules(
    instrument: &Instrument,
    size: Num,
    price: Option<Num>,
    reference: Option<Num>,
) -> Result<(), String> {
    if instrument.lot_size > Num::ZERO && !(size % instrument.lot_size).is_zero() {
        return Err(format!(
            "the size {size} is finer than the size step {}",
            instrument.lot_size.normalize()
        ));
    }
    if size < instrument.min_size {
        return Err(format!(
            "the size {size} is under the minimum size {}",
            instrument.min_size.normalize()
        ));
    }
    if let Some(price) = price
        && !instrument.price_is_valid(price)
    {
        let figures = instrument
            .price_figures
            .map(|f| format!(" and at most {f} significant figures"))
            .unwrap_or_default();
        return Err(format!(
            "the price {price} is off the price grid: a multiple of {}{figures}",
            instrument.tick_size.normalize()
        ));
    }
    if let (Some(minimum), Some(at)) = (instrument.min_notional, price.or(reference)) {
        let value = size * at;
        if value < minimum {
            return Err(format!(
                "the order is worth {}, under the minimum value {}",
                value.round_dp(2),
                minimum.normalize()
            ));
        }
    }
    Ok(())
}

// ---- orders ------------------------------------------------------------------

/// `POST /v1/paper/accounts/{alias}/orders`.
pub async fn place_route(
    State(markets): State<Shared>,
    Extension(client): Extension<Client>,
    Path(alias): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let answer = match place(&markets, &client, &alias, &body).await {
        Ok(r) | Err(r) => r,
    };
    algos::count_order(&markets, &client, true, &answer);
    answer
}

async fn place(
    markets: &Shared,
    who: &Client,
    alias: &str,
    body: &Value,
) -> Result<Response, Response> {
    let client = who.name();
    token("the alias", alias)?;
    let algo = algos::admitted(markets, who, alias)?;
    let order_id = text(body, "client_order_id", true)?.unwrap_or_default();
    token("client_order_id", &order_id)?;
    let venue_name = text(body, "venue", true)?.unwrap_or_default();
    if !VENUES.contains(&venue_name.as_str()) {
        return Err(invalid(format!(
            "unsupported: {venue_name} has no quotes on the bus that paper trading fills against; \
             paper orders are taken on {}",
            VENUES.join(", ")
        )));
    }
    let ticker_name = text(body, "ticker", true)?.unwrap_or_default();
    let ticker = Ticker::new(ticker_name.clone()).map_err(|_| {
        invalid(format!(
            "unsupported: {ticker_name:?} is not an instrument paper trading takes; a spot pair \
             such as @107 or PURR/USDC has no quotes on the bus"
        ))
    })?;
    let side = match text(body, "side", true)?.as_deref() {
        Some("buy" | "bid") => Side::Bid,
        Some("sell" | "ask") => Side::Ask,
        other => return Err(invalid(format!("`side` is buy or sell, not {other:?}"))),
    };
    let size = amount(body, "size", true)?.expect("required");
    let order_type = match text(body, "type", true)?.as_deref() {
        Some("market") => OrderType::Market,
        Some("limit") => OrderType::Limit,
        other => return Err(invalid(format!("`type` is market or limit, not {other:?}"))),
    };
    let limit_price = amount(body, "limit_price", order_type == OrderType::Limit)?;
    if order_type == OrderType::Market && limit_price.is_some() {
        return Err(invalid("a market order takes no `limit_price`"));
    }
    let time_in_force = match text(body, "time_in_force", false)?.as_deref() {
        None if order_type == OrderType::Market => TimeInForce::Ioc,
        None | Some("gtc") => TimeInForce::Gtc,
        Some("ioc") => TimeInForce::Ioc,
        Some(other) => {
            return Err(invalid(format!(
                "`time_in_force` is gtc or ioc, not {other:?}"
            )));
        }
    };
    let reduce_only = match &body["reduce_only"] {
        Value::Null => false,
        Value::Bool(b) => *b,
        _ => return Err(invalid("`reduce_only` is true or false")),
    };
    let named = text(body, "strategy", false)?;
    let strategy = match &algo {
        Some(record) => algos::strategy_of(record, named.as_deref())?,
        None => named.unwrap_or_else(|| venue_name.clone()),
    };
    token("the strategy", &strategy)?;
    crate::strategies::not_a_clients_name(&strategy)?;
    let dex = text(body, "dex", false)?;
    if let (Some(record), Some(name)) = (&algo, algos::algo_of(who)) {
        algos::in_scope(markets, record, name, &venue_name, ticker.as_str())?;
        // A paused algo may only reduce its position (`add-controlroom-algos`).
        // Its position is read only while it is paused.
        if record.paused {
            let held = algos::paper_held(markets, alias, &strategy, ticker.as_str()).await?;
            algos::while_paused(name, held, side, size)?;
        }
    }
    algos::within_rate(markets, who)?;

    held(markets, alias).await?;
    let quote = followed(markets, &venue_name, ticker.as_str(), dex).await?;
    if venue_name != "rh-crypto" {
        let terms = instrument(markets, &venue_name, ticker.as_str())
            .await
            .ok_or_else(|| {
                invalid(format!(
                    "no_reference_data: {venue_name} {ticker} has no terms on the bus yet; ask \
                     again shortly"
                ))
            })?;
        let mid = quote
            .bid_px
            .zip(quote.ask_px)
            .map(|(b, a)| (b + a) / Num::TWO);
        rules(&terms, size, limit_price, mid).map_err(invalid)?;
    }
    let venue = Venue::new(venue_name).map_err(|e| invalid(e.to_string()))?;
    let command = Command::Place(Place {
        order_id: order_id.clone(),
        client_order_id: order_id.clone(),
        venue,
        ticker,
        side,
        size,
        order_type,
        limit_price,
        time_in_force,
        reduce_only,
        strategy: strategy.clone(),
    });
    let duplicate = publish(
        markets,
        client,
        alias,
        &format!("{alias}:{order_id}"),
        command,
    )
    .await?;
    let mut answer = (
        StatusCode::ACCEPTED,
        Json(json!({
            "venue": PAPER,
            "alias": alias,
            "order_id": order_id,
            "strategy": strategy,
            "status": "submitted",
            "duplicate": duplicate,
        })),
    )
        .into_response();
    if duplicate {
        answer.extensions_mut().insert(algos::Repeat);
    }
    Ok(answer)
}

/// An order's state, from the account's order updates and fills in its
/// newest epoch: `None` where neither holds it.
async fn state(markets: &Shared, alias: &str, order_id: &str) -> Result<Option<Value>, Response> {
    let epochs = held(markets, alias).await?;
    let start = *epochs.last().expect("held");
    let window = (start, i64::MAX);
    let of_order = |rows: Vec<accounts::Row>| -> Vec<accounts::Row> {
        rows.into_iter()
            .filter(|r| r.get("order_id").and_then(Value::as_str) == Some(order_id))
            .collect()
    };
    let updates = of_order(
        accounts::rows_between(markets, PAPER, alias, Kind::OrderUpdates, window)
            .await
            .map_err(IntoResponse::into_response)?
            .rows,
    );
    if updates.is_empty() {
        return Ok(None);
    }
    let fills = of_order(
        accounts::rows_between(markets, PAPER, alias, Kind::Fills, window)
            .await
            .map_err(IntoResponse::into_response)?
            .rows,
    );
    let num = |row: &accounts::Row, field: &str| {
        row.get(field)
            .and_then(Value::as_str)
            .and_then(|s| Num::from_str(s).ok())
            .unwrap_or(Num::ZERO)
    };
    let filled: Num = fills.iter().map(|f| num(f, "size")).sum();
    let notional: Num = fills.iter().map(|f| num(f, "price") * num(f, "size")).sum();
    let last = updates.last().expect("not empty");
    Ok(Some(json!({
        "venue": PAPER,
        "alias": alias,
        "order_id": order_id,
        "instrument_venue": last.get("instrument_venue"),
        "ticker": last.get("ticker"),
        "dex": last.get("dex"),
        "status": last.get("status"),
        "reason": last.get("reason"),
        "strategy": last.get("strategy"),
        "size": last.get("size"),
        "remaining": last.get("remaining"),
        "limit_price": last.get("limit_price"),
        "filled": filled.normalize().to_string(),
        "average_price": (!filled.is_zero()).then(|| (notional / filled).normalize().to_string()),
        "updates": updates,
        "fills": fills,
    })))
}

/// An order that is open, or the refusal naming why it cannot be changed.
async fn open(markets: &Shared, alias: &str, order_id: &str) -> Result<(), Response> {
    match state(markets, alias, order_id).await? {
        None => Err(refuse(
            StatusCode::NOT_FOUND,
            format!("no order {order_id} has been seen on paper/{alias}"),
        )),
        Some(order) if order["status"] == "open" => Ok(()),
        Some(order) => Err(refuse(
            StatusCode::CONFLICT,
            format!(
                "order {order_id} is {}",
                order["status"].as_str().unwrap_or("closed")
            ),
        )),
    }
}

/// An algo's own open order, or why it may not change it: the algo checks,
/// then the order open and placed under its strategy. The algo's record and
/// the order where the client is an algo.
async fn algo_owns(
    markets: &Shared,
    who: &Client,
    alias: &str,
    order_id: &str,
) -> Result<Option<(algos::Record, Value)>, Response> {
    if let Some(record) = algos::admitted(markets, who, alias)? {
        let order = state(markets, alias, order_id).await?.ok_or_else(|| {
            refuse(
                StatusCode::NOT_FOUND,
                format!("no order {order_id} has been seen on paper/{alias}"),
            )
        })?;
        algos::owns(&record, &order, order_id)?;
        return Ok(Some((record, order)));
    }
    Ok(None)
}

/// `GET /v1/paper/accounts/{alias}/orders/{order_id}`.
pub async fn order_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((alias, order_id)): Path<(String, String)>,
) -> Response {
    if let Err(r) = token("the alias", &alias).and(token("the order id", &order_id)) {
        return r;
    }
    let algo = match algos::admitted(&markets, &who, &alias) {
        Ok(algo) => algo,
        Err(r) => return r,
    };
    match state(&markets, &alias, &order_id).await {
        Ok(Some(order)) => {
            if let Some(record) = algo
                && let Err(r) = algos::owns(&record, &order, &order_id)
            {
                return r;
            }
            Json(order).into_response()
        }
        Ok(None) => refuse(
            StatusCode::NOT_FOUND,
            format!(
                "no order {order_id} has been seen on paper/{alias}; one just placed is seen \
                 within moments"
            ),
        ),
        Err(r) => r,
    }
}

/// `PATCH /v1/paper/accounts/{alias}/orders/{order_id}`.
pub async fn amend_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((alias, order_id)): Path<(String, String)>,
    Json(body): Json<Value>,
) -> Response {
    let client = who.name();
    let amended = async {
        token("the alias", &alias)?;
        token("the order id", &order_id)?;
        let price = amount(&body, "price", false)?;
        let size = amount(&body, "size", false)?;
        if price.is_none() && size.is_none() {
            return Err(invalid(
                "an amendment changes the `price`, the `size`, or both",
            ));
        }
        if let (Some((record, order)), Some(name)) = (
            algo_owns(&markets, &who, &alias, &order_id).await?,
            algos::algo_of(&who),
        ) {
            let ticker = order["ticker"].as_str().unwrap_or_default();
            match order["instrument_venue"].as_str() {
                Some(venue) => algos::in_scope(&markets, &record, name, venue, ticker)?,
                // An order from before rows named their venue.
                None => algos::ticker_in_scope(&record, name, ticker)?,
            }
            // A paused algo's amendment must leave an order that only reduces
            // its position: by the order's side and the size it would have.
            if record.paused {
                let side = order["updates"]
                    .as_array()
                    .and_then(|u| u.last())
                    .and_then(|u| u["side"].as_str())
                    .and_then(|s| match s {
                        "bid" | "buy" => Some(Side::Bid),
                        "ask" | "sell" => Some(Side::Ask),
                        _ => None,
                    });
                let left = size.or_else(|| {
                    order["remaining"]
                        .as_str()
                        .and_then(|s| Num::from_str(s).ok())
                });
                let (Some(side), Some(left)) = (side, left) else {
                    return Err(algos::paused_refusal(name));
                };
                let held = algos::paper_held(&markets, &alias, &record.strategy, ticker).await?;
                algos::while_paused(name, held, side, left)?;
            }
        }
        algos::within_rate(&markets, &who)?;
        open(&markets, &alias, &order_id).await?;
        let id = format!(
            "{alias}:amend:{order_id}:{}:{}",
            price.map(|p| p.to_string()).unwrap_or_default(),
            size.map(|s| s.to_string()).unwrap_or_default()
        );
        publish(
            &markets,
            client,
            &alias,
            &id,
            Command::Amend {
                order_id: order_id.clone(),
                price,
                size,
            },
        )
        .await?;
        Ok((
            StatusCode::ACCEPTED,
            Json(json!({ "venue": PAPER, "alias": alias, "order_id": order_id, "status": "submitted" })),
        )
            .into_response())
    };
    let answer = match amended.await {
        Ok(r) | Err(r) => r,
    };
    algos::count_order(&markets, &who, false, &answer);
    answer
}

/// `DELETE /v1/paper/accounts/{alias}/orders/{order_id}`.
pub async fn cancel_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((alias, order_id)): Path<(String, String)>,
) -> Response {
    let client = who.name();
    let cancelled = async {
        token("the alias", &alias)?;
        token("the order id", &order_id)?;
        algo_owns(&markets, &who, &alias, &order_id).await?;
        open(&markets, &alias, &order_id).await?;
        publish(
            &markets,
            client,
            &alias,
            &format!("{alias}:cancel:{order_id}"),
            Command::Cancel {
                order_id: order_id.clone(),
            },
        )
        .await?;
        Ok((
            StatusCode::ACCEPTED,
            Json(json!({ "venue": PAPER, "alias": alias, "order_id": order_id, "status": "submitted" })),
        )
            .into_response())
    };
    match cancelled.await {
        Ok(r) | Err(r) => r,
    }
}

/// `DELETE /v1/paper/accounts/{alias}/orders`.
pub async fn cancel_all_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path(alias): Path<String>,
) -> Response {
    let client = who.name();
    let cancelled = async {
        token("the alias", &alias)?;
        held(&markets, &alias).await?;
        // An algo's "cancel all" is its own orders, each cancelled alone; an
        // order of another strategy on the account stays open.
        if let Some(record) = algos::admitted(&markets, &who, &alias)? {
            let (cancelled, unacknowledged) = algos::cancel_own(&markets, client, &record).await;
            return Ok((
                StatusCode::ACCEPTED,
                Json(json!({
                    "venue": PAPER,
                    "alias": alias,
                    "status": "submitted",
                    "cancelled": cancelled,
                    "unacknowledged": unacknowledged,
                })),
            )
                .into_response());
        }
        let id = format!("{alias}:cancel_all:{}", crate::now_micros());
        publish(&markets, client, &alias, &id, Command::CancelAll).await?;
        Ok((
            StatusCode::ACCEPTED,
            Json(json!({ "venue": PAPER, "alias": alias, "status": "submitted" })),
        )
            .into_response())
    };
    match cancelled.await {
        Ok(r) | Err(r) => r,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn n(s: &str) -> Num {
        Num::from_str(s).unwrap()
    }

    pub(crate) fn btc() -> Instrument {
        Instrument {
            tick_size: n("1"),
            lot_size: n("0.00001"),
            min_size: n("0.00001"),
            contract_type: "perp".into(),
            base: "BTC".into(),
            quote: "USDC".into(),
            hours: "24/7".into(),
            active: true,
            venue_index: None,
            ui_multiplier: None,
            observed_at: 0,
            strike: None,
            expiry_micros: None,
            right: None,
            venue_symbol: None,
            dex: None,
            price_figures: Some(5),
            min_notional: Some(n("10")),
            max_leverage: Some(40),
            isolated_only: None,
            asset_class: None,
            asset_class_source: None,
        }
    }

    #[test]
    fn the_venues_rules_are_checked_naming_the_one_broken() {
        let i = btc();
        assert!(rules(&i, n("0.001"), Some(n("90000")), None).is_ok());
        let off_grid = rules(&i, n("0.001"), Some(n("90000.5")), None).unwrap_err();
        assert!(off_grid.contains("price grid"), "{off_grid}");
        let fine = rules(&i, n("0.000001"), Some(n("90000")), None).unwrap_err();
        assert!(fine.contains("size step"), "{fine}");
        let small = rules(&i, n("0.0001"), Some(n("90000")), None).unwrap_err();
        assert!(small.contains("minimum value 10"), "{small}");
        // A market order is valued at the mid.
        assert!(rules(&i, n("0.0001"), None, Some(n("90000"))).is_err());
    }

    #[test]
    fn a_derive_option_is_watched_by_its_terms() {
        let ask = ask_for("derive-xyz", "ADA-20261127-0_15-C", None).unwrap();
        assert_eq!(
            ask,
            Ask::Option {
                venue: "derive-xyz".into(),
                underlying: "ADA".into(),
                expiry: "2026-11-27".into(),
                strike: "0.15".into(),
                right: Right::Call,
            }
        );
        assert_eq!(
            ask_for("derive-xyz", "BTC-PERP", None).unwrap(),
            Ask::Perpetual {
                venue: "derive-xyz".into(),
                dex: None,
                ticker: "BTC-PERP".into(),
            }
        );
        let neither = ask_for("derive-xyz", "BTC", None).unwrap_err();
        assert!(neither.contains("neither"), "{neither}");
        assert!(matches!(
            ask_for("hyperliquid", "SOL", None).unwrap(),
            Ask::Perpetual { .. }
        ));
    }
}
