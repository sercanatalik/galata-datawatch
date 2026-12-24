//! **Real algo orders, taken and checked** (`add-hyperliquid-algo-execution`:
//! `execution-gateway`, `algo-pretrade-checks`).
//!
//! ```text
//!   POST   /v1/exec/{venue}/{alias}/orders                      place   {client_order_id, ticker, dex?,
//!                                                                        side, size, price,
//!                                                                        time_in_force?, reduce_only?,
//!                                                                        strategy?}
//!   PATCH  /v1/exec/{venue}/{alias}/orders/{client_order_id}    amend   {price, size}
//!   DELETE /v1/exec/{venue}/{alias}/orders/{client_order_id}    cancel
//!   DELETE /v1/exec/{venue}/{alias}/orders                      cancel every open order of its strategy
//!   PATCH  /v1/exec/{venue}/{alias}/venue-orders/{oid}           the owner's client: amend any non-algo
//!                                                                        order of a shared account {price?, size?}
//!   DELETE /v1/exec/{venue}/{alias}/venue-orders/{oid}           the owner's client: cancel one
//!   POST   /v1/exec/{venue}/{alias}/halt                        operator: cancel all, take nothing new
//!   POST   /v1/exec/{venue}/{alias}/resume                      operator
//! ```
//!
//! **Only an algo, on its own record's account, while enabled.** Every other
//! client is refused as forbidden. A command that passes is published to
//! `exec.orders.<venue>.<alias>`, which galata-exec alone reads, and answered
//! once the broker has stored it; its outcome arrives on the strategy window.
//!
//! **A shared account is not an algo's** (`add-exec-shared-accounts`): the
//! same routes, asked by a client granted real orders, are
//! [`crate::exec_client`]'s, and an algo asking for one is refused.
//!
//! **The checks** are galata-wire's (`exec::checks`), against the strategy
//! window on the bus, galata-exec's report and the ledger's, as galata-exec
//! checks again before it signs.

// A refusal here IS the answer, as in `paper`.
#![allow(clippy::result_large_err)]

use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration;

use async_nats::jetstream;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Extension, Json, Router};
use galata_broker::streams::{
    EXEC_BUCKET, STRATEGY_WINDOW_STREAM, exec_orders_subject, strategy_subject,
};
use galata_wire::algo_id::AlgoId;
use galata_wire::exec::checks::{self, View};
use galata_wire::exec::window::{OpenOrder, OpenOrders, Positions};
use galata_wire::exec::{Command, Message, Place, SCHEMA, TimeInForce};
use galata_wire::{Account, Num, Side, Ticker, Venue};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::Shared;
use crate::access::Client;
use crate::algos::{self, Record};

/// How long the broker has to store a command.
const STORED: Duration = Duration::from_secs(5);

/// How old galata-exec's heartbeat may be before galata-markets stops
/// sending it orders: they would only wait.
pub(crate) const EXEC_STALE_MS: u64 = 60_000;

/// The clients that halt and resume an execution account.
pub const HALT_CLIENTS: [&str; 1] = ["operator"];

/// The clients that halt an execution account and do not resume one
/// (`tailnet-admission`): the desk stops trading from wherever the owner is,
/// and starting it again stays the operator's, at the host.
pub const HALT_ONLY_CLIENTS: [&str; 2] = ["desk", "telegram"];

/// The routes.
pub fn routes(markets: Shared) -> Router {
    Router::new()
        .route("/v1/exec/accounts", get(accounts_route))
        .route("/v1/exec/{venue}/{alias}/intents", post(intent_route))
        .route(
            "/v1/exec/{venue}/{alias}/recovered-controllers",
            get(recovered_controllers),
        )
        .route(
            "/v1/exec/{venue}/{alias}/orders",
            post(place_route)
                .delete(cancel_all_route)
                .get(open_orders_route),
        )
        .route(
            "/v1/exec/{venue}/{alias}/orders/{client_order_id}",
            patch(amend_route).delete(cancel_route).get(order_route),
        )
        .route(
            "/v1/exec/{venue}/{alias}/venue-orders/{oid}",
            patch(owner_amend_route).delete(owner_cancel_route),
        )
        .route("/v1/exec/{venue}/{alias}/halt", post(halt_route))
        .route("/v1/exec/{venue}/{alias}/resume", post(resume_route))
        .with_state(markets)
}

pub(crate) fn refuse(status: StatusCode, error: impl Into<String>) -> Response {
    (status, Json(json!({ "error": error.into() }))).into_response()
}

pub(crate) fn invalid(error: impl Into<String>) -> Response {
    refuse(StatusCode::UNPROCESSABLE_ENTITY, error)
}

pub(crate) fn refused(error: impl Into<String>) -> Response {
    refuse(StatusCode::CONFLICT, format!("refused: {}", error.into()))
}

/// Money as text: a number sent as JSON has been through a float.
pub(crate) fn money(field: &str, text: &str) -> Result<Num, Response> {
    Num::from_str(text)
        .ok()
        .filter(|n| *n > Num::ZERO)
        .ok_or_else(|| {
            invalid(format!(
                "`{field}` is a positive decimal written as text, not {text:?}"
            ))
        })
}

/// **The algo a request is from, on its own account, enabled**, or the
/// refusal (`execution-gateway`, "galata-markets takes real algo orders only
/// from that algo").
fn admitted(
    markets: &crate::Markets,
    who: &Client,
    venue: &str,
    alias: &str,
) -> Result<(String, Record), Response> {
    let Some(name) = algos::algo_of(who) else {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "this client is not granted real orders: an algo places them on its own account, \
             and a client granted them on a shared account named for it",
        ));
    };
    if markets.shared_account(venue, alias) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            format!(
                "{venue}/{alias} is a shared account: the owner also trades it by hand, and \
                 no algo places there"
            ),
        ));
    }
    if !markets.executes(venue, alias) {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            format!("galata-exec does not trade {venue}/{alias}"),
        ));
    }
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
    if record.venue != venue || record.alias != alias {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            format!(
                "{venue}/{alias} is not algo {name}'s account: it trades {}/{}",
                record.venue, record.alias
            ),
        ));
    }
    if record.number.is_none() {
        return Err(refuse(
            StatusCode::CONFLICT,
            format!(
                "algo {name} has no number: the operator changes its record once to give it one"
            ),
        ));
    }
    Ok((name.to_string(), record))
}

/// Historical reports only. The URL never selects a strategy or algo number.
async fn recovered_controllers(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
) -> Response {
    use galata_broker::streams::{recovery_report_key, recovery_report_subject};
    use galata_wire::execution::{Envelope, RecoveredControllers};
    let (_, record) = match admitted(&markets, &who, &venue, &alias) {
        Ok(r) => r,
        Err(r) => return r,
    };
    let number = record
        .number
        .expect("admitted record has a permanent number");
    let unavailable = || {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "recovered controller reports unavailable",
        )
    };
    let Some(bus) = markets.bus.as_ref() else {
        return unavailable();
    };
    let key = recovery_report_key(&record.venue, &record.alias, number);
    let Ok(reply) = bus
        .request(recovery_report_subject(&key), Default::default())
        .await
    else {
        return unavailable();
    };
    if reply.status.is_some_and(|s| s.as_u16() == 404) {
        return (
            StatusCode::NO_CONTENT,
            [(axum::http::header::CACHE_CONTROL, "private, no-store")],
        )
            .into_response();
    }
    let Ok(Envelope::V1(report)) =
        serde_json::from_slice::<Envelope<RecoveredControllers>>(&reply.payload)
    else {
        return unavailable();
    };
    if !report.matches_assignment(&venue, &alias, &record.strategy, number) {
        return unavailable();
    }
    // The token or account may have been reassigned while the request waited.
    let Ok((_, current)) = admitted(&markets, &who, &venue, &alias) else {
        return refuse(StatusCode::FORBIDDEN, "algo assignment changed");
    };
    if current.number != record.number
        || current.strategy != record.strategy
        || current.token_sha256 != record.token_sha256
    {
        return refuse(StatusCode::FORBIDDEN, "algo assignment changed");
    }
    (
        [(axum::http::header::CACHE_CONTROL, "private, no-store")],
        Json(report),
    )
        .into_response()
}

/// The newest message on one strategy window subject.
pub(crate) async fn newest<T: serde::de::DeserializeOwned>(
    markets: &Shared,
    subject: &str,
) -> Option<T> {
    let bus = markets.bus.clone()?;
    let message = jetstream::new(bus)
        .get_stream(STRATEGY_WINDOW_STREAM)
        .await
        .ok()?
        .get_last_raw_message_by_subject(subject)
        .await
        .ok()?;
    serde_json::from_slice(&message.payload).ok()
}

/// A status report from the status folder, or the copy last read where the
/// file cannot be read this moment (`keep-last-status-read`): a report being
/// replaced is missing to this container for an instant, and no order is
/// refused for that.
pub(crate) fn status_report(markets: &crate::Markets, name: &str) -> Option<Value> {
    markets
        .status_files
        .read(&markets.health.status, name, crate::now_micros())
}

/// **The view a command of `strategy` is checked against**: its positions
/// and every strategy's open orders on the account from the strategy window,
/// the coins galata-exec states mismatched and whether its window is
/// rebuilt, and whether the ledger's history and galata-exec can be trusted.
async fn view(
    markets: &Shared,
    venue: &str,
    alias: &str,
    strategy: &str,
    coin: Option<&str>,
) -> View {
    let positions = newest::<Positions>(
        markets,
        &strategy_subject(venue, alias, strategy, "positions"),
    )
    .await
    .map(|p| p.positions)
    .unwrap_or_default();
    let mut open_orders: BTreeMap<String, Vec<OpenOrder>> = BTreeMap::new();
    let sharing: Vec<String> = markets
        .algos
        .all()
        .into_values()
        .filter(|r| r.venue == venue && r.alias == alias)
        .map(|r| r.strategy)
        .collect();
    for s in sharing {
        if let Some(set) =
            newest::<OpenOrders>(markets, &strategy_subject(venue, alias, &s, "open_orders")).await
        {
            open_orders.insert(s, set.orders);
        }
    }
    let exec = status_report(markets, &format!("exec-{venue}.json"));
    let account = exec.as_ref().map(|e| e["accounts"][alias].clone());
    let ledger = status_report(markets, &format!("ledger-{venue}.json"));
    let mut untrusted = checks::ledger_untrusted(ledger.as_ref(), alias);
    let beat = exec.as_ref().and_then(|e| e["heartbeat_ms"].as_u64());
    let now = crate::now_micros() as u64 / 1_000;
    if beat.is_none_or(|b| now.saturating_sub(b) > EXEC_STALE_MS) {
        untrusted = Some(format!(
            "galata-exec {venue} is not running: its heartbeat is stale"
        ));
    }
    let coins: Vec<String> = positions
        .iter()
        .map(|p| p.coin.clone())
        .chain(coin.map(str::to_string))
        .collect();
    let mut v = View {
        positions,
        open_orders,
        mismatched: account
            .as_ref()
            .and_then(|a| a["mismatched"].as_array().cloned())
            .unwrap_or_default()
            .into_iter()
            .filter_map(|c| c.as_str().map(str::to_string))
            .collect(),
        rebuilt: account.is_some_and(|a| a["window_rebuilt"] == true),
        untrusted,
        ..View::default()
    };
    priced(markets, venue, &coins, &mut v).await;
    v
}

/// **The venue's pricing of each option among `coins`, and each underlying's
/// mark** (`add-derive-algo-execution`, design D7), from the market window
/// as `/v1/prices` reads it, into `view`, with the moment it was gathered.
///
/// An underlying's mark is the index its perpetual's marks state, else the
/// perpetual's own mark, else the newest index an option of it states. A coin
/// outside any option chain asks for nothing, so a venue without options
/// reads the window not at all. Whatever cannot be read is left out, and the
/// checks refuse an option order for want of it.
async fn priced(markets: &Shared, venue: &str, coins: &[String], view: &mut View) {
    view.now_micros = crate::now_micros();
    let mut underlyings = std::collections::BTreeSet::new();
    let mut tickers = std::collections::BTreeSet::new();
    for c in coins {
        let Some(u) = checks::underlying(c) else {
            continue;
        };
        underlyings.insert(u.to_string());
        if checks::option_underlying(c).is_some() {
            tickers.insert(c.clone());
        }
    }
    if underlyings.is_empty() {
        return;
    }
    for u in &underlyings {
        tickers.insert(format!("{u}-PERP"));
    }
    let Some(bus) = markets.bus.clone() else {
        return;
    };
    let query = crate::prices::PricesQuery {
        venue: venue.to_string(),
        tickers: tickers.iter().cloned().collect::<Vec<_>>().join(","),
        since: None,
    };
    let held = match crate::prices::prices(&jetstream::new(bus), &query).await {
        Ok((held, _)) => held,
        Err(why) => {
            tracing::warn!(venue, %why, "option pricing not read for a real algo order's checks");
            return;
        }
    };
    for (ticker, h) in &held {
        if let Some((p, at)) = &h.pricing
            && let (Some(delta), Some(gamma), Some(vega)) = (p.delta, p.gamma, p.vega)
        {
            view.pricing.insert(
                ticker.clone(),
                checks::Greeks {
                    delta,
                    gamma,
                    vega,
                    at_micros: *at,
                },
            );
        }
    }
    let index = |h: &crate::prices::Held| h.marked.and_then(|(i, _, at)| i.map(|i| (i, at)));
    for u in &underlyings {
        let perp = held.get(&format!("{u}-PERP"));
        let mark = perp
            .and_then(index)
            .or_else(|| perp.and_then(|h| h.mark.map(|s| (s.value, s.at_micros))))
            .or_else(|| {
                held.iter()
                    .filter(|(t, _)| checks::option_underlying(t) == Some(u.as_str()))
                    .filter_map(|(_, h)| index(h))
                    .max_by_key(|(_, at)| *at)
            });
        if let Some(mark) = mark {
            view.marks.insert(u.clone(), mark);
        }
    }
}

/// A placement's or amendment's coin, side and size; nothing for a cancel.
fn order_terms(command: &Command) -> Option<(String, Side, Num)> {
    match command {
        Command::Place(p) => Some((
            checks::coin(p.ticker.as_str(), p.dex.as_deref()),
            p.side,
            p.size,
        )),
        Command::Amend {
            ticker,
            dex,
            side,
            size,
            ..
        } => Some((checks::coin(ticker.as_str(), dex.as_deref()), *side, *size)),
        _ => None,
    }
}

/// **A paused algo's placement or amendment** (`add-controlroom-algos`):
/// admitted only where it reduces the strategy's own position in the coin, as
/// the strategy window states it. A cancel is never refused.
fn paused(name: &str, record: &Record, command: &Command, view: &View) -> Result<(), Response> {
    if !record.paused {
        return Ok(());
    }
    let Some((coin, side, size)) = order_terms(command) else {
        return Ok(());
    };
    algos::while_paused(name, held(view, &coin), side, size)
}

/// **An algo's VaR budget** (`add-algo-var-budget`): where its record states
/// `var_99_usd`, a placement or amendment that opens or adds to a position is
/// admitted only while its strategy's own VaR, as galata-risk last measured
/// it, is within the budget; without a fresh measurement it is refused. One
/// that reduces is always admitted, and a cancel is never refused.
async fn var_budget(
    markets: &Shared,
    name: &str,
    record: &Record,
    command: &Command,
    view: &View,
) -> Result<(), Response> {
    let Some(budget) = record.limits.as_ref().and_then(|l| l.var_budget()) else {
        return Ok(());
    };
    let Some((coin, side, size)) = order_terms(command) else {
        return Ok(());
    };
    if algos::reducing(held(view, &coin), side, size) {
        return Ok(());
    }
    let account = format!("{}/{}", record.venue, record.alias);
    let var = crate::risk::strategy_var(markets, &account, &record.strategy).await;
    algos::within_var_budget(name, budget, var)
}

/// The strategy's own position in a coin, signed; nothing where it holds none.
fn held(view: &View, coin: &str) -> Num {
    view.positions
        .iter()
        .find(|p| p.coin == coin)
        .map(|p| p.size)
        .unwrap_or_default()
}

/// The record's limits with its classes, as the checks take them
/// (`add-algo-params`): each scope entry's class picks its class's figures.
fn limits(record: &Record) -> Option<checks::AlgoLimits> {
    checks::algo_limits_of(&json!({ "limits": record.limits.clone()?, "scope": record.scope }))
}

/// **Publish one command**, stored once by its message id, and answer.
async fn publish(markets: &Shared, message: &Message) -> Result<Response, Response> {
    publish_as(markets, message, &message.message_id()).await
}

/// **Publish one command under `id`**: the broker stores one command for an
/// id within its duplicate window, and answers a second as a repeat.
pub(crate) async fn publish_as(
    markets: &Shared,
    message: &Message,
    id: &str,
) -> Result<Response, Response> {
    let bus = markets.bus.clone().ok_or_else(|| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "not placed: galata-markets is not connected to the bus",
        )
    })?;
    let payload = serde_json::to_vec(message).expect("a command serialises");
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", id);
    let subject = exec_orders_subject(message.venue.as_str(), message.alias.as_str());
    let stored = async {
        jetstream::new(bus)
            .publish_with_headers(subject, headers, payload.into())
            .await
            .map_err(|e| e.to_string())?
            .await
            .map_err(|e| e.to_string())
    };
    match tokio::time::timeout(STORED, stored).await {
        Ok(Ok(ack)) => {
            let mut answer = (
                StatusCode::ACCEPTED,
                Json(json!({
                    "cloid": message.command.cloid(),
                    "stored": true,
                    "repeat": ack.duplicate,
                })),
            )
                .into_response();
            if ack.duplicate {
                answer.extensions_mut().insert(algos::Repeat);
            }
            Ok(answer)
        }
        Ok(Err(e)) => Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("not placed: the broker did not store it: {e}"),
        )),
        Err(_) => Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "not placed: the broker did not answer in time",
        )),
    }
}

fn message(
    venue: &str,
    alias: &str,
    algo: &str,
    strategy: &str,
    command: Command,
) -> Result<Message, Response> {
    Ok(Message {
        schema: SCHEMA,
        venue: Venue::new(venue).map_err(|e| invalid(e.to_string()))?,
        alias: Account::new(alias).map_err(|e| invalid(e.to_string()))?,
        algo: algo.to_string(),
        client: None,
        strategy: strategy.to_string(),
        received_micros: crate::now_micros(),
        command,
    })
}

/// A placement's body. Money is text.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlaceBody {
    /// The runner's own id: `<name>-<run>-<seq>`.
    pub client_order_id: String,
    /// galata's ticker.
    pub ticker: String,
    /// The dex, where not the main one.
    #[serde(default)]
    pub dex: Option<String>,
    /// `buy` or `sell`. Left out of a take-profit or stop-loss on a held
    /// position, whose side is the one that closes it.
    #[serde(default)]
    pub side: String,
    /// The size. Left out of a take-profit or stop-loss on a held position,
    /// which covers the whole position.
    #[serde(default)]
    pub size: String,
    /// The limit price; a market order is a limit at its worst price, `ioc`.
    /// Left out of a take-profit or stop-loss on a held position.
    #[serde(default)]
    pub price: String,
    /// `gtc`, `ioc` or `alo`; `gtc` where absent.
    #[serde(default)]
    pub time_in_force: Option<String>,
    /// Reduce the strategy's own position only.
    #[serde(default)]
    pub reduce_only: bool,
    /// The strategy: an algo's own alone; a client's choice, the venue's
    /// name where it names none.
    #[serde(default)]
    pub strategy: Option<String>,
    /// `limit` where absent. A granted client's may be `take_profit` or
    /// `stop_loss` (`protective-orders`); every other type is refused.
    #[serde(default, rename = "type")]
    pub order_type: Option<String>,
    /// The trigger price of a `take_profit` or `stop_loss` on a held
    /// position.
    #[serde(default)]
    pub trigger_price: Option<String>,
    /// A take-profit this limit order carries: its trigger price.
    #[serde(default)]
    pub take_profit: Option<String>,
    /// A stop-loss this limit order carries: its trigger price.
    #[serde(default)]
    pub stop_loss: Option<String>,
    /// **How long a `twap` is sliced over**, in whole minutes
    /// (`twap-orders`). Stated by a TWAP alone.
    #[serde(default)]
    pub minutes: Option<u32>,
}

type ClientIntent = galata_wire::execution::Envelope<
    galata_wire::execution::Scoped<galata_wire::execution::Intent>,
>;

/// Narrow bridge to existing client admission. Never infer a market price,
/// substitute a policy, discard a trigger or accept a caller-supplied owner.
async fn intent_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
    request: Result<Json<ClientIntent>, axum::extract::rejection::JsonRejection>,
) -> Response {
    use galata_wire::execution::{Envelope, Instruction, Intent, Owner, Policy, Product, Route};
    let result = async {
        let grant = crate::exec_client::admitted(&markets, &who, &venue, &alias)?;
        let Json(Envelope::V1(scope)) =
            request.map_err(|_| invalid("invalid versioned execution intent"))?;
        if scope.owner != Owner::Client(grant.client.into())
            || scope.venue.as_str() != venue
            || scope.alias.as_str() != alias
        {
            return Err(refuse(
                StatusCode::FORBIDDEN,
                "intent scope does not match grant",
            ));
        }
        if venue != "hyperliquid" || scope.intent_id != scope.logical_id {
            return Err(invalid("unsupported venue or multi-order identity"));
        }
        let Intent::Submit(order) = scope.value else {
            return Err(invalid("unsupported intent"));
        };
        if order.trigger.is_some() {
            return Err(invalid("unsupported conditional intent"));
        }
        order
            .resolve(
                &Route::HyperliquidClient,
                &Product::Perpetual,
                scope.permission,
            )
            .map_err(|e| invalid(format!("execution intent: {e:?}")))?;
        let (price, time_in_force, minutes) = match (order.instruction, order.policy) {
            (Instruction::Limit(price), Some(policy)) => {
                let tif = match policy {
                    Policy::Gtc => "gtc",
                    Policy::Ioc => "ioc",
                    Policy::PostOnly => "alo",
                    Policy::Fok => return Err(invalid("unsupported FOK")),
                };
                (price.to_string(), Some(tif.into()), None)
            }
            (Instruction::Twap(m), None) => (String::new(), None, Some(m)),
            _ => return Err(invalid("unsupported instruction or policy")),
        };
        let body = PlaceBody {
            client_order_id: scope.intent_id,
            ticker: scope.ticker.to_string(),
            dex: None,
            side: order.side.as_str().into(),
            size: order.size.to_string(),
            price,
            time_in_force,
            reduce_only: order.reduce_only,
            strategy: None,
            order_type: minutes.map(|_| "twap".into()),
            trigger_price: None,
            take_profit: None,
            stop_loss: None,
            minutes,
        };
        crate::exec_client::place(&markets, &who, &venue, &alias, body).await
    }
    .await;
    // Preserve the existing status and audit marker on idempotent repeats.
    let response = match result {
        Ok(r) | Err(r) => r,
    };
    enveloped(response).await
}

/// **The client-order answer in a protocol 1 envelope**, under its status.
/// An answer that cannot be read is an unknown outcome: the caller reads the
/// order back by its id before sending anything else.
async fn enveloped(response: Response) -> Response {
    use galata_wire::execution::Envelope;
    let (mut parts, body) = response.into_parts();
    let payload = axum::body::to_bytes(body, 64 * 1024)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .unwrap_or_else(|| {
            parts.status = StatusCode::SERVICE_UNAVAILABLE;
            json!({"error":"unknown outcome, reconcile before retry"})
        });
    let mut reply = (parts.status, Json(Envelope::V1(payload))).into_response();
    reply.extensions_mut().extend(parts.extensions);
    reply
}

#[cfg(test)]
mod enveloped_tests {
    use super::*;

    async fn read(response: Response) -> (StatusCode, Value) {
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn a_readable_answer_keeps_its_status_inside_the_envelope() {
        let answer = (StatusCode::ACCEPTED, Json(json!({"cloid": "0x01"}))).into_response();
        let (status, body) = read(enveloped(answer).await).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(body, json!({"protocol": "1", "body": {"cloid": "0x01"}}));
    }

    #[tokio::test]
    async fn an_unreadable_answer_is_an_unknown_outcome() {
        let not_json = (StatusCode::ACCEPTED, "not json").into_response();
        let too_long = (StatusCode::ACCEPTED, "x".repeat(64 * 1024 + 1)).into_response();
        for answer in [not_json, too_long] {
            let (status, body) = read(enveloped(answer).await).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                body,
                json!({"protocol": "1",
                       "body": {"error": "unknown outcome, reconcile before retry"}})
            );
        }
    }
}

/// `POST /v1/exec/{venue}/{alias}/orders`.
pub async fn place_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
    Json(body): Json<PlaceBody>,
) -> Response {
    // A client granted real orders: a shared account's, by its own rules.
    if crate::access::order_client(&who).is_some() {
        return match crate::exec_client::place(&markets, &who, &venue, &alias, body).await {
            Ok(r) | Err(r) => r,
        };
    }
    let placed = async {
        let (name, record) = admitted(&markets, &who, &venue, &alias)?;
        // An algo's order is a limit order, and carries no trigger.
        crate::exec_client::limit_alone(&body)?;
        let strategy = algos::strategy_of(&record, body.strategy.as_deref())?;
        algos::in_scope(&markets, &record, &name, &venue, &body.ticker)?;
        let ticker = Ticker::new(body.ticker.clone())
            .map_err(|_| invalid(format!("{:?} is not a ticker galata takes", body.ticker)))?;
        let side = match body.side.as_str() {
            "buy" | "bid" => Side::Bid,
            "sell" | "ask" => Side::Ask,
            other => return Err(invalid(format!("`side` is buy or sell, not {other:?}"))),
        };
        let time_in_force = match body.time_in_force.as_deref() {
            None | Some("gtc") => TimeInForce::Gtc,
            Some("ioc") => TimeInForce::Ioc,
            Some("alo") => TimeInForce::Alo,
            Some(other) => {
                return Err(invalid(format!(
                    "`time_in_force` is gtc, ioc or alo, not {other:?}"
                )));
            }
        };
        let size = money("size", &body.size)?;
        let price = money("price", &body.price)?;
        let number = record.number.expect("admitted");
        let cloid = AlgoId::from_runner_id(number, &body.client_order_id)
            .map_err(|e| invalid(e.to_string()))?
            .to_cloid();
        algos::within_rate(&markets, &who)?;
        let command = Command::Place(Place {
            cloid,
            ticker,
            // An algo names a venue and a ticker; the dex is its scope's.
            dex: body.dex.clone().filter(|d| !d.is_empty()).or_else(|| {
                record
                    .scope
                    .iter()
                    .find(|e| e.venue == venue && e.ticker == body.ticker)
                    .and_then(|e| e.dex.clone())
            }),
            side,
            size,
            price,
            time_in_force,
            reduce_only: body.reduce_only,
            // An algo's reduce-only is its strategy's, never the venue's.
            venue_reduce_only: false,
            trigger: None,
            attached: None,
        });
        let coin = checks::command_coin(&command);
        let v = view(&markets, &venue, &alias, &strategy, coin.as_deref()).await;
        paused(&name, &record, &command, &v)?;
        var_budget(&markets, &name, &record, &command, &v).await?;
        checks::check_algo(&command, &strategy, limits(&record).as_ref(), &v).map_err(refused)?;
        if let Command::Place(p) = &command {
            markets.routed.routed(&p.cloid, &p.ticker, p.dex.as_deref());
        }
        publish(
            &markets,
            &message(&venue, &alias, &name, &strategy, command)?,
        )
        .await
    };
    let answer = match placed.await {
        Ok(r) | Err(r) => r,
    };
    algos::count_order(&markets, &who, true, &answer);
    answer
}

/// How many routed orders are remembered: far more than an algo places
/// before its window shows them.
const ROUTED_KEPT: usize = 4_096;

/// **The instrument of each order routed lately**, by its venue client id,
/// oldest first and at most 4,096 (`ROUTED_KEPT`): what a cancel of an order not
/// yet in its strategy's window is sent with.
#[derive(Debug, Clone, Default)]
pub struct Routed(std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<RoutedOrder>>>);

/// One routed order: its client id, ticker and dex, and whether it is a TWAP.
type RoutedOrder = (String, Ticker, Option<String>, bool);

impl Routed {
    /// An order routed: its client id, ticker and dex.
    pub fn routed(&self, cloid: &str, ticker: &Ticker, dex: Option<&str>) {
        let mut kept = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if kept.len() >= ROUTED_KEPT {
            kept.pop_front();
        }
        kept.push_back((
            cloid.to_string(),
            ticker.clone(),
            dex.map(str::to_string),
            false,
        ));
    }

    /// A TWAP routed (`twap-orders`): its client id, ticker and dex, so that
    /// a cancel of one placed a moment ago is sent as a TWAP's.
    pub fn routed_twap(&self, cloid: &str, ticker: &Ticker, dex: Option<&str>) {
        let mut kept = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if kept.len() >= ROUTED_KEPT {
            kept.pop_front();
        }
        kept.push_back((
            cloid.to_string(),
            ticker.clone(),
            dex.map(str::to_string),
            true,
        ));
    }

    /// Whether the order `cloid` was lately routed as a TWAP.
    pub fn is_twap(&self, cloid: &str) -> bool {
        let kept = self.0.lock().unwrap_or_else(|p| p.into_inner());
        kept.iter().rev().any(|(c, .., twap)| c == cloid && *twap)
    }

    /// The ticker and dex an order was routed with, where it was lately.
    pub fn of(&self, cloid: &str) -> Option<(Ticker, Option<String>)> {
        let kept = self.0.lock().unwrap_or_else(|p| p.into_inner());
        kept.iter()
            .rev()
            .find(|(c, ..)| c == cloid)
            .map(|(_, t, d, _)| (t.clone(), d.clone()))
    }
}

/// The open order of `strategy` a runner's id names, from the window.
async fn open_order(
    markets: &Shared,
    venue: &str,
    alias: &str,
    strategy: &str,
    cloid: &str,
) -> Result<OpenOrder, Response> {
    newest::<OpenOrders>(
        markets,
        &strategy_subject(venue, alias, strategy, "open_orders"),
    )
    .await
    .and_then(|set| set.orders.into_iter().find(|o| o.cloid == cloid))
    .ok_or_else(|| {
        refuse(
            StatusCode::NOT_FOUND,
            format!("no open order {cloid} of {strategy}"),
        )
    })
}

/// galata's ticker and dex of a venue coin name.
pub(crate) fn ticker_of(coin: &str) -> Result<(Ticker, Option<String>), Response> {
    let (dex, bare) = match coin.split_once(':') {
        Some((dex, bare)) => (Some(dex.to_string()), bare),
        None => (None, coin),
    };
    let ticker = Ticker::new(bare).map_err(|e| invalid(e.to_string()))?;
    Ok((ticker, dex))
}

/// An amendment's body.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AmendBody {
    /// The new price; the order's where absent.
    #[serde(default)]
    pub price: Option<String>,
    /// The new size; what is left of the order where absent.
    #[serde(default)]
    pub size: Option<String>,
}

/// `PATCH /v1/exec/{venue}/{alias}/orders/{client_order_id}`.
pub async fn amend_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, alias, client_order_id)): Path<(String, String, String)>,
    Json(body): Json<AmendBody>,
) -> Response {
    if crate::access::order_client(&who).is_some() {
        let amended =
            crate::exec_client::amend(&markets, &who, &venue, &alias, &client_order_id, body);
        return match amended.await {
            Ok(r) | Err(r) => r,
        };
    }
    let amended = async {
        let (name, record) = admitted(&markets, &who, &venue, &alias)?;
        let number = record.number.expect("admitted");
        let cloid = AlgoId::from_runner_id(number, &client_order_id)
            .map_err(|e| invalid(e.to_string()))?
            .to_cloid();
        let order = open_order(&markets, &venue, &alias, &record.strategy, &cloid).await?;
        let (ticker, dex) = ticker_of(&order.coin)?;
        algos::in_scope(&markets, &record, &name, &venue, ticker.as_str())?;
        algos::within_rate(&markets, &who)?;
        let command = Command::Amend {
            cloid,
            ticker,
            dex,
            side: order.side,
            price: match &body.price {
                Some(p) => money("price", p)?,
                None => order
                    .price
                    .ok_or_else(|| invalid("the order states no price: name one"))?,
            },
            size: match &body.size {
                Some(s) => money("size", s)?,
                None => order
                    .remaining
                    .ok_or_else(|| invalid("the order states no size left: name one"))?,
            },
            venue_reduce_only: false,
            trigger: None,
        };
        let coin = checks::command_coin(&command);
        let v = view(&markets, &venue, &alias, &record.strategy, coin.as_deref()).await;
        paused(&name, &record, &command, &v)?;
        var_budget(&markets, &name, &record, &command, &v).await?;
        checks::check_algo(&command, &record.strategy, limits(&record).as_ref(), &v)
            .map_err(refused)?;
        publish(
            &markets,
            &message(&venue, &alias, &name, &record.strategy, command)?,
        )
        .await
    };
    let answer = match amended.await {
        Ok(r) | Err(r) => r,
    };
    algos::count_order(&markets, &who, false, &answer);
    answer
}

/// `DELETE /v1/exec/{venue}/{alias}/orders/{client_order_id}`: never refused
/// for a halt, a cap or an untrusted view.
pub async fn cancel_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, alias, client_order_id)): Path<(String, String, String)>,
) -> Response {
    if crate::access::order_client(&who).is_some() {
        let cancelled =
            crate::exec_client::cancel(&markets, &who, &venue, &alias, &client_order_id);
        return match cancelled.await {
            Ok(r) | Err(r) => r,
        };
    }
    let cancelled = async {
        let (name, record) = admitted(&markets, &who, &venue, &alias)?;
        let number = record.number.expect("admitted");
        let cloid = AlgoId::from_runner_id(number, &client_order_id)
            .map_err(|e| invalid(e.to_string()))?
            .to_cloid();
        // From the window, or, for an order placed a moment ago and not in
        // it yet, as it was routed: the client id carries the algo's number,
        // so it is the algo's own either way (2026-12-03: an algo's cancels of
        // orders it had just placed were refused, and the orders left resting).
        let (ticker, dex) =
            match open_order(&markets, &venue, &alias, &record.strategy, &cloid).await {
                Ok(order) => ticker_of(&order.coin)?,
                Err(refusal) => markets.routed.of(&cloid).ok_or(refusal)?,
            };
        let command = Command::Cancel { cloid, ticker, dex };
        publish(
            &markets,
            &message(&venue, &alias, &name, &record.strategy, command)?,
        )
        .await
    };
    match cancelled.await {
        Ok(r) | Err(r) => r,
    }
}

/// `PATCH /v1/exec/{venue}/{alias}/venue-orders/{oid}`: the owner's client
/// amends any open order of a shared account that no algo placed
/// (`add-telegram-app`, design D7).
pub async fn owner_amend_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, alias, oid)): Path<(String, String, String)>,
    Json(body): Json<AmendBody>,
) -> Response {
    match crate::exec_client::owner_amend(&markets, &who, &venue, &alias, &oid, body).await {
        Ok(r) | Err(r) => r,
    }
}

/// `DELETE /v1/exec/{venue}/{alias}/venue-orders/{oid}`: the owner's client
/// cancels any open order of a shared account that no algo placed.
pub async fn owner_cancel_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, alias, oid)): Path<(String, String, String)>,
) -> Response {
    match crate::exec_client::owner_cancel(&markets, &who, &venue, &alias, &oid).await {
        Ok(r) | Err(r) => r,
    }
}

/// What a cancel-all may ask for beside the orders it always cancels.
#[derive(Debug, Default, Deserialize)]
pub struct CancelAll {
    /// A granted client's protective orders too (`shared-account-orders`):
    /// left resting where absent or false. An algo has none.
    #[serde(default)]
    pub protective: bool,
}

/// `DELETE /v1/exec/{venue}/{alias}/orders`: every open order of the algo's
/// own strategy.
pub async fn cancel_all_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
    Query(asked): Query<CancelAll>,
) -> Response {
    if crate::access::order_client(&who).is_some() {
        let cancelled =
            crate::exec_client::cancel_all(&markets, &who, &venue, &alias, asked.protective).await;
        return match cancelled {
            Ok(r) | Err(r) => r,
        };
    }
    let cancelled = async {
        let (name, record) = admitted(&markets, &who, &venue, &alias)?;
        publish(
            &markets,
            &message(
                &venue,
                &alias,
                &name,
                &record.strategy,
                Command::CancelStrategy,
            )?,
        )
        .await
    };
    match cancelled.await {
        Ok(r) | Err(r) => r,
    }
}

/// `GET /v1/exec/{venue}/{alias}/orders`: the open client orders on a shared
/// account (`shared-account-orders`), to the client that placed them and to
/// the operator. An algo reads its own from its strategy's window.
pub async fn open_orders_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
) -> Response {
    match crate::exec_client::open(&markets, &who, &venue, &alias).await {
        Ok(r) | Err(r) => r,
    }
}

/// `GET /v1/exec/accounts`: where and within what a client granted real
/// orders may trade.
pub async fn accounts_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
) -> Response {
    match crate::exec_client::accounts(&markets, &who) {
        Ok(r) | Err(r) => r,
    }
}

/// `GET /v1/exec/{venue}/{alias}/orders/{client_order_id}`: what became of
/// one client order, to the client that placed it and to the operator.
pub async fn order_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, alias, client_order_id)): Path<(String, String, String)>,
) -> Response {
    match crate::exec_client::one(&markets, &who, &venue, &alias, &client_order_id).await {
        Ok(r) | Err(r) => r,
    }
}

/// **Cancel every open order of an algo's strategy on its real account**,
/// for its disable: how many the window says are open, or the refusal.
pub async fn cancel_strategy(
    markets: &Shared,
    name: &str,
    record: &Record,
) -> Result<usize, String> {
    let open = newest::<OpenOrders>(
        markets,
        &strategy_subject(
            &record.venue,
            &record.alias,
            &record.strategy,
            "open_orders",
        ),
    )
    .await
    .map_or(0, |set| set.orders.len());
    let m = message(
        &record.venue,
        &record.alias,
        name,
        &record.strategy,
        Command::CancelStrategy,
    )
    .map_err(|_| "the record's account is not a token".to_string())?;
    publish(markets, &m)
        .await
        .map(|_| open)
        .map_err(|_| "the broker did not store the cancel".to_string())
}

/// **Cancel each open order of a paused algo's strategy that would open or
/// add to a position** (`add-controlroom-algos`), each by its own cancel, and
/// leave those that only reduce one: how many the broker stored, and the
/// orders it did not.
pub async fn cancel_adding(
    markets: &Shared,
    name: &str,
    record: &Record,
) -> Result<(usize, Vec<String>), String> {
    let subject =
        |kind: &str| strategy_subject(&record.venue, &record.alias, &record.strategy, kind);
    let orders = newest::<OpenOrders>(markets, &subject("open_orders"))
        .await
        .map(|set| set.orders)
        .unwrap_or_default();
    let view = View {
        positions: newest::<Positions>(markets, &subject("positions"))
            .await
            .map(|p| p.positions)
            .unwrap_or_default(),
        ..View::default()
    };
    let mut cancelled = 0;
    let mut unacknowledged = Vec::new();
    for order in orders {
        // An order that states no size left is cancelled, as one that might add.
        if order
            .remaining
            .is_some_and(|left| algos::reducing(held(&view, &order.coin), order.side, left))
        {
            continue;
        }
        let stored = async {
            let (ticker, dex) = ticker_of(&order.coin)?;
            let command = Command::Cancel {
                cloid: order.cloid.clone(),
                ticker,
                dex,
            };
            let m = message(
                &record.venue,
                &record.alias,
                name,
                &record.strategy,
                command,
            )?;
            publish(markets, &m).await
        };
        match stored.await {
            Ok(_) => cancelled += 1,
            Err(_) => unacknowledged.push(order.cloid),
        }
    }
    Ok((cancelled, unacknowledged))
}

/// **Cancel each resting order of an algo's strategy that its limits now
/// refuse** (`add-algo-params`): every open order judged as admission would
/// judge it, against the record's limits as they stand, its class's figures
/// included; one that passes is left. The count cancelled, and those the
/// broker did not store. An order that states no size or price left is left
/// alone: it cannot be judged, and galata-exec judges it again if amended.
pub async fn cancel_over_limits(
    markets: &Shared,
    name: &str,
    record: &Record,
) -> Result<(usize, Vec<String>), String> {
    let Some(in_force) = limits(record) else {
        return Ok((0, Vec::new()));
    };
    let subject =
        |kind: &str| strategy_subject(&record.venue, &record.alias, &record.strategy, kind);
    let orders = newest::<OpenOrders>(markets, &subject("open_orders"))
        .await
        .map(|set| set.orders)
        .unwrap_or_default();
    let mut view = View {
        positions: newest::<Positions>(markets, &subject("positions"))
            .await
            .map(|p| p.positions)
            .unwrap_or_default(),
        open_orders: BTreeMap::from([(record.strategy.clone(), orders.clone())]),
        rebuilt: true,
        ..View::default()
    };
    // An option order is judged at its pricing now, as admission would.
    let coins: Vec<String> = view
        .positions
        .iter()
        .map(|p| p.coin.clone())
        .chain(orders.iter().map(|o| o.coin.clone()))
        .collect();
    priced(markets, &record.venue, &coins, &mut view).await;
    let mut cancelled = 0;
    let mut unacknowledged = Vec::new();
    for order in orders {
        let (Some(left), Some(price)) = (order.remaining, order.price) else {
            continue;
        };
        let Ok((ticker, dex)) = ticker_of(&order.coin) else {
            continue;
        };
        // The order as admission would see it placed again as it rests.
        let probe = Command::Amend {
            cloid: order.cloid.clone(),
            ticker: ticker.clone(),
            dex: dex.clone(),
            side: order.side,
            price,
            size: left,
            venue_reduce_only: false,
            trigger: None,
        };
        if checks::check_algo(&probe, &record.strategy, Some(&in_force), &view).is_ok() {
            continue;
        }
        let stored = async {
            let command = Command::Cancel {
                cloid: order.cloid.clone(),
                ticker,
                dex,
            };
            let m = message(
                &record.venue,
                &record.alias,
                name,
                &record.strategy,
                command,
            )?;
            publish(markets, &m).await
        };
        match stored.await {
            Ok(_) => cancelled += 1,
            Err(_) => unacknowledged.push(order.cloid),
        }
    }
    Ok((cancelled, unacknowledged))
}

/// Whether `who` may halt (`halted`) or resume an execution account:
/// [`HALT_CLIENTS`] do both, [`HALT_ONLY_CLIENTS`] halt and never resume.
pub(crate) fn may_halt(who: &Client, halted: bool) -> bool {
    crate::access::granted(&HALT_CLIENTS, who)
        || (halted && crate::access::granted(&HALT_ONLY_CLIENTS, who))
}

async fn set_halt(
    markets: &Shared,
    who: &Client,
    venue: &str,
    alias: &str,
    halted: bool,
) -> Result<Response, Response> {
    if !may_halt(who, halted) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "this client is not granted halts",
        ));
    }
    // An algo account or a shared one: on a shared account galata-exec
    // cancels its own orders and leaves the owner's.
    if !markets.trades(venue, alias) {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            format!("galata-exec does not trade {venue}/{alias}"),
        ));
    }
    let bus = markets.bus.clone().ok_or_else(|| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "galata-markets is not connected to the bus",
        )
    })?;
    let mut value = json!({"halted": halted, "by": who.name(), "at": crate::now_micros()});
    // A login a halt was asked for, by the desk or the Telegram app.
    if let Some(login) = crate::admit::current_login() {
        value["login"] = json!(login);
    }
    let bytes = serde_json::to_vec(&value).expect("serialises");
    let key = format!("{venue}.{alias}");
    // Kept on the host first: a halt not recorded is not made
    // (`add-state-backup`), so a broker rebuilt from the state folder keeps it.
    let seq = crate::state::before(markets, EXEC_BUCKET, &key, Some(&bytes), who.name())
        .map_err(|e| refuse(StatusCode::SERVICE_UNAVAILABLE, e))?;
    let written = async {
        jetstream::new(bus)
            .get_key_value(EXEC_BUCKET)
            .await
            .map_err(|e| format!("the halts: {e}"))?
            .put(key.as_str(), bytes.into())
            .await
            .map_err(|e| format!("not halted: {e}"))
    }
    .await;
    if let Err(e) = written {
        crate::state::failed(markets, EXEC_BUCKET, &key, seq, who.name());
        return Err(refuse(StatusCode::SERVICE_UNAVAILABLE, e));
    }
    Ok(Json(json!({"venue": venue, "alias": alias, "halted": halted})).into_response())
}

/// `POST /v1/exec/{venue}/{alias}/halt`: galata-exec cancels every open order
/// on the account and takes nothing new but cancels until resumed.
pub async fn halt_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
) -> Response {
    match set_halt(&markets, &who, &venue, &alias, true).await {
        Ok(r) | Err(r) => r,
    }
}

/// `POST /v1/exec/{venue}/{alias}/resume`.
pub async fn resume_route(
    State(markets): State<Shared>,
    Extension(who): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
) -> Response {
    match set_halt(&markets, &who, &venue, &alias, false).await {
        Ok(r) | Err(r) => r,
    }
}
