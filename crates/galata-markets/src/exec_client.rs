//! **Real orders placed by hand, by a granted client, on a shared account**
//! (`add-exec-shared-accounts`: `shared-account-orders`).
//!
//! A shared account is one the owner also trades outside galata: the master,
//! or one of its sub-accounts. No algo places there. A client granted real
//! orders ([`crate::access::ORDER_CLIENTS`]) places on the shared accounts the
//! deployment's configuration names for it, within the limits it states, by
//! the same routes an algo uses on its own account:
//!
//! ```text
//!   POST   /v1/exec/{venue}/{alias}/orders                      place   {client_order_id, ticker, dex?,
//!                                                                        side, size, price,
//!                                                                        time_in_force?, reduce_only?,
//!                                                                        strategy?, type? (limit)}
//!   PATCH  /v1/exec/{venue}/{alias}/orders/{client_order_id}    amend   {price?, size?}
//!   DELETE /v1/exec/{venue}/{alias}/orders/{client_order_id}    cancel
//!   DELETE /v1/exec/{venue}/{alias}/orders                      cancel every order of its own
//!   GET    /v1/exec/{venue}/{alias}/orders                      its open orders
//!   GET    /v1/exec/{venue}/{alias}/orders/{client_order_id}    status, filled, average, refusal
//! ```
//!
//! ```text
//!   the request
//!     -> admitted: a granted client, a shared account, named for it
//!     -> a limit order, its amounts text
//!     -> a strategy no algo holds
//!     -> the checks (galata-wire): gates, order limit, instrument limit,
//!        reduce-only against the ACCOUNT's position
//!     -> the price band, against the market window's newest mid
//!     -> the rate
//!     -> the strategy stored by the order's venue client id
//!     -> published to exec.orders.<venue>.<alias>, with the client named
//! ```
//!
//! Every refusal comes before anything is stored or published. galata-exec
//! repeats the checks against its own state before it signs; the price band
//! and the rate are here alone, since galata-exec holds no market data.
//!
//! **What became of an order** is read from the strategy window, where
//! galata-exec publishes it under the client's reserved name
//! (`strategies.<venue>.<alias>.client-<name>.*`), never from the venue.

// A refusal here IS the answer, as in `exec`.
#![allow(clippy::result_large_err)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_nats::jetstream::{self, consumer::DeliverPolicy, consumer::pull::OrderedConfig};
use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use futures_util::StreamExt;
use galata_broker::streams::{STRATEGY_WINDOW_STREAM, strategy_subject};
use galata_wire::client_id::Placed;
use galata_wire::client_id::{self, ClientId};
use galata_wire::exec::checks::{self, ClientView};
use galata_wire::exec::window::{OpenOrder, OpenOrders, OrderUpdate, Refusal, StrategyFill};
use galata_wire::exec::{
    Attached, Command, Message, OWNER_CLIENTS, PLACED_ON_THE_VENUE, Place, PlaceTwap, TimeInForce,
    Trigger, TriggerKind,
};
use galata_wire::shared::ClientRules;
use galata_wire::{Account, Num, Side, Ticker, Venue};
use serde_json::{Value, json};

use crate::Shared;
use crate::access::{self, Client};
use crate::exec::{
    AmendBody, EXEC_STALE_MS, PlaceBody, invalid, money, newest, publish_as, refuse, refused,
    status_report, ticker_of,
};

/// How long the strategy window has to hand over a client's orders.
const WINDOW_READ: Duration = Duration::from_secs(5);

/// A minute, in microseconds.
const MINUTE_MICROS: i64 = 60_000_000;

/// The clients that read any client's orders, besides the client itself.
pub const OUTCOME_CLIENTS: [&str; 1] = ["operator"];

/// **Each client's placements and amendments in the last minute**
/// (`shared-account-orders`, "Client orders are rate limited"). A cancel is
/// never counted.
#[derive(Debug, Clone, Default)]
pub struct Rates(Arc<Mutex<BTreeMap<String, VecDeque<i64>>>>);

impl Rates {
    /// Take one placement or amendment of `client` at `now`, unless it has
    /// had `limit` in the last minute.
    pub fn admit(&self, client: &str, now: i64, limit: u32) -> bool {
        let mut held = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let window = held.entry(client.to_string()).or_default();
        while window.front().is_some_and(|t| *t <= now - MINUTE_MICROS) {
            window.pop_front();
        }
        if window.len() >= limit as usize {
            return false;
        }
        window.push_back(now);
        true
    }
}

/// A granted client, admitted on a shared account its configuration names.
#[derive(Debug, Clone)]
pub(crate) struct Admitted {
    /// The client.
    pub client: &'static str,
    /// The number its orders' venue client ids carry.
    pub number: u16,
    /// Its limits, band and rate.
    pub rules: ClientRules,
}

/// **The granted client a request is from, on a shared account named for
/// it**, or the refusal (`shared-account-orders`, "Client orders are taken
/// only from granted clients, on shared accounts").
pub(crate) fn admitted(
    markets: &crate::Markets,
    who: &Client,
    venue: &str,
    alias: &str,
) -> Result<Admitted, Response> {
    let Some((client, number)) = access::order_client(who) else {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "this client is not granted real orders",
        ));
    };
    if markets.executes(venue, alias) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            format!("{venue}/{alias} is an algo account: only its algos place there"),
        ));
    }
    if !markets.shared_account(venue, alias) {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            format!("galata-exec does not trade {venue}/{alias}"),
        ));
    }
    let Some(rules) = markets.client_rules(venue, alias, client) else {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            format!("the configuration names {client} for no order on {venue}/{alias}"),
        ));
    };
    Ok(Admitted {
        client,
        number,
        rules: rules.clone(),
    })
}

/// A `client_order_id`: a token, since it is a path segment and the seed of
/// the venue's client id.
fn order_id(id: &str) -> Result<(), Response> {
    let ok = !id.is_empty()
        && id.len() <= 64
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if ok {
        Ok(())
    } else {
        Err(invalid(format!(
            "`client_order_id` {id:?} is not a token: letters, digits, '-' and '_', at most 64"
        )))
    }
}

/// The venue client id of `client_order_id`, for the client numbered `number`.
fn cloid_of(number: u16, client_order_id: &str) -> Result<String, Response> {
    order_id(client_order_id)?;
    ClientId::derive(number, client_order_id)
        .map(|id| id.to_cloid())
        .map_err(|e| invalid(e.to_string()))
}

/// What an order asks to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A limit order, which may carry a take-profit, a stop-loss or both.
    Limit,
    /// A take-profit or stop-loss on a position the account holds.
    OnPosition(TriggerKind),
    /// **A TWAP order** (`twap-orders`): the venue's own, sliced over minutes.
    Twap,
}

/// **A limit order, a take-profit or a stop-loss, and no other**
/// (`shared-account-orders`, "A client order is a limit order"): a market
/// order is a limit order that fills at once or not at all, at the worst
/// price the client accepts.
pub(crate) fn kind_of(order_type: Option<&str>) -> Result<Kind, Response> {
    match order_type {
        None | Some("limit") => Ok(Kind::Limit),
        Some("take_profit") => Ok(Kind::OnPosition(TriggerKind::TakeProfit)),
        Some("stop_loss") => Ok(Kind::OnPosition(TriggerKind::StopLoss)),
        Some("twap") => Ok(Kind::Twap),
        Some(other) => Err(invalid(format!(
            "unsupported: `type` {other:?} is not taken. An order here is a limit order, \
             `time_in_force` gtc, ioc or alo; a market order is `ioc` at its worst price. \
             A client granted real orders may also place a `take_profit`, a `stop_loss` or, \
             on Hyperliquid, a `twap`"
        ))),
    }
}

/// **An algo's order is a limit order and carries no trigger**
/// (`protective-orders`, "An algo asks"): refused as unsupported, before
/// anything is read of it.
pub(crate) fn limit_alone(body: &PlaceBody) -> Result<(), Response> {
    let asks = kind_of(body.order_type.as_deref())? != Kind::Limit
        || body.trigger_price.is_some()
        || body.take_profit.is_some()
        || body.stop_loss.is_some()
        || body.minutes.is_some();
    if asks {
        return Err(invalid(
            "unsupported: a take-profit, a stop-loss or a TWAP is taken from a client granted \
             real orders, on a shared account; an algo's order is a limit order",
        ));
    }
    Ok(())
}

/// The instrument's newest mid, where the market window holds a quote of it
/// younger than a minute.
async fn mid_of(markets: &Shared, venue: &str, ticker: &Ticker) -> Result<Num, Response> {
    crate::paper::flowing_quote(markets, venue, ticker.as_str())
        .await
        .and_then(|q| Some((q.bid_px? + q.ask_px?) / Num::TWO))
        .filter(|mid| *mid > Num::ZERO)
        .ok_or_else(|| {
            refused(format!(
                "no_mid: no current mid of {ticker} is held: the market window's newest quote \
                 is older than a minute, or it holds none"
            ))
        })
}

/// **A trigger price meets the instrument's price rules**
/// (`protective-orders`, "A trigger price is checked on its own terms").
/// Where the window holds no reference row of the instrument there is no
/// rule to hold it to here, and the venue's own refusal is the answer.
async fn on_the_grid(
    markets: &Shared,
    venue: &str,
    ticker: &Ticker,
    what: &str,
    price: Num,
) -> Result<(), Response> {
    let Some(instrument) = crate::paper::instrument(markets, venue, ticker.as_str()).await else {
        return Ok(());
    };
    off_the_grid(&instrument, what, price).map_or(Ok(()), |why| Err(refused(why)))
}

/// Why `price` is not one the instrument takes, where it is not.
pub(crate) fn off_the_grid(
    instrument: &galata_wire::Instrument,
    what: &str,
    price: Num,
) -> Option<String> {
    if instrument.price_is_valid(price) {
        return None;
    }
    let figures = instrument
        .price_figures
        .map(|f| format!(" and at most {f} significant figures"))
        .unwrap_or_default();
    Some(format!(
        "price_rules: the {what} {} is off the price grid: a multiple of {}{figures}",
        price.normalize(),
        instrument.tick_size.normalize()
    ))
}

/// Why `size` is not one the instrument takes, where it is not: a multiple of
/// its size step (`twap-orders`, "A TWAP's length is within the venue's
/// bounds").
pub(crate) fn off_the_size_step(instrument: &galata_wire::Instrument, size: Num) -> Option<String> {
    let step = instrument.lot_size;
    if step <= Num::ZERO || (size % step).is_zero() {
        return None;
    }
    Some(format!(
        "size_rules: {} is not a multiple of the instrument's size step of {}",
        size.normalize(),
        step.normalize()
    ))
}

/// How many of a client's open orders are running TWAPs, as its window lists
/// them: what its cancel-all stops besides its resting orders.
pub(crate) fn twaps_in(open: Option<&OpenOrders>) -> usize {
    open.map_or(0, |set| set.orders.iter().filter(|o| o.twap).count())
}

/// How many of a client's open orders are protective, as its window lists
/// them: what a cancel-all that did not ask for them leaves resting.
pub(crate) fn protective_in(open: Option<&OpenOrders>) -> usize {
    open.map_or(0, |set| {
        set.orders.iter().filter(|o| o.trigger.is_some()).count()
    })
}

/// **The view a client's command is checked against**: the account's own
/// position in each coin, as the account window last stated it; the client's
/// resting orders, from the strategy window; and galata-exec's and the
/// ledger's reports. The same figures galata-exec judges it by again.
async fn view(
    markets: &Shared,
    venue: &str,
    alias: &str,
    client: &str,
) -> Result<ClientView, Response> {
    let positions = crate::accounts::positions_now(markets, venue, alias)
        .await
        .map_err(|e| refuse(StatusCode::SERVICE_UNAVAILABLE, format!("not placed: {e}")))?;
    let open_orders = newest::<OpenOrders>(
        markets,
        &strategy_subject(venue, alias, &client_id::window_name(client), "open_orders"),
    )
    .await
    .map(|set| set.orders)
    .unwrap_or_default();
    let exec = status_report(markets, &format!("exec-{venue}.json"));
    let account = exec.as_ref().map(|e| e["accounts"][alias].clone());
    let ledger = status_report(markets, &format!("ledger-{venue}.json"));
    // A shared account's old history is not asked: only its stream.
    let mut untrusted = checks::ledger_untrusted_shared(ledger.as_ref(), alias);
    if positions.is_none() && untrusted.is_none() {
        untrusted = Some(format!("the ledger has stated no positions of {alias} yet"));
    }
    let beat = exec.as_ref().and_then(|e| e["heartbeat_ms"].as_u64());
    let now = crate::now_micros() as u64 / 1_000;
    Ok(ClientView {
        positions: positions.unwrap_or_default(),
        open_orders,
        mismatched: account
            .as_ref()
            .and_then(|a| a["mismatched"].as_array().cloned())
            .unwrap_or_default()
            .into_iter()
            .filter_map(|c| c.as_str().map(str::to_string))
            .collect(),
        baseline: account
            .as_ref()
            .is_some_and(|a| a["window_rebuilt"] == true),
        untrusted,
        halted: account.as_ref().is_some_and(|a| a["halted"] == true),
        exec_stale: beat.is_none_or(|b| now.saturating_sub(b) > EXEC_STALE_MS),
    })
}

/// **The price band** (`shared-account-orders`, "A client order's price stays
/// within a band of the mid"): a buy priced above the newest mid, or a sell
/// below it, by more than `pct` percent is refused, and so is any order while
/// the market window holds no mid of the instrument younger than a minute. A
/// price behind the mid is never refused here.
async fn within_band(
    markets: &Shared,
    venue: &str,
    ticker: &Ticker,
    side: Side,
    price: Num,
    pct: Num,
) -> Result<(), Response> {
    let mid = mid_of(markets, venue, ticker).await?;
    banded(side, price, mid, pct).map_err(refused)
}

/// Whether `price` is within `pct` percent through `mid`, for its side.
pub(crate) fn banded(side: Side, price: Num, mid: Num, pct: Num) -> Result<(), String> {
    let room = mid * pct / Num::ONE_HUNDRED;
    let (through, word, verb) = match side {
        Side::Bid => (price > mid + room, "above", "buy"),
        Side::Ask => (price < mid - room, "below", "sell"),
    };
    if through {
        return Err(format!(
            "price_band: a {verb} at {} is more than {}% {word} the mid of {}",
            price.normalize(),
            pct.normalize(),
            mid.normalize()
        ));
    }
    Ok(())
}

/// Count one placement or amendment against the client's rate, or refuse it.
fn within_rate(markets: &crate::Markets, a: &Admitted) -> Result<(), Response> {
    let limit = a.rules.orders_per_minute;
    if markets
        .client_rates
        .admit(a.client, crate::now_micros(), limit)
    {
        return Ok(());
    }
    Err(refuse(
        StatusCode::TOO_MANY_REQUESTS,
        format!(
            "rate_limited: {} has placed or amended {limit} orders in the last minute; \
             cancels are not limited",
            a.client
        ),
    ))
}

fn message(
    venue: &str,
    alias: &str,
    client: &str,
    strategy: &str,
    command: Command,
) -> Result<Message, Response> {
    Ok(Message {
        // A command bearing a trigger is written under a schema of its own,
        // which a reader from before triggers refuses (design D4).
        schema: command.schema(),
        venue: Venue::new(venue).map_err(|e| invalid(e.to_string()))?,
        alias: Account::new(alias).map_err(|e| invalid(e.to_string()))?,
        // No algo: the client is named instead, and galata-exec takes it on
        // a shared account alone.
        algo: String::new(),
        client: Some(client.to_string()),
        strategy: strategy.to_string(),
        received_micros: crate::now_micros(),
        command,
    })
}

// ---- what became of an order ---------------------------------------------------------

/// Everything the strategy window holds of one client's orders on an account.
#[derive(Debug, Default)]
struct Window {
    updates: Vec<OrderUpdate>,
    fills: Vec<StrategyFill>,
    refusals: Vec<Refusal>,
    open: Option<OpenOrders>,
}

/// Read the client's window: every order update, fill and refusal the stream
/// still holds, in order, and its newest complete set of open orders.
async fn window(
    markets: &Shared,
    venue: &str,
    alias: &str,
    client: &str,
) -> Result<Window, Response> {
    let unread = |why: String| {
        refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("the orders of {client} on {venue}/{alias} could not be read: {why}"),
        )
    };
    let bus = markets
        .bus
        .clone()
        .ok_or_else(|| unread("galata-markets is not connected to the bus".into()))?;
    let name = client_id::window_name(client);
    let subjects: Vec<String> = ["order_updates", "fills", "refusals"]
        .iter()
        .map(|kind| strategy_subject(venue, alias, &name, kind))
        .collect();
    let read = async {
        let consumer = jetstream::new(bus)
            .get_stream(STRATEGY_WINDOW_STREAM)
            .await
            .map_err(|e| e.to_string())?
            .create_consumer(OrderedConfig {
                filter_subjects: subjects,
                deliver_policy: DeliverPolicy::All,
                ..Default::default()
            })
            .await
            .map_err(|e| e.to_string())?;
        let mut held = Window::default();
        let mut pending = consumer.cached_info().num_pending;
        if pending == 0 {
            return Ok(held);
        }
        let mut messages = consumer.messages().await.map_err(|e| e.to_string())?;
        while pending > 0 {
            let Some(message) = messages.next().await else {
                break;
            };
            let message = message.map_err(|e| e.to_string())?;
            let subject = message.subject.as_str();
            if subject.ends_with(".order_updates") {
                held.updates
                    .extend(serde_json::from_slice::<OrderUpdate>(&message.payload).ok());
            } else if subject.ends_with(".fills") {
                held.fills
                    .extend(serde_json::from_slice::<StrategyFill>(&message.payload).ok());
            } else if subject.ends_with(".refusals") {
                held.refusals
                    .extend(serde_json::from_slice::<Refusal>(&message.payload).ok());
            }
            pending = message.info().map(|i| i.pending).unwrap_or(0);
        }
        Ok::<Window, String>(held)
    };
    let mut held = match tokio::time::timeout(WINDOW_READ, read).await {
        Ok(Ok(held)) => held,
        Ok(Err(e)) => return Err(unread(e)),
        Err(_) => return Err(unread("the broker did not answer in time".into())),
    };
    held.open = newest::<OpenOrders>(
        markets,
        &strategy_subject(venue, alias, &name, "open_orders"),
    )
    .await;
    Ok(held)
}

/// **What became of one client order**, from the window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Outcome {
    /// `submitted`, `open`, `filled`, `cancelled`, `rejected`, `refused`, or
    /// the venue's own word where it is none of these.
    pub status: String,
    /// The venue's order id, once known.
    pub order_id: Option<String>,
    /// The venue's coin name.
    pub coin: Option<String>,
    /// Its side.
    pub side: Option<Side>,
    /// The size as placed, or as last amended.
    pub size: Option<Num>,
    /// Its limit price.
    pub price: Option<Num>,
    /// What is left of it, where the open set lists it.
    pub remaining: Option<Num>,
    /// Whether it was sent with the venue's reduce-only flag.
    pub reduce_only: bool,
    /// The kind of trigger it is, where it is one: `price` is then its
    /// trigger price.
    pub trigger: Option<TriggerKind>,
    /// **Whether it is a TWAP order** (`twap-orders`): `size` is then its
    /// total and `order_id` the venue's TWAP id.
    pub twap: bool,
    /// A TWAP's length, in minutes.
    pub minutes: Option<u32>,
    /// Who cancelled it, where it is cancelled and the window says: `venue`,
    /// or whoever galata-exec says it cancelled it for.
    pub cancelled_by: Option<String>,
    /// The reason given for the cancel: the venue's own word for one it
    /// made.
    pub cancel_reason: Option<String>,
    /// How much filled.
    pub filled: Num,
    /// The average price of what filled.
    pub average_price: Option<Num>,
    /// The newest refusal naming it: who refused, why and when.
    pub refusal: Option<Refusal>,
    /// When the window last said anything of it, in ms.
    pub updated_ms: Option<u64>,
}

impl Outcome {
    /// Whether the order is no longer open: nothing is left to amend or
    /// cancel. Only on the venue's own word, galata-exec's, or its fills: a
    /// status the window cannot tell is never read as closed, since refusing
    /// a cancel leaves an order resting.
    pub fn closed(&self) -> bool {
        matches!(
            self.status.as_str(),
            "filled" | "cancelled" | "rejected" | "refused" | "finished"
        )
    }

    fn json(&self, client: &str, client_order_id: Option<&str>, cloid: &str) -> Value {
        let text = |n: &Option<Num>| n.map(|n| n.to_string());
        let refused = self.status == "refused";
        let status = match (self.trigger, self.twap, self.status.as_str()) {
            (Some(_), _, "open") => "waiting",
            (_, true, "open") => "running",
            (.., other) => other,
        };
        json!({
            "client": client,
            "client_order_id": client_order_id,
            "cloid": cloid,
            // A trigger that rests is waiting for its price, not open to a
            // fill as a limit order is.
            "status": status,
            "execution": {
                "version": 1,
                "owner": client,
                "mode": "native",
                "lifecycle": if self.status=="open" && self.filled>Num::ZERO {"partial"}else{status},
                "outage": "reconcile_before_retry",
            },
            "type": if self.twap {
                "twap"
            } else {
                self.trigger.map_or("limit", TriggerKind::word)
            },
            "minutes": self.minutes,
            "trigger_price": self.trigger.and(self.price).map(|n| n.to_string()),
            "cancelled_by": self.cancelled_by,
            "cancel_reason": self.cancel_reason,
            "order_id": self.order_id,
            "coin": self.coin,
            "side": self.side,
            "size": text(&self.size),
            "price": text(&self.price),
            "remaining": text(&self.remaining),
            "reduce_only": self.reduce_only,
            "filled": self.filled.to_string(),
            "average_price": text(&self.average_price),
            // Where the order itself was refused: by galata-exec before it
            // was signed, or by the venue.
            "refused_by": self.refusal.as_ref().filter(|_| refused).map(|r| r.by.clone()),
            "reason": self.refusal.as_ref().filter(|_| refused).map(|r| r.reason.clone()),
            // The newest refusal naming it, a refused amendment or cancel
            // of an order that stands included.
            "last_refusal": self.refusal.as_ref().map(|r| json!({
                "by": r.by, "reason": r.reason, "at_ms": r.at_ms})),
            "updated_ms": self.updated_ms,
        })
    }
}

/// An order update's word, as one status.
fn status_of(update: &OrderUpdate) -> String {
    let word = update.status.as_str();
    let lower = word.to_ascii_lowercase();
    if update.by == "exec" {
        return match word {
            "resting" | "amended" | "accepted" | "running" => "open".into(),
            other => other.to_string(),
        };
    }
    match word {
        "open" | "triggered" => "open".into(),
        "filled" => "filled".into(),
        _ if lower.contains("cancel") => "cancelled".into(),
        _ if lower.contains("reject") => "rejected".into(),
        other => other.to_string(),
    }
}

impl Window {
    /// What the window says of the order `cloid`; `submitted` where it says
    /// nothing yet of one this service published lately (`routed`), and
    /// `None` for an order never seen.
    fn of(&self, cloid: &str, routed: bool) -> Option<Outcome> {
        let updates: Vec<&OrderUpdate> = self.updates.iter().filter(|u| u.cloid == cloid).collect();
        let fills: Vec<&StrategyFill> = self.fills.iter().filter(|f| f.cloid == cloid).collect();
        let refusal = self
            .refusals
            .iter()
            .rev()
            .find(|r| r.cloid.as_deref() == Some(cloid));
        let open: Option<&OpenOrder> = self
            .open
            .as_ref()
            .and_then(|set| set.orders.iter().find(|o| o.cloid == cloid));
        let placed = !updates.is_empty() || !fills.is_empty() || open.is_some();
        if !placed && refusal.is_none() {
            return routed.then(|| Outcome {
                status: "submitted".into(),
                order_id: None,
                coin: None,
                side: None,
                size: None,
                price: None,
                remaining: None,
                reduce_only: false,
                trigger: None,
                twap: false,
                minutes: None,
                cancelled_by: None,
                cancel_reason: None,
                filled: Num::ZERO,
                average_price: None,
                refusal: None,
                updated_ms: None,
            });
        }
        // What galata-exec placed or last amended it as.
        let stated = updates
            .iter()
            .rev()
            .find(|u| u.by == "exec" && u.side.is_some());
        let last = updates.iter().copied().max_by_key(|u| u.at_ms);
        let filled: Num = fills.iter().map(|f| f.size).sum();
        let notional: Num = fills.iter().map(|f| f.size * f.price).sum();
        let size = stated.and_then(|u| u.size);
        let status = if !placed {
            "refused".to_string()
        } else if size.is_some_and(|s| !s.is_zero() && filled >= s) {
            "filled".to_string()
        } else if let Some(update) = last {
            status_of(update)
        } else if open.is_some() {
            "open".to_string()
        } else {
            "unknown".to_string()
        };
        // Who cancelled it. The venue reports every cancel, its own and one
        // galata-exec asked for, so galata-exec's word comes first: it says
        // who it cancelled for. With none, the venue did it, and its status
        // is its reason (a position closed elsewhere, margin, ...).
        let (cancelled_by, cancel_reason) = if status == "cancelled" {
            let ours = updates
                .iter()
                .rev()
                .find(|u| u.by == "exec" && u.status == "cancelled");
            let theirs = updates
                .iter()
                .rev()
                .find(|u| u.by != "exec" && status_of(u) == "cancelled");
            match (ours, theirs) {
                (Some(u), _) => (
                    Some(u.reason.clone().unwrap_or_else(|| "galata-exec".into())),
                    None,
                ),
                (None, Some(u)) => (
                    Some("venue".to_string()),
                    Some(u.reason.clone().unwrap_or_else(|| u.status.clone())),
                ),
                (None, None) => (None, None),
            }
        } else {
            (None, None)
        };
        let updated_ms = [
            last.map(|u| u.at_ms),
            fills.iter().map(|f| f.time_ms).max(),
            refusal.map(|r| r.at_ms),
        ]
        .into_iter()
        .flatten()
        .max();
        Some(Outcome {
            status,
            order_id: open
                .map(|o| o.order_id.clone())
                .or_else(|| updates.iter().rev().find_map(|u| u.order_id.clone()))
                .or_else(|| fills.last().map(|f| f.order_id.clone())),
            coin: open
                .map(|o| o.coin.clone())
                .or_else(|| updates.iter().rev().find_map(|u| u.coin.clone()))
                .or_else(|| fills.last().map(|f| f.coin.clone())),
            side: open
                .map(|o| o.side)
                .or_else(|| updates.iter().rev().find_map(|u| u.side))
                .or_else(|| fills.last().map(|f| f.side)),
            size,
            price: open
                .and_then(|o| o.price)
                .or_else(|| stated.and_then(|u| u.price)),
            remaining: open.and_then(|o| o.remaining),
            reduce_only: stated.is_some_and(|u| u.reduce_only),
            trigger: open
                .and_then(|o| o.trigger)
                .or_else(|| stated.and_then(|u| u.trigger)),
            twap: open.is_some_and(|o| o.twap) || updates.iter().any(|u| u.twap),
            minutes: updates.iter().rev().find_map(|u| u.minutes),
            cancelled_by,
            cancel_reason,
            filled,
            average_price: (!filled.is_zero()).then(|| (notional / filled).normalize()),
            refusal: refusal.cloned(),
            updated_ms,
        })
    }
}

/// The answer to a placement repeated under an id already placed: nothing is
/// published again, and the order's status says what became of the first.
fn repeat(cloid: &str, seen: &Outcome) -> Response {
    let mut answer = (
        StatusCode::ACCEPTED,
        Json(json!({
            "cloid": cloid,
            "stored": true,
            "repeat": true,
            "status": seen.status,
        })),
    )
        .into_response();
    answer.extensions_mut().insert(crate::algos::Repeat);
    answer
}

// ---- the routes' work ----------------------------------------------------------------

/// `POST /v1/exec/{venue}/{alias}/orders`, from a granted client.
pub(crate) async fn place(
    markets: &Shared,
    who: &Client,
    venue: &str,
    alias: &str,
    body: PlaceBody,
) -> Result<Response, Response> {
    let kind = kind_of(body.order_type.as_deref())?;
    // A venue that runs no TWAP of its own is told so before anything else
    // (`twap-orders`): a Derive account is never shared, and "not traded"
    // would hide the reason.
    if kind == Kind::Twap && venue != TWAP_VENUE {
        return Err(invalid(format!(
            "unsupported: a TWAP is the venue's own order, and {venue} runs none"
        )));
    }
    let a = admitted(markets, who, venue, alias)?;
    let cloid = cloid_of(a.number, &body.client_order_id)?;
    let strategy = body.strategy.clone().unwrap_or_else(|| venue.to_string());
    crate::strategies::client_strategy(markets, &strategy)?;
    let ticker = Ticker::new(body.ticker.clone())
        .map_err(|_| invalid(format!("{:?} is not a ticker galata takes", body.ticker)))?;
    if let Kind::OnPosition(kind) = kind {
        return place_on_position(
            markets, &a, venue, alias, &body, kind, cloid, strategy, ticker,
        )
        .await;
    }
    if kind == Kind::Twap {
        return place_twap(markets, &a, venue, alias, &body, cloid, strategy, ticker).await;
    }
    if body.minutes.is_some() {
        return Err(invalid("`minutes` is a twap's: a limit order states none"));
    }
    if body.trigger_price.is_some() {
        return Err(invalid(
            "`trigger_price` is a take_profit's or a stop_loss's: a limit order carries \
             `take_profit`, `stop_loss` or both",
        ));
    }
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
    let dex = body.dex.clone().filter(|d| !d.is_empty());
    // The take-profit and stop-loss it carries, where it carries any.
    let carried =
        |field: &str, stated: &Option<String>| stated.as_ref().map(|p| money(field, p)).transpose();
    let take_profit = carried("take_profit", &body.take_profit)?;
    let stop_loss = carried("stop_loss", &body.stop_loss)?;
    let attached = (take_profit.is_some() || stop_loss.is_some()).then_some(Attached {
        take_profit,
        stop_loss,
    });

    // An id already placed places nothing again, however long ago: the
    // broker refuses a repeat for minutes, the window remembers for days.
    let seen = window(markets, venue, alias, a.client).await?;
    if let Some(first) = seen.of(&cloid, markets.routed.of(&cloid).is_some()) {
        return Ok(repeat(&cloid, &first));
    }

    let command = Command::Place(Place {
        cloid: cloid.clone(),
        ticker: ticker.clone(),
        dex: dex.clone(),
        side,
        size,
        price,
        time_in_force,
        reduce_only: body.reduce_only,
        // A client's reduce-only is the account's, and the venue enforces it.
        venue_reduce_only: body.reduce_only,
        trigger: None,
        attached,
    });
    let v = view(markets, venue, alias, a.client).await?;
    // The entry is held to its limits and the band as any limit order is;
    // the prices it carries to their side of its own price (the wire's
    // check) and to the price grid, and to no band.
    checks::check_client(&command, &a.rules.limits, &v).map_err(refused)?;
    within_band(markets, venue, &ticker, side, price, a.rules.price_band_pct).await?;
    if let Some(p) = take_profit {
        on_the_grid(markets, venue, &ticker, "take-profit price", p).await?;
    }
    if let Some(p) = stop_loss {
        on_the_grid(markets, venue, &ticker, "stop-loss price", p).await?;
    }
    within_rate(markets, &a)?;
    // The strategy first, by the id the order will carry (design D8): an
    // order whose answer is lost is still attributed.
    crate::strategies::name_client_order(
        markets,
        venue,
        alias,
        &cloid,
        &body.client_order_id,
        &strategy,
        a.client,
    )
    .await?;
    let m = message(venue, alias, a.client, &strategy, command)?;
    let answer = publish_as(markets, &m, &m.message_id()).await?;
    markets.routed.routed(&cloid, &ticker, dex.as_deref());
    Ok(answer)
}

/// **A take-profit or stop-loss on a position the account holds**
/// (`protective-orders`): it states its instrument, its kind and its trigger
/// price, and nothing of a limit order. Its side is the one that closes the
/// position, and it covers the whole position, so it states no size.
#[allow(clippy::too_many_arguments)]
async fn place_on_position(
    markets: &Shared,
    a: &Admitted,
    venue: &str,
    alias: &str,
    body: &PlaceBody,
    kind: TriggerKind,
    cloid: String,
    strategy: String,
    ticker: Ticker,
) -> Result<Response, Response> {
    let word = kind.word();
    for (field, stated) in [
        ("size", !body.size.is_empty()),
        ("price", !body.price.is_empty()),
        ("time_in_force", body.time_in_force.is_some()),
        ("take_profit", body.take_profit.is_some()),
        ("stop_loss", body.stop_loss.is_some()),
    ] {
        if stated {
            return Err(invalid(format!(
                "a {word} states its `ticker` and its `trigger_price` and no `{field}`: it \
                 closes the whole position at market when the mark reaches its trigger price"
            )));
        }
    }
    let Some(stated) = &body.trigger_price else {
        return Err(invalid(format!("a {word} states its `trigger_price`")));
    };
    let price = money("trigger_price", stated)?;
    let dex = body.dex.clone().filter(|d| !d.is_empty());

    let seen = window(markets, venue, alias, a.client).await?;
    if let Some(first) = seen.of(&cloid, markets.routed.of(&cloid).is_some()) {
        return Ok(repeat(&cloid, &first));
    }

    let v = view(markets, venue, alias, a.client).await?;
    let coin = checks::coin(ticker.as_str(), dex.as_deref());
    let held = v.positions.get(&coin).copied().unwrap_or_default();
    // The side that closes what is held; where nothing is held the wire's
    // check below refuses, whichever side is written here.
    let side = if held.is_sign_negative() {
        Side::Bid
    } else {
        Side::Ask
    };
    match body.side.as_str() {
        "" => {}
        "buy" | "bid" if side == Side::Bid => {}
        "sell" | "ask" if side == Side::Ask => {}
        other => {
            return Err(refused(format!(
                "protective: `side` {other:?} would not close the account's position in \
                 {coin}; leave it out and the closing side is used"
            )));
        }
    }
    let command = Command::Place(Place {
        cloid: cloid.clone(),
        ticker: ticker.clone(),
        dex: dex.clone(),
        side,
        // No size of its own: the venue reads zero as the whole position.
        size: Num::ZERO,
        price,
        time_in_force: TimeInForce::Gtc,
        reduce_only: true,
        venue_reduce_only: true,
        trigger: Some(Trigger { kind, price }),
        attached: None,
    });
    // The gates, the shape, and a position to close: no limit, no band.
    checks::check_client(&command, &a.rules.limits, &v).map_err(refused)?;
    let mid = mid_of(markets, venue, &ticker).await?;
    checks::trigger_side(kind, held.is_sign_positive(), price, mid, "the mid").map_err(refused)?;
    on_the_grid(markets, venue, &ticker, "trigger price", price).await?;
    within_rate(markets, a)?;
    crate::strategies::name_client_order(
        markets,
        venue,
        alias,
        &cloid,
        &body.client_order_id,
        &strategy,
        a.client,
    )
    .await?;
    let m = message(venue, alias, a.client, &strategy, command)?;
    let answer = publish_as(markets, &m, &m.message_id()).await?;
    markets.routed.routed(&cloid, &ticker, dex.as_deref());
    Ok(answer)
}

/// The only venue that runs a TWAP order of its own (`twap-orders`).
pub(crate) const TWAP_VENUE: &str = "hyperliquid";

/// **A TWAP order** (`twap-orders`): its instrument, side, total size, length
/// in minutes and reduce-only, and nothing of a limit order. galata-markets
/// values it at the newest mid and writes that mid into the command, for
/// galata-exec to check it again by the same figure (design D9).
#[allow(clippy::too_many_arguments)]
async fn place_twap(
    markets: &Shared,
    a: &Admitted,
    venue: &str,
    alias: &str,
    body: &PlaceBody,
    cloid: String,
    strategy: String,
    ticker: Ticker,
) -> Result<Response, Response> {
    for (field, stated) in [
        ("price", !body.price.is_empty()),
        ("time_in_force", body.time_in_force.is_some()),
        ("trigger_price", body.trigger_price.is_some()),
        ("take_profit", body.take_profit.is_some()),
        ("stop_loss", body.stop_loss.is_some()),
    ] {
        if stated {
            return Err(invalid(format!(
                "a twap states its `ticker`, `side`, `size`, `minutes` and `reduce_only`, and \
                 no `{field}`: the venue slices it at market, within its own slippage cap"
            )));
        }
    }
    let side = match body.side.as_str() {
        "buy" | "bid" => Side::Bid,
        "sell" | "ask" => Side::Ask,
        other => return Err(invalid(format!("`side` is buy or sell, not {other:?}"))),
    };
    let size = money("size", &body.size)?;
    let Some(minutes) = body.minutes else {
        return Err(invalid("a twap states its `minutes`"));
    };
    let dex = body.dex.clone().filter(|d| !d.is_empty());

    let seen = window(markets, venue, alias, a.client).await?;
    if let Some(first) = seen.of(&cloid, markets.routed.of(&cloid).is_some()) {
        return Ok(repeat(&cloid, &first));
    }

    let mid = mid_of(markets, venue, &ticker).await?;
    // Where the window holds no reference row of the instrument there is no
    // step to hold it to here, and the venue's own refusal is the answer.
    if let Some(instrument) = crate::paper::instrument(markets, venue, ticker.as_str()).await
        && let Some(why) = off_the_size_step(&instrument, size)
    {
        return Err(refused(why));
    }
    let command = Command::PlaceTwap(PlaceTwap {
        cloid: cloid.clone(),
        ticker: ticker.clone(),
        dex: dex.clone(),
        side,
        size,
        minutes,
        mid: mid.normalize(),
        venue_reduce_only: body.reduce_only,
    });
    let v = view(markets, venue, alias, a.client).await?;
    checks::check_client(&command, &a.rules.limits, &v).map_err(refused)?;
    within_rate(markets, a)?;
    crate::strategies::name_client_order(
        markets,
        venue,
        alias,
        &cloid,
        &body.client_order_id,
        &strategy,
        a.client,
    )
    .await?;
    let m = message(venue, alias, a.client, &strategy, command)?;
    let answer = publish_as(markets, &m, &m.message_id()).await?;
    markets.routed.routed_twap(&cloid, &ticker, dex.as_deref());
    Ok(answer)
}

/// The order `client_order_id` names, as the window knows it, or the refusal:
/// not found where it was never seen.
async fn known(
    markets: &Shared,
    a: &Admitted,
    venue: &str,
    alias: &str,
    client_order_id: &str,
    cloid: &str,
) -> Result<Outcome, Response> {
    let seen = window(markets, venue, alias, a.client).await?;
    seen.of(cloid, markets.routed.of(cloid).is_some())
        .ok_or_else(|| {
            refuse(
                StatusCode::NOT_FOUND,
                format!(
                    "no order {client_order_id} of {}'s on {venue}/{alias}",
                    a.client
                ),
            )
        })
}

/// The refusal of a change to an order that is no longer open.
fn no_longer_open(client_order_id: &str, status: &str, what: &str) -> Response {
    refused(format!(
        "{client_order_id} is {status}: an order no longer open is not {what}"
    ))
}

/// `PATCH /v1/exec/{venue}/{alias}/orders/{client_order_id}`, from a granted
/// client: its own resting order's price, size or both.
pub(crate) async fn amend(
    markets: &Shared,
    who: &Client,
    venue: &str,
    alias: &str,
    client_order_id: &str,
    body: AmendBody,
) -> Result<Response, Response> {
    let a = admitted(markets, who, venue, alias)?;
    let cloid = cloid_of(a.number, client_order_id)?;
    let order = known(markets, &a, venue, alias, client_order_id, &cloid).await?;
    // The venue amends no TWAP (`twap-orders`): cancel it and place another.
    if order.twap || markets.routed.is_twap(&cloid) {
        return Err(invalid(
            "unsupported: a TWAP is not amended: cancel it and place another",
        ));
    }
    if order.closed() {
        return Err(no_longer_open(client_order_id, &order.status, "amended"));
    }
    let (Some(coin), Some(side)) = (&order.coin, order.side) else {
        return Err(refused(format!(
            "{client_order_id} has not reached the venue yet: ask again in a moment"
        )));
    };
    let (ticker, dex) = ticker_of(coin)?;
    // A trigger's price is changed in place (`protective-orders`): the same
    // venue order, held to what a new trigger is held to, and to no band.
    if let Some(kind) = order.trigger {
        if body.size.is_some() {
            return Err(invalid(format!(
                "a {} covers the whole position: it has no `size` to change",
                kind.word()
            )));
        }
        let Some(stated) = &body.price else {
            return Err(invalid(format!(
                "name the {}'s new trigger price as `price`",
                kind.word()
            )));
        };
        let price = money("price", stated)?;
        let command = Command::Amend {
            cloid: cloid.clone(),
            ticker: ticker.clone(),
            dex,
            side,
            price,
            size: Num::ZERO,
            venue_reduce_only: true,
            trigger: Some(kind),
        };
        let v = view(markets, venue, alias, a.client).await?;
        checks::check_client(&command, &a.rules.limits, &v).map_err(refused)?;
        let mid = mid_of(markets, venue, &ticker).await?;
        // It closes on `side`, so the position is long where it sells.
        checks::trigger_side(kind, side == Side::Ask, price, mid, "the mid").map_err(refused)?;
        on_the_grid(markets, venue, &ticker, "trigger price", price).await?;
        within_rate(markets, &a)?;
        let m = message(venue, alias, a.client, venue, command)?;
        let id = format!("{}:{}", m.message_id(), m.received_micros);
        return publish_as(markets, &m, &id).await;
    }
    let price = match &body.price {
        Some(p) => money("price", p)?,
        None => order
            .price
            .ok_or_else(|| invalid("the order states no price: name one"))?,
    };
    let size = match &body.size {
        Some(s) => money("size", s)?,
        None => order
            .remaining
            .or_else(|| order.size.map(|s| s - order.filled))
            .filter(|left| *left > Num::ZERO)
            .ok_or_else(|| invalid("the order states no size left: name one"))?,
    };
    let command = Command::Amend {
        cloid: cloid.clone(),
        ticker: ticker.clone(),
        dex,
        side,
        price,
        size,
        // The venue replaces the order: what it was placed with is kept.
        venue_reduce_only: order.reduce_only,
        trigger: None,
    };
    let v = view(markets, venue, alias, a.client).await?;
    checks::check_client(&command, &a.rules.limits, &v).map_err(refused)?;
    within_band(markets, venue, &ticker, side, price, a.rules.price_band_pct).await?;
    within_rate(markets, &a)?;
    let m = message(venue, alias, a.client, venue, command)?;
    // Each amendment is a command of its own: one order may be amended more
    // than once inside the broker's duplicate window.
    let id = format!("{}:{}", m.message_id(), m.received_micros);
    publish_as(markets, &m, &id).await
}

/// `DELETE /v1/exec/{venue}/{alias}/orders/{client_order_id}`, from a granted
/// client: never refused for a halt, a stale heartbeat, a limit or the rate.
pub(crate) async fn cancel(
    markets: &Shared,
    who: &Client,
    venue: &str,
    alias: &str,
    client_order_id: &str,
) -> Result<Response, Response> {
    let a = admitted(markets, who, venue, alias)?;
    let cloid = cloid_of(a.number, client_order_id)?;
    // As it was routed, for an order placed a moment ago, or where the
    // window cannot be read: a cancel is not held back by a read.
    let routed = markets.routed.of(&cloid);
    let order = match known(markets, &a, venue, alias, client_order_id, &cloid).await {
        Ok(order) => Some(order),
        Err(refusal) if routed.is_none() => return Err(refusal),
        Err(_) => None,
    };
    if let Some(order) = &order
        && order.closed()
    {
        return Err(no_longer_open(client_order_id, &order.status, "cancelled"));
    }
    let (ticker, dex) = match order.as_ref().and_then(|o| o.coin.as_deref()) {
        Some(coin) => ticker_of(coin)?,
        None => routed.ok_or_else(|| {
            refused(format!(
                "{client_order_id} has not reached the venue yet: ask again in a moment"
            ))
        })?,
    };
    // A TWAP is stopped by the venue's TWAP cancel, which galata-exec finds
    // by its record of the TWAP's id (`twap-orders`).
    let twap = order.as_ref().is_some_and(|o| o.twap) || markets.routed.is_twap(&cloid);
    let command = if twap {
        Command::CancelTwap { cloid, ticker, dex }
    } else {
        Command::Cancel { cloid, ticker, dex }
    };
    let m = message(venue, alias, a.client, venue, command)?;
    publish_as(markets, &m, &m.message_id()).await
}

/// `DELETE /v1/exec/{venue}/{alias}/orders`, from a granted client: every
/// resting order of its own on the account. galata-exec cancels the orders
/// whose client ids carry the client's number, and no other.
///
/// **Its protective orders are left resting unless `protective` asks for
/// them too** (`shared-account-orders`), and the answer says how many were
/// left, as the client's window lists them: "cancel everything" is the
/// request most likely to strip protection by accident.
pub(crate) async fn cancel_all(
    markets: &Shared,
    who: &Client,
    venue: &str,
    alias: &str,
    protective: bool,
) -> Result<Response, Response> {
    let a = admitted(markets, who, venue, alias)?;
    let command = if protective {
        Command::CancelStrategyProtective
    } else {
        Command::CancelStrategy
    };
    let m = message(venue, alias, a.client, venue, command)?;
    let stored = publish_as(markets, &m, &m.message_id()).await?;
    let subject = strategy_subject(
        venue,
        alias,
        &client_id::window_name(a.client),
        "open_orders",
    );
    let open = newest::<OpenOrders>(markets, &subject).await;
    let left = if protective {
        0
    } else {
        protective_in(open.as_ref())
    };
    // Its running TWAPs are stopped with the rest (`shared-account-orders`).
    let twaps = twaps_in(open.as_ref());
    let repeat = stored.extensions().get::<crate::algos::Repeat>().is_some();
    let mut answer = (
        StatusCode::ACCEPTED,
        Json(json!({
            "cloid": null,
            "stored": true,
            "repeat": repeat,
            "protective_included": protective,
            "protective_left": left,
            "twaps_cancelled": twaps,
        })),
    )
        .into_response();
    if repeat {
        answer.extensions_mut().insert(crate::algos::Repeat);
    }
    Ok(answer)
}

// ---- the owner's order actions, by the venue's id -------------------------------------

/// **An open order of a shared account, as the account's newest set lists
/// it** (`add-telegram-app`, design D7): what an owner's action on it is
/// built from and checked against.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Listed {
    /// The instrument.
    pub ticker: Ticker,
    /// The dex, where not the main one.
    pub dex: Option<String>,
    /// Its side.
    pub side: Side,
    /// Its own client id, where it has one.
    pub cloid: Option<String>,
    /// Whose it is: a client's name, or [`PLACED_ON_THE_VENUE`].
    pub of: String,
    /// Its limit price; a trigger's trigger price.
    pub price: Option<Num>,
    /// What is left of it.
    pub remaining: Option<Num>,
    /// Whether the venue lists it reduce-only.
    pub reduce_only: bool,
    /// The kind of trigger it is, where it is one.
    pub trigger: Option<TriggerKind>,
}

/// **The order `oid` in an account's newest open-orders rows**, or the
/// refusal: not found where the set does not list it, forbidden where it
/// bears an algo's mark (`shared-account-orders`, "An algo's order is never
/// an owner action's"), unsupported for an order the venue's listing does
/// not let galata name.
pub(crate) fn listed_in(rows: &[Value], oid: &str) -> Result<Listed, Response> {
    let Some(row) = rows.iter().find(|r| r["order_id"].as_str() == Some(oid)) else {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            format!("no open order {oid}: it has filled or been cancelled, or is not listed yet"),
        ));
    };
    let cloid = row["client_id"].as_str().map(str::to_string);
    let of = match Placed::of(cloid.as_deref()) {
        Placed::Algo(id) => {
            let algo = row["placed_by"]["name"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| format!("algo number {}", id.number));
            return Err(refuse(
                StatusCode::FORBIDDEN,
                format!(
                    "order {oid} is {algo}'s: an algo's orders are stopped by pausing or \
                     disabling {algo}, or by a halt"
                ),
            ));
        }
        Placed::Client(id) => client_id::name_of(id.number)
            .unwrap_or(PLACED_ON_THE_VENUE)
            .to_string(),
        Placed::Neither => PLACED_ON_THE_VENUE.to_string(),
    };
    let text = |column: &str| row[column].as_str();
    let num = |column: &str| text(column).and_then(|t| t.parse::<Num>().ok());
    let ticker = text("ticker")
        .and_then(|t| Ticker::new(t).ok())
        .ok_or_else(|| {
            invalid(format!(
                "unsupported: order {oid} is on {}, which is not acted on by its id",
                text("ticker").unwrap_or("no market")
            ))
        })?;
    let side = serde_json::from_value::<Side>(row["side"].clone())
        .map_err(|_| invalid(format!("order {oid} states no side")))?;
    let trigger = if row["is_trigger"] == true {
        let kind = text("order_type").unwrap_or_default().to_ascii_lowercase();
        Some(if kind.contains("take profit") {
            TriggerKind::TakeProfit
        } else if kind.contains("stop") {
            TriggerKind::StopLoss
        } else {
            return Err(invalid(format!(
                "unsupported: order {oid} is a trigger of a kind galata does not amend: {kind}"
            )));
        })
    } else {
        None
    };
    Ok(Listed {
        ticker,
        dex: text("dex").map(str::to_string),
        side,
        cloid,
        of,
        price: if trigger.is_some() {
            num("trigger_price")
        } else {
            num("limit_price")
        },
        remaining: num("remaining").or_else(|| num("size")),
        reduce_only: row["reduce_only"] == true,
        trigger,
    })
}

/// **One of the owner's clients, on a shared account named for it**, or the
/// refusal: every other client acts on its own orders alone.
fn owner(
    markets: &crate::Markets,
    who: &Client,
    venue: &str,
    alias: &str,
) -> Result<Admitted, Response> {
    if !access::granted(&OWNER_CLIENTS, who) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            format!(
                "an order is acted on by the venue's id by {} alone: every other client acts \
                 on its own orders, by its own ids",
                OWNER_CLIENTS.join(" and ")
            ),
        ));
    }
    admitted(markets, who, venue, alias)
}

/// The order `oid` as the account's newest open-orders set lists it.
async fn listed(markets: &Shared, venue: &str, alias: &str, oid: &str) -> Result<Listed, Response> {
    if oid.is_empty()
        || oid.len() > 64
        || !oid.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
    {
        return Err(invalid(format!(
            "{oid:?} is not one of the venue's order ids"
        )));
    }
    let now = crate::accounts::now(markets, venue, alias)
        .await
        .map_err(|e| {
            refuse(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("the open orders of {venue}/{alias} could not be read: {e}"),
            )
        })?;
    let rows = now["kinds"]["orders"]["rows"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    listed_in(&rows, oid)
}

/// The record of an owner's action: who acted, for whom, on whose order.
fn record(
    a: &Admitted,
    verb: &str,
    venue: &str,
    alias: &str,
    oid: &str,
    of: &str,
    login: Option<&str>,
) {
    tracing::info!(
        client = a.client,
        login = login.unwrap_or("none"),
        of,
        venue,
        alias,
        oid,
        "an owner's {verb} of an order by the venue's id"
    );
}

/// The answer to an owner's action: the stored command's, with the order
/// and whose it is.
fn owned(stored: Response, oid: &str, of: &str) -> Response {
    let repeat = stored.extensions().get::<crate::algos::Repeat>().is_some();
    let mut answer = (
        StatusCode::ACCEPTED,
        Json(json!({"oid": oid, "of": of, "stored": true, "repeat": repeat})),
    )
        .into_response();
    if repeat {
        answer.extensions_mut().insert(crate::algos::Repeat);
    }
    answer
}

/// `PATCH /v1/exec/{venue}/{alias}/venue-orders/{oid}`: the owner's client
/// amends any open order on the account that no algo placed, held to the
/// checks its own amendment would be (`shared-account-orders`, "Owner order
/// actions keep the client checks").
pub(crate) async fn owner_amend(
    markets: &Shared,
    who: &Client,
    venue: &str,
    alias: &str,
    oid: &str,
    body: AmendBody,
) -> Result<Response, Response> {
    let a = owner(markets, who, venue, alias)?;
    let order = listed(markets, venue, alias, oid).await?;
    let login = crate::admit::current_login();
    let (price, size) = match order.trigger {
        Some(kind) => {
            if body.size.is_some() {
                return Err(invalid(format!(
                    "a {} covers the whole position: it has no `size` to change",
                    kind.word()
                )));
            }
            let Some(stated) = &body.price else {
                return Err(invalid(format!(
                    "name the {}'s new trigger price as `price`",
                    kind.word()
                )));
            };
            (money("price", stated)?, Num::ZERO)
        }
        None => (
            match &body.price {
                Some(p) => money("price", p)?,
                None => order
                    .price
                    .ok_or_else(|| invalid("the order states no price: name one"))?,
            },
            match &body.size {
                Some(s) => money("size", s)?,
                None => order
                    .remaining
                    .filter(|left| *left > Num::ZERO)
                    .ok_or_else(|| invalid("the order states no size left: name one"))?,
            },
        ),
    };
    let command = Command::AmendOid {
        oid: oid.to_string(),
        cloid: order.cloid.clone(),
        of: order.of.clone(),
        login: login.clone(),
        ticker: order.ticker.clone(),
        dex: order.dex.clone(),
        side: order.side,
        price,
        size,
        // The venue replaces the order: what it was listed with is kept, and
        // a trigger stays reduce-only.
        venue_reduce_only: order.reduce_only || order.trigger.is_some(),
        trigger: order.trigger,
    };
    let v = view(markets, venue, alias, a.client).await?;
    checks::check_client(&command, &a.rules.limits, &v).map_err(refused)?;
    match order.trigger {
        Some(kind) => {
            let mid = mid_of(markets, venue, &order.ticker).await?;
            checks::trigger_side(kind, order.side == Side::Ask, price, mid, "the mid")
                .map_err(refused)?;
            on_the_grid(markets, venue, &order.ticker, "trigger price", price).await?;
        }
        None => {
            within_band(
                markets,
                venue,
                &order.ticker,
                order.side,
                price,
                a.rules.price_band_pct,
            )
            .await?;
        }
    }
    within_rate(markets, &a)?;
    let m = message(venue, alias, a.client, venue, command)?;
    // Each amendment is a command of its own, as a client's is.
    let id = format!("{}:{}", m.message_id(), m.received_micros);
    let stored = publish_as(markets, &m, &id).await?;
    record(
        &a,
        "amendment",
        venue,
        alias,
        oid,
        &order.of,
        login.as_deref(),
    );
    Ok(owned(stored, oid, &order.of))
}

/// `DELETE /v1/exec/{venue}/{alias}/venue-orders/{oid}`: the owner's client
/// cancels any open order on the account that no algo placed; never refused
/// for a halt, a stale heartbeat, a limit or the rate.
pub(crate) async fn owner_cancel(
    markets: &Shared,
    who: &Client,
    venue: &str,
    alias: &str,
    oid: &str,
) -> Result<Response, Response> {
    let a = owner(markets, who, venue, alias)?;
    let order = listed(markets, venue, alias, oid).await?;
    let login = crate::admit::current_login();
    let command = Command::CancelOid {
        oid: oid.to_string(),
        cloid: order.cloid.clone(),
        of: order.of.clone(),
        login: login.clone(),
        ticker: order.ticker.clone(),
        dex: order.dex.clone(),
    };
    let m = message(venue, alias, a.client, venue, command)?;
    let stored = publish_as(markets, &m, &m.message_id()).await?;
    record(&a, "cancel", venue, alias, oid, &order.of, login.as_deref());
    Ok(owned(stored, oid, &order.of))
}

/// **The clients whose orders on `venue`/`alias` this request may read**
/// (`shared-account-orders`, "A client order's outcome is read by its id"):
/// the granted client its own, `operator` every client's the configuration
/// names for the account. Any other client is refused as forbidden.
fn readable(
    markets: &crate::Markets,
    who: &Client,
    venue: &str,
    alias: &str,
) -> Result<Vec<(&'static str, u16)>, Response> {
    if access::order_client(who).is_some() {
        let a = admitted(markets, who, venue, alias)?;
        return Ok(vec![(a.client, a.number)]);
    }
    if !access::granted(&OUTCOME_CLIENTS, who) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "this client does not read client orders: the client that placed them does, \
             and the operator",
        ));
    }
    if !markets.shared_account(venue, alias) {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            format!("{venue}/{alias} is not a shared account: it holds no client orders"),
        ));
    }
    Ok(access::ORDER_CLIENTS
        .iter()
        .filter(|client| markets.client_rules(venue, alias, client).is_some())
        .filter_map(|client| Some((*client, client_id::number_of(client)?)))
        .collect())
}

/// Only routes a named client may request. The live API has no managed fallback.
fn capabilities(venue: &str, twap: bool) -> Value {
    use galata_wire::execution::Mode::{Native, Unsupported};
    let live = venue == "hyperliquid";
    let native = if live { Native } else { Unsupported };
    json!({"version":1,"limit":native,"protection":native,
        "twap":if live && twap{Native}else{Unsupported},
        "managed":Unsupported,"fok":Unsupported,
        "outage":"reconcile_before_retry"})
}

/// `GET /v1/exec/accounts`: **where and within what a client may trade**
/// (`shared-account-orders`, "A granted client reads where and within what it
/// may trade").
///
/// Every execution account the deployment declares, by venue: whether it is
/// shared or an algo account, whether it is named for the caller, and whether
/// it is halted. Where it is named for the caller, the caller's own limits
/// there, as the configuration states them and as an order is refused by
/// them, with any that is not stated named in `missing`.
///
/// `halted` is galata-exec's own statement, from its report. Where that
/// report cannot be read it is `null`: unknown, never "not halted".
///
/// Another client's limits are stated to nobody, and a client not granted
/// real orders is refused.
pub(crate) fn accounts(markets: &Shared, who: &Client) -> Result<Response, Response> {
    let Some((client, _)) = access::order_client(who) else {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "this client is not granted real orders",
        ));
    };
    let venues: std::collections::BTreeSet<&String> = markets
        .exec_accounts
        .keys()
        .chain(markets.exec_shared.keys())
        .collect();
    let mut listed = Vec::new();
    for venue in venues {
        let report = status_report(markets, &format!("exec-{venue}.json"));
        // The guard's report on the venue's accounts (design D5 of
        // `redesign-desk-algos`): when it last checked them and when it
        // last cancelled on them, and how many; `null` where no guard
        // reports on the venue.
        let guard_report = status_report(markets, &format!("exec-guard-{venue}.json"));
        let guard = guard_report.as_ref().map_or(Value::Null, |g| {
            let cancelled = g["last_cancelled"]
                .as_array()
                .and_then(|c| {
                    Some(json!({"at_ms": c.first()?.as_u64()?, "orders": c.get(1)?.as_u64()?}))
                })
                .unwrap_or(Value::Null);
            json!({
                "checked_ms": g["checked_ms"].as_u64(),
                "last_cancelled": cancelled,
            })
        });
        let halted = |alias: &str| -> Value {
            report
                .as_ref()
                .and_then(|r| r["accounts"][alias]["halted"].as_bool())
                .map_or(Value::Null, Value::Bool)
        };
        for alias in markets.exec_accounts.get(venue).into_iter().flatten() {
            listed.push(json!({
                "venue": venue,
                "alias": alias,
                "kind": "algo",
                "named": false,
                "halted": halted(alias),
                "guard": guard,
            }));
        }
        let Some(shared) = markets.exec_shared.get(venue) else {
            continue;
        };
        for alias in &shared.accounts {
            let mut account = json!({
                "venue": venue,
                "alias": alias,
                "kind": "shared",
                "named": false,
                "halted": halted(alias),
                "guard": guard,
            });
            if let Some(rules) = shared.rules(client, alias) {
                let mut missing = Vec::new();
                let mut usd = |name: &'static str, limit: Option<Num>| match limit {
                    Some(limit) => Value::String(limit.to_string()),
                    None => {
                        missing.push(name);
                        Value::Null
                    }
                };
                let order_usd = usd("order_usd", rules.limits.order_usd);
                let instrument_usd = usd("instrument_usd", rules.limits.instrument_usd);
                account["named"] = Value::Bool(true);
                account["capabilities"] = capabilities(venue, rules.limits.twap_usd.is_some());
                account["limits"] = json!({
                    "order_usd": order_usd,
                    "instrument_usd": instrument_usd,
                    // Optional: left out, the client places no TWAP, and it
                    // is not missing (`twap-orders`).
                    "twap_usd": rules.limits.twap_usd.map(|n| n.to_string()),
                    "price_band_pct": rules.price_band_pct.to_string(),
                    "orders_per_minute": rules.orders_per_minute,
                    "missing": missing,
                });
            }
            listed.push(account);
        }
    }
    Ok(Json(json!({ "client": client, "accounts": listed })).into_response())
}

/// `GET /v1/exec/{venue}/{alias}/orders/{client_order_id}`: what became of
/// one client order.
pub(crate) async fn one(
    markets: &Shared,
    who: &Client,
    venue: &str,
    alias: &str,
    client_order_id: &str,
) -> Result<Response, Response> {
    let clients = readable(markets, who, venue, alias)?;
    for (client, number) in clients {
        let cloid = cloid_of(number, client_order_id)?;
        let seen = window(markets, venue, alias, client).await?;
        if let Some(order) = seen.of(&cloid, markets.routed.of(&cloid).is_some()) {
            return Ok(Json(order.json(client, Some(client_order_id), &cloid)).into_response());
        }
    }
    Err(refuse(
        StatusCode::NOT_FOUND,
        format!("no client order {client_order_id} on {venue}/{alias}"),
    ))
}

/// `GET /v1/exec/{venue}/{alias}/orders`: the open client orders, as the
/// ledger's newest complete set states them.
pub(crate) async fn open(
    markets: &Shared,
    who: &Client,
    venue: &str,
    alias: &str,
) -> Result<Response, Response> {
    let clients = readable(markets, who, venue, alias)?;
    let mut orders = Vec::new();
    let mut as_of_ms: Option<u64> = None;
    for (client, _) in clients {
        let subject =
            strategy_subject(venue, alias, &client_id::window_name(client), "open_orders");
        let Some(set) = newest::<OpenOrders>(markets, &subject).await else {
            continue;
        };
        as_of_ms = as_of_ms.max(Some(set.as_of_ms));
        let cloids: Vec<String> = set.orders.iter().map(|o| o.cloid.clone()).collect();
        let ids = crate::strategies::client_order_ids(markets, venue, alias, &cloids).await;
        for o in set.orders {
            orders.push(json!({
                "client": client,
                // The client's own id, where galata-markets still holds it:
                // the venue's is a hash of it.
                "client_order_id": ids.get(&o.cloid),
                "cloid": o.cloid,
                "order_id": o.order_id,
                "coin": o.coin,
                "side": o.side,
                "remaining": o.remaining.map(|n| n.to_string()),
                "price": o.price.map(|n| n.to_string()),
                // A waiting take-profit or stop-loss is marked as one, and
                // its price is its trigger price.
                // A running TWAP is listed as one, with what its slices have
                // yet to fill (`twap-orders`).
                "type": if o.twap {
                    "twap"
                } else {
                    o.trigger.map_or("limit", TriggerKind::word)
                },
                "trigger_price": o.trigger.and(o.price).map(|n| n.to_string()),
            }));
        }
    }
    Ok(Json(json!({
        "venue": venue,
        "alias": alias,
        "as_of_ms": as_of_ms,
        "orders": orders,
    }))
    .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn n(s: &str) -> Num {
        Num::from_str(s).unwrap()
    }

    const C: &str = "0x67630001d08b5822836dbc79c3582dbb";

    // ---- add-telegram-app: an order named by the venue's id

    fn row(oid: &str, cloid: Option<&str>, extra: Value) -> Value {
        let mut r = json!({
            "order_id": oid, "client_id": cloid, "ticker": "BTC", "dex": null,
            "side": "ask", "order_type": "Limit", "is_trigger": false,
            "limit_price": "101.5", "remaining": "0.25", "size": "0.5", "reduce_only": false,
        });
        for (k, v) in extra.as_object().unwrap() {
            r[k] = v.clone();
        }
        r
    }

    #[test]
    fn a_venue_order_is_listed_as_the_venues_and_a_clients_as_that_clients() {
        let mcps = ClientId::derive(1, "o-1").unwrap().to_cloid();
        let rows = vec![
            row("11", None, json!({})),
            row("12", Some(&mcps), json!({})),
        ];
        let hand = listed_in(&rows, "11").unwrap();
        assert_eq!(hand.of, PLACED_ON_THE_VENUE);
        assert_eq!(hand.side, Side::Ask);
        assert_eq!(hand.price, Some(n("101.5")));
        assert_eq!(hand.remaining, Some(n("0.25")));
        assert_eq!(hand.trigger, None);
        let theirs = listed_in(&rows, "12").unwrap();
        assert_eq!(theirs.of, "mcp");
        assert_eq!(theirs.cloid.as_deref(), Some(mcps.as_str()));
        // A mark with a number galata never gave is an order placed by hand.
        let stray = ClientId::derive(999, "x").unwrap().to_cloid();
        let rows = vec![row("13", Some(&stray), json!({}))];
        assert_eq!(listed_in(&rows, "13").unwrap().of, PLACED_ON_THE_VENUE);
    }

    #[test]
    fn an_algos_order_and_one_not_listed_are_refused() {
        let algo = galata_wire::algo_id::AlgoId {
            number: 7,
            run: 1,
            seq: 3,
        }
        .to_cloid();
        let rows = vec![row(
            "21",
            Some(&algo),
            json!({"placed_by": {"by": "algo", "name": "example-algo-1", "number": 7}}),
        )];
        let refusal = listed_in(&rows, "21").unwrap_err();
        assert_eq!(refusal.status(), StatusCode::FORBIDDEN);
        assert_eq!(
            listed_in(&rows, "22").unwrap_err().status(),
            StatusCode::NOT_FOUND
        );
    }

    #[test]
    fn a_trigger_is_listed_at_its_trigger_price_with_its_kind() {
        let rows = vec![
            row(
                "31",
                None,
                json!({"is_trigger": true, "order_type": "Stop Market",
                       "trigger_price": "90", "limit_price": "85", "reduce_only": true}),
            ),
            row(
                "32",
                None,
                json!({"is_trigger": true, "order_type": "Take Profit Limit",
                       "trigger_price": "120"}),
            ),
            row(
                "33",
                None,
                json!({"is_trigger": true, "order_type": "Scale"}),
            ),
        ];
        let stop = listed_in(&rows, "31").unwrap();
        assert_eq!(stop.trigger, Some(TriggerKind::StopLoss));
        assert_eq!(stop.price, Some(n("90")));
        assert!(stop.reduce_only);
        assert_eq!(
            listed_in(&rows, "32").unwrap().trigger,
            Some(TriggerKind::TakeProfit)
        );
        assert_eq!(
            listed_in(&rows, "33").unwrap_err().status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }

    fn update(by: &str, status: &str, at_ms: u64) -> OrderUpdate {
        OrderUpdate {
            cloid: C.into(),
            order_id: Some("77".into()),
            by: by.into(),
            status: status.into(),
            coin: Some("BTC".into()),
            side: Some(Side::Bid),
            size: Some(n("2")),
            remaining: None,
            price: Some(n("100")),
            reduce_only: false,
            trigger: None,
            reason: None,
            twap: false,
            minutes: None,
            at_ms,
        }
    }

    fn fill(trade: &str, size: &str, price: &str, time_ms: u64) -> StrategyFill {
        StrategyFill {
            coin: "BTC".into(),
            side: Side::Bid,
            size: n(size),
            price: n(price),
            cloid: C.into(),
            order_id: "77".into(),
            trade_id: trade.into(),
            time_ms,
            fee: None,
        }
    }

    fn refusal(by: &str, reason: &str) -> Refusal {
        Refusal {
            cloid: Some(C.into()),
            by: by.into(),
            reason: reason.into(),
            at_ms: 9,
        }
    }

    /// A deployment with the algo account `acct_s2` (halted), the shared
    /// `acct` named for `desk` and for `mcp` with different limits, and the
    /// shared `acct_s3` named for nobody. Every figure is synthetic.
    fn where_clients_trade(desk_instrument_usd: Option<&str>) -> (tempfile::TempDir, Shared) {
        use galata_wire::shared::{ClientTable, Written};
        let table = |order: &str, instrument: Option<&str>, per_minute| ClientTable {
            accounts: vec!["acct".into()],
            order_usd: Some(order.into()),
            instrument_usd: instrument.map(str::to_string),
            twap_usd: None,
            price_band_pct: Written::Whole(5),
            orders_per_minute: per_minute,
        };
        let clients = BTreeMap::from([
            ("desk".to_string(), table("1000", desk_instrument_usd, 30)),
            ("mcp".to_string(), table("77", Some("777"), 7)),
        ]);
        let shared = galata_wire::shared::Shared::resolve(
            "hyperliquid",
            &["acct_s2".to_string()],
            &["acct".to_string(), "acct_s3".to_string()],
            &clients,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("exec-hyperliquid.json"),
            json!({"accounts": {
                "acct": {"halted": false},
                "acct_s2": {"halted": true},
            }})
            .to_string(),
        )
        .unwrap();
        let mut markets = crate::Markets::over(dir.path().to_path_buf());
        markets.health.status = dir.path().to_path_buf();
        markets.exec_accounts = BTreeMap::from([(
            "hyperliquid".to_string(),
            std::collections::BTreeSet::from(["acct_s2".to_string()]),
        )]);
        markets.exec_shared = BTreeMap::from([("hyperliquid".to_string(), shared)]);
        (dir, Arc::new(markets))
    }

    async fn stated(response: Response) -> (StatusCode, Value) {
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    fn account<'a>(body: &'a Value, alias: &str) -> &'a Value {
        body["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["alias"] == alias)
            .unwrap_or_else(|| panic!("{alias} is not listed: {body}"))
    }

    #[tokio::test]
    async fn a_granted_client_reads_where_and_within_what_it_may_trade() {
        let (_dir, markets) = where_clients_trade(Some("5000"));
        let (status, body) = stated(accounts(&markets, &Client::named("desk")).unwrap()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["client"], "desk");
        assert_eq!(body["accounts"].as_array().unwrap().len(), 3);

        // Shared, named for it, not halted, with its four limits.
        let acct = account(&body, "acct");
        assert_eq!(acct["venue"], "hyperliquid");
        assert_eq!(acct["kind"], "shared");
        assert_eq!(acct["named"], true);
        assert_eq!(acct["halted"], false);
        let limits = &acct["limits"];
        let figure = |name: &str| n(limits[name].as_str().unwrap());
        assert_eq!(figure("order_usd"), n("1000"));
        assert_eq!(figure("instrument_usd"), n("5000"));
        assert_eq!(figure("price_band_pct"), n("5"));
        assert_eq!(limits["orders_per_minute"], 30);
        assert_eq!(limits["missing"], json!([]));

        // Shared and not named for it: no limits.
        let s3 = account(&body, "acct_s3");
        assert_eq!(
            (&s3["kind"], &s3["named"]),
            (&json!("shared"), &json!(false))
        );
        assert!(s3.get("limits").is_none(), "{s3}");
        // No report of it: unknown, never "not halted".
        assert_eq!(s3["halted"], Value::Null);

        // An algo account, halted, and never named for a client.
        let s2 = account(&body, "acct_s2");
        assert_eq!((&s2["kind"], &s2["named"]), (&json!("algo"), &json!(false)));
        assert_eq!(s2["halted"], true);
        assert!(s2.get("limits").is_none(), "{s2}");

        // The limits it states are the ones an order is refused by.
        let rules = markets.client_rules("hyperliquid", "acct", "desk").unwrap();
        assert_eq!(rules.limits.order_usd, Some(figure("order_usd")));
        assert_eq!(rules.limits.instrument_usd, Some(figure("instrument_usd")));
        assert_eq!(rules.price_band_pct, figure("price_band_pct"));
    }

    #[tokio::test]
    async fn the_guard_on_an_account_and_an_account_whose_guard_reports_nothing() {
        // shared-account-orders: "The guard on an account".
        let (dir, markets) = where_clients_trade(Some("5000"));
        let (_, body) = stated(accounts(&markets, &Client::named("desk")).unwrap()).await;
        assert_eq!(
            account(&body, "acct")["guard"],
            Value::Null,
            "no guard report: not stated"
        );
        std::fs::write(
            dir.path().join("exec-guard-hyperliquid.json"),
            json!({"venue": "hyperliquid", "checked_ms": 60_000, "stale": false,
                   "last_cancelled": null})
            .to_string(),
        )
        .unwrap();
        let (_, body) = stated(accounts(&markets, &Client::named("desk")).unwrap()).await;
        let guard = &account(&body, "acct_s2")["guard"];
        assert_eq!(guard["checked_ms"], 60_000);
        assert_eq!(
            guard["last_cancelled"],
            Value::Null,
            "never cancelled there"
        );
        // A cancel: when, and how many.
        std::fs::write(
            dir.path().join("exec-guard-hyperliquid.json"),
            json!({"venue": "hyperliquid", "checked_ms": 90_000, "stale": true,
                   "last_cancelled": [85_000, 2]})
            .to_string(),
        )
        .unwrap();
        let (_, body) = stated(accounts(&markets, &Client::named("desk")).unwrap()).await;
        assert_eq!(
            account(&body, "acct")["guard"]["last_cancelled"],
            json!({"at_ms": 85_000, "orders": 2})
        );
    }

    #[tokio::test]
    async fn a_limit_not_stated_is_named_as_missing() {
        let (_dir, markets) = where_clients_trade(None);
        let (_, body) = stated(accounts(&markets, &Client::named("desk")).unwrap()).await;
        let limits = &account(&body, "acct")["limits"];
        assert_eq!(limits["instrument_usd"], Value::Null);
        assert_eq!(limits["missing"], json!(["instrument_usd"]));
    }

    #[tokio::test]
    async fn each_client_is_told_its_own_limits_and_nobody_elses() {
        let (_dir, markets) = where_clients_trade(Some("5000"));
        let (_, desk) = stated(accounts(&markets, &Client::named("desk")).unwrap()).await;
        let (_, mcp) = stated(accounts(&markets, &Client::named("mcp")).unwrap()).await;
        // mcp's figures are 77, 777 and 7; none is in the desk's answer.
        let desk = desk.to_string();
        assert!(!desk.contains("77"), "{desk}");
        assert!(!desk.contains("mcp"), "{desk}");
        assert_eq!(mcp["client"], "mcp");
        assert_eq!(account(&mcp, "acct")["limits"]["orders_per_minute"], 7);
        assert!(!mcp.to_string().contains("5000"), "{mcp}");
    }

    #[tokio::test]
    async fn a_client_not_granted_real_orders_is_refused() {
        let (_dir, markets) = where_clients_trade(Some("5000"));
        for other in ["watcher", "controlboard", "operator", "risk", "algo:a1"] {
            let refused = accounts(&markets, &Client::named(other)).unwrap_err();
            assert_eq!(refused.status(), StatusCode::FORBIDDEN, "{other}");
        }
    }

    #[test]
    fn the_band_refuses_a_price_through_the_mid_and_never_one_behind_it() {
        let (mid, pct) = (n("100"), n("5"));
        // A buy at 106 is more than 5% above 100.
        let why = banded(Side::Bid, n("106"), mid, pct).unwrap_err();
        assert!(why.contains("price_band"), "{why}");
        assert!(
            why.contains("5%") && why.contains("above the mid of 100"),
            "{why}"
        );
        // Inside the band, at its edge, and far behind the mid.
        for price in ["104", "105", "50"] {
            assert!(banded(Side::Bid, n(price), mid, pct).is_ok(), "{price}");
        }
        // A sell mirrors it.
        let why = banded(Side::Ask, n("94"), mid, pct).unwrap_err();
        assert!(
            why.contains("a sell at 94") && why.contains("below"),
            "{why}"
        );
        for price in ["96", "95", "500"] {
            assert!(banded(Side::Ask, n(price), mid, pct).is_ok(), "{price}");
        }
        // A band stated to a fraction.
        assert!(banded(Side::Bid, n("102.6"), mid, n("2.5")).is_err());
        assert!(banded(Side::Bid, n("102.5"), mid, n("2.5")).is_ok());
    }

    #[test]
    fn the_rate_takes_so_many_in_a_minute_and_then_the_next_minutes() {
        let rates = Rates::default();
        for i in 0..3 {
            assert!(rates.admit("mcp", 1_000 + i, 3));
        }
        assert!(!rates.admit("mcp", 2_000, 3), "one more than the rate");
        // Each client has a count of its own.
        assert!(rates.admit("other", 2_000, 3));
        // A minute after the first, one is taken again.
        assert!(rates.admit("mcp", 1_000 + MINUTE_MICROS, 3));
        assert!(!rates.admit("mcp", 1_000 + MINUTE_MICROS, 3));
    }

    #[test]
    fn an_order_is_a_limit_a_take_profit_a_stop_loss_or_a_twap_and_no_other() {
        assert_eq!(kind_of(None).unwrap(), Kind::Limit);
        assert_eq!(kind_of(Some("limit")).unwrap(), Kind::Limit);
        assert_eq!(
            kind_of(Some("take_profit")).unwrap(),
            Kind::OnPosition(TriggerKind::TakeProfit)
        );
        assert_eq!(
            kind_of(Some("stop_loss")).unwrap(),
            Kind::OnPosition(TriggerKind::StopLoss)
        );
        assert_eq!(kind_of(Some("twap")).unwrap(), Kind::Twap);
        for other in [
            "market",
            "stop",
            "trigger",
            "stop_limit",
            "TWAP",
            "Stop_Loss",
        ] {
            let refusal = kind_of(Some(other)).unwrap_err();
            assert_eq!(
                refusal.status(),
                StatusCode::UNPROCESSABLE_ENTITY,
                "{other}"
            );
        }
    }

    #[test]
    fn a_twap_size_off_the_instruments_size_step_is_named() {
        let instrument = galata_wire::Instrument {
            lot_size: n("0.001"),
            ..crate::paper::tests::btc()
        };
        assert_eq!(off_the_size_step(&instrument, n("2")), None);
        assert_eq!(off_the_size_step(&instrument, n("0.123")), None);
        let why = off_the_size_step(&instrument, n("0.1234")).unwrap();
        assert!(why.contains("0.1234 is not a multiple"), "{why}");
        assert!(why.contains("size step of 0.001"), "{why}");
        // No step stated: nothing to hold it to.
        let none = galata_wire::Instrument {
            lot_size: n("0"),
            ..crate::paper::tests::btc()
        };
        assert_eq!(off_the_size_step(&none, n("0.1234")), None);
    }

    #[test]
    fn a_trigger_price_off_the_instruments_grid_is_named() {
        let instrument = galata_wire::Instrument {
            tick_size: n("0.1"),
            price_figures: Some(5),
            ..crate::paper::tests::btc()
        };
        assert_eq!(off_the_grid(&instrument, "trigger price", n("95000")), None);
        assert_eq!(
            off_the_grid(&instrument, "trigger price", n("9500.5")),
            None
        );
        let fine = off_the_grid(&instrument, "trigger price", n("95000.05")).unwrap();
        assert!(
            fine.contains("trigger price 95000.05 is off the price grid"),
            "{fine}"
        );
        // Six figures and not a whole number.
        assert!(off_the_grid(&instrument, "stop-loss price", n("95000.5")).is_some());
        assert!(off_the_grid(&instrument, "trigger price", n("0")).is_some());
    }

    #[test]
    fn the_protective_orders_a_cancel_all_leaves_are_counted_from_the_open_set() {
        assert_eq!(protective_in(None), 0);
        let order = |trigger| OpenOrder {
            coin: "BTC".into(),
            side: Side::Ask,
            cloid: C.into(),
            order_id: "1".into(),
            remaining: None,
            price: Some(n("80")),
            trigger,
            twap: false,
        };
        let set = OpenOrders {
            as_of_ms: 1,
            orders: vec![
                order(None),
                order(Some(TriggerKind::StopLoss)),
                order(Some(TriggerKind::TakeProfit)),
            ],
        };
        assert_eq!(protective_in(Some(&set)), 2);
    }

    #[test]
    fn a_client_order_id_is_a_token_and_always_gives_the_same_venue_id() {
        assert_eq!(cloid_of(1, "o-1").unwrap(), C);
        assert_eq!(cloid_of(1, "o-1").unwrap(), cloid_of(1, "o-1").unwrap());
        assert_ne!(cloid_of(1, "o-2").unwrap(), C);
        for bad in ["", "a b", "a/b", "ü", &"x".repeat(65)] {
            assert!(cloid_of(1, bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn an_order_never_seen_is_none_and_one_just_published_is_submitted() {
        let w = Window::default();
        assert_eq!(w.of(C, false), None);
        let seen = w.of(C, true).unwrap();
        assert_eq!(seen.status, "submitted");
        assert!(!seen.closed(), "a cancel of it is still sent");
    }

    #[test]
    fn a_resting_order_is_open_then_filled_by_its_fills() {
        let mut w = Window {
            updates: vec![update("exec", "resting", 10)],
            ..Window::default()
        };
        let seen = w.of(C, false).unwrap();
        assert_eq!(seen.status, "open");
        assert_eq!(seen.order_id.as_deref(), Some("77"));
        assert_eq!(
            (seen.coin.as_deref(), seen.side),
            (Some("BTC"), Some(Side::Bid))
        );
        assert_eq!(seen.filled, Num::ZERO);
        assert_eq!(seen.average_price, None);
        assert!(!seen.closed());

        // Half fills: still open, with what filled and at what average.
        w.fills.push(fill("t1", "1", "100", 20));
        let seen = w.of(C, false).unwrap();
        assert_eq!(seen.status, "open");
        assert_eq!(seen.filled, n("1"));
        assert_eq!(seen.average_price, Some(n("100")));

        // The rest fills at another price: filled, by its fills alone.
        w.fills.push(fill("t2", "1", "102", 30));
        let seen = w.of(C, false).unwrap();
        assert_eq!(seen.status, "filled");
        assert_eq!(seen.filled, n("2"));
        assert_eq!(seen.average_price, Some(n("101")));
        assert_eq!(seen.updated_ms, Some(30));
        assert!(seen.closed());
    }

    #[test]
    fn the_venues_own_word_closes_an_order() {
        for (word, status) in [
            ("canceled", "cancelled"),
            ("marginCanceled", "cancelled"),
            ("reduceOnlyCanceled", "cancelled"),
            ("rejected", "rejected"),
            ("filled", "filled"),
        ] {
            let w = Window {
                updates: vec![update("exec", "resting", 10), update("venue", word, 20)],
                ..Window::default()
            };
            let seen = w.of(C, false).unwrap();
            assert_eq!(seen.status, status, "{word}");
            assert!(seen.closed(), "{word}");
        }
        // A word nobody knows is passed on, and is not read as closed.
        let w = Window {
            updates: vec![update("venue", "somethingNew", 20)],
            ..Window::default()
        };
        let seen = w.of(C, false).unwrap();
        assert_eq!(seen.status, "somethingNew");
        assert!(!seen.closed());
        // galata-exec's own cancel closes it too.
        let w = Window {
            updates: vec![
                update("exec", "resting", 10),
                update("exec", "cancelled", 20),
            ],
            ..Window::default()
        };
        assert_eq!(w.of(C, false).unwrap().status, "cancelled");
    }

    #[test]
    fn capability_and_unknown_response_contract() {
        assert_eq!(capabilities("hyperliquid", false)["twap"], "unsupported");
        assert_eq!(capabilities("hyperliquid", true)["twap"], "native");
        assert_eq!(
            capabilities("derive-xyz", true)["protection"],
            "unsupported"
        );
        let w = Window {
            updates: vec![update("exec", "unknown", 1)],
            ..Window::default()
        };
        let seen = w.of(C, false).unwrap();
        assert!(!seen.closed());
        let j = seen.json("desk", None, C);
        assert_eq!(j["status"], "unknown");
        assert_eq!(j["execution"]["owner"], "desk");
        assert_eq!(j["execution"]["lifecycle"], "unknown");
        assert_eq!(j["execution"]["mode"], "native");
        let cases: Vec<Value> =
            serde_json::from_str(include_str!("../tests/order-reports.json")).unwrap();
        let mut seen = seen;
        for case in cases.iter().filter(|c| c.get("execution").is_some()) {
            seen.status = case["status"].as_str().unwrap().into();
            seen.filled = if seen.status == "open" {
                n("0.25")
            } else {
                Num::ZERO
            };
            let out = seen.json("desk", Some("test-id"), C);
            for key in ["execution", "status", "client_order_id"] {
                assert_eq!(out[key], case[key]);
            }
        }
    }

    #[test]
    fn an_order_refused_states_who_refused_it_and_why() {
        // Refused by the venue: sent, and never placed.
        let w = Window {
            refusals: vec![refusal("venue", "Insufficient margin to place order.")],
            ..Window::default()
        };
        let seen = w.of(C, false).unwrap();
        assert_eq!(seen.status, "refused");
        assert!(seen.closed());
        let shown = seen.json("mcp", Some("o-1"), C);
        assert_eq!(shown["refused_by"], "venue");
        assert_eq!(shown["reason"], "Insufficient margin to place order.");
        assert_eq!(shown["client_order_id"], "o-1");
        assert_eq!(shown["filled"], "0");
        // Refused by galata-exec before it was signed.
        let w = Window {
            refusals: vec![refusal("exec", "the order is worth more than order_usd")],
            ..Window::default()
        };
        let shown = w.of(C, false).unwrap().json("mcp", Some("o-1"), C);
        assert_eq!(shown["status"], "refused");
        assert_eq!(shown["refused_by"], "exec");
        assert!(shown["reason"].as_str().unwrap().contains("order_usd"));
    }

    #[test]
    fn a_refused_amendment_does_not_make_a_resting_order_refused() {
        let w = Window {
            updates: vec![update("exec", "resting", 10)],
            refusals: vec![refusal("exec", "the order is worth more than order_usd")],
            ..Window::default()
        };
        let seen = w.of(C, false).unwrap();
        assert_eq!(seen.status, "open", "the order stands");
        let shown = seen.json("mcp", Some("o-1"), C);
        assert_eq!(shown["refused_by"], Value::Null);
        assert_eq!(shown["last_refusal"]["by"], "exec");
    }

    #[test]
    fn the_open_set_states_what_is_left_and_an_amendment_the_new_terms() {
        let mut amended = update("exec", "amended", 30);
        amended.price = Some(n("101"));
        amended.size = Some(n("3"));
        amended.reduce_only = true;
        let w = Window {
            updates: vec![update("exec", "resting", 10), amended],
            open: Some(OpenOrders {
                as_of_ms: 40,
                orders: vec![OpenOrder {
                    coin: "BTC".into(),
                    side: Side::Bid,
                    cloid: C.into(),
                    order_id: "78".into(),
                    remaining: Some(n("2.5")),
                    price: Some(n("101")),
                    trigger: None,
                    twap: false,
                }],
            }),
            ..Window::default()
        };
        let seen = w.of(C, false).unwrap();
        assert_eq!(seen.status, "open");
        assert_eq!(seen.size, Some(n("3")));
        assert_eq!(seen.price, Some(n("101")));
        assert_eq!(seen.remaining, Some(n("2.5")));
        assert_eq!(
            seen.order_id.as_deref(),
            Some("78"),
            "the venue's newest id"
        );
        assert!(seen.reduce_only, "what it was last sent with");
    }

    #[test]
    fn another_orders_messages_say_nothing_of_this_one() {
        let mut other = update("exec", "resting", 10);
        other.cloid = "0x67630001000000000000000000000000".into();
        let w = Window {
            updates: vec![other],
            ..Window::default()
        };
        assert_eq!(w.of(C, false), None);
    }
}
