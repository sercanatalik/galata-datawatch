//! **galata-exec on the bus** (`execution-gateway`, tasks 6.5 and 6.7).
//!
//! ```text
//!   EXEC_ORDERS  exec.orders.<venue>.<alias>   one durable consumer per account; each
//!                                              command executed, then acknowledged
//!   KV_EXEC      <venue>.<alias>               each account's halt, read before any
//!                                              order is taken, then followed
//!   KV_ALGOS     <name>                        each strategy's algo number
//! ```
//!
//! A command is acknowledged once executed. One the broker hands again, after
//! a crash between the send and the acknowledgement, is checked with the
//! venue before anything is sent ([`Exec::handle`]).
//!
//! **A shared account** (`add-exec-shared-accounts`) is served beside the
//! algo accounts, by the same loop. Its window is not rebuilt from history:
//! the venue's positions are recorded at start and every fill since is added
//! to them. What became of a client's orders is published under the client's
//! reserved name:
//!
//! ```text
//!   STRATEGY_WINDOW  strategies.<venue>.<alias>.client-<name>.order_updates
//!                                                            .fills
//!                                                            .open_orders
//!                                                            .refusals
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use async_nats::jetstream::consumer::{DeliverPolicy, pull::OrderedConfig};
use async_nats::jetstream::{self, consumer::AckPolicy, consumer::pull, kv};
use futures_util::StreamExt;
use galata_broker::streams::{
    ACCOUNT_STREAM, ALGOS_BUCKET, EXEC_BUCKET, EXEC_ORDER_STREAM, EXEC_TWAPS_BUCKET,
    exec_orders_subject, strategy_subject,
};
use galata_broker::{GALATA_EXEC, GALATA_EXEC_INBOX};
use galata_wire::client_id::{self, ClientId};
use galata_wire::exec::checks;
use galata_wire::exec::window::{OpenOrder, OpenOrders, OrderUpdate, Positions, StrategyFill};
use galata_wire::exec::{Command, Message, TriggerKind};
use galata_wire::{Event, Kind, Side};
use rust_decimal::Decimal;
use serde_json::Value;

use crate::accounts::{self, StartRefusal};
use crate::exec::{Assets, Exec, Outcome};
use crate::run::{exec_status, write_status};
use crate::sign::Address;
use crate::venue::{Venue, now_ms};
use crate::window::{
    ASKS_A_TICK, FillIn, Owner, Window, account_fill, baseline, rebuild, strategy_by_number,
};

/// How often galata-exec says it is alive.
pub const HEARTBEAT: Duration = Duration::from_secs(5);

/// How often a set venue deadline is renewed.
pub const DEADLINE_RENEW: Duration = Duration::from_secs(20);

/// How often a refused venue deadline, the wallet and the margins are asked again.
pub const DAILY: Duration = Duration::from_secs(86_400);

/// How soon the daily check is made again when the venue did not answer the
/// wallet's question. Its first ask comes at start, when the venue budget is
/// often spent, and a refused ask used to leave the wallet unread for a day
/// (`bound-exec-venue-waits`).
pub const WALLET_RETRY: Duration = Duration::from_secs(300);

/// When the daily check is next made after asking the wallet: `None` keeps
/// the day's period; a question the venue did not answer is asked again
/// after [`WALLET_RETRY`]. An expired or unapproved wallet is not retried:
/// it ends galata-exec.
fn wallet_retry<T>(read: &Result<T, StartRefusal>) -> Option<Duration> {
    match read {
        Ok(_) | Err(StartRefusal::Expired(_)) | Err(StartRefusal::NotApproved) => None,
        Err(_) => Some(WALLET_RETRY),
    }
}

/// How far before the rebuild the account window is replayed from.
pub const REPLAY_BEFORE_MS: u64 = 5 * 60_000;

/// The account window's kinds galata-exec reads.
pub const ACCOUNT_KINDS: [&str; 4] = ["fills", "order_updates", "orders", "positions"];

/// Publish one message to the strategy window, acknowledged; a failure is
/// logged, and the next complete set repairs it.
pub(crate) async fn send<T: serde::Serialize>(js: &jetstream::Context, subject: String, value: &T) {
    let payload = serde_json::to_vec(value).expect("serialises");
    let stored = async { js.publish(subject.clone(), payload.into()).await?.await };
    if let Err(e) = stored.await {
        tracing::warn!(subject, error = %e, "the strategy window was not published");
    }
}

/// **A TWAP's word to its client** (`twap-orders`): `running`, `finished`
/// or `cancelled`, with its total size and length; `order_id` is its TWAP id.
pub(crate) fn twap_update(
    t: &crate::exec::Twap,
    status: &str,
    reason: Option<String>,
) -> OrderUpdate {
    t.update(status, reason, now_ms())
}

/// **A client's complete open set on `alias`**: its resting orders as the
/// ledger last stated them, and its running TWAPs (design D9).
pub(crate) fn client_open<V: Venue>(exec: &mut Exec<V>, alias: &str, name: &str) -> Vec<OpenOrder> {
    let mut orders: Vec<OpenOrder> = exec
        .book_mut(alias)
        .open_orders
        .get(name)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|o| !o.twap)
        .collect();
    orders.extend(
        exec.twaps_on(alias)
            .into_iter()
            .filter(|t| client_id::window_name(&t.client) == name)
            .map(crate::exec::Twap::open_order),
    );
    orders
}

/// **What became of galata's TWAPs since last asked** (`twap-orders`): each
/// one started is recorded and told to its client, each one ended is told,
/// and each client concerned is sent its open set with its running TWAPs.
pub(crate) async fn publish_twaps<V: Venue>(
    js: &jetstream::Context,
    exec: &mut Exec<V>,
    venue: &str,
    records: Option<&kv::Store>,
) {
    let started = exec.take_started_twaps();
    let ended = exec.take_ended_twaps();
    let mut touched: BTreeSet<(String, String)> = BTreeSet::new();
    for t in &started {
        let record = galata_wire::exec::TwapRecord {
            venue: galata_wire::Venue::new(venue).expect("a venue galata-exec serves"),
            alias: galata_wire::Account::new(&t.alias).expect("an account galata-exec serves"),
            twap_id: t.twap_id,
            client: t.client.clone(),
            cloid: t.cloid.clone(),
            strategy: t.strategy.clone(),
            ticker: t.ticker.clone(),
            dex: t.dex.clone(),
            recorded_micros: i64::try_from(now_ms())
                .unwrap_or(i64::MAX)
                .saturating_mul(1000),
        };
        let kept = match records {
            Some(kv) => kv
                .put(
                    record.key(),
                    serde_json::to_vec(&record).expect("serialises").into(),
                )
                .await
                .map(|_| ())
                .map_err(|e| e.to_string()),
            None => Err("the TWAP records are not open".into()),
        };
        if let Err(e) = kept {
            // A halt or the guard then takes it as one placed by hand, until
            // its length has passed: said loudly.
            tracing::error!(alias = t.alias, twap_id = t.twap_id, error = %e, "a TWAP was not recorded");
            exec.fail(format!(
                "{}: TWAP {} was not recorded: {e}",
                t.alias, t.twap_id
            ));
        }
        let name = client_id::window_name(&t.client);
        send(
            js,
            strategy_subject(venue, &t.alias, &name, "order_updates"),
            &twap_update(t, "running", None),
        )
        .await;
        touched.insert((t.alias.clone(), name));
    }
    for (t, why) in &ended {
        let (status, reason) = if why == "finished" {
            ("finished", None)
        } else {
            ("cancelled", Some(why.clone()))
        };
        let name = client_id::window_name(&t.client);
        send(
            js,
            strategy_subject(venue, &t.alias, &name, "order_updates"),
            &twap_update(t, status, reason),
        )
        .await;
        touched.insert((t.alias.clone(), name));
    }
    for (alias, name) in touched {
        let set = OpenOrders {
            as_of_ms: now_ms(),
            orders: client_open(exec, &alias, &name),
        };
        send(
            js,
            strategy_subject(venue, &alias, &name, "open_orders"),
            &set,
        )
        .await;
    }
}

/// **Take back the TWAPs galata started on `alias` before this run**
/// (design D10): each one its record names whose placement the order stream
/// still holds and whose length has not passed, with what the venue says
/// its slices filled. The record holds no size: the placement does. A start
/// cancel never touches a TWAP, so these run on whatever galata-exec did.
pub(crate) async fn retake_twaps<V: Venue>(
    js: &jetstream::Context,
    exec: &mut Exec<V>,
    venue: &V,
    venue_name: &str,
    alias: &str,
    records: Option<&kv::Store>,
) {
    let Some(kv) = records else { return };
    let recorded = match twap_records_of(kv, venue_name, alias).await {
        Ok(recorded) => recorded,
        Err(why) => {
            exec.fail(format!(
                "{alias}: the TWAP records could not be read: {why}"
            ));
            return;
        }
    };
    if recorded.is_empty() {
        return;
    }
    let placed = match twap_placements(js, venue_name, alias).await {
        Ok(placed) => placed,
        Err(why) => {
            exec.fail(format!(
                "{alias}: the TWAP placements could not be read: {why}"
            ));
            return;
        }
    };
    // What each TWAP's slices filled, by its TWAP id, as the venue says.
    let mut filled: BTreeMap<u64, Vec<(String, Decimal)>> = BTreeMap::new();
    if let Some(sub) = exec.sub_of(alias) {
        match venue
            .info(serde_json::json!({"type": "userTwapSliceFills", "user": sub.text()}))
            .await
        {
            Ok(fills) => {
                for row in fills.as_array().into_iter().flatten() {
                    let size = row["fill"]["sz"]
                        .as_str()
                        .and_then(|s| s.parse::<Decimal>().ok());
                    let trade = match &row["fill"]["tid"] {
                        serde_json::Value::String(t) => Some(t.clone()),
                        serde_json::Value::Number(t) => Some(t.to_string()),
                        _ => None,
                    };
                    if let (Some(id), Some(size), Some(trade)) =
                        (row["twapId"].as_u64(), size, trade)
                    {
                        filled.entry(id).or_default().push((trade, size));
                    }
                }
            }
            Err(e) => tracing::warn!(alias, error = %e, "the TWAP slice fills could not be read"),
        }
    }
    let now = now_ms();
    for record in recorded {
        let Some((t, received_micros)) = placed.get(&record.cloid) else {
            tracing::warn!(
                alias,
                twap_id = record.twap_id,
                "a recorded TWAP's placement is no longer held: taken as ended"
            );
            continue;
        };
        let mut twap = crate::exec::Twap {
            alias: alias.to_string(),
            twap_id: record.twap_id,
            cloid: record.cloid.clone(),
            client: record.client.clone(),
            strategy: record.strategy.clone(),
            ticker: t.ticker.clone(),
            dex: t.dex.clone(),
            coin: Assets::coin(t.ticker.as_str(), t.dex.as_deref()),
            side: t.side,
            size: t.size,
            filled: Decimal::ZERO,
            counted: BTreeSet::new(),
            minutes: t.minutes,
            started_ms: u64::try_from(received_micros / 1000).unwrap_or(0),
        };
        for (trade, size) in filled.remove(&record.twap_id).unwrap_or_default() {
            twap.slice(&trade, size);
        }
        if twap.ends_ms() <= now || twap.filled >= twap.size {
            continue;
        }
        tracing::info!(
            alias,
            twap_id = twap.twap_id,
            "a running TWAP is taken back"
        );
        exec.adopt_twap(twap);
    }
}

/// **Every TWAP record of `alias`**, read from the bucket.
pub(crate) async fn twap_records_of(
    kv: &kv::Store,
    venue: &str,
    alias: &str,
) -> Result<Vec<galata_wire::exec::TwapRecord>, String> {
    let prefix = format!("{venue}.{alias}.");
    let mut keys = kv.keys().await.map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    while let Some(key) = keys.next().await {
        let key = key.map_err(|e| e.to_string())?;
        if !key.starts_with(&prefix) {
            continue;
        }
        if let Some(value) = kv.get(&key).await.map_err(|e| e.to_string())?
            && let Ok(record) = serde_json::from_slice(&value)
        {
            out.push(record);
        }
    }
    Ok(out)
}

/// **Every TWAP placement the order stream still holds for `alias`**, by
/// client id, with when galata-markets received it.
pub(crate) async fn twap_placements(
    js: &jetstream::Context,
    venue: &str,
    alias: &str,
) -> Result<BTreeMap<String, (galata_wire::exec::PlaceTwap, i64)>, String> {
    let consumer = js
        .get_stream(EXEC_ORDER_STREAM)
        .await
        .map_err(|e| e.to_string())?
        .create_consumer(OrderedConfig {
            filter_subject: exec_orders_subject(venue, alias),
            deliver_policy: DeliverPolicy::All,
            ..Default::default()
        })
        .await
        .map_err(|e| e.to_string())?;
    let mut pending = consumer.cached_info().num_pending;
    let mut out = BTreeMap::new();
    if pending == 0 {
        return Ok(out);
    }
    let mut messages = consumer.messages().await.map_err(|e| e.to_string())?;
    while pending > 0 {
        let Some(message) = messages.next().await else {
            break;
        };
        let message = message.map_err(|e| e.to_string())?;
        if let Ok(m) = serde_json::from_slice::<Message>(&message.payload)
            && let Command::PlaceTwap(t) = m.command
        {
            out.insert(t.cloid.clone(), (t, m.received_micros));
        }
        pending = message.info().map(|i| i.pending).unwrap_or(0);
    }
    Ok(out)
}

/// A strategy's complete set of positions.
pub(crate) async fn publish_positions(
    js: &jetstream::Context,
    venue: &str,
    alias: &str,
    strategy: &str,
    window: &Window,
) {
    let set = Positions {
        as_of_ms: now_ms(),
        positions: window.positions(strategy),
        resynced: window.resynced(strategy),
    };
    send(
        js,
        strategy_subject(venue, alias, strategy, "positions"),
        &set,
    )
    .await;
}

/// **Publish again what changed by other than a fill just published**: each
/// strategy the window resynced or moved a fill out of
/// (`resync-algo-to-venue`), and `also`, each once: its complete positions,
/// naming what was resynced, and the view its commands are checked against.
async fn publish_changed<V: Venue>(
    js: &jetstream::Context,
    exec: &mut Exec<V>,
    venue: &str,
    alias: &str,
    window: &mut Window,
    also: Option<&str>,
) {
    let mut changed = window.take_changed();
    changed.extend(also.map(str::to_string));
    for strategy in changed {
        publish_positions(js, venue, alias, &strategy, window).await;
        keep_positions(exec, alias, &strategy, window);
    }
}

/// How long one turn of the loop may take before a heartbeat the order
/// reader then reports missed is put down to the loop, not the broker.
pub const HELD_LONG: Duration = Duration::from_secs(20);

/// For how long after such a turn a missed heartbeat is still the loop's.
pub const HELD_EXCUSES: Duration = Duration::from_secs(35);

/// The missed heartbeats that end galata-exec, and the span they fall in.
pub const MISSED_MOST: usize = 3;
/// See [`MISSED_MOST`].
pub const MISSED_WITHIN: Duration = Duration::from_secs(150);

/// **Whose a missed heartbeat is** (`execution-gateway`, "A turn that held
/// the loop does not end it"). The order reader reports one whenever it is
/// not polled for 30 s, and a turn of the loop that waits that long on the
/// venue, on its metered budget most of all, is such a time: the broker was
/// there throughout. Until 2026-12-12 every one ended galata-exec, which then
/// spent its budget again at the next start and ended the same way a minute
/// later, for hours. One is the broker's only where the loop was not held;
/// [`MISSED_MOST`] of those within [`MISSED_WITHIN`] end galata-exec, as one
/// did before, so that a reader the broker has really left is made again.
#[derive(Debug)]
pub struct Polled {
    top: std::time::Instant,
    held_until: Option<std::time::Instant>,
    missed: Vec<std::time::Instant>,
}

/// What a missed heartbeat is taken for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Missed {
    /// The loop was held: nothing is wrong with the reader.
    Held,
    /// The broker's, and fewer than end galata-exec: this many so far.
    Counted(usize),
    /// The broker's, and one too many.
    Ended,
}

impl Polled {
    /// A loop about to take its first turn at `now`.
    pub fn new(now: std::time::Instant) -> Polled {
        Polled {
            top: now,
            held_until: None,
            missed: Vec::new(),
        }
    }

    /// The loop is back at its top at `now`: how long the turn before took.
    pub fn back(&mut self, now: std::time::Instant) -> Duration {
        let took = now.saturating_duration_since(self.top);
        if took >= HELD_LONG {
            self.held_until = Some(now);
        }
        self.top = now;
        took
    }

    /// A command arrived: the reader is well.
    pub fn taken(&mut self) {
        self.missed.clear();
    }

    /// The reader reported a missed heartbeat at `now`.
    pub fn missed(&mut self, now: std::time::Instant) -> Missed {
        if self
            .held_until
            .is_some_and(|at| now.saturating_duration_since(at) <= HELD_EXCUSES)
        {
            return Missed::Held;
        }
        self.missed
            .retain(|at| now.saturating_duration_since(*at) <= MISSED_WITHIN);
        self.missed.push(now);
        if self.missed.len() >= MISSED_MOST {
            Missed::Ended
        } else {
            Missed::Counted(self.missed.len())
        }
    }
}

/// **One item of the order reader**: a command, or nothing to act on where
/// the reader only missed a heartbeat it can go on from; an error that ends
/// galata-exec otherwise.
pub fn order_read(
    polled: &mut Polled,
    item: Result<jetstream::Message, pull::MessagesError>,
) -> Result<Option<jetstream::Message>, String> {
    match item {
        Ok(message) => {
            polled.taken();
            Ok(Some(message))
        }
        Err(e) if e.kind() == pull::MessagesErrorKind::MissingHeartbeat => {
            match polled.missed(std::time::Instant::now()) {
                Missed::Held => {
                    tracing::warn!(
                        "the order reader missed a heartbeat while the loop was held: it goes on"
                    );
                    Ok(None)
                }
                Missed::Counted(n) => {
                    tracing::warn!(n, "the order reader missed a heartbeat: it goes on");
                    Ok(None)
                }
                Missed::Ended => Err(format!("the order stream ended: {e}")),
            }
        }
        Err(e) => Err(format!("the order stream ended: {e}")),
    }
}

/// How long the venue is given to say whose an order is: the account loop
/// waits for it, and the guard watches the loop's heartbeat.
pub const ASK_TIMEOUT: Duration = Duration::from_secs(2);

/// How often the loop looks for undetermined fills due to be asked for.
pub const ASK_EVERY: Duration = Duration::from_secs(1);

/// **Whose an order is, as the venue states it**, asked before a fill is
/// called no algo's (`reattribute-unanswered-algo-fills`). Only a statement
/// of the order is an answer: a failed read, one that outlasts
/// [`ASK_TIMEOUT`], and an order the venue does not know yet are all
/// [`Owner::Unanswered`], never "a hand order". Until 2026-12-09 they read
/// the same, and an algo's own fill was kept from it for good.
async fn owner_from_venue<V: Venue>(venue: &V, sub: Address, order_id: &str) -> Owner {
    let Ok(oid) = order_id.parse::<u64>() else {
        return Owner::Unanswered;
    };
    let ask =
        venue.info(serde_json::json!({"type": "orderStatus", "user": sub.text(), "oid": oid}));
    let Ok(Ok(status)) = tokio::time::timeout(ASK_TIMEOUT, ask).await else {
        return Owner::Unanswered;
    };
    let order = &status["order"]["order"];
    if status["status"] != "order" || !order.is_object() {
        return Owner::Unanswered;
    }
    match order["cloid"].as_str() {
        Some(cloid) => Owner::Cloid(cloid.to_string()),
        None => Owner::Hand,
    }
}

/// **Take an algo account's fill from the account window**: by the client
/// id its order is known by, else by the venue's word, asked once per order.
/// Where the venue does not answer the fill is undetermined
/// ([`Window::take_unanswered`]) and [`ask_again`] asks later.
pub(crate) async fn take_account_fill<V: Venue>(
    venue: &V,
    sub: Address,
    window: &mut Window,
    mut fill: FillIn,
    strategy_of: impl Fn(&str) -> Option<String>,
) -> Option<(Option<String>, StrategyFill)> {
    if window.cloid_of(&fill.order_id).is_some() {
        return window.take(fill, strategy_of);
    }
    if window.is_undetermined(&fill.order_id) {
        // Already being asked for: its fills wait together.
        return window.take_unanswered(fill, strategy_of);
    }
    match owner_from_venue(venue, sub, &fill.order_id).await {
        Owner::Cloid(cloid) => {
            fill.cloid = Some(cloid);
            window.take(fill, strategy_of)
        }
        Owner::Hand => window.take(fill, strategy_of),
        Owner::Unanswered => {
            tracing::warn!(
                order_id = fill.order_id,
                "the venue did not say whose the order is: its fill is undetermined"
            );
            window.take_unanswered(fill, strategy_of)
        }
    }
}

/// **Ask the venue again** for the orders of `window`'s undetermined fills
/// that are due, at most `most` of them, after giving up on those the venue
/// has been silent on for too long. Each strategy with the fills that moved
/// to it, and how many asks were made.
#[cfg(test)]
async fn ask_again<V: Venue>(
    venue: &V,
    sub: Address,
    alias: &str,
    window: &mut Window,
    strategy_of: impl Fn(&str) -> Option<String>,
    now_ms: u64,
    most: usize,
) -> (Vec<(String, Vec<StrategyFill>)>, usize) {
    let mut round = crate::round::Round::start();
    ask_again_in(
        venue,
        sub,
        alias,
        window,
        strategy_of,
        now_ms,
        most,
        &mut round,
    )
    .await
}

/// [`ask_again`], each ask made through `round` (`execution-gateway`, "A
/// routine read is abandoned when the venue is slow to answer"). An ask the
/// venue does not answer in time is taken as unanswered, asked again later,
/// and ends the asks; one asked with the round spent is not made. Only each
/// single ask is cut short, never the loop around it, so a fill already
/// moved to its algo is always returned.
#[allow(clippy::too_many_arguments)]
async fn ask_again_in<V: Venue>(
    venue: &V,
    sub: Address,
    alias: &str,
    window: &mut Window,
    strategy_of: impl Fn(&str) -> Option<String>,
    now_ms: u64,
    most: usize,
    round: &mut crate::round::Round,
) -> (Vec<(String, Vec<StrategyFill>)>, usize) {
    use crate::round::Read;
    for order_id in window.expire(now_ms) {
        tracing::warn!(
            alias,
            order_id,
            "the venue never said whose the order is: its fills are no algo's"
        );
    }
    let mut moved = Vec::new();
    let mut asked = 0;
    for order_id in window.due(now_ms).into_iter().take(most) {
        let owner = match round
            .read(async {
                Ok::<_, std::convert::Infallible>(owner_from_venue(venue, sub, &order_id).await)
            })
            .await
        {
            Read::Answered(owner) => owner,
            Read::Spent => break,
            Read::Abandoned | Read::Failed(_) => {
                asked += 1;
                crate::exec::abandoned_note::<(), ()>(&Read::Abandoned, "ask again", alias);
                window.asked(&order_id, now_ms);
                break;
            }
        };
        asked += 1;
        match owner {
            Owner::Cloid(cloid) => {
                tracing::info!(
                    alias,
                    order_id,
                    "asked again: the venue names its client id"
                );
                moved.extend(window.settle(&order_id, &cloid, &strategy_of));
            }
            Owner::Hand => {
                tracing::info!(alias, order_id, "asked again: a hand order");
                window.settle_hand(&order_id);
            }
            Owner::Unanswered => {
                tracing::info!(alias, order_id, "asked again: the venue did not answer");
                window.asked(&order_id, now_ms);
            }
        }
    }
    (moved, asked)
}

/// **The daily wallet check, through a round** (`execution-gateway`, "A
/// routine read is abandoned when the venue is slow to answer"). An
/// abandoned check is taken as the venue not answering, so it is asked again
/// shortly ([`wallet_retry`]) and never ends galata-exec. Returns the check
/// and how many reads were abandoned.
async fn wallet_in<V: Venue>(
    venue: &V,
    wallet: &WalletCheck,
) -> (Result<accounts::Wallet, StartRefusal>, u64) {
    let mut round = crate::round::Round::start();
    let read = match round
        .read(accounts::wallet(
            venue,
            wallet.master,
            wallet.agent,
            now_ms(),
            wallet.warn_days,
        ))
        .await
    {
        crate::round::Read::Answered(w) => Ok(w),
        crate::round::Read::Failed(e) => Err(e),
        other => {
            crate::exec::abandoned_note(&other, "wallet check", "wallet");
            Err(StartRefusal::Unasked(crate::venue::VenueError {
                what: "the wallet check".into(),
                why: "abandoned: the venue did not answer in time".into(),
            }))
        }
    };
    (read, round.abandoned())
}

/// **Publish fills that moved to their algo**: each fill, then the
/// strategy's complete positions, and the view its commands are checked
/// against. A fill is here once: the window forgets an order as it moves it.
async fn publish_moved<V: Venue>(
    js: &jetstream::Context,
    exec: &mut Exec<V>,
    venue: &str,
    alias: &str,
    window: &Window,
    moved: Vec<(String, Vec<StrategyFill>)>,
) {
    for (strategy, fills) in moved {
        for fill in &fills {
            tracing::warn!(
                alias,
                strategy,
                order_id = fill.order_id,
                trade_id = fill.trade_id,
                "a fill held with the hand's is its algo's: moved to it"
            );
            send(js, strategy_subject(venue, alias, &strategy, "fills"), fill).await;
        }
        publish_positions(js, venue, alias, &strategy, window).await;
        keep_positions(exec, alias, &strategy, window);
    }
}

/// **The name a client order is published under**, by its client id: the
/// reserved name of the client its number names, `None` for an order placed
/// by hand or under a number galata gave no client.
pub fn client_window(cloid: &str) -> Option<String> {
    let id = ClientId::decode(cloid)?;
    client_id::name_of(id.number).map(client_id::window_name)
}

/// When an account frame's event happened, in ms: the venue's time, else
/// when the ledger heard it. Never now: a frame replayed from before a shared
/// account's position was recorded must read as from before it.
fn frame_ms(envelope: &galata_wire::Envelope) -> u64 {
    (envelope.at_micros.unwrap_or(envelope.recv_micros).max(0) / 1_000) as u64
}

/// **Record a shared account's position**, and read its open orders that are
/// a client's: the window, and why it is not rebuilt where the venue could
/// not be asked (`strategy-window`, "A shared account needs no rebuilt
/// history").
async fn record_shared<V: Venue>(
    venue: &V,
    address: Address,
    assets: &Assets,
) -> Result<
    (
        BTreeMap<String, Decimal>,
        u64,
        BTreeMap<String, Vec<OpenOrder>>,
    ),
    String,
> {
    let (held, at_ms) = baseline(venue, address, assets, now_ms()).await?;
    let open = crate::exec::open_orders(venue, address, assets).await?;
    let mut by: BTreeMap<String, Vec<OpenOrder>> = BTreeMap::new();
    for o in &open {
        let Some(cloid) = o["cloid"].as_str() else {
            continue;
        };
        let Some(name) = client_window(cloid) else {
            continue;
        };
        let (Some(coin), Some(oid)) = (o["coin"].as_str(), o["oid"].as_u64()) else {
            continue;
        };
        let side = match o["side"].as_str() {
            Some("A") => Side::Ask,
            _ => Side::Bid,
        };
        // A waiting take-profit or stop-loss is stated as one, at its
        // trigger price, on the venue's own word (`protective-orders`).
        let kind = o["orderType"]
            .as_str()
            .unwrap_or_default()
            .to_ascii_lowercase();
        let trigger = match o["isTrigger"].as_bool() {
            Some(true) if kind.contains("take profit") => Some(TriggerKind::TakeProfit),
            Some(true) if kind.contains("stop") => Some(TriggerKind::StopLoss),
            _ => None,
        };
        let price = match trigger {
            Some(_) => &o["triggerPx"],
            None => &o["limitPx"],
        };
        by.entry(name).or_default().push(OpenOrder {
            coin: coin.to_string(),
            side,
            cloid: cloid.to_string(),
            order_id: oid.to_string(),
            remaining: o["sz"].as_str().and_then(|s| s.parse().ok()),
            price: price.as_str().and_then(|s| s.parse().ok()),
            trigger,
            twap: false,
        });
    }
    Ok((held, at_ms, by))
}

/// How often a shared account's protective orders are read for the report,
/// in minutes: the listing weighs as the plain one does, once per dex, so
/// this is a small part of galata-exec's share of the venue's budget.
pub const PROTECTIVE_EVERY_MINUTES: u64 = 5;

/// What galata-exec did with a client's command, as an order update; `None`
/// where it named no order or was refused, which a refusal states instead.
pub(crate) fn exec_update(command: &Command, outcome: &Outcome) -> Option<OrderUpdate> {
    let word = match outcome {
        Outcome::Sent(word) => word.as_str(),
        Outcome::Failed(_) if matches!(command, Command::Place(_)) => "unknown",
        _ => return None,
    };
    let cloid = command.cloid()?.to_string();
    // A trigger is stated as one, with its kind, so that a later amendment
    // keeps it and a reader tells a waiting stop from a resting limit
    // (`protective-orders`). It is always reduce-only.
    let (status, coin, side, size, price, reduce_only, trigger) = match command {
        Command::Place(p) => (
            word.to_string(),
            Some(Assets::coin(p.ticker.as_str(), p.dex.as_deref())),
            Some(p.side),
            Some(p.size),
            Some(p.price),
            p.reduce_only || p.venue_reduce_only || p.trigger.is_some(),
            p.trigger.as_ref().map(|t| t.kind),
        ),
        Command::Amend {
            ticker,
            dex,
            side,
            price,
            size,
            venue_reduce_only,
            trigger,
            ..
        } => (
            "amended".to_string(),
            Some(Assets::coin(ticker.as_str(), dex.as_deref())),
            Some(*side),
            Some(*size),
            Some(*price),
            *venue_reduce_only || trigger.is_some(),
            *trigger,
        ),
        Command::Cancel { ticker, dex, .. } => (
            "cancelled".to_string(),
            Some(Assets::coin(ticker.as_str(), dex.as_deref())),
            None,
            None,
            None,
            false,
            None,
        ),
        Command::CancelStrategy | Command::CancelStrategyProtective => return None,
        // A TWAP's life is told by galata's record of it, not as an order
        // update (`twap-orders`).
        Command::PlaceTwap(_) | Command::CancelTwap { .. } => return None,
        // An owner's action names its order by the venue's id, and the order
        // may be another client's or the venue's: the account's own order
        // updates tell what became of it (`add-telegram-app`, design D7).
        Command::AmendOid { .. } | Command::CancelOid { .. } => return None,
    };
    Some(OrderUpdate {
        cloid,
        order_id: None,
        by: "exec".into(),
        status,
        coin,
        side,
        size,
        remaining: None,
        price,
        reduce_only,
        twap: false,
        minutes: None,
        at_ms: now_ms(),
        trigger,
        reason: None,
    })
}

/// **The kind of trigger the venue says an order is**, where it says it is
/// one (`protective-orders`): from the venue's own flag and its name for the
/// order type (`Stop Market`, `Take Profit Market`), never from anything
/// galata stored. `None` for a limit order, and for a trigger whose type the
/// venue names in no way known here.
pub fn trigger_of(o: &galata_wire::Order) -> Option<TriggerKind> {
    if o.is_trigger != Some(true) {
        return None;
    }
    let kind = o.order_type.to_ascii_lowercase();
    if kind.contains("take profit") {
        Some(TriggerKind::TakeProfit)
    } else if kind.contains("stop") {
        Some(TriggerKind::StopLoss)
    } else {
        None
    }
}

/// An order's price as the window states it: a trigger's trigger price, a
/// limit order's limit price.
fn stated_price(o: &galata_wire::Order) -> Option<Decimal> {
    match trigger_of(o) {
        Some(_) => o.trigger_price.or(o.limit_price),
        None => o.limit_price,
    }
}

/// **The venue's own word on a client's order `cloid`**, as the strategy
/// window carries it: through a trigger's life that is waiting (`open`),
/// `triggered`, `filled`, or cancelled in the venue's own word for why
/// (`reduceOnlyCanceled`, `marginCanceled`), which is passed through as the
/// status. `None` where the venue stated no status.
pub fn venue_update(o: &galata_wire::Order, cloid: &str, happened_ms: u64) -> Option<OrderUpdate> {
    let status = o.status.clone()?;
    let trigger = trigger_of(o);
    Some(OrderUpdate {
        cloid: cloid.to_string(),
        order_id: Some(o.order_id.clone()),
        by: "venue".into(),
        status,
        coin: Some(Assets::coin(&o.market, o.dex.as_deref())),
        side: Some(o.side),
        size: o.size,
        remaining: o.remaining,
        price: stated_price(o),
        // What the venue's update states of it; its reduce-only flag is on
        // galata-exec's own update of the placement.
        reduce_only: false,
        twap: false,
        minutes: None,
        at_ms: happened_ms,
        trigger,
        reason: o.reason.clone(),
    })
}

/// One open order of the venue's set, as a window's open-order set states
/// it: a waiting trigger with its kind and its trigger price.
pub fn open_order_of(o: &galata_wire::Order, cloid: &str) -> OpenOrder {
    OpenOrder {
        coin: Assets::coin(&o.market, o.dex.as_deref()),
        side: o.side,
        cloid: cloid.to_string(),
        order_id: o.order_id.clone(),
        remaining: o.remaining,
        price: stated_price(o),
        trigger: trigger_of(o),
        twap: false,
    }
}

/// A time in ms as the broker takes a start.
pub(crate) fn start_time(ms: u64) -> Result<time::OffsetDateTime, String> {
    time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
        .map_err(|e| e.to_string())
}

/// Connect as the `exec` identity.
pub async fn connect(url: &str, password: &str) -> Result<async_nats::Client, String> {
    async_nats::ConnectOptions::with_user_and_password(GALATA_EXEC.into(), password.into())
        .custom_inbox_prefix(GALATA_EXEC_INBOX)
        .request_timeout(Some(Duration::from_secs(5)))
        .connect(url)
        .await
        .map_err(|e| format!("the bus at {url} could not be reached as {GALATA_EXEC}: {e}"))
}

/// **Connect as the guard** (`exec-guard`, `add-exec-twap-orders`): it reads
/// galata's TWAP records and nothing else.
pub async fn connect_guard(url: &str, password: &str) -> Result<async_nats::Client, String> {
    async_nats::ConnectOptions::with_user_and_password(
        galata_broker::GALATA_EXEC_GUARD.into(),
        password.into(),
    )
    .custom_inbox_prefix(galata_broker::GALATA_EXEC_GUARD_INBOX)
    .request_timeout(Some(Duration::from_secs(5)))
    .connect(url)
    .await
    .map_err(|e| format!("the bus at {url} could not be reached as exec-guard: {e}"))
}

/// **galata's TWAP records on `aliases`**, as the guard reads them.
pub async fn guard_twap_records(
    client: &async_nats::Client,
    venue: &str,
    aliases: &[String],
) -> Result<Vec<galata_wire::exec::TwapRecord>, String> {
    let kv = jetstream::new(client.clone())
        .get_key_value(EXEC_TWAPS_BUCKET)
        .await
        .map_err(|e| format!("the TWAP records could not be opened: {e}"))?;
    let mut out = Vec::new();
    for alias in aliases {
        out.extend(twap_records_of(&kv, venue, alias).await?);
    }
    Ok(out)
}

/// The halt key of an account.
pub fn halt_key(venue: &str, alias: &str) -> String {
    format!("{venue}.{alias}")
}

/// Reads after subscribing overlap the watch. Track each key independently
/// so a buffered resume cannot overwrite a newer halted snapshot.
#[derive(Default)]
pub(crate) struct HaltRevisions(BTreeMap<String, u64>);

impl HaltRevisions {
    pub(crate) fn advance(&mut self, alias: &str, revision: u64) -> bool {
        let last = self.0.entry(alias.to_owned()).or_default();
        if revision <= *last {
            return false;
        }
        *last = revision;
        true
    }

    pub(crate) async fn snapshot(
        &mut self,
        halts: &kv::Store,
        venue: &str,
        alias: &str,
    ) -> Result<Option<kv::Entry>, String> {
        let entry = halts
            .entry(halt_key(venue, alias))
            .await
            .map_err(|e| format!("cannot reconcile the halt for {alias}: {e}"))?;
        if let Some(value) = &entry {
            self.advance(alias, value.revision);
        }
        Ok(entry)
    }
}

/// Whether a halt record says halted.
pub(crate) fn halted(value: &[u8]) -> bool {
    serde_json::from_slice::<Value>(value).is_ok_and(|v| v["halted"] == true)
}

/// Who halted an account and when, as its halt record states.
pub(crate) fn who(value: &[u8]) -> (Option<String>, Option<i64>) {
    let v = serde_json::from_slice::<Value>(value).unwrap_or_default();
    (v["by"].as_str().map(str::to_string), v["at"].as_i64())
}

/// Each strategy's algo number, from the records as they stand.
pub(crate) fn numbers_of(records: &BTreeMap<String, Value>) -> BTreeMap<String, u16> {
    records
        .values()
        .filter_map(|r| {
            Some((
                r["strategy"].as_str()?.to_string(),
                u16::try_from(r["number"].as_u64()?).ok()?,
            ))
        })
        .collect()
}

/// Each strategy's algo, by the name its record is kept under.
fn names_of(records: &BTreeMap<String, Value>) -> BTreeMap<String, String> {
    records
        .iter()
        .filter_map(|(name, r)| Some((r["strategy"].as_str()?.to_string(), name.clone())))
        .collect()
}

/// **Each ticker one algo owns on `alias`**, from the records as they stand
/// (`resync-algo-to-venue`): what the account's window gives that algo.
fn owners_of(
    records: &BTreeMap<String, Value>,
    venue: &str,
    alias: &str,
) -> BTreeMap<String, String> {
    galata_wire::ownership::owned_of_records(records.values(), venue, alias)
}

/// Each strategy's limits with its classes' figures, from the records as
/// they stand (`add-algo-params`).
pub(crate) fn limits_of(records: &BTreeMap<String, Value>) -> BTreeMap<String, checks::AlgoLimits> {
    records
        .values()
        .filter_map(|r| {
            Some((
                r["strategy"].as_str()?.to_string(),
                checks::algo_limits_of(r)?,
            ))
        })
        .collect()
}

/// The algo records as they stand, by name.
pub(crate) async fn records_of(algos: &kv::Store) -> BTreeMap<String, Value> {
    let mut held = BTreeMap::new();
    if let Ok(mut keys) = algos.keys().await {
        while let Some(Ok(key)) = keys.next().await {
            if let Ok(Some(value)) = algos.get(&key).await
                && let Ok(v) = serde_json::from_slice::<Value>(&value)
            {
                held.insert(key, v);
            }
        }
    }
    held
}

/// Each account's trust, from the ledger's status report.
fn read_trust<V: Venue>(
    exec: &mut Exec<V>,
    status: &std::path::Path,
    venue: &str,
    aliases: &[String],
) {
    let report = std::fs::read(status.join(format!("ledger-{venue}.json")))
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok());
    for alias in aliases {
        // A shared account is not rebuilt from history, so how far back the
        // ledger's fills reach is not asked of it.
        let untrusted = if exec.is_shared(alias) {
            checks::ledger_untrusted_shared(report.as_ref(), alias)
        } else {
            checks::ledger_untrusted(report.as_ref(), alias)
        };
        exec.book_mut(alias).untrusted = untrusted;
    }
}

/// A strategy's positions, into the view its commands are checked against.
fn keep_positions<V: Venue>(exec: &mut Exec<V>, alias: &str, strategy: &str, window: &Window) {
    exec.book_mut(alias)
        .positions
        .insert(strategy.to_string(), window.positions(strategy));
}

/// The API wallet's daily recheck.
pub struct WalletCheck {
    /// The master's address.
    pub master: Address,
    /// The API wallet's.
    pub agent: Address,
    /// Days before expiry from which to warn.
    pub warn_days: u32,
}

/// What one venue's serving is of.
pub struct Serving {
    /// The venue.
    pub venue: String,
    /// The accounts, by alias.
    pub aliases: Vec<String>,
    /// The status folder.
    pub status: PathBuf,
    /// The wallet's daily recheck.
    pub wallet: WalletCheck,
    /// The time the strategy window's books start, where one is set.
    pub books_from_ms: Option<u64>,
    /// How long an algo account's coin may differ before the difference is
    /// adopted as the hand's, in ms; zero never.
    pub adopt_after_ms: u64,
    /// Require a durable placement claim before sending a new order.
    pub journal_placements: bool,
}

/// **Serve one venue's accounts until `stop`**, or until something it cannot
/// trade through: an expired wallet, an account it cannot clear at start.
pub async fn serve<V: Venue>(
    mut exec: Exec<V>,
    venue: &V,
    client: async_nats::Client,
    serving: Serving,
    stop: impl std::future::Future<Output = ()>,
) -> Result<(), String> {
    let Serving {
        venue: venue_name,
        aliases,
        status,
        wallet,
        books_from_ms,
        adopt_after_ms,
        journal_placements,
    } = serving;
    let (venue_name, aliases) = (venue_name.as_str(), aliases.as_slice());
    let js = jetstream::new(client);
    let write = |exec: &Exec<V>| {
        if let Err(e) = write_status(&status, &exec_status(venue_name), &exec.report) {
            tracing::warn!(error = %e, "the status could not be written");
        }
    };

    // The halts first: an account halted before a restart is halted after it.
    let halts = js
        .get_key_value(EXEC_BUCKET)
        .await
        .map_err(|e| format!("the halts could not be opened: {e}"))?;
    for alias in aliases {
        if let Ok(Some(value)) = halts.get(halt_key(venue_name, alias)).await
            && halted(&value)
        {
            exec.set_halt(alias, true).await;
            let (by, at) = who(&value);
            exec.halted_by(alias, by, at);
        }
    }
    read_trust(&mut exec, &status, venue_name, aliases);
    // The TWAP records (`twap-orders`): written as each TWAP starts. Not
    // being able to open them never holds the start back; each TWAP not
    // recorded is then said as a failure.
    let twap_records = match js.get_key_value(EXEC_TWAPS_BUCKET).await {
        Ok(kv) => Some(kv),
        Err(e) => {
            tracing::warn!(error = %e, "the TWAP records could not be opened");
            None
        }
    };
    // On a shared account the start cancel tells an algo's order by its
    // number, so the numbers are read first where one is declared. Not being
    // able to read them never holds the start cancel back: a client's orders
    // are told by a table in code.
    if aliases.iter().any(|alias| exec.is_shared(alias))
        && let Ok(algos) = js.get_key_value(ALGOS_BUCKET).await
    {
        exec.set_numbers(numbers_of(&records_of(&algos).await));
    }
    // Then everything an earlier run left resting.
    // Taken before the start cancel begins: what an algo account received
    // before this has nothing left on the venue (`exec::before_start`).
    let started_micros = i64::try_from(now_ms())
        .unwrap_or(i64::MAX)
        .saturating_mul(1000);
    exec.start_cancel().await?;
    exec.margins().await;
    exec.deadline().await;
    exec.beat();
    write(&exec);

    let algos = js
        .get_key_value(ALGOS_BUCKET)
        .await
        .map_err(|e| format!("the algo records could not be opened: {e}"))?;
    // The records as they stand, before any fill is attributed.
    let mut held = records_of(&algos).await;
    exec.set_numbers(numbers_of(&held));
    exec.set_names(names_of(&held));
    exec.set_limits(limits_of(&held));

    // Each strategy's window, rebuilt from the venue's own history before
    // anything is published (`strategy-window`).
    let rebuilt_from = now_ms();
    let mut windows: BTreeMap<String, Window> = BTreeMap::new();
    for alias in aliases {
        let sub = exec.sub_of(alias).expect("resolved");
        if journal_placements {
            let evidence =
                crate::startup::hyperliquid(venue, sub, exec.assets(), exec.is_shared(alias));
            match crate::startup::verify(&js, venue_name, alias, evidence).await {
                Ok(Some(session)) => {
                    exec.sessions.insert(alias.clone(), session);
                }
                Ok(None) => {}
                Err(why) => crate::adapter::LiveAdapter::block(&mut exec, alias, why),
            }
        }
        if exec.is_shared(alias) {
            // A shared account: its position now, and no history.
            let (window, unbuilt) = match record_shared(venue, sub, exec.assets()).await {
                Ok((held, at_ms, open)) => {
                    tracing::info!(alias, "the shared account's position is recorded");
                    exec.book_mut(alias).open_orders = open;
                    (Window::shared(held, at_ms), None)
                }
                Err(why) => {
                    tracing::warn!(alias, why, "the shared account's position is not recorded");
                    (Window::shared_unrecorded(), Some(why))
                }
            };
            exec.set_window(alias, &window, unbuilt);
            exec.book_mut(alias).account = window.account_positions();
            windows.insert(alias.clone(), window);
            continue;
        }
        let mut window = Window::adopting(adopt_after_ms);
        // Who owns what, before any fill is folded: a hand fill in the
        // history is its coin's owner's, as one read live is.
        window.set_owners(owners_of(&held, venue_name, alias), now_ms());
        let unbuilt = match rebuild(
            venue,
            sub,
            &mut window,
            strategy_by_number(exec.numbers()),
            books_from_ms.unwrap_or(0),
        )
        .await
        {
            Ok(n) => {
                tracing::info!(alias, fills = n, "the strategy window is rebuilt");
                None
            }
            Err(why) => {
                tracing::warn!(alias, why, "the strategy window is not rebuilt");
                Some(why)
            }
        };
        exec.set_window(alias, &window, unbuilt);
        let strategies: Vec<String> = exec.numbers().keys().cloned().collect();
        for strategy in &strategies {
            publish_positions(&js, venue_name, alias, strategy, &window).await;
            keep_positions(&mut exec, alias, strategy, &window);
        }
        windows.insert(alias.clone(), window);
    }
    // The TWAPs galata started before this run, still running: taken back
    // from their records and their placements (`twap-orders`, design D10).
    for alias in aliases {
        if exec.is_shared(alias) {
            retake_twaps(
                &js,
                &mut exec,
                venue,
                venue_name,
                alias,
                twap_records.as_ref(),
            )
            .await;
        }
    }
    write(&exec);

    // The account window from a little before the rebuild, so no fill falls
    // between the two; a fill seen twice is taken once.
    let mut account_frames = js
        .get_stream(ACCOUNT_STREAM)
        .await
        .map_err(|e| format!("the account window could not be read: {e}"))?
        .create_consumer(OrderedConfig {
            filter_subjects: aliases
                .iter()
                .flat_map(|alias| {
                    ACCOUNT_KINDS
                        .iter()
                        .map(move |k| format!("accounts.{venue_name}.{alias}.{k}"))
                })
                .collect(),
            deliver_policy: DeliverPolicy::ByStartTime {
                start_time: start_time(rebuilt_from.saturating_sub(REPLAY_BEFORE_MS))?,
            },
            ..Default::default()
        })
        .await
        .map_err(|e| format!("the account window could not be followed: {e}"))?
        .messages()
        .await
        .map_err(|e| format!("the account window could not be followed: {e}"))?;

    let mut records = algos
        .watch_with_history(">")
        .await
        .map_err(|e| format!("the algo records could not be watched: {e}"))?;
    let mut halt_changes = halts
        .watch(format!("{venue_name}.>"))
        .await
        .map_err(|e| format!("the halts could not be watched: {e}"))?;

    let stream = js
        .get_stream(EXEC_ORDER_STREAM)
        .await
        .map_err(|e| format!("the order stream could not be read: {e}"))?;
    let mut orders = futures_util::stream::SelectAll::new();
    for alias in aliases {
        let consumer = stream
            .get_or_create_consumer(
                &format!("exec-{venue_name}-{alias}"),
                pull::Config {
                    durable_name: Some(format!("exec-{venue_name}-{alias}")),
                    filter_subject: exec_orders_subject(venue_name, alias),
                    ack_policy: AckPolicy::Explicit,
                    ack_wait: Duration::from_secs(60),
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| format!("the order consumer of {alias} could not be made: {e}"))?;
        orders.push(
            consumer
                .messages()
                .await
                .map_err(|e| format!("the orders of {alias} could not be read: {e}"))?,
        );
    }

    // A halt may have arrived during startup, before the watch existed.
    // Read again with the watch active, before polling the first order.
    let mut revisions = crate::bus::HaltRevisions::default();
    for alias in aliases {
        let entry = revisions.snapshot(&halts, venue_name, alias).await?;
        let active = entry
            .as_ref()
            .filter(|e| e.operation == kv::Operation::Put && halted(&e.value));
        exec.set_halt(alias, active.is_some()).await;
        let (by, at) = active.map(|e| who(&e.value)).unwrap_or_default();
        exec.halted_by(alias, by, at);
    }
    publish_twaps(&js, &mut exec, venue_name, twap_records.as_ref()).await;
    write(&exec);

    let mut withdrawal_tick = tokio::time::interval(std::time::Duration::from_secs(1));
    withdrawal_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut heartbeat = tokio::time::interval(HEARTBEAT);
    let mut renew = tokio::time::interval(DEADLINE_RENEW);
    let mut daily = tokio::time::interval(DAILY);
    let mut minute = tokio::time::interval(Duration::from_secs(60));
    let mut minutes: u64 = 0;
    let mut protective_due = false;
    let mut margin_cursor = crate::round::Cursor::default();
    let mut protective_cursor = crate::round::Cursor::default();
    let mut asks = tokio::time::interval(ASK_EVERY);
    asks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tokio::pin!(stop);
    let mut polled = Polled::new(std::time::Instant::now());
    // From here a request that would wait long for the venue budget fails
    // in place of holding the loop (`run::Metered`).
    venue.serving();
    loop {
        let took = polled.back(std::time::Instant::now());
        if took >= HELD_LONG {
            tracing::warn!(
                secs = took.as_secs(),
                "a turn held the loop: the venue budget is spent or the venue is slow"
            );
        }
        tokio::select! {
                () = &mut stop => return Ok(()),
                Some(message) = orders.next() => {
                    let Some(message) = order_read(&mut polled, message)? else { continue };
                    if let Some((command, outcome, name, learned)) = crate::worker::process(
                        &js, venue_name, &mut exec, message, journal_placements, async move |adapter, command| {
                            let shared = adapter.is_shared(command.alias.as_str());
                            match crate::exec::before_start(command, started_micros, shared) {
                                Some(refusal) => Err(refusal),
                                None => Ok(()),
                            }
                        },
                    ).await {
                        // The venue's id of an order just placed, an
                        // algo's or a client's: a fill names its order
                        // by that id alone, and one that fills at once
                        // is never in an order set.
                        if let Some(window) = windows.get_mut(command.alias.as_str()) {
                            let of = strategy_by_number(exec.numbers());
                            let mut moved = Vec::new();
                            if window.is_shared() {
                                crate::worker::learn(window, &learned);
                            } else {
                                for (order_id, cloid) in &learned {
                                    moved.extend(window.settle(order_id, cloid, &of));
                                }
                            }
                            publish_moved(&js, &mut exec, venue_name, command.alias.as_str(), window, moved).await;
                            publish_changed(&js, &mut exec, venue_name, command.alias.as_str(), window, None).await;
                        }
                        if command.client.is_some()
                            && let Some(mut update) = exec_update(&command.command, &outcome)
                        {
                            update.order_id = learned
                                .iter()
                                .find(|(_, c)| *c == update.cloid)
                                .map(|(order_id, _)| order_id.clone());
                            let subject = strategy_subject(
                                venue_name,
                                command.alias.as_str(),
                                &name,
                                "order_updates",
                            );
                            send(&js, subject, &update).await;
                        }
                    }
                    publish_twaps(&js, &mut exec, venue_name, twap_records.as_ref()).await;
                    write(&exec);
                }
                Some(frame) = account_frames.next() => {
                    let frame = frame.map_err(|e| format!("the account window ended: {e}"))?;
                    let Some(alias) = frame.subject.as_str().split('.').nth(2).map(str::to_string) else {
                        continue;
                    };
                    let (Some(window), Some(sub)) = (windows.get_mut(&alias), exec.sub_of(&alias)) else {
                        continue;
                    };
                    let Ok(envelope) = galata_broker::decode(&frame.payload) else {
                        continue;
                    };
                    crate::adapter::LiveAdapter::observe_account(&mut exec, &alias, &envelope).await;
                    window.last_frame_ms = Some(now_ms());
                    let at_ms = envelope.at_micros.map_or_else(now_ms, |m| (m / 1_000) as u64);
                    let shared = window.is_shared();
                    // On a shared account: when it happened, never now.
                    let happened_ms = frame_ms(&envelope);
                    match &envelope.event {
                        Event::OrderUpdate(o) => {
                            if let Some(c) = &o.client_id {
                                if shared {
                                    window.learn(&o.order_id, c);
                                } else {
                                    // It may name the order of a fill held
                                    // with the hand's meanwhile.
                                    let moved = window.settle(&o.order_id, c, strategy_by_number(exec.numbers()));
                                    publish_moved(&js, &mut exec, venue_name, &alias, window, moved.into_iter().collect()).await;
                                }
                                // The venue's own word on a client's order.
                                if shared
                                    && !window.before_baseline(happened_ms)
                                    && let Some(name) = client_window(c)
                                    && let Some(update) = venue_update(o, c, happened_ms)
                                {
                                    send(&js, strategy_subject(venue_name, &alias, &name, "order_updates"), &update)
                                        .await;
                                }
                            }
                        }
                        Event::Fill(f) if shared => {
                            // Every fill moves the account's position,
                            // whoever placed it; a client's is published
                            // under the client's name. The venue is not
                            // asked whose a fill is: most here are the
                            // owner's own, and a client's order is known by
                            // the id the venue gave it when it was placed.
                            // A slice of a TWAP galata started bears no
                            // client id: it is the client's by its TWAP id.
                            if let Some(twap_id) = f.twap_id
                                && let Some(cloid) = exec.twap_filled(&alias, twap_id, &f.trade_id, f.size)
                            {
                                window.learn(&f.order_id, &cloid);
                            }
                            let mut fill = account_fill(f);
                            fill.time_ms = happened_ms;
                            if let Some((Some(name), published)) = window.take(fill, client_window) {
                                send(&js, strategy_subject(venue_name, &alias, &name, "fills"), &published)
                                    .await;
                            }
                            exec.book_mut(&alias).account = window.account_positions();
                            if window.reconcile(now_ms()) {
                                tracing::warn!(alias, mismatched = ?window.mismatched, "the shared account against the venue");
                            }
                            publish_twaps(&js, &mut exec, venue_name, twap_records.as_ref()).await;
                        }
                        Event::Fill(f) => {
                            let mut fill = account_fill(f);
                            fill.time_ms = at_ms;
                            if let Some((Some(strategy), published)) =
                                take_account_fill(venue, sub, window, fill, strategy_by_number(exec.numbers())).await
                            {
                                send(&js, strategy_subject(venue_name, &alias, &strategy, "fills"), &published)
                                    .await;
                                publish_changed(&js, &mut exec, venue_name, &alias, window, Some(&strategy)).await;
                            }
                            // The fill may be the one the venue's position
                            // was waiting for, or the position is on its way.
                            if window.reconcile(now_ms()) {
                                tracing::warn!(alias, mismatched = ?window.mismatched, "strategies against the venue");
                            }
                        }
                        Event::StateSet(set) if set.kind == Kind::Orders && shared => {
                            // Each client's complete set, none where it has
                            // none open; what was placed by hand is no
                            // client's and is left out.
                            let mut by: BTreeMap<String, Vec<OpenOrder>> = exec
                                .clients_of(&alias)
                                .iter()
                                .map(|client| (client_id::window_name(client), Vec::new()))
                                .collect();
                            for row in &set.rows {
                                let (Event::Order(o) | Event::OrderUpdate(o)) = row else { continue };
                                let Some(c) = &o.client_id else { continue };
                                window.learn(&o.order_id, c);
                                if let Some(name) = client_window(c) {
                                    by.entry(name).or_default().push(open_order_of(o, c));
                                }
                            }
                            exec.book_mut(&alias).open_orders = by.clone();
                            for name in by.keys() {
                                // Its running TWAPs with its resting orders.
                                let set = OpenOrders { as_of_ms: at_ms, orders: client_open(&mut exec, &alias, name) };
                                send(&js, strategy_subject(venue_name, &alias, name, "open_orders"), &set)
                                    .await;
                            }
                        }
                        Event::StateSet(set) if set.kind == Kind::Positions && window.before_baseline(happened_ms) => {
                            // Stated before the shared account's position
                            // was recorded: it says nothing about now.
                            let _ = set;
                        }
                        Event::StateSet(set) if set.kind == Kind::Orders => {
                            let of = strategy_by_number(exec.numbers());
                            let mut by: BTreeMap<String, Vec<OpenOrder>> =
                                exec.numbers().keys().map(|s| (s.clone(), Vec::new())).collect();
                            let mut moved = Vec::new();
                            for row in &set.rows {
                                let (Event::Order(o) | Event::OrderUpdate(o)) = row else { continue };
                                let Some(c) = &o.client_id else { continue };
                                moved.extend(window.settle(&o.order_id, c, &of));
                                if let Some(strategy) = of(c) {
                                    by.entry(strategy).or_default().push(OpenOrder {
                                        coin: Assets::coin(&o.market, o.dex.as_deref()),
                                        side: o.side,
                                        cloid: c.clone(),
                                        order_id: o.order_id.clone(),
                                        remaining: o.remaining,
                                        price: o.limit_price,
                                        trigger: None,
                                        twap: false,
                                    });
                                }
                            }
                            exec.book_mut(&alias).open_orders = by.clone();
                            for (strategy, orders) in by {
                                let set = OpenOrders { as_of_ms: at_ms, orders };
                                send(&js, strategy_subject(venue_name, &alias, &strategy, "open_orders"), &set)
                                    .await;
                            }
                            publish_moved(&js, &mut exec, venue_name, &alias, window, moved).await;
                        }
                        Event::StateSet(set) if set.kind == Kind::Positions => {
                            let venue_held: BTreeMap<String, Decimal> = set
                                .rows
                                .iter()
                                .filter_map(|row| match row {
                                    Event::Position(p) => {
                                        Some((Assets::coin(p.ticker.as_str(), p.dex.as_deref()), p.size))
                                    }
                                    _ => None,
                                })
                                .collect();
                            // Its entry prices: what an owned coin's
                            // position takes when it is made the venue's.
                            window.venue_entries(
                                set.rows
                                    .iter()
                                    .filter_map(|row| match row {
                                        Event::Position(p) => Some((
                                            Assets::coin(p.ticker.as_str(), p.dex.as_deref()),
                                            p.entry_price?,
                                        )),
                                        _ => None,
                                    })
                                    .collect(),
                            );
                            if window.venue_holds(venue_held, now_ms()) {
                                tracing::warn!(alias, mismatched = ?window.mismatched, "strategies against the venue");
                            }
                        }
                        _ => {}
                    }
                    // What a resync changed is published with its mark.
                    publish_changed(&js, &mut exec, venue_name, &alias, window, None).await;
                    let unbuilt = exec.report.accounts.get(&alias).and_then(|a| a.window_unbuilt.clone());
                    exec.set_window(&alias, window, unbuilt);
                }
                Some(entry) = records.next() => {
                    let entry = entry.map_err(|e| format!("the algo records' watch ended: {e}"))?;
                    match entry.operation {
                        kv::Operation::Put => {
                            if let Ok(v) = serde_json::from_slice::<Value>(&entry.value) {
                                held.insert(entry.key.clone(), v);
                            }
                        }
                        _ => { held.remove(&entry.key); }
                    }
                    exec.set_numbers(numbers_of(&held));
                    exec.set_names(names_of(&held));
        exec.set_limits(limits_of(&held));
                    // A scope that changed changes who owns what: what the
                    // hand held in a coin now owned is its owner's.
                    for (alias, window) in windows.iter_mut() {
                        window.set_owners(owners_of(&held, venue_name, alias), now_ms());
                        publish_changed(&js, &mut exec, venue_name, alias, window, None).await;
                        let unbuilt = exec.report.accounts.get(alias).and_then(|a| a.window_unbuilt.clone());
                        exec.set_window(alias, window, unbuilt);
                    }
                }
                change = halt_changes.next() => {
                    let entry = change.ok_or("the halt watch closed")?.map_err(|e| format!("the halts' watch ended: {e}"))?;
                    let alias = entry.key.strip_prefix(&format!("{venue_name}.")).unwrap_or_default().to_string();
                    if !revisions.advance(&alias, entry.revision) { continue; }
                    let on = entry.operation == kv::Operation::Put && halted(&entry.value);
                    exec.set_halt(&alias, on).await;
                let (by, at) = if on { who(&entry.value) } else { (None, None) };
                exec.halted_by(&alias, by, at);
                    // The TWAPs a halt cancelled, told to their clients.
                    publish_twaps(&js, &mut exec, venue_name, twap_records.as_ref()).await;
                    write(&exec);
                }
                _ = withdrawal_tick.tick(), if !exec.sessions.is_empty() || !exec.released.is_empty() => {
                    crate::worker::retry_due(&js, venue_name, &mut exec, async |_, _| Ok(())).await;
                    crate::worker::release(&js, venue_name, &mut exec).await;
                }
                _ = heartbeat.tick() => {
                    // A difference that has lasted is a mismatch from now.
                    for (alias, window) in windows.iter_mut() {
                        if window.reconcile(now_ms()) {
                            tracing::warn!(alias, mismatched = ?window.mismatched, "strategies against the venue");
                        }
                        // An owned coin that differed for the grace was
                        // resynced just now: its strategy is told.
                        publish_changed(&js, &mut exec, venue_name, alias, window, None).await;
                        let unbuilt = exec.report.accounts.get(alias).and_then(|a| a.window_unbuilt.clone());
                        exec.set_window(alias, window, unbuilt);
                    }
                    read_trust(&mut exec, &status, venue_name, aliases);
                    // A TWAP whose length has passed runs no more.
                    exec.expire_twaps(now_ms());
                    publish_twaps(&js, &mut exec, venue_name, twap_records.as_ref()).await;
                    exec.beat();
                    write(&exec);
                }
                _ = asks.tick(), if windows.values().any(|w| w.next_ask_ms().is_some()) => {
                    // Undetermined fills: the venue is asked again whose
                    // their orders are, a few at a tick so the loop and its
                    // heartbeat are never held for long.
                    let mut left = ASKS_A_TICK;
                    let now = now_ms();
                    let mut round = crate::round::Round::start();
                    for (alias, window) in windows.iter_mut() {
                        if window.next_ask_ms().is_none() {
                            continue;
                        }
                        if round.left().is_zero() {
                            break;
                        }
                        let Some(sub) = exec.sub_of(alias) else { continue };
                        let of = strategy_by_number(exec.numbers());
                        let (moved, asked) = ask_again_in(venue, sub, alias, window, of, now, left, &mut round).await;
                        left = left.saturating_sub(asked);
                        publish_moved(&js, &mut exec, venue_name, alias, window, moved).await;
                        publish_changed(&js, &mut exec, venue_name, alias, window, None).await;
                        let unbuilt = exec.report.accounts.get(alias).and_then(|a| a.window_unbuilt.clone());
                        exec.set_window(alias, window, unbuilt);
                    }
                    exec.report.abandoned(round.abandoned(), now_ms());
                    // The loop turned: a round ends with a heartbeat.
                    exec.beat();
                    write(&exec);
                }
                _ = renew.tick(), if exec.deadline_set() => {
                    exec.deadline().await;
                }
                _ = minute.tick() => {
                    // One round for the minute's reads (`execution-gateway`,
                    // "A round of routine reads stops when its time is
                    // used"): what it does not reach waits for the next
                    // minute, which starts with it.
                    let mut round = crate::round::Round::start();
                    let mut stopped = exec.margins_in(&mut round, &mut margin_cursor).await;
                    // Each shared account's protective orders, for the
                    // report: one read of the listing per dex, every
                    // `PROTECTIVE_EVERY_MINUTES`, and every minute after
                    // one that did not finish it.
                    // (The first tick is the start, which has just read it.)
                    minutes += 1;
                    if minutes.is_multiple_of(PROTECTIVE_EVERY_MINUTES) {
                        protective_due = true;
                    }
                    if protective_due && !stopped {
                        protective_due = !exec.read_protective_in(&mut round, &mut protective_cursor).await;
                        stopped = protective_due;
                    }
                    // A shared account whose position could not be recorded
                    // at start is asked again: until it is, it takes no order.
                    for (alias, window) in windows.iter_mut() {
                        if stopped {
                            break;
                        }
                        if !window.is_shared() || window.rebuilt {
                            continue;
                        }
                        let Some(address) = exec.sub_of(alias) else { continue };
                        match round.read(record_shared(venue, address, exec.assets())).await {
                            crate::round::Read::Answered((held, at_ms, open)) => {
                                window.record(held, at_ms);
                                exec.book_mut(alias).open_orders = open;
                                exec.book_mut(alias).account = window.account_positions();
                                exec.set_window(alias, window, None);
                                tracing::info!(alias, "the shared account's position is recorded");
                            }
                            crate::round::Read::Failed(why) => {
                                exec.set_window(alias, window, Some(why));
                                stopped = true;
                            }
                            other => {
                                crate::exec::abandoned_note(&other, "shared account record", alias);
                                stopped = true;
                            }
                        }
                    }
                    exec.report.abandoned(round.abandoned(), now_ms());
                    exec.beat();
                    write(&exec);
                }
                _ = daily.tick() => {
                    if !exec.deadline_set() {
                        exec.deadline().await;
                    }
                    let (read, abandoned) = wallet_in(venue, &wallet).await;
                    exec.report.abandoned(abandoned, now_ms());
                    let retry = wallet_retry(&read);
                    match read {
                        Ok(w) => exec.set_wallet(&w),
                        Err(e @ StartRefusal::Expired(_)) | Err(e @ StartRefusal::NotApproved) => {
                            write(&exec);
                            return Err(e.to_string());
                        }
                        Err(e) => tracing::warn!(
                            error = %e,
                            retry_in_s = WALLET_RETRY.as_secs(),
                            "the wallet could not be checked: asked again shortly"
                        ),
                    }
                    if let Some(after) = retry {
                        daily.reset_after(after);
                    }
                    exec.beat();
                    write(&exec);
                }
            }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn buffered_halt_changes_cannot_rewind_an_account() {
        let mut seen = super::HaltRevisions::default();
        assert!(seen.advance("one", 4));
        assert!(!seen.advance("one", 3));
        assert!(!seen.advance("one", 4));
        assert!(seen.advance("two", 2));
        assert!(seen.advance("one", 5));
    }

    // --- The wallet asked again soon when the venue did not answer.

    #[test]
    fn a_wallet_question_the_venue_did_not_answer_is_asked_again_soon_and_no_other() {
        use super::{StartRefusal, WALLET_RETRY, wallet_retry};
        use crate::venue::VenueError;
        let unanswered: Result<(), StartRefusal> = Err(StartRefusal::Unasked(VenueError {
            what: "extraAgents".into(),
            why: "the venue budget is spent".into(),
        }));
        assert_eq!(wallet_retry(&unanswered), Some(WALLET_RETRY));
        assert_eq!(
            wallet_retry(&Ok::<(), StartRefusal>(())),
            None,
            "an answer keeps the day"
        );
        // These end galata-exec; nothing is asked again.
        assert_eq!(wallet_retry(&Err::<(), _>(StartRefusal::NotApproved)), None);
        assert_eq!(
            wallet_retry(&Err::<(), _>(StartRefusal::Expired("then".into()))),
            None
        );
    }

    #[tokio::test(start_paused = true)]
    async fn after_an_unanswered_ask_the_daily_check_comes_back_in_minutes_then_keeps_the_day() {
        use super::{DAILY, WALLET_RETRY};
        let mut daily = tokio::time::interval(DAILY);
        let start = tokio::time::Instant::now();
        daily.tick().await; // the ask at start, refused
        daily.reset_after(WALLET_RETRY);
        daily.tick().await; // asked again, answered
        assert_eq!(start.elapsed(), WALLET_RETRY);
        daily.tick().await;
        assert_eq!(
            start.elapsed(),
            WALLET_RETRY + DAILY,
            "the day runs from the answer"
        );
    }

    // --- A turn that held the loop does not end it (`keep-exec-up`).

    #[test]
    fn a_heartbeat_missed_after_a_turn_that_held_the_loop_is_the_loops() {
        let t0 = std::time::Instant::now();
        let mut polled = Polled::new(t0);
        // A turn that waited a minute on the venue budget, again and again.
        let mut now = t0;
        for _ in 0..20 {
            now += Duration::from_secs(58);
            assert!(polled.back(now) >= HELD_LONG);
            assert_eq!(polled.missed(now + Duration::from_millis(5)), Missed::Held);
            now += Duration::from_secs(2);
            polled.back(now);
        }
    }

    #[test]
    fn heartbeats_missed_with_the_loop_free_end_it_at_the_third() {
        let t0 = std::time::Instant::now();
        let mut polled = Polled::new(t0);
        let mut now = t0;
        let mut free = |polled: &mut Polled, secs: u64| {
            // The loop's own heartbeat brings it to its top every 5 s.
            for _ in 0..secs / 5 {
                now += Duration::from_secs(5);
                polled.back(now);
            }
            now
        };
        let at = free(&mut polled, 30);
        assert_eq!(polled.missed(at), Missed::Counted(1));
        let at = free(&mut polled, 30);
        assert_eq!(polled.missed(at), Missed::Counted(2));
        let at = free(&mut polled, 30);
        assert_eq!(polled.missed(at), Missed::Ended);
    }

    #[test]
    fn a_command_or_a_long_quiet_spell_forgets_the_heartbeats_missed() {
        let t0 = std::time::Instant::now();
        let mut polled = Polled::new(t0);
        assert_eq!(
            polled.missed(t0 + Duration::from_secs(30)),
            Missed::Counted(1)
        );
        assert_eq!(
            polled.missed(t0 + Duration::from_secs(60)),
            Missed::Counted(2)
        );
        polled.taken();
        assert_eq!(
            polled.missed(t0 + Duration::from_secs(90)),
            Missed::Counted(1)
        );
        // Two more, but hours apart: never three within the span.
        assert_eq!(
            polled.missed(t0 + Duration::from_secs(4_000)),
            Missed::Counted(1)
        );
        assert_eq!(
            polled.missed(t0 + Duration::from_secs(8_000)),
            Missed::Counted(1)
        );
    }

    #[test]
    fn a_held_turn_excuses_only_the_heartbeat_it_caused() {
        let t0 = std::time::Instant::now();
        let mut polled = Polled::new(t0);
        let back = t0 + Duration::from_secs(60);
        polled.back(back);
        assert_eq!(polled.missed(back + HELD_EXCUSES), Missed::Held);
        assert_eq!(
            polled.missed(back + HELD_EXCUSES + Duration::from_secs(1)),
            Missed::Counted(1)
        );
    }

    use super::*;
    use crate::standin::Standin;
    use crate::venue::VenueError;
    use galata_wire::algo_id::AlgoId;
    use std::str::FromStr;

    const SUB: &str = "0x2222222222222222222222222222222222222222";

    fn sub() -> Address {
        Address::parse(SUB).unwrap()
    }

    fn cloid(number: u16) -> String {
        AlgoId {
            number,
            run: 1,
            seq: 1,
        }
        .to_cloid()
    }

    fn of() -> impl Fn(&str) -> Option<String> {
        strategy_by_number(&BTreeMap::from([("s1".to_string(), 7)]))
    }

    /// A fill of the venue's order `oid`, as the account window states it:
    /// with no client id.
    fn fill(tid: &str, oid: u64, time_ms: u64) -> FillIn {
        FillIn {
            coin: "BTC".into(),
            side: Side::Ask,
            size: Decimal::from_str("2").unwrap(),
            price: Decimal::from_str("100").unwrap(),
            order_id: oid.to_string(),
            cloid: None,
            trade_id: tid.into(),
            time_ms,
            fee: None,
        }
    }

    /// A venue that never answers a read.
    struct Hung;

    impl Venue for Hung {
        async fn info(&self, _: Value) -> Result<Value, VenueError> {
            std::future::pending().await
        }
        async fn exchange(&self, _: Value) -> Result<Value, VenueError> {
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn only_the_venues_statement_of_an_order_says_whose_it_is() {
        let v = Standin::default();
        let algo = v.rest(SUB, Some(&cloid(7)));
        let hand = v.rest(SUB, None);
        assert_eq!(
            owner_from_venue(&v, sub(), &algo.to_string()).await,
            Owner::Cloid(cloid(7))
        );
        assert_eq!(
            owner_from_venue(&v, sub(), &hand.to_string()).await,
            Owner::Hand
        );
        // An order the venue does not know yet is no answer.
        assert_eq!(
            owner_from_venue(&v, sub(), "999999").await,
            Owner::Unanswered
        );
        // Nor is a read that fails, while the rest of the venue is up.
        v.with(|s| s.silent.push("orderStatus".into()));
        assert_eq!(
            owner_from_venue(&v, sub(), &algo.to_string()).await,
            Owner::Unanswered
        );
        assert_eq!(
            owner_from_venue(&v, sub(), "not-a-number").await,
            Owner::Unanswered
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_venue_that_hangs_is_given_two_seconds_and_is_no_answer() {
        let before = tokio::time::Instant::now();
        assert_eq!(owner_from_venue(&Hung, sub(), "1").await, Owner::Unanswered);
        assert_eq!(before.elapsed(), ASK_TIMEOUT);
        assert_eq!(ASK_TIMEOUT, Duration::from_secs(2));
    }

    /// The loop is held for at most this at one tick of asks, against how
    /// old the guard lets the heartbeat grow before it cancels: 8 s under
    /// 20 s. A deployment that sets `heartbeat_stale_secs` under 8 gives a
    /// silent venue room to trip its guard.
    #[test]
    fn a_tick_of_asks_holds_the_loop_for_less_than_the_guards_patience() {
        let worst = ASK_TIMEOUT.as_secs() * ASKS_A_TICK as u64;
        assert_eq!(worst, 8);
        assert_eq!(crate::config::HEARTBEAT_STALE_SECS, 20);
        assert!(worst + HEARTBEAT.as_secs() < crate::config::HEARTBEAT_STALE_SECS);
    }

    #[tokio::test]
    async fn a_fill_the_venue_is_silent_on_is_undetermined_and_asked_for_once_per_order() {
        let v = Standin::default();
        let oid = v.rest(SUB, Some(&cloid(7)));
        v.with(|s| s.silent.push("orderStatus".into()));
        let mut w = Window::adopting(60_000);
        let (strategy, _) = take_account_fill(&v, sub(), &mut w, fill("1", oid, 1_000), of())
            .await
            .unwrap();
        assert_eq!(strategy, None);
        assert!(w.is_undetermined(&oid.to_string()) && w.no_algo.is_empty());
        // The venue answers again, but a second fill of the order does not
        // ask: it waits with the first for the timer.
        v.with(|s| s.silent.clear());
        take_account_fill(&v, sub(), &mut w, fill("2", oid, 1_100), of()).await;
        assert!(w.is_undetermined(&oid.to_string()));
        assert!(w.positions("s1").is_empty());
    }

    #[tokio::test]
    async fn a_hand_orders_fill_is_no_algos_at_once_when_the_venue_answers() {
        let v = Standin::default();
        let oid = v.rest(SUB, None);
        let mut w = Window::adopting(60_000);
        take_account_fill(&v, sub(), &mut w, fill("1", oid, 1_000), of()).await;
        assert!(w.undetermined().is_empty());
        assert_eq!(w.no_algo["BTC"], 1_000);
    }

    #[tokio::test]
    async fn a_hand_orders_fill_in_an_owned_coin_is_its_algos_and_sends_nothing() {
        // `resync-algo-to-venue`: the venue says a hand order, BTC is s1's.
        let v = Standin::default();
        let oid = v.rest(SUB, None);
        let before = v.with(|s| s.sent.len());
        let mut w = Window::adopting(60_000);
        w.set_owners(BTreeMap::from([("BTC".to_string(), "s1".to_string())]), 0);
        w.rebuilt = true;
        let (strategy, published) =
            take_account_fill(&v, sub(), &mut w, fill("1", oid, 1_000), of())
                .await
                .expect("taken");
        assert_eq!(strategy.as_deref(), Some("s1"), "published to s1");
        assert_eq!(published.cloid, "");
        assert_eq!(w.positions("s1")[0].size, Decimal::from_str("-2").unwrap());
        assert!(w.hand().is_empty() && w.no_algo.is_empty() && w.undetermined().is_empty());
        assert_eq!(w.resynced("s1")["BTC"], 1_000);
        assert_eq!(v.with(|s| s.sent.len()), before, "no order and no cancel");
    }

    #[tokio::test]
    async fn an_unanswered_fill_in_an_owned_coin_is_a_resync_only_when_asked_again_says_a_hand() {
        let v = Standin::default();
        let oid = v.rest(SUB, None);
        v.with(|s| s.silent.push("orderStatus".into()));
        let mut w = Window::adopting(60_000);
        w.set_owners(BTreeMap::from([("BTC".to_string(), "s1".to_string())]), 0);
        w.rebuilt = true;
        take_account_fill(&v, sub(), &mut w, fill("1", oid, 10_000), of()).await;
        assert_eq!(w.positions("s1")[0].size, Decimal::from_str("-2").unwrap());
        assert!(w.resyncs.is_empty() && w.is_undetermined(&oid.to_string()));
        v.with(|s| s.silent.clear());
        let (moved, asked) = ask_again(&v, sub(), "acct_s1", &mut w, of(), 12_000, 4).await;
        assert!(moved.is_empty() && asked == 1);
        assert_eq!(w.resyncs.len(), 1);
        assert_eq!(w.positions("s1")[0].size, Decimal::from_str("-2").unwrap());
        assert_eq!(
            w.take_changed().len(),
            1,
            "s1's set is published again, marked"
        );
    }

    /// Task 4.2: an ask cut short by its round is taken as unanswered, so
    /// the window asks it again later.
    #[tokio::test(start_paused = true)]
    async fn an_abandoned_ask_leaves_the_windows_next_ask_in_place() {
        let v = Standin::default();
        let oid = v.rest(SUB, None);
        v.with(|s| s.silent.push("orderStatus".into()));
        let mut w = Window::adopting(60_000);
        w.set_owners(BTreeMap::from([("BTC".to_string(), "s1".to_string())]), 0);
        w.rebuilt = true;
        take_account_fill(&v, sub(), &mut w, fill("1", oid, 10_000), of()).await;
        v.with(|s| {
            s.silent.clear();
            s.delays
                .insert("orderStatus".into(), Duration::from_secs(3_600));
        });
        // Each ask has its own 2 s bound (`ASK_TIMEOUT`); what the round adds
        // is the tick's bound: here 1 s is left of it.
        let mut round =
            crate::round::Round::with(Duration::from_secs(1), crate::round::READ_DEADLINE);
        let (moved, asked) =
            ask_again_in(&v, sub(), "acct_s1", &mut w, of(), 12_000, 4, &mut round).await;
        assert!(moved.is_empty());
        assert_eq!(asked, 1);
        assert_eq!(round.abandoned(), 1);
        assert!(w.is_undetermined(&oid.to_string()));
        assert!(w.next_ask_ms().is_some());
    }

    /// Task 4.2: an abandoned wallet check is the venue not answering, asked
    /// again shortly, and never ends galata-exec.
    #[tokio::test(start_paused = true)]
    async fn an_abandoned_wallet_check_is_asked_again_shortly() {
        let v = Standin::default();
        v.with(|s| {
            s.delays
                .insert("extraAgents".into(), Duration::from_secs(3_600));
        });
        let check = WalletCheck {
            master: sub(),
            agent: sub(),
            warn_days: 7,
        };
        let (read, abandoned) = wallet_in(&v, &check).await;
        assert_eq!(abandoned, 1);
        assert!(matches!(read, Err(StartRefusal::Unasked(_))));
        assert_eq!(wallet_retry(&read), Some(WALLET_RETRY));
    }

    #[tokio::test]
    async fn asked_again_twice_in_vain_the_fill_moves_at_the_third_ask() {
        let v = Standin::default();
        let oid = v.rest(SUB, Some(&cloid(7)));
        let id = oid.to_string();
        v.with(|s| s.silent.push("orderStatus".into()));
        let mut w = Window::adopting(60_000);
        take_account_fill(&v, sub(), &mut w, fill("1", oid, 10_000), of()).await;

        // Not due before two seconds: nothing is asked.
        let (moved, asked) = ask_again(&v, sub(), "acct_s1", &mut w, of(), 11_999, 4).await;
        assert!(moved.is_empty() && asked == 0);
        // Asked at 2 s and again 4 s later, in vain.
        for now in [12_000, 16_000] {
            let (moved, asked) = ask_again(&v, sub(), "acct_s1", &mut w, of(), now, 4).await;
            assert!(moved.is_empty() && asked == 1, "at {now}");
            assert!(w.is_undetermined(&id));
        }
        // The venue answers the third ask, 8 s after the second.
        v.with(|s| s.silent.clear());
        let (moved, asked) = ask_again(&v, sub(), "acct_s1", &mut w, of(), 23_999, 4).await;
        assert!(moved.is_empty() && asked == 0, "not yet due");
        let (moved, asked) = ask_again(&v, sub(), "acct_s1", &mut w, of(), 24_000, 4).await;
        assert_eq!(asked, 1);
        assert_eq!(moved.len(), 1);
        assert_eq!(moved[0].0, "s1");
        assert_eq!(moved[0].1[0].trade_id, "1");
        assert_eq!(moved[0].1[0].cloid, cloid(7));
        assert_eq!(w.positions("s1")[0].size, Decimal::from_str("-2").unwrap());
        assert!(w.hand().is_empty() && w.undetermined().is_empty() && w.no_algo.is_empty());
        // Nothing is left to ask for, and nothing moves twice.
        let (moved, asked) = ask_again(&v, sub(), "acct_s1", &mut w, of(), 600_000, 4).await;
        assert!(moved.is_empty() && asked == 0);
    }

    #[tokio::test]
    async fn never_answered_it_is_no_algos_at_ten_minutes_and_an_update_still_moves_it() {
        let v = Standin::default();
        let oid = v.rest(SUB, Some(&cloid(7)));
        let id = oid.to_string();
        v.with(|s| s.silent.push("orderStatus".into()));
        let mut w = Window::adopting(60_000);
        take_account_fill(&v, sub(), &mut w, fill("1", oid, 0), of()).await;
        let mut now = 0;
        while now < 600_000 {
            ask_again(&v, sub(), "acct_s1", &mut w, of(), now, 4).await;
            assert!(w.is_undetermined(&id), "still asked for at {now}");
            now += 1_000;
        }
        let (moved, asked) = ask_again(&v, sub(), "acct_s1", &mut w, of(), 600_000, 4).await;
        assert!(moved.is_empty() && asked == 0, "given up, not asked");
        assert!(!w.is_undetermined(&id));
        assert_eq!(w.no_algo["BTC"], 0);
        // An order update names it after all.
        let (strategy, fills) = w.settle(&id, &cloid(7), of()).expect("moved");
        assert_eq!((strategy.as_str(), fills.len()), ("s1", 1));
        assert!(w.no_algo.is_empty() && w.hand().is_empty());
    }

    #[tokio::test]
    async fn the_asks_of_one_tick_are_shared_between_accounts() {
        let v = Standin::default();
        v.with(|s| s.silent.push("orderStatus".into()));
        let mut w = Window::adopting(60_000);
        for i in 0..6u64 {
            let oid = v.rest(SUB, Some(&cloid(7)));
            take_account_fill(&v, sub(), &mut w, fill(&format!("t{i}"), oid, 1_000), of()).await;
        }
        let (_, asked) = ask_again(&v, sub(), "acct_s1", &mut w, of(), 60_000, ASKS_A_TICK).await;
        assert_eq!(asked, 4);
        let (_, asked) = ask_again(&v, sub(), "acct_s2", &mut w, of(), 60_000, 1).await;
        assert_eq!(asked, 1, "what the tick has left");
        let (_, asked) = ask_again(&v, sub(), "acct_s2", &mut w, of(), 60_000, 0).await;
        assert_eq!(asked, 0);
    }

    // --- A trigger's life on the strategy window (`protective-orders`,
    //     design D9)

    /// A client's stop on BTC as the ledger hands the venue's word on it.
    fn venues_stop(status: &str) -> galata_wire::Order {
        serde_json::from_value(serde_json::json!({
            "market": "BTC", "side": "ask", "order_id": "77",
            "client_id": "0x67630001000000000000000000000001",
            "order_type": "Stop Market", "is_trigger": true, "position_tpsl": true,
            "size": "0", "remaining": "0", "limit_price": "85500",
            "trigger_price": "95000", "reduce_only": true, "status": status,
        }))
        .expect("an order as the ledger writes one")
    }

    #[test]
    fn a_triggers_life_is_stated_with_its_kind_from_waiting_to_its_end() {
        let cloid = "0x67630001000000000000000000000001";
        // Waiting, triggered, filled, and cancelled by the venue when the
        // position closed elsewhere: each in the venue's own word, as a
        // stop-loss at its trigger price and never at its worst price.
        for status in ["open", "triggered", "filled", "reduceOnlyCanceled"] {
            let update = venue_update(&venues_stop(status), cloid, 5).expect("a status");
            assert_eq!(update.status, status);
            assert_eq!(update.by, "venue");
            assert_eq!(update.trigger, Some(TriggerKind::StopLoss), "{status}");
            assert_eq!(update.price, Some(Decimal::from(95_000)), "{status}");
            assert_eq!(update.order_id.as_deref(), Some("77"));
            assert_eq!(update.at_ms, 5);
        }
        // A take-profit by the venue's name for it.
        let mut tp = venues_stop("open");
        tp.order_type = "Take Profit Market".into();
        assert_eq!(trigger_of(&tp), Some(TriggerKind::TakeProfit));
        // The kind is the venue's statement: an order it does not call a
        // trigger is none, whatever its type is called.
        let mut limit = venues_stop("open");
        limit.is_trigger = Some(false);
        limit.order_type = "Limit".into();
        assert_eq!(trigger_of(&limit), None);
        assert_eq!(
            venue_update(&limit, cloid, 5).unwrap().price,
            Some(Decimal::from(85_500)),
            "a limit order's own price"
        );
        let mut unsaid = venues_stop("open");
        unsaid.is_trigger = None;
        assert_eq!(trigger_of(&unsaid), None);
        // No status stated: nothing to publish.
        let mut silent = venues_stop("open");
        silent.status = None;
        assert!(venue_update(&silent, cloid, 5).is_none());

        // And in the client's open set while it waits.
        let open = open_order_of(&venues_stop("open"), cloid);
        assert_eq!(open.trigger, Some(TriggerKind::StopLoss));
        assert_eq!(open.price, Some(Decimal::from(95_000)));
        assert_eq!(open.cloid, cloid);
    }

    #[test]
    fn galata_exec_states_a_trigger_it_placed_or_moved_as_one() {
        use galata_wire::exec::{Place, TimeInForce, Trigger};
        let at = Decimal::from(95_000);
        let placed = Command::Place(Place {
            cloid: "0x67630001000000000000000000000001".into(),
            ticker: galata_wire::Ticker::new("BTC").unwrap(),
            dex: None,
            side: Side::Ask,
            size: Decimal::ZERO,
            price: at,
            time_in_force: TimeInForce::Gtc,
            reduce_only: true,
            venue_reduce_only: true,
            trigger: Some(Trigger {
                kind: TriggerKind::StopLoss,
                price: at,
            }),
            attached: None,
        });
        let update = exec_update(&placed, &Outcome::Sent("resting".into())).unwrap();
        assert_eq!(update.trigger, Some(TriggerKind::StopLoss));
        assert!(update.reduce_only);
        assert_eq!(update.price, Some(at));
        let moved = Command::Amend {
            cloid: "0x67630001000000000000000000000001".into(),
            ticker: galata_wire::Ticker::new("BTC").unwrap(),
            dex: None,
            side: Side::Ask,
            price: Decimal::from(96_000),
            size: Decimal::ZERO,
            venue_reduce_only: true,
            trigger: Some(TriggerKind::StopLoss),
        };
        let update = exec_update(&moved, &Outcome::Sent("resting".into())).unwrap();
        assert_eq!(update.status, "amended");
        assert_eq!(update.trigger, Some(TriggerKind::StopLoss));
        assert_eq!(update.price, Some(Decimal::from(96_000)));
        // A refusal is stated by a refusal, never as an order update.
        assert!(exec_update(&placed, &Outcome::Refused("halted".into())).is_none());
    }
}
