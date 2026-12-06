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

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use async_nats::jetstream::consumer::{DeliverPolicy, pull::OrderedConfig};
use async_nats::jetstream::{self, consumer::AckPolicy, consumer::pull, kv};
use futures_util::StreamExt;
use galata_broker::streams::{
    ACCOUNT_STREAM, ALGOS_BUCKET, EXEC_BUCKET, EXEC_ORDER_STREAM, exec_orders_subject,
    strategy_subject,
};
use galata_broker::{GALATA_EXEC, GALATA_EXEC_INBOX};
use galata_wire::client_id::{self, ClientId};
use galata_wire::exec::checks;
use galata_wire::exec::window::{OpenOrder, OpenOrders, OrderUpdate, Positions, Refusal};
use galata_wire::exec::{Command, Message};
use galata_wire::{Event, Kind, Side};
use rust_decimal::Decimal;
use serde_json::Value;

use crate::accounts::{self, StartRefusal};
use crate::exec::{Assets, Exec, Outcome};
use crate::run::{exec_status, write_status};
use crate::sign::Address;
use crate::venue::{Venue, now_ms};
use crate::window::{Window, account_fill, baseline, rebuild, strategy_by_number};

/// How often galata-exec says it is alive.
pub const HEARTBEAT: Duration = Duration::from_secs(5);

/// How often a set venue deadline is renewed.
pub const DEADLINE_RENEW: Duration = Duration::from_secs(20);

/// How often a refused venue deadline, the wallet and the margins are asked again.
pub const DAILY: Duration = Duration::from_secs(86_400);

/// How far before the rebuild the account window is replayed from.
pub const REPLAY_BEFORE_MS: u64 = 5 * 60_000;

/// The account window's kinds galata-exec reads.
pub const ACCOUNT_KINDS: [&str; 4] = ["fills", "order_updates", "orders", "positions"];

/// Publish one message to the strategy window, acknowledged; a failure is
/// logged, and the next complete set repairs it.
async fn send<T: serde::Serialize>(js: &jetstream::Context, subject: String, value: &T) {
    let payload = serde_json::to_vec(value).expect("serialises");
    let stored = async { js.publish(subject.clone(), payload.into()).await?.await };
    if let Err(e) = stored.await {
        tracing::warn!(subject, error = %e, "the strategy window was not published");
    }
}

/// A strategy's complete set of positions.
async fn publish_positions(
    js: &jetstream::Context,
    venue: &str,
    alias: &str,
    strategy: &str,
    window: &Window,
) {
    let set = Positions {
        as_of_ms: now_ms(),
        positions: window.positions(strategy),
    };
    send(
        js,
        strategy_subject(venue, alias, strategy, "positions"),
        &set,
    )
    .await;
}

/// The client id the venue holds for an order, asked before a fill is called
/// no algo's.
async fn cloid_from_venue<V: Venue>(venue: &V, sub: Address, order_id: &str) -> Option<String> {
    let oid: u64 = order_id.parse().ok()?;
    let status = venue
        .info(serde_json::json!({"type": "orderStatus", "user": sub.text(), "oid": oid}))
        .await
        .ok()?;
    status["order"]["order"]["cloid"]
        .as_str()
        .map(str::to_string)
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
        by.entry(name).or_default().push(OpenOrder {
            coin: coin.to_string(),
            side,
            cloid: cloid.to_string(),
            order_id: oid.to_string(),
            remaining: o["sz"].as_str().and_then(|s| s.parse().ok()),
            price: o["limitPx"].as_str().and_then(|s| s.parse().ok()),
        });
    }
    Ok((held, at_ms, by))
}

/// What galata-exec did with a client's command, as an order update; `None`
/// where it named no order or was refused, which a refusal states instead.
fn exec_update(command: &Command, outcome: &Outcome) -> Option<OrderUpdate> {
    let Outcome::Sent(word) = outcome else {
        return None;
    };
    let cloid = command.cloid()?.to_string();
    let (status, coin, side, size, price, reduce_only) = match command {
        Command::Place(p) => (
            word.clone(),
            Some(Assets::coin(p.ticker.as_str(), p.dex.as_deref())),
            Some(p.side),
            Some(p.size),
            Some(p.price),
            p.reduce_only || p.venue_reduce_only,
        ),
        Command::Amend {
            ticker,
            dex,
            side,
            price,
            size,
            venue_reduce_only,
            ..
        } => (
            "amended".to_string(),
            Some(Assets::coin(ticker.as_str(), dex.as_deref())),
            Some(*side),
            Some(*size),
            Some(*price),
            *venue_reduce_only,
        ),
        Command::Cancel { ticker, dex, .. } => (
            "cancelled".to_string(),
            Some(Assets::coin(ticker.as_str(), dex.as_deref())),
            None,
            None,
            None,
            false,
        ),
        Command::CancelStrategy => return None,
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
        at_ms: now_ms(),
    })
}

/// A time in ms as the broker takes a start.
fn start_time(ms: u64) -> Result<time::OffsetDateTime, String> {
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

/// The halt key of an account.
pub fn halt_key(venue: &str, alias: &str) -> String {
    format!("{venue}.{alias}")
}

/// Whether a halt record says halted.
fn halted(value: &[u8]) -> bool {
    serde_json::from_slice::<Value>(value).is_ok_and(|v| v["halted"] == true)
}

/// Who halted an account and when, as its halt record states.
fn who(value: &[u8]) -> (Option<String>, Option<i64>) {
    let v = serde_json::from_slice::<Value>(value).unwrap_or_default();
    (v["by"].as_str().map(str::to_string), v["at"].as_i64())
}

/// Each strategy's algo number, from the records as they stand.
fn numbers_of(records: &BTreeMap<String, Value>) -> BTreeMap<String, u16> {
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

/// Each strategy's limits with its classes' figures, from the records as
/// they stand (`add-algo-params`).
fn limits_of(records: &BTreeMap<String, Value>) -> BTreeMap<String, checks::AlgoLimits> {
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
async fn records_of(algos: &kv::Store) -> BTreeMap<String, Value> {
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
    exec.set_limits(limits_of(&held));

    // Each strategy's window, rebuilt from the venue's own history before
    // anything is published (`strategy-window`).
    let rebuilt_from = now_ms();
    let mut windows: BTreeMap<String, Window> = BTreeMap::new();
    for alias in aliases {
        let sub = exec.sub_of(alias).expect("resolved");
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

    let mut heartbeat = tokio::time::interval(HEARTBEAT);
    let mut renew = tokio::time::interval(DEADLINE_RENEW);
    let mut daily = tokio::time::interval(DAILY);
    let mut minute = tokio::time::interval(Duration::from_secs(60));
    tokio::pin!(stop);
    loop {
        tokio::select! {
                () = &mut stop => return Ok(()),
                Some(message) = orders.next() => {
                    let message = message.map_err(|e| format!("the order stream ended: {e}"))?;
                    let redelivered = message.info().map(|i| i.delivered > 1).unwrap_or(false);
                    match serde_json::from_slice::<Message>(&message.payload) {
                        Ok(command) => {
                            let outcome = exec.handle(&command, redelivered).await;
                            let refusal = match &outcome {
                                Outcome::Sent(_) | Outcome::Repeat => None,
                                Outcome::Refused(why) => Some(("exec", why.clone())),
                                Outcome::VenueRefused(why) | Outcome::Failed(why) => {
                                    Some(("venue", why.clone()))
                                }
                            };
                            // A client's are published under its reserved
                            // name, never under the strategy its order names.
                            let name = command
                                .client
                                .as_deref()
                                .map(client_id::window_name)
                                .unwrap_or_else(|| command.strategy.clone());
                            if let Some((by, reason)) = refusal {
                                tracing::warn!(id = command.message_id(), by, reason, "not placed");
                                let refusal = Refusal {
                                    cloid: command.command.cloid().map(str::to_string),
                                    by: by.into(),
                                    reason,
                                    at_ms: now_ms(),
                                };
                                let subject = strategy_subject(
                                    venue_name,
                                    command.alias.as_str(),
                                    &name,
                                    "refusals",
                                );
                                send(&js, subject, &refusal).await;
                            }
                            if command.client.is_some() {
                                // The venue's id of an order just placed: a
                                // fill names its order by that id alone.
                                let learned = exec.take_learned();
                                if let Some(window) = windows.get_mut(command.alias.as_str()) {
                                    for (order_id, cloid) in &learned {
                                        window.learn(order_id, cloid);
                                    }
                                }
                                if let Some(mut update) = exec_update(&command.command, &outcome) {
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
                        }
                        Err(e) => tracing::warn!(error = %e, "a command that is not one was acknowledged and dropped"),
                    }
                    // Acknowledged once handled: what the venue answered is final.
                    let _ = message.ack().await;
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
                    window.last_frame_ms = Some(now_ms());
                    let at_ms = envelope.at_micros.map_or_else(now_ms, |m| (m / 1_000) as u64);
                    let shared = window.is_shared();
                    // On a shared account: when it happened, never now.
                    let happened_ms = frame_ms(&envelope);
                    match &envelope.event {
                        Event::OrderUpdate(o) => {
                            if let Some(c) = &o.client_id {
                                window.learn(&o.order_id, c);
                                // The venue's own word on a client's order.
                                if shared
                                    && !window.before_baseline(happened_ms)
                                    && let Some(name) = client_window(c)
                                    && let Some(status) = &o.status
                                {
                                    let update = OrderUpdate {
                                        cloid: c.clone(),
                                        order_id: Some(o.order_id.clone()),
                                        by: "venue".into(),
                                        status: status.clone(),
                                        coin: Some(Assets::coin(&o.market, o.dex.as_deref())),
                                        side: Some(o.side),
                                        size: o.size,
                                        remaining: o.remaining,
                                        price: o.limit_price,
                                        reduce_only: false,
                                        at_ms: happened_ms,
                                    };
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
                        }
                        Event::Fill(f) => {
                            let mut fill = account_fill(f);
                            fill.time_ms = at_ms;
                            if window.cloid_of(&fill.order_id).is_none() {
                                fill.cloid = cloid_from_venue(venue, sub, &fill.order_id).await;
                            }
                            if let Some((Some(strategy), published)) =
                                window.take(fill, strategy_by_number(exec.numbers()))
                            {
                                send(&js, strategy_subject(venue_name, &alias, &strategy, "fills"), &published)
                                    .await;
                                publish_positions(&js, venue_name, &alias, &strategy, window).await;
                                keep_positions(&mut exec, &alias, &strategy, window);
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
                                    by.entry(name).or_default().push(OpenOrder {
                                        coin: Assets::coin(&o.market, o.dex.as_deref()),
                                        side: o.side,
                                        cloid: c.clone(),
                                        order_id: o.order_id.clone(),
                                        remaining: o.remaining,
                                        price: o.limit_price,
                                    });
                                }
                            }
                            exec.book_mut(&alias).open_orders = by.clone();
                            for (name, orders) in by {
                                let set = OpenOrders { as_of_ms: at_ms, orders };
                                send(&js, strategy_subject(venue_name, &alias, &name, "open_orders"), &set)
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
                            for row in &set.rows {
                                let (Event::Order(o) | Event::OrderUpdate(o)) = row else { continue };
                                let Some(c) = &o.client_id else { continue };
                                window.learn(&o.order_id, c);
                                if let Some(strategy) = of(c) {
                                    by.entry(strategy).or_default().push(OpenOrder {
                                        coin: Assets::coin(&o.market, o.dex.as_deref()),
                                        side: o.side,
                                        cloid: c.clone(),
                                        order_id: o.order_id.clone(),
                                        remaining: o.remaining,
                                        price: o.limit_price,
                                    });
                                }
                            }
                            exec.book_mut(&alias).open_orders = by.clone();
                            for (strategy, orders) in by {
                                let set = OpenOrders { as_of_ms: at_ms, orders };
                                send(&js, strategy_subject(venue_name, &alias, &strategy, "open_orders"), &set)
                                    .await;
                            }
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
                            if window.venue_holds(venue_held, now_ms()) {
                                tracing::warn!(alias, mismatched = ?window.mismatched, "strategies against the venue");
                            }
                        }
                        _ => {}
                    }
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
        exec.set_limits(limits_of(&held));
                }
                Some(entry) = halt_changes.next() => {
                    let entry = entry.map_err(|e| format!("the halts' watch ended: {e}"))?;
                    let alias = entry.key.strip_prefix(&format!("{venue_name}.")).unwrap_or_default().to_string();
                    let on = entry.operation == kv::Operation::Put && halted(&entry.value);
                    exec.set_halt(&alias, on).await;
                let (by, at) = if on { who(&entry.value) } else { (None, None) };
                exec.halted_by(&alias, by, at);
                    write(&exec);
                }
                _ = heartbeat.tick() => {
                    // A difference that has lasted is a mismatch from now.
                    for (alias, window) in windows.iter_mut() {
                        if window.reconcile(now_ms()) {
                            tracing::warn!(alias, mismatched = ?window.mismatched, "strategies against the venue");
                            let unbuilt = exec.report.accounts.get(alias).and_then(|a| a.window_unbuilt.clone());
                            exec.set_window(alias, window, unbuilt);
                        }
                    }
                    read_trust(&mut exec, &status, venue_name, aliases);
                    exec.beat();
                    write(&exec);
                }
                _ = renew.tick(), if exec.deadline_set() => {
                    exec.deadline().await;
                }
                _ = minute.tick() => {
                    exec.margins().await;
                    // A shared account whose position could not be recorded
                    // at start is asked again: until it is, it takes no order.
                    for (alias, window) in windows.iter_mut() {
                        if !window.is_shared() || window.rebuilt {
                            continue;
                        }
                        let Some(address) = exec.sub_of(alias) else { continue };
                        match record_shared(venue, address, exec.assets()).await {
                            Ok((held, at_ms, open)) => {
                                window.record(held, at_ms);
                                exec.book_mut(alias).open_orders = open;
                                exec.book_mut(alias).account = window.account_positions();
                                exec.set_window(alias, window, None);
                                tracing::info!(alias, "the shared account's position is recorded");
                            }
                            Err(why) => exec.set_window(alias, window, Some(why)),
                        }
                    }
                    write(&exec);
                }
                _ = daily.tick() => {
                    if !exec.deadline_set() {
                        exec.deadline().await;
                    }
                    match accounts::wallet(venue, wallet.master, wallet.agent, now_ms(), wallet.warn_days).await {
                        Ok(w) => exec.set_wallet(&w),
                        Err(e @ StartRefusal::Expired(_)) | Err(e @ StartRefusal::NotApproved) => {
                            write(&exec);
                            return Err(e.to_string());
                        }
                        Err(e) => tracing::warn!(error = %e, "the wallet could not be checked today"),
                    }
                    write(&exec);
                }
            }
    }
}
