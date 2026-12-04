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
use galata_wire::exec::Message;
use galata_wire::exec::checks;
use galata_wire::exec::window::{OpenOrder, OpenOrders, Positions, Refusal};
use galata_wire::{Event, Kind};
use rust_decimal::Decimal;
use serde_json::Value;

use crate::accounts::{self, StartRefusal};
use crate::exec::{Assets, Exec, Outcome};
use crate::run::{exec_status, write_status};
use crate::sign::Address;
use crate::venue::{Venue, now_ms};
use crate::window::{Window, account_fill, rebuild, strategy_by_number};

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
        exec.book_mut(alias).untrusted = checks::ledger_untrusted(report.as_ref(), alias);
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
    exec.set_numbers(numbers_of(&held));
    exec.set_limits(limits_of(&held));

    // Each strategy's window, rebuilt from the venue's own history before
    // anything is published (`strategy-window`).
    let rebuilt_from = now_ms();
    let mut windows: BTreeMap<String, Window> = BTreeMap::new();
    for alias in aliases {
        let mut window = Window::default();
        let sub = exec.sub_of(alias).expect("resolved");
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
                                    &command.strategy,
                                    "refusals",
                                );
                                send(&js, subject, &refusal).await;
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
                    match &envelope.event {
                        Event::OrderUpdate(o) => {
                            if let Some(c) = &o.client_id {
                                window.learn(&o.order_id, c);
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
