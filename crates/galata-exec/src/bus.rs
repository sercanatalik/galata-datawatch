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

use async_nats::jetstream::{self, consumer::AckPolicy, consumer::pull, kv};
use futures_util::StreamExt;
use galata_broker::streams::{ALGOS_BUCKET, EXEC_BUCKET, EXEC_ORDER_STREAM, exec_orders_subject};
use galata_broker::{GALATA_EXEC, GALATA_EXEC_INBOX};
use galata_wire::exec::Message;
use serde_json::Value;

use crate::accounts::{self, StartRefusal};
use crate::exec::{Exec, Outcome};
use crate::run::{exec_status, write_status};
use crate::sign::Address;
use crate::venue::{Venue, now_ms};

/// How often galata-exec says it is alive.
pub const HEARTBEAT: Duration = Duration::from_secs(5);

/// How often a set venue deadline is renewed.
pub const DEADLINE_RENEW: Duration = Duration::from_secs(20);

/// How often a refused venue deadline, the wallet and the margins are asked again.
pub const DAILY: Duration = Duration::from_secs(86_400);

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
        }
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

    let mut held = BTreeMap::new();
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
                        match &outcome {
                            Outcome::Sent(_) | Outcome::Repeat => {}
                            other => tracing::warn!(id = command.message_id(), outcome = ?other, "not placed"),
                        }
                    }
                    Err(e) => tracing::warn!(error = %e, "a command that is not one was acknowledged and dropped"),
                }
                // Acknowledged once handled: what the venue answered is final.
                let _ = message.ack().await;
                write(&exec);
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
            }
            Some(entry) = halt_changes.next() => {
                let entry = entry.map_err(|e| format!("the halts' watch ended: {e}"))?;
                let alias = entry.key.strip_prefix(&format!("{venue_name}.")).unwrap_or_default().to_string();
                let on = entry.operation == kv::Operation::Put && halted(&entry.value);
                exec.set_halt(&alias, on).await;
                write(&exec);
            }
            _ = heartbeat.tick() => {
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
