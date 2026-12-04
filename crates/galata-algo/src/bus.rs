//! **What an algo reads from the bus**, as the one `algos` identity, which
//! may read and publish nothing (design D6 and D7).
//!
//! ```text
//!   MARKETS   one ordered consumer, filter_subjects = markets.<venue>.<ticker>.> per instrument
//!   ACCOUNTS  one ordered consumer, accounts.paper.<alias>.>, and each state kind's newest set
//!   ALGOS     a watch of its own record
//! ```

use std::time::Duration;

use async_nats::jetstream::consumer::DeliverPolicy;
use async_nats::jetstream::consumer::pull::OrderedConfig;
use async_nats::jetstream::{self, kv};
use futures_util::StreamExt;
use galata_broker::streams::{ACCOUNT_STREAM, ALGOS_BUCKET, MARKET_STREAM};
use galata_broker::{GALATA_ALGOS, GALATA_ALGOS_INBOX, PAPER_VENUE};
use galata_wire::{Event, Kind};
use tokio::sync::mpsc::Sender;

use crate::algo::Book;
use crate::core::{Input, Record};

/// The state kinds an algo's book is made of.
pub const BOOK_KINDS: [Kind; 4] = [Kind::Positions, Kind::Orders, Kind::Balances, Kind::Margin];

/// Connect as the `algos` identity.
pub async fn connect(url: &str, password: &str) -> Result<async_nats::Client, String> {
    async_nats::ConnectOptions::with_user_and_password(GALATA_ALGOS.into(), password.into())
        .custom_inbox_prefix(GALATA_ALGOS_INBOX)
        .request_timeout(Some(Duration::from_secs(5)))
        .connect(url)
        .await
        .map_err(|e| format!("the bus at {url} could not be reached as {GALATA_ALGOS}: {e}"))
}

async fn bucket(js: &jetstream::Context) -> Result<kv::Store, String> {
    js.get_key_value(ALGOS_BUCKET)
        .await
        .map_err(|e| format!("the algo records could not be opened: {e}"))
}

/// **An algo's record as it stands**; `None` where it has none.
pub async fn record(js: &jetstream::Context, name: &str) -> Result<Option<Record>, String> {
    let entry = bucket(js)
        .await?
        .get(name)
        .await
        .map_err(|e| format!("the record of {name} could not be read: {e}"))?;
    Ok(entry.and_then(|bytes| serde_json::from_slice(&bytes).ok()))
}

/// **Follow an algo's record for good**, each change as [`Input::Record`].
pub async fn watch_record(js: jetstream::Context, name: String, tx: Sender<Input>) {
    loop {
        let watched = async {
            let mut entries = bucket(&js)
                .await?
                .watch_with_history(&name)
                .await
                .map_err(|e| e.to_string())?;
            while let Some(entry) = entries.next().await {
                let entry = entry.map_err(|e| e.to_string())?;
                let record = match entry.operation {
                    kv::Operation::Put => serde_json::from_slice::<Record>(&entry.value).ok(),
                    kv::Operation::Delete | kv::Operation::Purge => None,
                };
                if tx.send(Input::Record(record)).await.is_err() {
                    return Ok::<_, String>(());
                }
            }
            Ok(())
        };
        if let Err(error) = watched.await {
            tracing::warn!(%error, "the algo's record is not being followed; asking again");
        }
        if tx.is_closed() {
            return;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// **The market window, through one consumer** whose filters are one
/// wildcard per instrument; refused where the broker did not take them all.
pub async fn market(
    js: jetstream::Context,
    filters: Vec<String>,
    tx: Sender<Input>,
) -> Result<(), String> {
    if filters.is_empty() {
        return Ok(());
    }
    let consumer = js
        .get_stream(MARKET_STREAM)
        .await
        .map_err(|e| format!("the market window: {e}"))?
        .create_consumer(OrderedConfig {
            filter_subjects: filters.clone(),
            deliver_policy: DeliverPolicy::New,
            ..Default::default()
        })
        .await
        .map_err(|e| format!("a consumer of the market window: {e}"))?;
    // A server before 2.10 takes `filter_subjects` and ignores it.
    let mut held = consumer.cached_info().config.filter_subjects.clone();
    held.sort();
    if held != filters {
        return Err(format!(
            "the broker holds the filters {held:?}, not {filters:?}: multi-filter consumers \
             need nats-server 2.10 or later"
        ));
    }
    let mut messages = consumer.messages().await.map_err(|e| e.to_string())?;
    while let Some(message) = messages.next().await {
        let message = message.map_err(|e| e.to_string())?;
        if let Ok(envelope) = galata_broker::decode(&message.payload)
            && tx.send(Input::Market(envelope)).await.is_err()
        {
            return Ok(());
        }
    }
    Ok(())
}

/// The subjects of one paper account.
pub fn account_filter(alias: &str) -> String {
    format!("accounts.{PAPER_VENUE}.{alias}.>")
}

/// **Its own paper account's events** from now on.
pub async fn account(
    js: jetstream::Context,
    alias: String,
    tx: Sender<Input>,
) -> Result<(), String> {
    let mut messages = js
        .get_stream(ACCOUNT_STREAM)
        .await
        .map_err(|e| format!("the account window: {e}"))?
        .create_consumer(OrderedConfig {
            filter_subject: account_filter(&alias),
            deliver_policy: DeliverPolicy::New,
            ..Default::default()
        })
        .await
        .map_err(|e| format!("a consumer of the account window: {e}"))?
        .messages()
        .await
        .map_err(|e| e.to_string())?;
    while let Some(message) = messages.next().await {
        let message = message.map_err(|e| e.to_string())?;
        if let Ok(envelope) = galata_broker::decode(&message.payload)
            && tx.send(Input::Account(envelope)).await.is_err()
        {
            return Ok(());
        }
    }
    Ok(())
}

/// **Its account as it stands**: each state kind's newest complete set, the
/// last message on its subject. A kind never published is an empty set.
pub async fn book(js: &jetstream::Context, alias: &str) -> Result<Book, String> {
    let stream = js
        .get_stream(ACCOUNT_STREAM)
        .await
        .map_err(|e| format!("the account window: {e}"))?;
    let mut book = Book::default();
    for kind in BOOK_KINDS {
        let subject = format!("accounts.{PAPER_VENUE}.{alias}.{}", kind.as_str());
        let rows = match stream.get_last_raw_message_by_subject(&subject).await {
            Ok(message) => match galata_broker::decode(&message.payload) {
                Ok(envelope) => match envelope.event {
                    Event::StateSet(set) => set.rows,
                    _ => Vec::new(),
                },
                Err(_) => Vec::new(),
            },
            Err(_) => Vec::new(),
        };
        book.sets.insert(kind, rows);
    }
    Ok(book)
}

// ---- an algo on a real account (add-hyperliquid-algo-execution) -------------------

/// Where an algo on a real account reads: its account and its strategy.
#[derive(Debug, Clone)]
pub struct RealAccount {
    /// The venue.
    pub venue: String,
    /// The shared account.
    pub alias: String,
    /// Its strategy.
    pub strategy: String,
    /// The algo's name: its orders are named back to it by its own ids.
    pub name: String,
}

impl RealAccount {
    fn window(&self, kind: &str) -> String {
        galata_broker::streams::strategy_subject(&self.venue, &self.alias, &self.strategy, kind)
    }

    fn shared(&self, kind: Kind) -> String {
        format!("accounts.{}.{}.{}", self.venue, self.alias, kind.as_str())
    }
}

/// **Its strategy's window, and the account's shared balances and margin**,
/// from now on, handed as a paper account's events are.
pub async fn real_account(
    js: jetstream::Context,
    account: RealAccount,
    tx: Sender<Input>,
) -> Result<(), String> {
    use galata_wire::exec::window::{OpenOrders, Positions, Refusal, StrategyFill};
    let window = js
        .get_stream(galata_broker::streams::STRATEGY_WINDOW_STREAM)
        .await
        .map_err(|e| format!("the strategy window: {e}"))?
        .create_consumer(OrderedConfig {
            filter_subjects: crate::real::WINDOW_KINDS
                .iter()
                .map(|k| account.window(k))
                .collect(),
            deliver_policy: DeliverPolicy::New,
            ..Default::default()
        })
        .await
        .map_err(|e| format!("a consumer of the strategy window: {e}"))?
        .messages()
        .await
        .map_err(|e| e.to_string())?;
    let shared = js
        .get_stream(ACCOUNT_STREAM)
        .await
        .map_err(|e| format!("the account window: {e}"))?
        .create_consumer(OrderedConfig {
            filter_subjects: crate::real::SHARED_KINDS
                .iter()
                .map(|k| account.shared(*k))
                .collect(),
            deliver_policy: DeliverPolicy::New,
            ..Default::default()
        })
        .await
        .map_err(|e| format!("a consumer of the account window: {e}"))?
        .messages()
        .await
        .map_err(|e| e.to_string())?;
    let mut both =
        futures_util::stream::select(window.map(|m| (true, m)), shared.map(|m| (false, m)));
    let (v, a, name) = (&account.venue, &account.alias, &account.name);
    // Each order's life told from the sets (`real::Lifecycle`), and a tick so
    // an order gone with no fill is told once its grace has passed.
    let mut lifecycle = crate::real::Lifecycle::default();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let message = tokio::select! {
            message = both.next() => match message {
                Some(message) => message,
                None => return Ok(()),
            },
            _ = tick.tick() => {
                for update in lifecycle.due(crate::real::now_ms()) {
                    if tx.send(Input::Account(update)).await.is_err() {
                        return Ok(());
                    }
                }
                continue;
            }
        };
        let (from_window, message) = message;
        let message = message.map_err(|e| e.to_string())?;
        let mut told = Vec::new();
        let mut before = None;
        let input = if from_window {
            let kind = message
                .subject
                .as_str()
                .rsplit('.')
                .next()
                .unwrap_or_default();
            let p = &message.payload;
            match kind {
                "fills" => serde_json::from_slice::<StrategyFill>(p)
                    .ok()
                    .and_then(|f| {
                        // An order no set has shown is named before its fill.
                        before = lifecycle.before_fill(v, a, name, &f, crate::real::now_ms());
                        crate::real::fill(v, a, &f)
                    })
                    .map(|fill| {
                        told = lifecycle.fill(&fill, crate::real::now_ms());
                        Input::Account(fill)
                    }),
                "positions" => serde_json::from_slice::<Positions>(p)
                    .ok()
                    .and_then(|x| crate::real::positions(v, a, &x))
                    .map(Input::Account),
                "open_orders" => serde_json::from_slice::<OpenOrders>(p)
                    .ok()
                    .and_then(|x| crate::real::open_orders(v, a, name, &x))
                    .map(|set| {
                        told = lifecycle.orders(&set, crate::real::now_ms());
                        Input::Account(set)
                    }),
                "refusals" => serde_json::from_slice::<Refusal>(p).ok().map(|r| {
                    let (client_order_id, reason) = crate::real::refused(name, &r);
                    Input::Refused {
                        client_order_id,
                        reason,
                    }
                }),
                _ => None,
            }
        } else {
            galata_broker::decode(&message.payload)
                .ok()
                .map(Input::Account)
        };
        // The set or the fill first, then what it told of each order's life;
        // before a fill, the order it names where nothing has named it.
        for input in before
            .map(Input::Account)
            .into_iter()
            .chain(input)
            .chain(told.into_iter().map(Input::Account))
        {
            if tx.send(input).await.is_err() {
                return Ok(());
            }
        }
    }
}

/// **Its book on a real account**: its strategy's positions and open orders
/// from the window, and the account's shared balances and margin.
pub async fn real_book(js: &jetstream::Context, account: &RealAccount) -> Result<Book, String> {
    use galata_wire::exec::window::{OpenOrders, Positions};
    let window = js
        .get_stream(galata_broker::streams::STRATEGY_WINDOW_STREAM)
        .await
        .map_err(|e| format!("the strategy window: {e}"))?;
    let accounts = js
        .get_stream(ACCOUNT_STREAM)
        .await
        .map_err(|e| format!("the account window: {e}"))?;
    let rows_of = |e: Option<galata_wire::Envelope>| match e.map(|e| e.event) {
        Some(Event::StateSet(set)) => set.rows,
        _ => Vec::new(),
    };
    let mut book = Book::default();
    let positions = window
        .get_last_raw_message_by_subject(&account.window("positions"))
        .await
        .ok()
        .and_then(|m| serde_json::from_slice::<Positions>(&m.payload).ok())
        .and_then(|p| crate::real::positions(&account.venue, &account.alias, &p));
    book.sets.insert(Kind::Positions, rows_of(positions));
    let orders = window
        .get_last_raw_message_by_subject(&account.window("open_orders"))
        .await
        .ok()
        .and_then(|m| serde_json::from_slice::<OpenOrders>(&m.payload).ok())
        .and_then(|o| crate::real::open_orders(&account.venue, &account.alias, &account.name, &o));
    book.sets.insert(Kind::Orders, rows_of(orders));
    for kind in crate::real::SHARED_KINDS {
        let shared = accounts
            .get_last_raw_message_by_subject(&account.shared(kind))
            .await
            .ok()
            .and_then(|m| galata_broker::decode(&m.payload).ok());
        book.sets.insert(kind, rows_of(shared));
    }
    Ok(book)
}
