//! **What an algo reads from the bus**, as the one `algos` identity, which
//! may read and publish nothing (design D6 and D7).
//!
//! ```text
//!   MARKETS   one ordered consumer, filter_subjects = markets.<venue>.<ticker>.> per instrument
//!   ACCOUNTS  one ordered consumer, accounts.paper.<alias>.>, and each state kind's newest set
//!   ALGOS     a watch of its own record
//! ```
//!
//! **Each window is followed for good** ([`Window`]). A consumer the broker
//! loses (a restart of the broker, say) is made again by the runner itself,
//! from a sequence it chose: an account's or a strategy's window from the
//! message after the last one handed, so nothing is missed and nothing is
//! handed twice; the market window from the newest message, so no price that
//! went stale meanwhile is handed as news. Until 2026-12-06 the first error of
//! a market or account window ended it, and the runner ran on, enabled and
//! reporting, with neither (`runner-windows-recover`).

use std::time::Duration;

use async_nats::jetstream::consumer::DeliverPolicy;
use async_nats::jetstream::consumer::pull::{Ordered, OrderedConfig};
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

/// Where a window takes up again once its consumer is made anew.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resume {
    /// From the message after the last one handed: what was published while
    /// it was lost is handed, once. An account's and a strategy's window.
    Gapless,
    /// From the newest message: what was published while it was lost is
    /// skipped. The market window, whose missed prices are stale by then.
    Latest,
}

/// The first wait before a lost window's consumer is made again.
pub const RETRY_FIRST: Duration = Duration::from_secs(1);
/// The longest wait between attempts.
pub const RETRY_MAX: Duration = Duration::from_secs(30);

/// **The first stream sequence a new consumer delivers**: after the last one
/// handed where the window resumes gapless and has handed one; else after the
/// stream's newest, as `DeliverPolicy::New` would, but known.
pub fn resume_from(resume: Resume, next: Option<u64>, newest: u64) -> u64 {
    match (resume, next) {
        (Resume::Gapless, Some(next)) => next,
        _ => newest + 1,
    }
}

/// **One window of a stream, followed for good.** [`Window::next`] answers
/// the next message and never fails: a consumer that errs or ends is dropped
/// and made again, by [`resume_from`], waiting [`RETRY_FIRST`] and doubling to
/// [`RETRY_MAX`] while the broker refuses.
///
/// **Nothing is handed twice.** A message at a sequence before the window's
/// next is dropped. async-nats makes an ordered consumer again by itself on a
/// deleted consumer or missed heartbeats, from its own last sequence, and
/// from the stream's very first where it has delivered none (`DeliverPolicy::
/// All`): a quiet strategy window would hand its whole history as new fills.
pub struct Window {
    js: jetstream::Context,
    stream: &'static str,
    filters: Vec<String>,
    what: &'static str,
    resume: Resume,
    next: Option<u64>,
    messages: Option<Ordered>,
    wait: Duration,
}

impl Window {
    /// A window of `stream` through `filters`, named `what` in the log. It is
    /// opened at the first [`Window::next`].
    pub fn new(
        js: jetstream::Context,
        stream: &'static str,
        filters: Vec<String>,
        what: &'static str,
        resume: Resume,
    ) -> Window {
        Window {
            js,
            stream,
            filters,
            what,
            resume,
            next: None,
            messages: None,
            wait: RETRY_FIRST,
        }
    }

    /// The first sequence not yet handed, once the window has been opened.
    pub fn next_sequence(&self) -> Option<u64> {
        self.next
    }

    /// **A consumer from the sequence [`resume_from`] chooses**, refused where
    /// the broker did not take every filter.
    async fn open(&mut self) -> Result<Ordered, String> {
        let stream = self
            .js
            .get_stream(self.stream)
            .await
            .map_err(|e| format!("{}: {e}", self.what))?;
        let from = resume_from(
            self.resume,
            self.next,
            stream.cached_info().state.last_sequence,
        );
        let mut config = OrderedConfig {
            deliver_policy: DeliverPolicy::ByStartSequence {
                start_sequence: from,
            },
            ..Default::default()
        };
        // One filter as `filter_subject`, as the broker states one back.
        match self.filters.as_slice() {
            [one] => config.filter_subject = one.clone(),
            _ => config.filter_subjects = self.filters.clone(),
        }
        let consumer = stream
            .create_consumer(config)
            .await
            .map_err(|e| format!("a consumer of {}: {e}", self.what))?;
        if self.filters.len() > 1 {
            // A server before 2.10 takes `filter_subjects` and ignores it.
            let mut held = consumer.cached_info().config.filter_subjects.clone();
            let mut wanted = self.filters.clone();
            held.sort();
            wanted.sort();
            if held != wanted {
                return Err(format!(
                    "the broker holds the filters {held:?}, not {wanted:?}: multi-filter \
                     consumers need nats-server 2.10 or later"
                ));
            }
        }
        let messages = consumer
            .messages()
            .await
            .map_err(|e| format!("the messages of {}: {e}", self.what))?;
        self.next = Some(from);
        Ok(messages)
    }

    /// **The next message**, waiting as long as it takes.
    pub async fn next(&mut self) -> jetstream::Message {
        loop {
            if self.messages.is_none() {
                match self.open().await {
                    Ok(messages) => {
                        tracing::info!(window = self.what, from = self.next, "following");
                        self.messages = Some(messages);
                    }
                    Err(error) => {
                        tracing::warn!(
                            window = self.what,
                            %error,
                            retry_in_s = self.wait.as_secs(),
                            "not being read; asking again"
                        );
                        self.pause().await;
                        continue;
                    }
                }
            }
            let Some(messages) = self.messages.as_mut() else {
                continue;
            };
            let lost = match messages.next().await {
                Some(Ok(message)) => {
                    let Ok(info) = message.info() else {
                        continue;
                    };
                    let seq = info.stream_sequence;
                    if self.next.is_some_and(|next| seq < next) {
                        continue;
                    }
                    self.next = Some(seq + 1);
                    self.wait = RETRY_FIRST;
                    return message;
                }
                Some(Err(error)) => error.to_string(),
                None => "its consumer ended".to_string(),
            };
            tracing::warn!(
                window = self.what,
                error = lost,
                resume = ?self.resume,
                after = self.next,
                "lost; following it again"
            );
            self.messages = None;
            self.pause().await;
        }
    }

    async fn pause(&mut self) {
        tokio::time::sleep(self.wait).await;
        self.wait = (self.wait * 2).min(RETRY_MAX);
    }
}

/// A window as a stream of its messages that never ends: polled in a
/// `select!` beside a timer, a pending [`Window::next`] is kept, not dropped.
fn messages_of(window: Window) -> impl futures_util::Stream<Item = jetstream::Message> {
    futures_util::stream::unfold(window, |mut window| async move {
        let message = window.next().await;
        Some((message, window))
    })
}

/// **The market window, through one consumer** whose filters are one
/// wildcard per instrument, followed for good from the newest message.
pub async fn market(
    js: jetstream::Context,
    mut filters: tokio::sync::watch::Receiver<Vec<String>>,
    tx: Sender<Input>,
) -> Result<(), String> {
    // **Its filters may widen while it runs** (`add-derive-algo-execution`):
    // an option the algo follows joins them, and the window is opened again
    // on the new set from the newest message, as a lost one is.
    let mut current = filters.borrow_and_update().clone();
    let mut watching = true;
    loop {
        while current.is_empty() {
            if !watching || filters.changed().await.is_err() {
                return Ok(());
            }
            current = filters.borrow_and_update().clone();
        }
        let mut window = Window::new(
            js.clone(),
            MARKET_STREAM,
            current.clone(),
            "the market window",
            Resume::Latest,
        );
        loop {
            tokio::select! {
                biased;
                changed = filters.changed(), if watching => {
                    if changed.is_err() {
                        // Nobody widens it any more: the set stands.
                        watching = false;
                        continue;
                    }
                    let next = filters.borrow_and_update().clone();
                    if next != current {
                        current = next;
                        break;
                    }
                }
                message = window.next() => {
                    if let Ok(envelope) = galata_broker::decode(&message.payload)
                        && tx.send(Input::Market(envelope)).await.is_err()
                    {
                        return Ok(());
                    }
                }
            }
        }
    }
}

/// The subjects of one paper account.
pub fn account_filter(alias: &str) -> String {
    format!("accounts.{PAPER_VENUE}.{alias}.>")
}

/// **Its own paper account's events** from now on, followed for good with
/// no gap.
pub async fn account(
    js: jetstream::Context,
    alias: String,
    tx: Sender<Input>,
) -> Result<(), String> {
    let mut window = Window::new(
        js,
        ACCOUNT_STREAM,
        vec![account_filter(&alias)],
        "the account window",
        Resume::Gapless,
    );
    loop {
        let message = window.next().await;
        if let Ok(envelope) = galata_broker::decode(&message.payload)
            && tx.send(Input::Account(envelope)).await.is_err()
        {
            return Ok(());
        }
    }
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
/// from now on, handed as a paper account's events are; each followed for
/// good with no gap.
pub async fn real_account(
    js: jetstream::Context,
    account: RealAccount,
    tx: Sender<Input>,
) -> Result<(), String> {
    use galata_wire::exec::window::{OpenOrders, Positions, Refusal, StrategyFill};
    let window = Window::new(
        js.clone(),
        galata_broker::streams::STRATEGY_WINDOW_STREAM,
        crate::real::WINDOW_KINDS
            .iter()
            .map(|k| account.window(k))
            .collect(),
        "the strategy window",
        Resume::Gapless,
    );
    let shared = Window::new(
        js,
        ACCOUNT_STREAM,
        crate::real::SHARED_KINDS
            .iter()
            .map(|k| account.shared(*k))
            .collect(),
        "the account window",
        Resume::Gapless,
    );
    let mut both = Box::pin(futures_util::stream::select(
        messages_of(window).map(|m| (true, m)),
        messages_of(shared).map(|m| (false, m)),
    ));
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
        let mut told = Vec::new();
        let mut before = None;
        let mut resynced = Vec::new();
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
                    .and_then(|x| {
                        // The set first, then each resync it names: the
                        // core hands the algo those it has not had.
                        resynced = crate::real::resynced(v, &x);
                        crate::real::positions(v, a, &x)
                    })
                    .map(Input::Account),
                "open_orders" => serde_json::from_slice::<OpenOrders>(p)
                    .ok()
                    .and_then(|x| crate::real::open_orders(v, a, name, &x))
                    .map(|set| {
                        told = lifecycle.orders(&set, crate::real::now_ms());
                        Input::Account(set)
                    }),
                "order_updates" => {
                    serde_json::from_slice::<galata_wire::exec::window::OrderUpdate>(p)
                        .ok()
                        .filter(|u| u.by == "exec")
                        .and_then(|u| {
                            let id = crate::real::runner_id(name, &u.cloid)?;
                            match u.status.as_str() {
                                "unknown" => Some(Input::Uncertain(id)),
                                "withdrawal_owned" => Some(Input::WithdrawalOwned(id)),
                                "withdrawal_released" => Some(Input::WithdrawalReleased(id)),
                                _ => None,
                            }
                        })
                }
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
            .chain(
                resynced
                    .into_iter()
                    .map(|(instrument, at_ms)| Input::Resynced { instrument, at_ms }),
            )
        {
            if tx.send(input).await.is_err() {
                return Ok(());
            }
        }
    }
}

// A strategy with no publication yet has no previous projection. Transport,
// authorization and decoding failures cannot be treated as an empty set.
async fn projection<T: serde::de::DeserializeOwned>(
    window: &jetstream::stream::Stream,
    subject: String,
) -> Result<Option<T>, String> {
    match window.get_last_raw_message_by_subject(&subject).await {
        Ok(message) => serde_json::from_slice(&message.payload)
            .map(Some)
            .map_err(|_| format!("invalid strategy projection {subject}")),
        Err(e) if e.kind() == jetstream::stream::LastRawMessageErrorKind::NoMessageFound => {
            Ok(None)
        }
        Err(e) => Err(format!("unavailable strategy projection {subject}: {e}")),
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
    if let Some(p) = projection::<Positions>(&window, account.window("positions")).await? {
        let mut coins = std::collections::BTreeSet::new();
        if p.positions.iter().any(|r| !coins.insert(&r.coin)) {
            return Err("duplicate strategy position".into());
        }
        book.resynced = crate::real::resynced(&account.venue, &p)
            .into_iter()
            .collect();
        let rows = rows_of(crate::real::positions(&account.venue, &account.alias, &p));
        if rows.len() != p.positions.len() {
            return Err("incomplete strategy positions".into());
        }
        book.sets.insert(Kind::Positions, rows);
    } else {
        book.sets.insert(Kind::Positions, Vec::new());
    }
    if let Some(o) = projection::<OpenOrders>(&window, account.window("open_orders")).await? {
        let mut clients = std::collections::BTreeSet::new();
        let mut venues = std::collections::BTreeSet::new();
        for r in &o.orders {
            let id =
                crate::real::runner_id(&account.name, &r.cloid).ok_or("unowned strategy order")?;
            if !clients.insert(id)
                || !venues.insert(&r.order_id)
                || r.coin.trim().is_empty()
                || r.order_id.trim().is_empty()
                || r.price.is_none_or(|x| x <= galata_wire::Num::ZERO)
                || r.remaining.is_none_or(|x| x <= galata_wire::Num::ZERO)
                || r.trigger.is_some()
                || r.twap
            {
                return Err("incomplete or conflicting strategy orders".into());
            }
        }
        let rows = rows_of(crate::real::open_orders(
            &account.venue,
            &account.alias,
            &account.name,
            &o,
        ));
        if rows.len() != o.orders.len() {
            return Err("incomplete strategy orders".into());
        }
        book.sets.insert(Kind::Orders, rows);
    } else {
        book.sets.insert(Kind::Orders, Vec::new());
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_window_resumes_after_its_last_message_or_after_the_newest() {
        // Opened the first time: after the stream's newest, either way.
        assert_eq!(resume_from(Resume::Gapless, None, 41), 42);
        assert_eq!(resume_from(Resume::Latest, None, 41), 42);
        // Lost after handing up to 9: an account's window takes up at 10,
        // whatever came since; the market window at the newest.
        assert_eq!(resume_from(Resume::Gapless, Some(10), 41), 10);
        assert_eq!(resume_from(Resume::Latest, Some(10), 41), 42);
        // An empty stream: its first message.
        assert_eq!(resume_from(Resume::Gapless, None, 0), 1);
    }
}
