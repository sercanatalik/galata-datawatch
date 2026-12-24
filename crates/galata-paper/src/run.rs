//! **The service**: the runner between the bus and its record (design D1, D4).
//!
//! ```text
//!   start      the record: checkpoint + journal
//!   catch up   MARKETS from the checkpoint's sequence (or each subject's last
//!              message, with no checkpoint), putting back the journal, until
//!              the window has nothing pending
//!   live       MARKETS and PAPER_ORDERS together; each command journaled,
//!              then applied
//!   publish    every output, in order, acknowledged by ACCOUNTS before the
//!              next; the cursor skips those a replay produces again
//!   project    every minute, each account's events and newest state as the
//!              ledger's projection, for galata-markets
//! ```
//!
//! **No command is read before the catch-up ends**: an order filled against a
//! replayed, hour-old quote would be a fill at a price nobody could have had.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use async_nats::jetstream::consumer::pull::Ordered;
use async_nats::jetstream::{self, consumer::DeliverPolicy, consumer::pull::OrderedConfig};
use futures_util::StreamExt;
use galata_broker::{
    AccountPublisher, BrokerIdentity, GALATA_PAPER, GALATA_PAPER_INBOX, JetStreamPublisher,
    Subject, decode, password_var,
};
use galata_datawatch::ledger::project;
use galata_wire::{Account, Address, Envelope, Event, Kind};

use crate::core::Config;
use crate::core::command::Message;
use crate::runner::{Outputs, Runner};
use crate::store::Store;

/// What the service runs with.
#[derive(Debug, Clone)]
pub struct Settings {
    /// The broker.
    pub broker_url: String,
    /// Its broker password.
    pub password: String,
    /// Its record: journal, checkpoint, cursor, events.
    pub root: PathBuf,
    /// Where paper accounts are projected, for galata-markets.
    pub tape: PathBuf,
    /// The status folder: its report, `paper.json`, is written there, for
    /// the deployment's health. `None` writes none.
    pub status: Option<PathBuf>,
    /// The engine's settings.
    pub config: Config,
    /// How much engine time between checkpoints.
    pub checkpoint_micros: i64,
    /// How often the projection is rewritten.
    pub projection_every: Duration,
}

/// The kinds a paper account's projection holds.
pub const PROJECTED: [Kind; 9] = [
    Kind::Fills,
    Kind::FundingPayments,
    Kind::OrderUpdates,
    Kind::LedgerUpdates,
    Kind::PnlHistory,
    Kind::Positions,
    Kind::Balances,
    Kind::Margin,
    Kind::Orders,
];

/// How often the report is written.
const REPORT_EVERY: Duration = Duration::from_secs(10);

/// **The service's report** (`paper.json`, for the deployment's health): when
/// it was written, whether the replay has caught up, how far the market data
/// it executed against has reached, and what waits for the account stream.
/// Counts and times only: no account's figures.
struct Reporter {
    path: Option<PathBuf>,
    unpublished_since: Option<i64>,
    last: Option<tokio::time::Instant>,
}

impl Reporter {
    fn write(&mut self, runner: &Runner, published: u64, caught_up: bool, force: bool) {
        let Some(path) = &self.path else { return };
        if !force && self.last.is_some_and(|t| t.elapsed() < REPORT_EVERY) {
            return;
        }
        self.last = Some(tokio::time::Instant::now());
        let now = wall_micros();
        let unpublished = runner.outputs().saturating_sub(published);
        if unpublished == 0 {
            self.unpublished_since = None;
        } else if self.unpublished_since.is_none() {
            self.unpublished_since = Some(now);
        }
        let report = serde_json::json!({
            "service": "paper",
            "at_micros": now,
            "caught_up": caught_up,
            "market_seq": runner.market_seq(),
            "order_seq": runner.order_seq(),
            "market_micros": runner.engine().now(),
            "accounts": runner.engine().accounts().len(),
            "outputs": runner.outputs(),
            "published": published,
            "unpublished": unpublished,
            "unpublished_since_micros": self.unpublished_since,
        });
        let partial = path.with_extension("partial");
        let written = std::fs::write(&partial, report.to_string())
            .and_then(|()| std::fs::rename(&partial, path));
        if let Err(e) = written {
            tracing::warn!(error = %e, "the report was not written");
        }
    }
}

/// The one clock this service reads: when its report was written.
fn wall_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

struct Publication {
    store: Store,
    publisher: JetStreamPublisher,
    published: u64,
    /// Each account's newest set of each state kind, for the projection.
    newest: BTreeMap<(Account, Kind), Envelope>,
}

impl Publication {
    /// Publish outputs in order, each acknowledged before the next; one the
    /// cursor holds is not sent again.
    async fn send(&mut self, out: Outputs) -> Result<(), String> {
        for refusal in &out.refusals {
            tracing::warn!(%refusal, "a paper command changed nothing");
        }
        for (n, envelope) in out.numbered {
            if let (Address::Account { account, .. }, Event::StateSet(set)) =
                (&envelope.address, &envelope.event)
            {
                self.newest
                    .insert((account.clone(), set.kind), envelope.clone());
            }
            if n <= self.published {
                continue;
            }
            let subject = Subject::of(&envelope)
                .ok_or_else(|| format!("output {n} has no account subject"))?;
            let id = format!("paper-{n}");
            let mut backoff = Duration::from_millis(250);
            loop {
                match self.publisher.publish_acked(&subject, &id, &envelope).await {
                    Ok(_) => break,
                    Err(e) => {
                        tracing::warn!(error = %e, output = n, "not acknowledged; sending again");
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_secs(10));
                    }
                }
            }
            if let Address::Account { account, .. } = &envelope.address
                && !matches!(envelope.event, Event::StateSet(_))
            {
                self.store
                    .keep_event(account, &envelope)
                    .map_err(|e| e.to_string())?;
            }
            self.published = n;
            self.store.published(n).map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Rewrite each account's projection: its events, and its newest sets row
    /// by row.
    fn project(&self, tape: &std::path::Path) -> Result<(), String> {
        for alias in self.store.accounts().map_err(|e| e.to_string())? {
            let mut rows = self.store.events(&alias).map_err(|e| e.to_string())?;
            let mut orders_read = None;
            for ((account, kind), set) in &self.newest {
                if *account != alias {
                    continue;
                }
                if *kind == Kind::Orders {
                    orders_read = Some(set.recv_micros);
                }
                if let Event::StateSet(state) = &set.event {
                    rows.extend(state.rows.iter().map(|row| Envelope {
                        event: row.clone(),
                        ..set.clone()
                    }));
                }
            }
            project::write_kinds(
                tape,
                crate::core::PAPER,
                alias.as_str(),
                &rows,
                &PROJECTED,
                orders_read,
            )
            .map_err(|e| format!("projecting {alias}: {e}"))?;
        }
        Ok(())
    }
}

async fn market_reader(
    js: &jetstream::Context,
    deliver: DeliverPolicy,
) -> Result<(Ordered, bool), String> {
    let consumer = js
        .get_stream(galata_broker::streams::MARKET_STREAM)
        .await
        .map_err(|e| format!("the market window: {e}"))?
        .create_consumer(OrderedConfig {
            filter_subject: "markets.>".into(),
            deliver_policy: deliver,
            ..Default::default()
        })
        .await
        .map_err(|e| format!("the market window's consumer: {e}"))?;
    let backlog = consumer.cached_info().num_pending > 0;
    let messages = consumer.messages().await.map_err(|e| e.to_string())?;
    Ok((messages, backlog))
}

async fn order_reader(js: &jetstream::Context, from: u64) -> Result<Ordered, String> {
    js.get_stream(galata_broker::streams::PAPER_ORDER_STREAM)
        .await
        .map_err(|e| format!("the paper order stream: {e}"))?
        .create_consumer(OrderedConfig {
            filter_subject: "paper.orders.>".into(),
            deliver_policy: DeliverPolicy::ByStartSequence {
                start_sequence: from,
            },
            ..Default::default()
        })
        .await
        .map_err(|e| format!("the paper order stream's consumer: {e}"))?
        .messages()
        .await
        .map_err(|e| e.to_string())
}

// Ordered consumers are ephemeral. A broker can forget both while the
// connection is down. Resume from applied sequences, never a fresh snapshot.
async fn resume_readers(
    js: &jetstream::Context,
    market: u64,
    order: u64,
) -> Result<(Ordered, Ordered, bool), String> {
    let orders = order_reader(js, order).await?;
    let (markets, backlog) = market_reader(
        js,
        DeliverPolicy::ByStartSequence {
            start_sequence: market,
        },
    )
    .await?;
    Ok((markets, orders, backlog))
}

/// Run until `stop` resolves, or something cannot go on.
pub async fn run(
    settings: Settings,
    stop: impl std::future::Future<Output = ()>,
) -> Result<(), String> {
    let store = Store::open(&settings.root).map_err(|e| e.to_string())?;
    project_root(&settings.tape)?;
    let mut runner = Runner::start(
        settings.config.clone(),
        store.clone(),
        settings.checkpoint_micros,
    )
    .map_err(|e| e.to_string())?;
    let identity =
        BrokerIdentity::new(GALATA_PAPER, &settings.password, password_var(GALATA_PAPER));
    let publisher =
        JetStreamPublisher::connect(&settings.broker_url, &identity, GALATA_PAPER_INBOX)
            .await
            .map_err(|e| e.to_string())?;
    // A watch version preserves a fast disconnect/reconnect even when the
    // runner is waiting for an account publication to be acknowledged.
    let (link, mut connected) = tokio::sync::watch::channel(true);
    let client = async_nats::ConnectOptions::with_user_and_password(
        GALATA_PAPER.into(),
        settings.password.clone(),
    )
    .custom_inbox_prefix(GALATA_PAPER_INBOX)
    .event_callback(move |event| {
        let state = match event {
            async_nats::Event::Connected => Some(true),
            async_nats::Event::Disconnected => Some(false),
            _ => None,
        };
        if let Some(up) = state {
            link.send_if_modified(|old| std::mem::replace(old, up) != up);
        }
        std::future::ready(())
    })
    .retry_on_initial_connect()
    .connect(&settings.broker_url)
    .await
    .map_err(|e| format!("the bus at {}: {e}", settings.broker_url))?;
    let js = jetstream::new(client);
    let mut reporter = Reporter {
        path: settings
            .status
            .as_ref()
            .map(|dir| dir.join(galata_datawatch::health::PAPER_REPORT)),
        unpublished_since: None,
        last: None,
    };
    let mut publication = Publication {
        store: store.clone(),
        publisher,
        published: store.publication().map_err(|e| e.to_string())?,
        newest: BTreeMap::new(),
    };

    let deliver = if runner.started_fresh() {
        DeliverPolicy::LastPerSubject
    } else {
        DeliverPolicy::ByStartSequence {
            start_sequence: runner.market_from(),
        }
    };
    let (mut markets, _) = market_reader(&js, deliver).await?;
    tracing::info!(
        fresh = runner.started_fresh(),
        from = runner.market_from(),
        journaled = runner.replaying(),
        "catching up on the market window"
    );

    // Catch up: no command is read until the window has nothing pending.
    reporter.write(&runner, publication.published, false, true);
    let mut expected = (!runner.started_fresh()).then(|| runner.market_from());
    loop {
        let Some(message) = markets.next().await else {
            return Err("the market window closed during the catch-up".into());
        };
        let message = match message {
            Ok(message) => message,
            Err(e) => {
                tracing::warn!(error = %e, "the market window's consumer: recovering");
                continue;
            }
        };
        let info = message.info().map_err(|e| e.to_string())?;
        let (seq, pending) = (info.stream_sequence, info.pending);
        if let Some(want) = expected.take()
            && seq > want
        {
            tracing::warn!(
                from = want,
                to = seq - 1,
                "the market window no longer holds these sequences: they are not replayed, \
                 and nothing filled from them"
            );
        }
        if let Ok(envelope) = decode(&message.payload) {
            let out = runner.market(seq, envelope).map_err(|e| e.to_string())?;
            publication.send(out).await?;
        }
        reporter.write(&runner, publication.published, false, false);
        if pending == 0 {
            break;
        }
    }
    let out = runner.caught_up();
    publication.send(out).await?;
    runner.checkpoint().map_err(|e| e.to_string())?;
    tracing::info!(
        market_seq = runner.market_seq(),
        "caught up; reading paper orders"
    );
    reporter.write(&runner, publication.published, true, true);

    let mut orders = order_reader(&js, runner.orders_from()).await?;
    let mut reopen = false;
    let mut catching_up = false;
    let mut projection = tokio::time::interval(settings.projection_every);
    let mut reporting = tokio::time::interval(REPORT_EVERY);
    tokio::pin!(stop);
    loop {
        if reopen || connected.has_changed().map_err(|e| e.to_string())? {
            reporter.write(&runner, publication.published, false, true);
            let recovery = async {
                loop {
                    connected
                        .wait_for(|up| *up)
                        .await
                        .map_err(|e| e.to_string())?;
                    match resume_readers(&js, runner.market_from(), runner.orders_from()).await {
                        Ok(readers) => return Ok::<_, String>(readers),
                        Err(e) => {
                            tracing::warn!(error = %e, "retrying paper readers");
                            tokio::time::sleep(Duration::from_millis(500)).await;
                        }
                    }
                }
            };
            (markets, orders, catching_up) = tokio::select! {
                () = &mut stop => break,
                result = recovery => result?,
            };
            reopen = false;
            // A quiet market has no next message to signal catch-up.
            if !connected.has_changed().map_err(|e| e.to_string())? {
                reporter.write(&runner, publication.published, !catching_up, true);
            }
            continue;
        }
        tokio::select! {
            () = &mut stop => break,
            change = connected.changed() => {
                change.map_err(|e| e.to_string())?;
                reopen = true;
            }
            message = markets.next() => {
                let message = match message.ok_or("the market window closed")? {
                    Ok(message) => message,
                    Err(e) => {
                        tracing::warn!(error = %e, "the market window's consumer: recovering");
                        reopen = true;
                        continue;
                    }
                };
                let info = message.info().map_err(|e| e.to_string())?;
                let (seq, pending) = (info.stream_sequence, info.pending);
                if let Ok(envelope) = decode(&message.payload) {
                    let out = runner.market(seq, envelope).map_err(|e| e.to_string())?;
                    publication.send(out).await?;
                }
                if catching_up && pending == 0 {
                    catching_up = false;
                    reporter.write(&runner, publication.published, true, true);
                }
            }
            message = orders.next(), if !catching_up => {
                if connected.has_changed().map_err(|e| e.to_string())? {
                    continue;
                }
                let message = match message.ok_or("the paper order stream closed")? {
                    Ok(message) => message,
                    Err(e) => {
                        tracing::warn!(error = %e, "the paper order stream's consumer: recovering");
                        reopen = true;
                        continue;
                    }
                };
                let seq = message.info().map_err(|e| e.to_string())?.stream_sequence;
                match serde_json::from_slice::<Message>(&message.payload) {
                    Ok(command) => {
                        let out = runner.command(seq, command).map_err(|e| e.to_string())?;
                        publication.send(out).await?;
                    }
                    Err(e) => tracing::error!(seq, error = %e, "a paper order that does not read; not applied"),
                }
            }
            _ = reporting.tick() => {
                reporter.write(&runner, publication.published, !catching_up, true);
            }
            _ = projection.tick() => {
                if let Err(e) = publication.project(&settings.tape) {
                    tracing::error!(error = %e, "the projection was not written");
                }
            }
        }
    }
    runner.checkpoint().map_err(|e| e.to_string())?;
    publication.project(&settings.tape)?;
    Ok(())
}

fn project_root(tape: &std::path::Path) -> Result<(), String> {
    galata_datawatch::ledger::accounts::check_root(tape).map_err(|e| e.to_string())
}
