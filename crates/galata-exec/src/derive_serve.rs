//! **galata-exec on Derive, serving** (`add-derive-algo-execution`, task
//! 7.1): the bus as Hyperliquid's executor reads it ([`crate::bus`]), and what
//! Derive asks besides.
//!
//! ```text
//!   start      halts, the start cancel, the algo records, each window rebuilt
//!              from the venue's trade history (its label is the client id)
//!   orders     each command paced (cancels, renewals, new orders) and handled
//!   renewals   every second: each order past two-thirds of its lifetime,
//!              through the pacer; one refused or held past the bound lapses
//!   open       every few seconds, each subaccount's open orders: lapses
//!              found, and each strategy's resting orders published
//!   fills      the ledger's account window: by the order ids galata-exec
//!              learnt, else the venue asked whose the order is
//!   checks     the session key and MMP, every key_check_secs
//! ```
//!
//! **What galata-exec, not the ledger, tells the strategy window**: an MMP
//! order cancelled or lapsed leaves no record in the venue's history, which
//! the ledger reads (measured, `design/measured.md`). Fills still come from
//! the ledger.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::consumer::{DeliverPolicy, pull::OrderedConfig};
use async_nats::jetstream::{self, consumer::AckPolicy, consumer::pull, kv};
use futures_util::StreamExt;
use galata_broker::streams::{
    ACCOUNT_STREAM, ALGOS_BUCKET, EXEC_BUCKET, EXEC_ORDER_STREAM, exec_orders_subject,
    strategy_subject,
};
use galata_wire::exec::Command;
use galata_wire::exec::window::{OpenOrder, OpenOrders, StrategyFill};
use galata_wire::{Event, Kind, Side};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::bus::{
    ACCOUNT_KINDS, HEARTBEAT, REPLAY_BEFORE_MS, halt_key, halted, limits_of, numbers_of,
    records_of, send, start_time, who,
};
use crate::derive::{DeriveVenue, KeyGate, check_key};
use crate::derive_exec::DeriveExec;
use crate::derive_mmp::{MmpGate, read_mmp, traded_currencies};
use crate::derive_pace::{Kind as Paced, Pacer, RateLimited};
use crate::derive_renew::{Gone, Renewal};
use crate::exec::Outcome;
use crate::round::{Cursor, Read, Round};
use crate::run::{exec_status, write_status};
use crate::venue::now_ms;
use crate::window::{FillIn, Owner, Window, account_fill, strategy_by_number};

/// How often orders due a renewal are looked for.
pub const RENEW_EVERY: Duration = Duration::from_secs(1);

/// How often each subaccount's open orders are read: lapses, and each
/// strategy's resting orders.
pub const OPEN_EVERY: Duration = Duration::from_secs(5);

/// The trade history's page size, as the ledger reads it.
const PAGE_SIZE: u64 = 1000;

/// What the pacer holds: a command waiting for its turn, or a renewal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Item {
    /// The command being handled.
    Command,
    /// A renewal, by label.
    Renewal(String),
}

/// What Derive's serving is of.
pub struct DeriveServing {
    /// The status folder.
    pub status: PathBuf,
    /// The time the strategy window's books start, where one is set.
    pub books_from_ms: Option<u64>,
    /// How long a coin may differ before the difference is the hand's, ms.
    pub adopt_after_ms: u64,
    /// Require a durable placement claim before sending a new order.
    pub journal_placements: bool,
    /// How often the key and MMP are checked again.
    pub key_check: Duration,
    /// Days before the key's expiry from which to warn.
    pub warn_days: u32,
    /// The key's gate, shared with the executor.
    pub key: Arc<KeyGate>,
    /// MMP's gate, shared with the executor.
    pub mmp: Arc<MmpGate>,
    /// The pacer's shares and bound.
    pub matching_share: f64,
    /// The non-matching share.
    pub exec_share: f64,
    /// How long a renewal or new order may wait.
    pub max_wait_secs: u64,
}

/// **One trade of the venue's history as the window takes it**: its label
/// is its order's client id.
pub fn trade_fill(t: &Value) -> Option<FillIn> {
    let num = |field: &str| -> Option<Decimal> {
        match &t[field] {
            Value::String(s) => s.parse().ok(),
            Value::Number(n) => n.to_string().parse().ok(),
            _ => None,
        }
    };
    let side = match t["direction"].as_str()? {
        "buy" => Side::Bid,
        "sell" => Side::Ask,
        _ => return None,
    };
    let text = |field: &str| match &t[field] {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    };
    Some(FillIn {
        coin: text("instrument_name")?,
        side,
        size: num("trade_amount")?,
        price: num("trade_price")?,
        order_id: text("order_id")?,
        cloid: text("label"),
        trade_id: text("trade_id")?,
        time_ms: t["timestamp"].as_u64().unwrap_or(0),
        fee: num("trade_fee"),
    })
}

/// **A fill as its strategy is told it**: named by its order's label, as the
/// open-order sets name the order ([`open_by_strategy`]), so a fill of a
/// renewed order covers the order the algo knows.
pub fn named_by_label(mut fill: StrategyFill) -> StrategyFill {
    if !fill.cloid.is_empty() {
        fill.order_id = fill.cloid.clone();
    }
    fill
}

/// **Rebuild a subaccount's window** from the venue's trade history since
/// `from_ms`, page by page: how many fills were taken.
pub async fn rebuild<V: DeriveVenue>(
    venue: &V,
    subaccount_id: u64,
    window: &mut Window,
    strategy_of: impl Fn(&str) -> Option<String>,
    from_ms: u64,
    to_ms: u64,
) -> Result<usize, String> {
    let mut fills = Vec::new();
    let mut page = 1u64;
    loop {
        let answer = venue
            .private(
                "private/get_trade_history",
                json!({
                    "subaccount_id": subaccount_id,
                    "from_timestamp": from_ms,
                    "to_timestamp": to_ms,
                    "page": page,
                    "page_size": PAGE_SIZE,
                }),
            )
            .await
            .map_err(|e| e.to_string())?;
        fills.extend(
            answer["trades"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(trade_fill),
        );
        let pages = answer["pagination"]["num_pages"].as_u64().unwrap_or(1);
        if page >= pages {
            break;
        }
        page += 1;
    }
    fills.sort_by_key(|f| (f.time_ms, f.trade_id.clone()));
    let mut taken = 0;
    for f in fills {
        if window.take(f, &strategy_of).is_some() {
            taken += 1;
        }
    }
    window.rebuilt = true;
    Ok(taken)
}

/// **Whose an order is, as the venue states it**: its label. An order the
/// venue does not answer for (a cancelled or lapsed MMP order is gone from
/// it) is unanswered, never a hand order.
pub async fn owner<V: DeriveVenue>(venue: &V, subaccount_id: u64, order_id: &str) -> Owner {
    let ask = venue.private(
        "private/get_order",
        json!({ "subaccount_id": subaccount_id, "order_id": order_id }),
    );
    let Ok(Ok(order)) = tokio::time::timeout(crate::bus::ASK_TIMEOUT, ask).await else {
        return Owner::Unanswered;
    };
    match order["label"].as_str() {
        Some(label) if !label.is_empty() => Owner::Cloid(label.to_string()),
        Some(_) => Owner::Hand,
        None => Owner::Unanswered,
    }
}

/// **Each strategy's resting orders**, from the venue's open orders on a
/// subaccount: every strategy the records name, none where it has none.
///
/// **An order is named by its label, not the venue's order id.** A renewal,
/// and an amend, is `private/replace`: the venue gives the order a new id under
/// the same label. The algo runner follows each order by the id the window
/// names, and takes one gone from the set as cancelled; named by the venue's
/// id, every renewal read as the algo's order cancelled, and the algo placed
/// another beside it (2026-12-10, task 8.1).
pub fn open_by_strategy(
    open: &[Value],
    numbers: &BTreeMap<String, u16>,
) -> BTreeMap<String, Vec<OpenOrder>> {
    let of = strategy_by_number(numbers);
    let mut by: BTreeMap<String, Vec<OpenOrder>> =
        numbers.keys().map(|s| (s.clone(), Vec::new())).collect();
    for o in open {
        let Some(label) = o["label"].as_str() else {
            continue;
        };
        let Some(strategy) = of(label) else { continue };
        let num = |field: &str| o[field].as_str().and_then(|s| s.parse().ok());
        by.entry(strategy).or_default().push(OpenOrder {
            coin: o["instrument_name"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            side: if o["direction"] == "sell" {
                Side::Ask
            } else {
                Side::Bid
            },
            cloid: label.to_string(),
            order_id: label.to_string(),
            remaining: num("amount").map(|a: Decimal| a - num("filled_amount").unwrap_or_default()),
            price: num("limit_price"),
            trigger: None,
            twap: false,
        });
    }
    by
}

/// **A command's turn in the pacer**: renewals waiting ahead of it are sent
/// as they come up; `Err` where it waited past the bound.
pub async fn turn<V: DeriveVenue>(
    pacer: &mut Pacer<Item>,
    exec: &mut DeriveExec<V>,
    kind: Paced,
    instrument: &str,
    clock: impl Fn() -> u64,
) -> Result<Vec<Renewal>, RateLimited> {
    pacer.push(kind, instrument, Item::Command, clock());
    let mut renewed = Vec::new();
    loop {
        let now = clock();
        for (w, why) in pacer.overdue(now) {
            match w.item {
                Item::Command => return Err(why),
                Item::Renewal(label) => exec.lifetimes.refuse(&label, &why.to_string()),
            }
        }
        if let Some(w) = pacer.next(now) {
            match w.item {
                Item::Command => return Ok(renewed),
                Item::Renewal(label) => renewed.extend(exec.renew(&label, now).await),
            }
            continue;
        }
        let until = pacer.ready_at(now).unwrap_or(now + 1).max(now + 1);
        tokio::time::sleep(Duration::from_millis(until - now)).await;
    }
}

/// **Queue every renewal due, and send what the budget lets**, now; a
/// renewal held past the bound is refused and lapses.
pub async fn renew_due<V: DeriveVenue>(
    pacer: &mut Pacer<Item>,
    exec: &mut DeriveExec<V>,
    now: u64,
) -> Vec<Renewal> {
    for label in exec.lifetimes.due(now) {
        let instrument = exec.lifetimes.resting()[&label].terms.instrument.clone();
        pacer.push(
            Paced::Renewal,
            &instrument,
            Item::Renewal(label.clone()),
            now,
        );
        exec.lifetimes.queued(&label);
    }
    for (w, why) in pacer.overdue(now) {
        if let Item::Renewal(label) = w.item {
            exec.lifetimes.refuse(&label, &why.to_string());
        }
    }
    let mut out = Vec::new();
    while let Some(w) = pacer.next(now) {
        if let Item::Renewal(label) = w.item {
            out.extend(exec.renew(&label, now).await);
        }
    }
    out
}

/// The kind and instrument a command is paced as.
fn paced(command: &Command) -> (Paced, String) {
    match command {
        Command::Place(p) => (Paced::New, p.ticker.as_str().to_string()),
        Command::Amend { ticker, .. } => (Paced::Renewal, ticker.as_str().to_string()),
        Command::Cancel { ticker, .. } => (Paced::Cancel, ticker.as_str().to_string()),
        Command::CancelStrategy | Command::CancelStrategyProtective => {
            (Paced::Cancel, String::new())
        }
        Command::PlaceTwap(t) => (Paced::New, t.ticker.as_str().to_string()),
        Command::CancelTwap { ticker, .. } => (Paced::Cancel, ticker.as_str().to_string()),
        Command::AmendOid { ticker, .. } => (Paced::Renewal, ticker.as_str().to_string()),
        Command::CancelOid { ticker, .. } => (Paced::Cancel, ticker.as_str().to_string()),
    }
}

/// **One round of the open-orders read** (`execution-gateway`, "A round of
/// routine reads stops when its time is used"). Each account is asked in the
/// cursor's order, through one [`Round`]: the first read that fails, is
/// abandoned, or finds the round spent or the budget's read part used ends
/// it, and the next round starts with the accounts not asked. Returns each
/// answered account's open orders and how many reads were abandoned. An
/// account not answered is left out, so what galata-exec holds of it stays
/// as last read and no order is taken for gone.
pub async fn open_round<V: DeriveVenue>(
    exec: &DeriveExec<V>,
    pacer: &mut Pacer<Item>,
    cursor: &mut Cursor,
    aliases: &[String],
) -> (Vec<(String, Vec<Value>)>, u64) {
    let order = cursor.order(aliases);
    let mut round = Round::start();
    let mut answered = Vec::new();
    let mut asked = 0;
    let mut got = 0;
    for alias in &order {
        if pacer.read(now_ms()).is_err() {
            break;
        }
        let sub = exec.subaccounts().0[alias];
        let read = round
            .read(
                exec.venue()
                    .private("private/get_open_orders", json!({ "subaccount_id": sub })),
            )
            .await;
        match read {
            Read::Answered(answer) => {
                asked += 1;
                got += 1;
                answered.push((
                    alias.clone(),
                    answer["orders"].as_array().cloned().unwrap_or_default(),
                ));
            }
            Read::Failed(e) => {
                asked += 1;
                tracing::warn!(alias = alias.as_str(), error = %e, "the open orders could not be read: the round stops");
                break;
            }
            Read::Abandoned => {
                asked += 1;
                tracing::warn!(
                    alias = alias.as_str(),
                    read = "open orders",
                    "a routine read was abandoned: the venue did not answer in time; the round stops"
                );
                break;
            }
            Read::Spent => break,
        }
    }
    cursor.done(got, asked, order.len());
    (answered, round.abandoned())
}

/// **One round of the key and MMP checks**, through one [`Round`]. A check
/// answered is recorded as before; a failed one is recorded as before and
/// ends the round; an abandoned one records nothing, so the last check's
/// result stands. Returns how many reads were abandoned.
pub async fn checks_round<V: DeriveVenue>(
    venue: &V,
    subaccounts: &crate::derive::Subaccounts,
    (key, mmp, warn_days): (&KeyGate, &MmpGate, u32),
    traded: &BTreeMap<String, BTreeSet<String>>,
    now_ms: u64,
) -> u64 {
    let mut round = Round::start();
    match round
        .read(check_key(venue, subaccounts, now_ms, warn_days))
        .await
    {
        Read::Answered(standing) => key.record(Ok(standing)),
        Read::Failed(refusal) => {
            key.record(Err(refusal));
            return round.abandoned();
        }
        Read::Abandoned => {
            tracing::warn!(
                read = "key check",
                "a routine read was abandoned: the venue did not answer in time; the round stops"
            );
            return round.abandoned();
        }
        Read::Spent => return round.abandoned(),
    }
    match round.read(read_mmp(venue, subaccounts, traded)).await {
        Read::Answered(states) => mmp.record(Ok(states)),
        Read::Failed(why) => mmp.record(Err(why)),
        Read::Abandoned => {
            tracing::warn!(
                read = "MMP",
                "a routine read was abandoned: the venue did not answer in time"
            );
        }
        Read::Spent => {}
    }
    round.abandoned()
}

/// **Serve Derive's subaccounts until `stop`**, or until something it cannot
/// trade through: a subaccount it cannot clear at start.
pub async fn serve<V: DeriveVenue>(
    mut exec: DeriveExec<V>,
    client: async_nats::Client,
    serving: DeriveServing,
    stop: impl std::future::Future<Output = ()>,
) -> Result<(), String> {
    const VENUE: &str = crate::config::DERIVE;
    let aliases: Vec<String> = exec.subaccounts().0.keys().cloned().collect();
    let js = jetstream::new(client);
    let status = serving.status.clone();
    let write = |exec: &DeriveExec<V>| {
        if let Err(e) = write_status(&status, &exec_status(VENUE), &exec.report) {
            tracing::warn!(error = %e, "the status could not be written");
        }
    };
    let mut pacer: Pacer<Item> = Pacer::new(
        serving.matching_share,
        serving.exec_share,
        serving.max_wait_secs,
        now_ms(),
    );

    // The halts first: a subaccount halted before a restart is halted after.
    let halts = js
        .get_key_value(EXEC_BUCKET)
        .await
        .map_err(|e| format!("the halts could not be opened: {e}"))?;
    for alias in &aliases {
        if let Ok(Some(value)) = halts.get(halt_key(VENUE, alias)).await
            && halted(&value)
        {
            exec.set_halt(alias, true).await;
            let (by, at) = who(&value);
            exec.halted_by(alias, by, at);
        }
    }
    // Then everything an earlier run left resting.
    exec.start_cancel().await?;
    exec.beat();
    exec.refresh_report();
    write(&exec);

    let algos = js
        .get_key_value(ALGOS_BUCKET)
        .await
        .map_err(|e| format!("the algo records could not be opened: {e}"))?;
    let mut held = records_of(&algos).await;
    exec.set_numbers(numbers_of(&held));
    exec.set_limits(limits_of(&held));

    // Each window, rebuilt from the venue's own history.
    let rebuilt_from = now_ms();
    let mut windows: BTreeMap<String, Window> = BTreeMap::new();
    for alias in &aliases {
        let sub = exec.subaccounts().0[alias];
        if serving.journal_placements {
            let evidence = crate::startup::derive(exec.venue(), sub);
            match crate::startup::verify(&js, VENUE, alias, evidence).await {
                Ok(Some(session)) => {
                    exec.sessions.insert(alias.clone(), session);
                }
                Ok(None) => {}
                Err(why) => crate::adapter::LiveAdapter::block(&mut exec, alias, why),
            }
        }
        let mut window = Window::adopting(serving.adopt_after_ms);
        let unbuilt = match rebuild(
            exec.venue(),
            sub,
            &mut window,
            strategy_by_number(exec.numbers()),
            serving.books_from_ms.unwrap_or(0),
            rebuilt_from,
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
        let a = exec.report.accounts.entry(alias.clone()).or_default();
        a.window_rebuilt = window.rebuilt;
        a.window_unbuilt = unbuilt;
        let strategies: Vec<String> = exec.numbers().keys().cloned().collect();
        for strategy in &strategies {
            publish_positions(&js, alias, strategy, &window).await;
            exec.book_mut(alias)
                .positions
                .insert(strategy.clone(), window.positions(strategy));
        }
        windows.insert(alias.clone(), window);
    }
    exec.refresh_report();
    write(&exec);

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
                        .map(move |k| format!("accounts.{VENUE}.{alias}.{k}"))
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
        .watch(format!("{VENUE}.>"))
        .await
        .map_err(|e| format!("the halts could not be watched: {e}"))?;
    let stream = js
        .get_stream(EXEC_ORDER_STREAM)
        .await
        .map_err(|e| format!("the order stream could not be read: {e}"))?;
    let mut orders = futures_util::stream::SelectAll::new();
    for alias in &aliases {
        let consumer = stream
            .get_or_create_consumer(
                &format!("exec-{VENUE}-{alias}"),
                pull::Config {
                    durable_name: Some(format!("exec-{VENUE}-{alias}")),
                    filter_subject: exec_orders_subject(VENUE, alias),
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
    for alias in &aliases {
        let entry = revisions.snapshot(&halts, VENUE, alias).await?;
        let active = entry
            .as_ref()
            .filter(|e| e.operation == kv::Operation::Put && halted(&e.value));
        exec.set_halt(alias, active.is_some()).await;
        let (by, at) = active.map(|e| who(&e.value)).unwrap_or_default();
        exec.halted_by(alias, by, at);
    }
    exec.refresh_report();
    write(&exec);

    let mut withdrawal_tick = tokio::time::interval(std::time::Duration::from_secs(1));
    withdrawal_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut heartbeat = tokio::time::interval(HEARTBEAT);
    let mut renewals = tokio::time::interval(RENEW_EVERY);
    let mut open_reads = tokio::time::interval(OPEN_EVERY);
    let mut open_cursor = Cursor::default();
    let mut checks = tokio::time::interval(serving.key_check);
    checks.tick().await;
    tokio::pin!(stop);
    let mut polled = crate::bus::Polled::new(std::time::Instant::now());
    loop {
        let took = polled.back(std::time::Instant::now());
        if took >= crate::bus::HELD_LONG {
            tracing::warn!(
                secs = took.as_secs(),
                "a turn held the loop: the venue budget is spent or the venue is slow"
            );
        }
        tokio::select! {
            () = &mut stop => return Ok(()),
            Some(message) = orders.next() => {
                let Some(message) = crate::bus::order_read(&mut polled, message)? else { continue };
                let result = crate::worker::process(
                    &js, VENUE, &mut exec, message, serving.journal_placements, async |adapter, command| {
                        let (kind, instrument) = paced(&command.command);
                        let renewed = turn(&mut pacer, adapter, kind, &instrument, now_ms)
                            .await.map_err(|why| Outcome::Refused(why.to_string()))?;
                        learn_renewed(&mut windows, adapter, &renewed);
                        Ok(())
                    },
                ).await;
                if let Some((command, _, _, learned)) = result
                    && let Some(window) = windows.get_mut(command.alias.as_str())
                {
                    crate::worker::learn(window, &learned);
                }
                exec.refresh_report();
                write(&exec);
            }
            _ = renewals.tick() => {
                let renewed = renew_due(&mut pacer, &mut exec, now_ms()).await;
                for r in &renewed {
                    if let Renewal::Refused { label, why } = r {
                        tracing::warn!(label, why, "a renewal was refused: the order lapses at its expiry");
                    }
                }
                learn_renewed(&mut windows, &exec, &renewed);
                if !renewed.is_empty() {
                    exec.refresh_report();
                    write(&exec);
                }
            }
            _ = open_reads.tick() => {
                let now = now_ms();
                let (answered, abandoned) = open_round(&exec, &mut pacer, &mut open_cursor, &aliases).await;
                exec.report.abandoned(abandoned, now_ms());
                // The loop turned: a round ends with a heartbeat, so rounds
                // that win the loop turn after turn never starve it.
                exec.beat();
                for (alias, open) in answered {
                    let alias = alias.as_str();
                    let ids: BTreeSet<String> = open.iter().filter_map(|o| o["order_id"].as_str().map(str::to_string)).collect();
                    let gone = exec.lifetimes.settle(alias, &ids, now, now);
                    report_gone(&gone);
                    let by = open_by_strategy(&open, exec.numbers());
                    exec.book_mut(alias).open_orders = by.clone();
                    for (strategy, orders) in by {
                        send(&js, strategy_subject(VENUE, alias, &strategy, "open_orders"), &OpenOrders { as_of_ms: now, orders }).await;
                    }
                }
                report_gone(&exec.lifetimes.lapse_expired(now));
                exec.refresh_report();
                write(&exec);
            }
            _ = checks.tick() => {
                let traded = traded_currencies(&held, &aliases);
                let abandoned = checks_round(exec.venue(), exec.subaccounts(), (&serving.key, &serving.mmp, serving.warn_days), &traded, now_ms()).await;
                exec.report.abandoned(abandoned, now_ms());
                exec.beat();
                exec.refresh_report();
                write(&exec);
            }
            Some(frame) = account_frames.next() => {
                let frame = frame.map_err(|e| format!("the account window ended: {e}"))?;
                let Some(alias) = frame.subject.as_str().split('.').nth(2).map(str::to_string) else { continue };
                let Some(window) = windows.get_mut(&alias) else { continue };
                let Ok(envelope) = galata_broker::decode(&frame.payload) else { continue };
                crate::adapter::LiveAdapter::observe_account(&mut exec, &alias, &envelope).await;
                window.last_frame_ms = Some(now_ms());
                let at_ms = envelope.at_micros.map_or_else(now_ms, |m| (m / 1_000) as u64);
                match &envelope.event {
                    Event::Fill(f) => {
                        let mut fill = account_fill(f);
                        fill.time_ms = at_ms;
                        let of = strategy_by_number(exec.numbers());
                        if window.cloid_of(&fill.order_id).is_none() {
                            let sub = exec.subaccounts().0[&alias];
                            if let Owner::Cloid(label) = owner(exec.venue(), sub, &fill.order_id).await {
                                fill.cloid = Some(label);
                            }
                        }
                        if let Some((Some(strategy), published)) = window.take(fill, of) {
                            let published = named_by_label(published);
                            send(&js, strategy_subject(VENUE, &alias, &strategy, "fills"), &published).await;
                            publish_positions(&js, &alias, &strategy, window).await;
                            exec.book_mut(&alias).positions.insert(strategy.clone(), window.positions(&strategy));
                        }
                        window.reconcile(now_ms());
                    }
                    Event::StateSet(set) if set.kind == Kind::Positions => {
                        let venue_held: BTreeMap<String, Decimal> = set.rows.iter().filter_map(|row| match row {
                            Event::Position(p) => Some((p.ticker.as_str().to_string(), p.size)),
                            _ => None,
                        }).collect();
                        window.venue_holds(venue_held, now_ms());
                    }
                    _ => {}
                }
                let a = exec.report.accounts.entry(alias.clone()).or_default();
                a.mismatched = window.mismatched.iter().cloned().collect();
                a.account_frame_ms = window.last_frame_ms;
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
            change = halt_changes.next() => {
                let entry = change.ok_or("the halt watch closed")?.map_err(|e| format!("the halts' watch ended: {e}"))?;
                let alias = entry.key.strip_prefix(&format!("{VENUE}.")).unwrap_or_default().to_string();
                if !revisions.advance(&alias, entry.revision) { continue; }
                let on = entry.operation == kv::Operation::Put && halted(&entry.value);
                exec.set_halt(&alias, on).await;
                let (by, at) = if on { who(&entry.value) } else { (None, None) };
                exec.halted_by(&alias, by, at);
                exec.refresh_report();
                write(&exec);
            }
            _ = withdrawal_tick.tick(), if !exec.sessions.is_empty() || !exec.released.is_empty() => {
                crate::worker::retry_due(&js, VENUE, &mut exec, async |adapter, command| {
                    let (kind, instrument) = paced(&command.command);
                    let renewed = turn(&mut pacer, adapter, kind, &instrument, now_ms).await.map_err(|why|Outcome::Refused(why.to_string()))?;
                    learn_renewed(&mut windows, adapter, &renewed);
                    Ok(())
                }).await;
                crate::worker::release(&js, VENUE, &mut exec).await;
            }
            _ = heartbeat.tick() => {
                for window in windows.values_mut() {
                    window.reconcile(now_ms());
                }
                exec.beat();
                exec.refresh_report();
                write(&exec);
            }
        }
    }
}

/// Each renewed order's new venue id, learnt by its window as the same
/// client id: both fold into one algo order.
fn learn_renewed<V: DeriveVenue>(
    windows: &mut BTreeMap<String, Window>,
    exec: &DeriveExec<V>,
    renewed: &[Renewal],
) {
    for r in renewed {
        if let Renewal::Renewed { label, new, .. } = r
            && let Some(alias) = exec.lifetimes.resting().get(label).map(|k| k.alias.clone())
            && let Some(window) = windows.get_mut(&alias)
        {
            window.learn(new, label);
        }
    }
}

fn report_gone(gone: &[Gone]) {
    for g in gone {
        if g.lapsed {
            tracing::warn!(
                alias = g.alias,
                label = g.label,
                instrument = g.instrument,
                "an order lapsed"
            );
        }
    }
}

async fn publish_positions(js: &jetstream::Context, alias: &str, strategy: &str, window: &Window) {
    crate::bus::publish_positions(js, crate::config::DERIVE, alias, strategy, window).await;
}

/// **Start galata-exec on Derive** (`derive-execution`, `execution-gateway`):
/// every start check, in order, and then serve until `stop`. Any refusal
/// stops it, naming why and no id, address or key.
///
/// ```text
///   [exec.derive-xyz], the ledger's bindings, the wallet and the exec key
///   aliases -> subaccount ids          refused: an alias not bound
///   the session key                    refused: scopes, subaccounts, expiry
///   each subaccount's risk universe    refused: another than declared
///   MMP for each currency the records  refused: a currency with no limit
///   scope on each subaccount
/// ```
pub async fn start(
    config: &galata_datawatch::config::Config,
    secrets: &dyn galata_datawatch::config::SecretSource,
    stop: impl std::future::Future<Output = ()>,
) -> Result<(), String> {
    match checked(config, secrets).await {
        Ok((exec, client, serving)) => serve(exec, client, serving, stop).await,
        Err(why) => {
            // Said where health reads it, so the refusal is a finding and
            // not only a log line. Names no id, address or key.
            let report = crate::exec::Report {
                venue: crate::config::DERIVE.into(),
                heartbeat_ms: now_ms(),
                start_refused: Some(why.clone()),
                ..crate::exec::Report::default()
            };
            let folder = &config.paths.status;
            if let Err(e) = write_status(folder, &exec_status(crate::config::DERIVE), &report) {
                tracing::warn!(error = %e, "the start refusal could not be written");
            }
            Err(why)
        }
    }
}

/// Every start check, in order: the executor, the bus and the serving's
/// settings, or why galata-exec does not start.
async fn checked(
    config: &galata_datawatch::config::Config,
    secrets: &dyn galata_datawatch::config::SecretSource,
) -> Result<
    (
        DeriveExec<crate::derive::Http>,
        async_nats::Client,
        DeriveServing,
    ),
    String,
> {
    use crate::config::{ExecVenue, Network};
    use crate::derive::{Http, check_universes, resolve, rest_root};
    use crate::derive_mmp::check_mmp;
    use crate::derive_order::Signer;
    use crate::derive_sign::{Chain, OrderKey, parse_address};
    use galata_datawatch::adapters::derive_xyz::sign::SessionKey;
    use galata_datawatch::ledger::accounts::{Bindings, FingerprintKey};

    const VENUE: &str = crate::config::DERIVE;
    let exec = ExecVenue::from_config(config, VENUE).map_err(|e| e.to_string())?;
    let ledger = config
        .ledger
        .as_ref()
        .ok_or("[ledger] is not declared: galata-exec resolves through its bindings")?;
    let wallet_var = exec
        .master_address_var(config)
        .ok_or("the master has no wallet variable in [ledger.account]")?;
    let wallet = secrets
        .secret(&wallet_var)
        .map_err(|_| format!("{wallet_var} is not set"))?;
    let owner = parse_address(wallet.expose().trim())
        .ok_or_else(|| format!("{wallet_var} does not hold an address"))?;
    let fingerprint_key = secrets
        .secret(&ledger.fingerprint_key_var)
        .map(FingerprintKey::new)
        .map_err(|_| format!("{} is not set", ledger.fingerprint_key_var))?;
    let bindings = Bindings::read(&ledger.root, VENUE).map_err(|e| e.to_string())?;
    let master = galata_wire::Account::new(exec.master.clone()).map_err(|e| e.to_string())?;
    let key = secrets
        .secret(&exec.agent_key_var)
        .map_err(|_| format!("{} is not set", exec.agent_key_var))?;
    let session =
        SessionKey::from_secret(&key).map_err(|e| format!("{}: {e}", exec.agent_key_var))?;
    let order_key = OrderKey::from_hex(key.expose().trim())
        .map_err(|e| format!("{}: {e}", exec.agent_key_var))?;
    let (root, chain) = match exec.network {
        Network::Mainnet => (rest_root(Network::Mainnet), Chain::Mainnet),
        Network::Testnet => (rest_root(Network::Testnet), Chain::Testnet),
    };
    let venue = Http::new(root, wallet, session);

    let subaccounts = resolve(&venue, &master, &fingerprint_key, &bindings, &exec.accounts)
        .await
        .map_err(|e| e.to_string())?;
    let standing = check_key(&venue, &subaccounts, now_ms(), exec.agent_key_warn_days)
        .await
        .map_err(|e| e.to_string())?;
    if standing.warn {
        tracing::warn!(days_left = ?standing.days_left, "galata-exec's session key expires soon");
    }
    let universes = check_universes(&venue, &subaccounts, &exec.universes)
        .await
        .map_err(|e| e.to_string())?;

    let broker = config
        .broker
        .as_ref()
        .ok_or("[broker] is not declared: galata-exec reads its orders from the bus")?;
    let password = secrets
        .secret(&galata_broker::password_var(galata_broker::GALATA_EXEC))
        .map_err(|e| e.to_string())?;
    let client = crate::bus::connect(&broker.url, password.expose()).await?;
    let records = match jetstream::new(client.clone())
        .get_key_value(ALGOS_BUCKET)
        .await
    {
        Ok(algos) => records_of(&algos).await,
        Err(e) => return Err(format!("the algo records could not be opened: {e}")),
    };
    let traded = traded_currencies(&records, &exec.accounts);
    let mmp_states = check_mmp(&venue, &subaccounts, &traded)
        .await
        .map_err(|e| e.to_string())?;

    let key_gate = Arc::new(KeyGate::passed(standing));
    let mmp_gate = Arc::new(MmpGate::passed(mmp_states));
    let derive_exec = DeriveExec::new(
        venue,
        Signer::new(order_key, chain, owner),
        subaccounts,
        universes,
        key_gate.clone(),
        mmp_gate.clone(),
        exec.order_lifetime_secs(),
    );
    tracing::info!(accounts = ?exec.accounts, "serving");
    Ok((
        derive_exec,
        client,
        DeriveServing {
            status: config.paths.status.clone(),
            books_from_ms: exec.books_from_ms,
            adopt_after_ms: exec.adopt_after_ms,
            journal_placements: exec.journal_placements,
            key_check: Duration::from_secs(exec.key_check_secs()),
            warn_days: exec.agent_key_warn_days,
            key: key_gate,
            mmp: mmp_gate,
            matching_share: exec.matching_share(),
            exec_share: exec.exec_share,
            max_wait_secs: exec.max_wait_secs(),
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::derive::{KeyStanding, check_universes};
    use crate::derive_mmp::check_mmp;
    use crate::derive_order::Signer;
    use crate::derive_sign::{Chain, OrderKey};
    use crate::derive_standin::DeriveStandin;
    use galata_wire::algo_id::AlgoId;

    const S4: u64 = 125_903;
    const T0: u64 = 1_796_000_000_000;

    fn cloid(number: u16, seq: u64) -> String {
        AlgoId {
            number,
            run: 1,
            seq,
        }
        .to_cloid()
    }

    fn numbers() -> BTreeMap<String, u16> {
        BTreeMap::from([("s1".to_string(), 7), ("s2".to_string(), 8)])
    }

    fn trade(id: u64, label: &str, side: &str, amount: &str) -> Value {
        json!({
            "subaccount_id": S4, "instrument_name": "ETH-PERP", "direction": side,
            "trade_amount": amount, "trade_price": "2000", "trade_fee": "0.1",
            "order_id": format!("o{id}"), "trade_id": format!("t{id}"), "label": label,
            "timestamp": T0 + id, "liquidity_role": "maker",
        })
    }

    async fn exec(v: &DeriveStandin) -> DeriveExec<DeriveStandin> {
        v.with(|s| {
            s.now_s = T0 / 1000;
            s.universes = [(S4, 1)].into();
            s.instruments = [("ETH-PERP".to_string(), 1)].into();
            s.set_mmp(S4, "ETH", false);
        });
        let subs = Subaccounts(BTreeMap::from([("purse_s4".to_string(), S4)]));
        let declared = BTreeMap::from([("purse_s4".to_string(), "PRIME".to_string())]);
        let universes = check_universes(v, &subs, &declared).await.unwrap();
        let traded = BTreeMap::from([("purse_s4".to_string(), ["ETH".to_string()].into())]);
        let mmp = Arc::new(MmpGate::passed(check_mmp(v, &subs, &traded).await.unwrap()));
        let key = Arc::new(KeyGate::passed(KeyStanding {
            expiry_ms: Some(T0 + 86_400_000),
            days_left: Some(1),
            warn: false,
        }));
        let signer = Signer::new(
            OrderKey::from_hex(&format!("0x{}", "11".repeat(32))).unwrap(),
            Chain::Mainnet,
            [0x22; 20],
        );
        let mut e = DeriveExec::new(v.clone(), signer, subs, universes, key, mmp, 120)
            .with_clock(Box::new(|| T0));
        e.set_numbers(numbers());
        e
    }

    use crate::derive::Subaccounts;

    const S5: u64 = 125_904;
    const S6: u64 = 125_905;

    /// An exec trading `accounts`, every one on universe 1 and ETH.
    async fn exec_of(v: &DeriveStandin, accounts: &[(&str, u64)]) -> DeriveExec<DeriveStandin> {
        v.with(|s| {
            s.now_s = T0 / 1000;
            s.instruments = [("ETH-PERP".to_string(), 1)].into();
            for (_, id) in accounts {
                s.universes.insert(*id, 1);
                s.set_mmp(*id, "ETH", false);
            }
        });
        let subs = Subaccounts(
            accounts
                .iter()
                .map(|(a, id)| (a.to_string(), *id))
                .collect(),
        );
        let declared = accounts
            .iter()
            .map(|(a, _)| (a.to_string(), "PRIME".to_string()))
            .collect();
        let universes = check_universes(v, &subs, &declared).await.unwrap();
        let traded = accounts
            .iter()
            .map(|(a, _)| (a.to_string(), ["ETH".to_string()].into()))
            .collect();
        let mmp = Arc::new(MmpGate::passed(check_mmp(v, &subs, &traded).await.unwrap()));
        let key = Arc::new(KeyGate::passed(KeyStanding {
            expiry_ms: Some(T0 + 86_400_000),
            days_left: Some(1),
            warn: false,
        }));
        let signer = Signer::new(
            OrderKey::from_hex(&format!("0x{}", "11".repeat(32))).unwrap(),
            Chain::Mainnet,
            [0x22; 20],
        );
        let mut e = DeriveExec::new(v.clone(), signer, subs, universes, key, mmp, 120)
            .with_clock(Box::new(|| T0));
        e.set_numbers(numbers());
        e
    }

    fn slow(v: &DeriveStandin, method: &'static str, secs: f64) {
        v.with(|s| {
            s.delays.insert(method, Duration::from_secs_f64(secs));
        });
    }

    fn opens_asked(v: &DeriveStandin) -> usize {
        v.with(|s| {
            s.asked
                .iter()
                .filter(|m| **m == "private/get_open_orders")
                .count()
        })
    }

    fn names(answered: &[(String, Vec<Value>)]) -> Vec<&str> {
        answered.iter().map(|(a, _)| a.as_str()).collect()
    }

    /// *Derive does not answer the open-orders read*, then *The next round
    /// starts where the last stopped*.
    #[tokio::test(start_paused = true)]
    async fn an_unanswered_open_orders_read_is_abandoned_and_the_next_round_starts_after_it() {
        let v = DeriveStandin::default();
        let e = exec_of(&v, &[("acct_s4", S4), ("acct_s5", S5)]).await;
        let aliases: Vec<String> = e.subaccounts().0.keys().cloned().collect();
        let mut pacer: Pacer<Item> = Pacer::new(1.0, 1.0, 5, now_ms());
        let mut cursor = Cursor::default();
        slow(&v, "private/get_open_orders", 3_600.0);
        let began = tokio::time::Instant::now();
        let (answered, abandoned) = open_round(&e, &mut pacer, &mut cursor, &aliases).await;
        assert_eq!(began.elapsed(), crate::round::READ_DEADLINE);
        assert!(answered.is_empty());
        assert_eq!(abandoned, 1);
        // The second account was not asked in that round.
        let asked = v.with(|s| s.asked.len());
        assert_eq!(opens_asked(&v), 1);
        // The venue answers again: the second account is read first.
        v.with(|s| s.delays.clear());
        let (answered, abandoned) = open_round(&e, &mut pacer, &mut cursor, &aliases).await;
        assert_eq!(names(&answered), ["acct_s5", "acct_s4"]);
        assert_eq!(abandoned, 0);
        assert_eq!(v.with(|s| s.asked.len()), asked + 2);
        // Every account read: the order is back to the start.
        let (answered, _) = open_round(&e, &mut pacer, &mut cursor, &aliases).await;
        assert_eq!(names(&answered), ["acct_s5", "acct_s4"]);
    }

    /// *Slow answers within the deadline*.
    #[tokio::test(start_paused = true)]
    async fn answers_after_three_seconds_read_both_accounts() {
        let v = DeriveStandin::default();
        let e = exec_of(&v, &[("acct_s4", S4), ("acct_s5", S5)]).await;
        let aliases: Vec<String> = e.subaccounts().0.keys().cloned().collect();
        let mut pacer: Pacer<Item> = Pacer::new(1.0, 1.0, 5, now_ms());
        slow(&v, "private/get_open_orders", 3.0);
        let (answered, abandoned) =
            open_round(&e, &mut pacer, &mut Cursor::default(), &aliases).await;
        assert_eq!(names(&answered), ["acct_s4", "acct_s5"]);
        assert_eq!(abandoned, 0);
    }

    /// *A round that runs out of time*.
    #[tokio::test(start_paused = true)]
    async fn a_round_of_three_slow_reads_reads_two_and_starts_the_next_with_the_third() {
        let v = DeriveStandin::default();
        let e = exec_of(&v, &[("acct_s4", S4), ("acct_s5", S5), ("acct_s6", S6)]).await;
        let aliases: Vec<String> = e.subaccounts().0.keys().cloned().collect();
        let mut pacer: Pacer<Item> = Pacer::new(1.0, 1.0, 5, now_ms());
        let mut cursor = Cursor::default();
        slow(&v, "private/get_open_orders", 3.5);
        let began = tokio::time::Instant::now();
        let (answered, abandoned) = open_round(&e, &mut pacer, &mut cursor, &aliases).await;
        assert_eq!(began.elapsed(), crate::round::ROUND_LIMIT);
        assert_eq!(names(&answered), ["acct_s4", "acct_s5"]);
        assert_eq!(abandoned, 1);
        v.with(|s| s.delays.clear());
        // A fresh share: the budget's burst is not what is tested here.
        let mut pacer: Pacer<Item> = Pacer::new(1.0, 1.0, 5, now_ms());
        let (answered, _) = open_round(&e, &mut pacer, &mut cursor, &aliases).await;
        assert_eq!(names(&answered), ["acct_s6", "acct_s4", "acct_s5"]);
    }

    /// A failed read ends the round as an abandoned one does, and is not
    /// counted as abandoned.
    #[tokio::test(start_paused = true)]
    async fn a_failed_open_orders_read_ends_the_round_without_counting_as_abandoned() {
        let v = DeriveStandin::default();
        let e = exec_of(&v, &[("acct_s4", S4), ("acct_s5", S5)]).await;
        let aliases: Vec<String> = e.subaccounts().0.keys().cloned().collect();
        let mut pacer: Pacer<Item> = Pacer::new(1.0, 1.0, 5, now_ms());
        v.with(|s| s.unanswered = true);
        let (answered, abandoned) =
            open_round(&e, &mut pacer, &mut Cursor::default(), &aliases).await;
        assert!(answered.is_empty());
        assert_eq!(abandoned, 0);
        assert_eq!(opens_asked(&v), 1);
    }

    /// *What an abandoned read leaves*: an account not answered is left out
    /// of the round's answers, so the arm changes nothing it holds of it, and
    /// its resting order is not taken for gone.
    #[tokio::test(start_paused = true)]
    async fn an_abandoned_read_leaves_the_accounts_open_orders_as_last_read() {
        let v = DeriveStandin::default();
        let mut e = exec_of(&v, &[("acct_s4", S4)]).await;
        let aliases: Vec<String> = e.subaccounts().0.keys().cloned().collect();
        let mut pacer: Pacer<Item> = Pacer::new(1.0, 1.0, 5, now_ms());
        let held = BTreeMap::from([("s1".to_string(), vec![])]);
        e.book_mut("acct_s4").open_orders = held.clone();
        slow(&v, "private/get_open_orders", 3_600.0);
        let (answered, abandoned) =
            open_round(&e, &mut pacer, &mut Cursor::default(), &aliases).await;
        assert!(answered.is_empty());
        assert_eq!(abandoned, 1);
        assert_eq!(e.book_mut("acct_s4").open_orders, held);
    }

    /// Task 3.2: an abandoned key check neither refuses trading nor clears
    /// an earlier refusal.
    #[tokio::test(start_paused = true)]
    async fn an_abandoned_key_check_leaves_the_last_checks_result_standing() {
        let v = DeriveStandin::default();
        let e = exec_of(&v, &[("acct_s4", S4)]).await;
        let key = KeyGate::passed(KeyStanding {
            expiry_ms: Some(T0 + 86_400_000),
            days_left: Some(1),
            warn: false,
        });
        let mmp = MmpGate::passed(BTreeMap::new());
        let traded = BTreeMap::new();
        v.with(|s| s.key_on_wallet = true);
        slow(&v, "private/session_keys", 3_600.0);
        let abandoned = checks_round(&v, e.subaccounts(), (&key, &mmp, 7), &traded, T0).await;
        assert_eq!(abandoned, 1);
        assert!(key.new_order(T0).is_ok());
        assert_eq!(key.report().2, None);
        // An earlier refusal stands through an abandoned check.
        key.record(Err(crate::derive::KeyRefusal::NotRegistered));
        let abandoned = checks_round(&v, e.subaccounts(), (&key, &mmp, 7), &traded, T0).await;
        assert_eq!(abandoned, 1);
        assert!(key.new_order(T0).is_err());
        // The MMP read was not made after the abandoned key check.
        assert!(
            !v.with(|s| s.asked.contains(&"private/get_mmp_config")) || mmp.report().1.is_none()
        );
    }

    #[tokio::test]
    async fn the_window_is_rebuilt_from_every_page_of_the_trade_history_by_label() {
        let v = DeriveStandin::default();
        v.with(|s| {
            for i in 0..2500 {
                s.trades.push(trade(i, &cloid(7, 1), "buy", "0.1"));
            }
            s.trades.push(trade(9000, &cloid(8, 1), "sell", "0.2"));
            s.trades.push(trade(9001, "", "buy", "1"));
        });
        let mut w = Window::default();
        let n = rebuild(
            &v,
            S4,
            &mut w,
            strategy_by_number(&numbers()),
            0,
            T0 + 10_000,
        )
        .await
        .unwrap();
        assert_eq!(n, 2502);
        assert!(w.rebuilt);
        assert_eq!(w.positions("s1")[0].size, Decimal::from(250));
        assert_eq!(w.positions("s2")[0].size, Decimal::new(-2, 1));
        // Three pages were asked.
        let asked = v.with(|s| {
            s.asked
                .iter()
                .filter(|m| **m == "private/get_trade_history")
                .count()
        });
        assert_eq!(asked, 3);
    }

    #[tokio::test]
    async fn an_unknown_orders_label_is_asked_and_a_gone_mmp_order_is_unanswered() {
        let v = DeriveStandin::default();
        v.with(|s| {
            s.rest(S4, "ETH-PERP", &cloid(7, 1));
            s.rest(S4, "ETH-PERP", "");
            s.rest(S4, "ETH-PERP", &cloid(7, 2));
            s.orders[2]["order_status"] = json!("cancelled");
        });
        assert_eq!(owner(&v, S4, "order-1").await, Owner::Cloid(cloid(7, 1)));
        assert_eq!(owner(&v, S4, "order-2").await, Owner::Hand);
        assert_eq!(owner(&v, S4, "order-3").await, Owner::Unanswered);
    }

    #[test]
    fn each_strategy_rests_its_own_open_orders_and_one_with_none_an_empty_set() {
        let open = vec![
            json!({"label": cloid(7, 1), "instrument_name": "ETH-PERP", "direction": "sell",
                   "order_id": "o1", "amount": "1", "filled_amount": "0.25", "limit_price": "2100"}),
            json!({"label": "by hand", "instrument_name": "ETH-PERP", "direction": "buy",
                   "order_id": "o2", "amount": "1", "filled_amount": "0", "limit_price": "1900"}),
        ];
        let by = open_by_strategy(&open, &numbers());
        assert_eq!(by["s1"].len(), 1);
        assert_eq!(by["s1"][0].side, Side::Ask);
        assert_eq!(by["s1"][0].remaining, Some(Decimal::new(75, 2)));
        assert!(by["s2"].is_empty(), "published empty: none rests");
    }

    #[tokio::test(start_paused = true)]
    async fn a_command_waits_behind_a_due_renewal_and_is_refused_past_the_bound() {
        let v = DeriveStandin::default();
        let mut e = exec(&v).await;
        // One order resting and due a renewal.
        let request = Signer::new(
            OrderKey::from_hex(&format!("0x{}", "11".repeat(32))).unwrap(),
            Chain::Mainnet,
            [0x22; 20],
        )
        .sign(
            &crate::derive_order::Terms {
                subaccount_id: S4,
                instrument: "ETH-PERP".into(),
                order: crate::derive_sign::TradeOrder {
                    asset: [0x33; 20],
                    sub_id: 0,
                    limit_price: Decimal::from(2000),
                    amount: Decimal::new(1, 1),
                    max_fee: Decimal::from(4),
                    recipient_id: S4,
                    is_bid: true,
                },
                time_in_force: "post_only",
                label: cloid(7, 1),
            },
            T0,
            T0 / 1000 + 120,
        )
        .unwrap();
        let placed = crate::derive_order::send(&v, &request).await.unwrap();
        e.lifetimes.rests(
            "purse_s4",
            &request,
            placed["order_id"].as_str().unwrap(),
            T0,
        );
        let at = T0 + 80_000;
        v.with(|s| s.now_s = at / 1000);

        let mut pacer: Pacer<Item> = Pacer::new(1.0, 0.5, 5, at);
        for label in e.lifetimes.due(at) {
            pacer.push(Paced::Renewal, "ETH-PERP", Item::Renewal(label.clone()), at);
            e.lifetimes.queued(&label);
        }
        // A new order: the renewal queued ahead of it goes first.
        let renewed = turn(&mut pacer, &mut e, Paced::New, "ETH-PERP", || at)
            .await
            .unwrap();
        assert!(
            matches!(&renewed[..], [Renewal::Renewed { .. }]),
            "{renewed:?}"
        );

        // With no budget left, a new order waiting past the bound is refused.
        let mut dry: Pacer<Item> = Pacer::new(0.01, 0.5, 5, at);
        // Its one token spent.
        dry.push(Paced::New, "ETH-PERP", Item::Command, at);
        assert!(dry.next(at).is_some());
        let clock = std::sync::atomic::AtomicU64::new(at);
        let refused = turn(&mut dry, &mut e, Paced::New, "ETH-PERP", || {
            clock.fetch_add(1000, std::sync::atomic::Ordering::Relaxed)
        })
        .await
        .unwrap_err();
        assert!(refused.to_string().starts_with("rate-limited"), "{refused}");
    }

    #[tokio::test]
    async fn the_renewal_tick_renews_what_is_due_and_nothing_else() {
        let v = DeriveStandin::default();
        let mut e = exec(&v).await;
        let mut pacer: Pacer<Item> = Pacer::new(0.5, 0.5, 5, T0);
        assert!(renew_due(&mut pacer, &mut e, T0).await.is_empty());
        assert_eq!(v.with(|s| s.signed()), 0);
    }
}
